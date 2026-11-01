"""DSH 双代协议适配层测试。

覆盖 ``plugins.dsh_adapter.protocol``：

- legacy/modern 编码（endpoint、method、payload 形状）
- 代际探测（404 回退、401 判 modern、成功响应判定）
- modern token 换 cookie 与 401 重试
- mux 帧转换（ready/emit/非 item）
- respond 两代编码
- runtime 事件流经协议层的 legacy WebSocket 路径
"""

from __future__ import annotations

import json
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest

from plugins.dsh_adapter.client import DshRpcClient
from plugins.dsh_adapter.protocol import (
    METHOD_ARG_NAMES,
    DshProtocolClient,
    DshProtocolError,
    convert_mux_frame,
    encode_legacy,
    encode_modern,
    encode_respond_legacy,
    encode_respond_modern,
)


# ---------------------------------------------------------------------------
# 编码纯函数
# ---------------------------------------------------------------------------


def test_encode_legacy_uses_dotted_endpoint_and_flat_payload() -> None:
    """legacy 编码应保持点分 endpoint 与扁平 payload。"""

    request = encode_legacy("session.list", {"sessionId": "s1"})
    assert request.path == "/api/session.list"
    assert request.wire_method == "session.list"
    assert request.payload == {"sessionId": "s1"}


def test_encode_modern_wraps_known_methods_into_args() -> None:
    """modern 编码应把已登记方法映射为斜杠 endpoint 与 args 包装。"""

    request = encode_modern(
        "session.prompt",
        {
            "requestId": "req-1",
            "sessionId": "s1",
            "mode": "queue",
            "content": [],
        },
    )
    assert request.path == "/api/session/prompt"
    assert request.wire_method == "session/prompt"
    assert request.payload == {
        "args": {
            "request": {
                "requestId": "req-1",
                "sessionId": "s1",
                "mode": "queue",
                "content": [],
            },
        }
    }


def test_encode_modern_prompt_synthesizes_request_id_when_missing() -> None:
    """modern prompt 缺 requestId 时应自动合成。"""

    request = encode_modern(
        "session.prompt",
        {"sessionId": "s1", "mode": "queue", "content": []},
    )
    wrapped = request.payload["args"]["request"]
    assert isinstance(wrapped.get("requestId"), str) and wrapped["requestId"]


def test_encode_modern_maps_renamed_namespaces_and_methods() -> None:
    """改名的方法应映射到 modern 真实 namespace/method。"""

    request = encode_modern("subagent.interrupt", {"childSessionId": "c1"})
    assert request.path == "/api/subagents/interruptByParent"
    assert request.wire_method == "subagents/interruptByParent"

    presets = encode_modern("agentPreset.list", {})
    assert presets.path == "/api/agentPresets/list"
    assert presets.payload == {"args": {}}

    providers = encode_modern("llm.providers", {})
    assert providers.path == "/api/llm/listProviders"


def test_encode_modern_agent_methods_synthesize_session_ref() -> None:
    """agent 前置参数应从扁平 sessionId 合成会话引用对象。"""

    request = encode_modern(
        "goal.pause", {"sessionId": "session-9", "ref": {"id": "g1", "revision": 2}}
    )
    args = request.payload["args"]
    assert args["agent"] == {"sessionId": "session-9"}
    assert args["ref"] == {"id": "g1", "revision": 2}


def test_encode_modern_unregistered_method_falls_back_to_namespace_split() -> None:
    """未登记方法按命名空间拆分直发空 args。"""

    request = encode_modern("future.method", {})
    assert request.path == "/api/future/method"
    assert request.payload == {"args": {}}


def test_method_arg_names_cover_core_read_and_write_paths() -> None:
    """目录必须覆盖双代互通所需的核心读写方法。"""

    required = {
        "session.list",
        "session.create",
        "session.prompt",
        "session.cancel",
        "session.selectModel",
        "session.search",
        "session.fork",
        "session.rename",
        "session.updateQueue",
        "subagent.list",
        "subagent.prompt",
        "subagent.interrupt",
        "workspace.create",
        "workspace.rename",
        "workspace.archiveSession",
        "agentPreset.list",
        "agentPreset.select",
        "goal.create",
        "goal.complete",
        "settings.describe",
        "settings.update",
        "llm.providers",
        "llm.models",
    }
    missing = required - set(METHOD_ARG_NAMES)
    assert not missing, f"METHOD_ARG_NAMES 缺少: {sorted(missing)}"


def test_encode_respond_legacy_and_modern_shapes() -> None:
    """两代 respond 编码应生成各自契约的请求体。"""

    legacy = encode_respond_legacy("rpc-1", {"ok": True})
    assert legacy.path == "/api/respond"
    assert legacy.payload["type"] == "client-response"
    assert legacy.payload["rpcId"] == "rpc-1"

    modern = encode_respond_modern(
        "event-1", {"clientId": "client-1", "answer": {"language": ["Python"]}}
    )
    assert modern.path == "/api/$events/result"
    assert modern.payload["method"] == "$events/result"
    args = modern.payload["args"]
    assert args["eventId"] == "event-1"
    assert args["clientId"] == "client-1"
    assert args["outcome"] == {
        "kind": "result",
        "value": {"answer": {"language": ["Python"]}},
    }


def test_convert_mux_frame_ready_and_emit() -> None:
    """mux 帧转换应还原 ready 与 emit 为统一 ServerRequest。"""

    ready = convert_mux_frame(
        {"type": "item", "streamId": "s", "value": {"type": "ready", "clientId": "c1"}},
        "stream-a",
    )
    assert len(ready) == 1
    assert ready[0]["payload"]["type"] == "bridge/stream-ready"
    assert ready[0]["payload"]["clientId"] == "c1"

    emit = convert_mux_frame(
        {
            "type": "item",
            "streamId": "s",
            "value": {
                "type": "emit",
                "event": "api-session/status",
                "args": ["session-123", True],
            },
        },
        "stream-a",
    )
    assert len(emit) == 1
    payload = emit[0]["payload"]
    assert payload["sessionId"] == "session-123"
    assert payload["type"] == "api-session/status"
    assert payload["value"] is True
    assert emit[0]["method"] == "events.api-session/status"

    assert convert_mux_frame({"type": "end", "streamId": "s"}, "stream-a") == []
    assert (
        convert_mux_frame({"type": "item", "streamId": "s", "value": {"type": "end"}}, "a")
        == []
    )


def test_convert_latest_session_event_with_session_object_argument() -> None:
    """新版 Cordis session/event(session, event) 必须保留事件并提取 session ID。"""

    session_event = {
        "type": "assistant/message",
        "seq": 12,
        "time": 123456789,
        "data": {
            "turn": 2,
            "step": 1,
            "message": {"role": "assistant", "content": "Harness 回复"},
        },
    }
    converted = convert_mux_frame(
        {
            "type": "item",
            "streamId": "stream-1",
            "value": {
                "type": "emit",
                "event": "session/event",
                "args": [{"id": "session-latest"}, session_event],
            },
        },
        "stream-a",
    )

    assert len(converted) == 1
    assert converted[0]["payload"] == {
        "type": "session/event",
        "sessionId": "session-latest",
        "event": session_event,
    }
    assert converted[0]["method"] == "events.session/event"


# ---------------------------------------------------------------------------
# Mock 服务器
# ---------------------------------------------------------------------------


class _RecordingServer:
    """按脚本响应的本地 HTTP 测试服务。"""

    def __init__(self, routes: dict[str, Any]) -> None:
        """routes: path -> (status, body dict | set-cookie str | callable)。"""

        self.requests: list[dict[str, Any]] = []
        handler = self

        class Handler(BaseHTTPRequestHandler):
            """处理脚本化响应。"""

            def do_GET(self) -> None:  # noqa: N802
                """处理 token 交换。"""

                handler.requests.append(
                    {"method": "GET", "path": self.path}
                )
                route = routes.get("/")
                if isinstance(route, tuple) and len(route) == 2:
                    status, header_value = route
                    self.send_response(status)
                    if isinstance(header_value, str):
                        self.send_header("Set-Cookie", header_value)
                    self.end_headers()
                    self.wfile.write(b"ok")
                else:
                    self.send_response(404)
                    self.end_headers()

            def do_POST(self) -> None:  # noqa: N802
                """记录请求并返回脚本响应。"""

                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length)) if length else {}
                handler.requests.append(
                    {
                        "method": "POST",
                        "path": self.path,
                        "body": body,
                        "cookie": self.headers.get("Cookie", ""),
                    }
                )
                route = routes.get(self.path)
                if route is None:
                    self.send_response(404)
                    self.end_headers()
                    return
                if callable(route):
                    status, payload = route(body)
                else:
                    status, payload = route
                encoded = json.dumps(payload).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

            def log_message(self, format: str, *args: object) -> None:
                """关闭日志。"""

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)

    @property
    def url(self) -> str:
        """返回服务根地址。"""

        host, port = self._server.server_address
        return f"http://{host}:{port}"

    def start(self) -> None:
        """启动服务线程。"""

        threading.Thread(
            target=self._server.serve_forever, daemon=True
        ).start()

    def stop(self) -> None:
        """停止服务。"""

        self._server.shutdown()
        self._server.server_close()


@contextmanager
def mock_dsh(routes: dict[str, Any]) -> Iterator[_RecordingServer]:
    """启动一个脚本化 DSH Web 测试服务。"""

    server = _RecordingServer(routes)
    server.start()
    try:
        yield server
    finally:
        server.stop()


def _make_protocol(
    base_url: str,
    *,
    mode: str = "auto",
    token: str = "",
) -> DshProtocolClient:
    """构造指向测试服务的协议客户端。"""

    client = DshRpcClient(base_url=base_url, timeout=5.0)
    return DshProtocolClient(
        client,
        protocol_mode=mode,  # type: ignore[arg-type]
        auth_token=token,
    )


def _server_response(value: Any) -> tuple[int, dict[str, Any]]:
    """构造成功的 server-response。"""

    return 200, {"type": "server-response", "rpcId": "r", "result": {"ok": True, "value": value}}


# ---------------------------------------------------------------------------
# 探测与调用
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_probe_detects_modern_via_legacy_404() -> None:
    """legacy 端点 404 且 modern 端点有效时应判定 modern。"""

    with mock_dsh(
        {
            "/api/host.describe": (404, {}),
            "/api/settings/describe": _server_response({"namespaces": []}),
        }
    ) as server:
        protocol = _make_protocol(server.url)
        assert await protocol.dialect() == "modern"


@pytest.mark.asyncio
async def test_probe_detects_legacy_when_host_describe_ok() -> None:
    """host.describe 有效时应判定 legacy。"""

    with mock_dsh(
        {"/api/host.describe": _server_response({"version": "0.1.0-rc.6"})}
    ) as server:
        protocol = _make_protocol(server.url)
        assert await protocol.dialect() == "legacy"


@pytest.mark.asyncio
async def test_probe_falls_back_to_legacy_when_all_probe_fail() -> None:
    """全部探测失败（404/传输错误）时应保守回退 legacy。"""

    with mock_dsh({}) as server:
        protocol = _make_protocol(server.url)
        assert await protocol.dialect() == "legacy"


@pytest.mark.asyncio
async def test_probe_returns_modern_on_401() -> None:
    """legacy 探测返回 401（modern 的认证拒绝）时判 modern。"""

    with mock_dsh({"/api/host.describe": (401, {})}) as server:
        protocol = _make_protocol(server.url)
        assert await protocol.dialect() == "modern"


@pytest.mark.asyncio
async def test_call_modern_sends_slash_endpoint_and_args_envelope() -> None:
    """modern 调用应发送斜杠 endpoint、匹配的 method 与 args 包装。"""

    with mock_dsh(
        {
            "/api/host.describe": (404, {}),
            "/api/settings/describe": _server_response({"namespaces": []}),
            "/api/session/list": _server_response({"items": []}),
        }
    ) as server:
        protocol = _make_protocol(server.url)
        result = await protocol.call("session.list", {})
        assert result.ok is True
        request = next(r for r in server.requests if r["path"] == "/api/session/list")
        body = request["body"]
        assert body["type"] == "client-request"
        assert body["method"] == "session/list"
        assert body["payload"] == {"args": {"_request": {}}}


@pytest.mark.asyncio
async def test_call_legacy_keeps_dotted_endpoint() -> None:
    """legacy 调用应保持点分 endpoint 与扁平 payload。"""

    with mock_dsh(
        {
            "/api/session.list": _server_response({"items": []}),
        }
    ) as server:
        protocol = _make_protocol(server.url)
        result = await protocol.call("session.list", {"cursor": "x"})
        assert result.ok is True
        request = next(r for r in server.requests if r["path"] == "/api/session.list")
        assert request["body"]["method"] == "session.list"
        assert request["body"]["payload"] == {"cursor": "x"}


@pytest.mark.asyncio
async def test_modern_auth_exchanges_token_for_cookie_and_retries() -> None:
    """modern 401 后应自动 token 换 cookie 并重试一次。"""

    call_count = {"n": 0}

    def guarded(body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        """首次无 cookie 返回 401，之后放行。"""

        call_count["n"] += 1
        if call_count["n"] == 1:
            return 401, {"error": "unauthorized"}
        return _server_response({"ok": True})

    with mock_dsh(
        {
            "/": (303, "dsh-auth-abc=signed-value; Path=/; Max-Age=2592000"),
            "/api/host.describe": (404, {}),
            "/api/settings/describe": (404, {}),
            "/api/session/list": guarded,
        }
    ) as server:
        protocol = _make_protocol(server.url, token="proc-token")
        # 强制 modern 避免探测干扰
        protocol._state.dialect = "modern"  # type: ignore[attr-defined]
        result = await protocol.call("session.list", {})
        assert result.ok is True
        assert call_count["n"] == 2
        retried = next(
            r for r in server.requests if r["path"] == "/api/session/list"
            and r.get("cookie")
        )
        assert retried["cookie"].startswith("dsh-auth-abc=")
        exchange = next(
            r for r in server.requests if r["method"] == "GET"
        )
        assert "token=proc-token" in exchange["path"]


@pytest.mark.asyncio
async def test_modern_auth_without_token_raises_helpful_error() -> None:
    """无 token 时 modern 调用应抛出携带配置指引的错误。"""

    def always_401(body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        """恒返 401。"""

        return 401, {"error": "unauthorized"}

    with mock_dsh(
        {
            "/api/host.describe": (404, {}),
            "/api/session/list": always_401,
        }
    ) as server:
        protocol = _make_protocol(server.url, token="")
        protocol._state.dialect = "modern"  # type: ignore[attr-defined]
        with pytest.raises(DshProtocolError, match="web_token"):
            await protocol.call("session.list", {})


@pytest.mark.asyncio
async def test_respond_modern_posts_events_result() -> None:
    """modern respond 应 POST $events/result。"""

    with mock_dsh(
        {
            "/api/host.describe": (404, {}),
            "/api/settings/describe": _server_response({"namespaces": []}),
            "/api/$events/result": _server_response({"accepted": True}),
        }
    ) as server:
        protocol = _make_protocol(server.url)
        receipt = await protocol.respond(
            "event-1", {"clientId": "client-1", "outcome": {"kind": "next"}}
        )
        assert receipt["result"]["ok"] is True
        request = next(
            r for r in server.requests if r["path"] == "/api/$events/result"
        )
        args = request["body"]["args"]
        assert args["eventId"] == "event-1"
        assert args["clientId"] == "client-1"
        assert args["outcome"] == {"kind": "next"}


@pytest.mark.asyncio
async def test_respond_legacy_posts_respond_channel() -> None:
    """legacy respond 应 POST /api/respond。"""

    with mock_dsh(
        {
            "/api/host.describe": _server_response({}),
            "/api/respond": (200, {"accepted": True}),
        }
    ) as server:
        protocol = _make_protocol(server.url)
        receipt = await protocol.respond("rpc-1", {"ok": True})
        assert receipt == {"accepted": True}
        request = next(r for r in server.requests if r["path"] == "/api/respond")
        assert request["body"]["type"] == "client-response"
        assert request["body"]["rpcId"] == "rpc-1"


@pytest.mark.asyncio
async def test_fixed_mode_skips_probe() -> None:
    """固定 legacy/modern 模式时不应发起探测请求。"""

    with mock_dsh({}) as server:
        protocol = _make_protocol(server.url, mode="modern")
        assert await protocol.dialect() == "modern"
        protocol_legacy = _make_protocol(server.url, mode="legacy")
        assert await protocol_legacy.dialect() == "legacy"
        assert server.requests == []


@pytest.mark.asyncio
async def test_reset_forces_reprobe() -> None:
    """reset 后应重新探测 dialect。"""

    with mock_dsh(
        {
            "/api/host.describe": _server_response({"version": "0.1.0-rc.6"})
        }
    ) as server:
        protocol = _make_protocol(server.url)
        assert await protocol.dialect() == "legacy"
        await protocol.reset()
        assert await protocol.dialect() == "legacy"
        probes = [r for r in server.requests if r["path"] == "/api/host.describe"]
        assert len(probes) == 2


__all__: list[str] = []
