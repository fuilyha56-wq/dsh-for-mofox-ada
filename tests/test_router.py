"""测试 DSH Adapter 的 HTTP Router。"""

from __future__ import annotations

from typing import Any
from types import SimpleNamespace
from unittest.mock import AsyncMock

from fastapi.testclient import TestClient

from plugins.dsh_adapter.config import DshBridgeConfig
from plugins.dsh_adapter.router import DshAdapterRouter


class RecordingDispatcher:
    """记录 Router 转发的操作。"""

    def __init__(self) -> None:
        """初始化调用记录。"""

        self.calls: list[tuple[str, dict[str, Any] | None]] = []

    async def execute(
        self,
        operation: str,
        parameters: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """记录并回显操作。"""

        self.calls.append((operation, parameters))
        return {"operation": operation, "result": parameters}


class FakePlugin:
    """提供 Router 测试需要的最小插件状态。"""

    def __init__(self, token: str = "") -> None:
        """初始化配置与记录分派器。"""

        self.config = DshBridgeConfig()
        self.config.router.shared_token = token
        self.dispatcher = RecordingDispatcher()


def test_router_requires_configured_token_even_for_loopback_client() -> None:
    """显式配置令牌后，本地或代理请求也必须携带正确令牌。"""

    plugin = FakePlugin(token="bridge-secret")
    client = TestClient(DshAdapterRouter(plugin).app)  # type: ignore[arg-type]

    assert client.get("/operations").status_code == 403
    assert (
        client.get(
            "/operations",
            headers={"X-DSH-Bridge-Token": "wrong"},
        ).status_code
        == 403
    )
    response = client.get(
        "/operations",
        headers={"X-DSH-Bridge-Token": "bridge-secret"},
    )
    assert response.status_code == 200
    assert "rpc_call" in response.json()["operations"]


def test_execute_endpoint_forwards_structured_operation() -> None:
    """通用 execute 端点应原样转发操作和参数对象。"""

    plugin = FakePlugin()
    client = TestClient(DshAdapterRouter(plugin).app)  # type: ignore[arg-type]
    payload = {
        "operation": "process_start",
        "parameters": {
            "process_id": "web",
            "arguments": ["--profile", "web", "--port", "0"],
        },
    }
    response = client.post("/execute", json=payload)

    assert response.status_code == 200
    assert plugin.dispatcher.calls == [
        ("process_start", payload["parameters"])
    ]


def test_dsh_message_send_requires_mutual_control_to_be_enabled() -> None:
    """DSH 向 MoFox 发消息的接口必须由 MoFox 侧单独开启。"""

    plugin = FakePlugin()
    client = TestClient(DshAdapterRouter(plugin).app)  # type: ignore[arg-type]

    response = client.post(
        "/send",
        json={"platform": "qq", "user_id": "user-1", "text": "hello"},
    )

    assert response.status_code == 403
    assert response.json()["detail"] == "Neo-MoFox mutual_control.enabled 未启用"


def test_dsh_message_send_uses_native_stream_and_send_apis(
    monkeypatch: Any,
) -> None:
    """互控端点按平台与收件人创建原生流，再调用 send_text。"""

    plugin = FakePlugin()
    plugin.config.mutual_control.enabled = True
    plugin.config.mutual_control.allowed_platforms = ["qq"]
    client = TestClient(DshAdapterRouter(plugin).app)  # type: ignore[arg-type]
    get_or_create_stream = AsyncMock(
        return_value=SimpleNamespace(stream_id="stream-123")
    )
    send_text = AsyncMock(return_value=True)
    monkeypatch.setattr(
        "src.app.plugin_system.api.stream_api.get_or_create_stream",
        get_or_create_stream,
    )
    monkeypatch.setattr("src.app.plugin_system.api.send_api.send_text", send_text)

    response = client.post(
        "/send",
        json={
            "platform": "qq",
            "user_id": " user-1 ",
            "text": "hello from DSH",
            "reply_to": "msg-9",
        },
    )

    assert response.status_code == 200
    assert response.json() == {
        "ok": True,
        "platform": "qq",
        "stream_id": "stream-123",
    }
    get_or_create_stream.assert_awaited_once_with(
        platform="qq", user_id="user-1", group_id="", chat_type="private"
    )
    send_text.assert_awaited_once_with(
        "hello from DSH",
        stream_id="stream-123",
        platform="qq",
        reply_to="msg-9",
    )


def test_dsh_message_send_enforces_platform_allowlist_and_single_target() -> None:
    """互控发送应用平台白名单，并要求私聊/群聊目标二选一。"""

    plugin = FakePlugin()
    plugin.config.mutual_control.enabled = True
    plugin.config.mutual_control.allowed_platforms = ["qq"]
    client = TestClient(DshAdapterRouter(plugin).app)  # type: ignore[arg-type]

    denied_platform = client.post(
        "/send",
        json={"platform": "telegram", "user_id": "u1", "text": "hello"},
    )
    no_target = client.post("/send", json={"platform": "qq", "text": "hello"})
    two_targets = client.post(
        "/send",
        json={
            "platform": "qq",
            "user_id": "u1",
            "group_id": "g1",
            "text": "hello",
        },
    )

    assert denied_platform.status_code == 403
    assert no_target.status_code == 400
    assert two_targets.status_code == 400
