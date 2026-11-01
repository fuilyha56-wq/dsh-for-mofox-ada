"""DSH Web 协议代际探测与统一调用封装。

DSH 0.1.0-rc.x（旧代，legacy）与 0.1.2-alpha/rc（新代，modern）的 Web API
不兼容：

- legacy：``POST /api/<method>``，method 为点分名（``session.list``）且必须与
  endpoint 精确一致，payload 直接是业务参数对象；事件流为
  ``/api/events.mux`` 与 ``/api/events.host`` 两条只读 WebSocket 下行，帧为
  完整 ServerRequest 信封；回传走 ``POST /api/respond``；服务默认无认证。
- modern：``POST /api/<namespace>/<method>``（斜杠 endpoint），method 字段必须
  与斜杠 endpoint 完全一致，payload 必须是 ``{"args": {...}}`` 具名参数包装
  （多数方法再包一层 ``request`` 或 ``_request``）；事件流合并为
  ``/api/remote.mux`` 多路 WebSocket，客户端发送
  ``{"type":"open","streamId","endpoint","payload"}`` 打开逻辑流（含内置
  ``$events``），服务端以 ``{"type":"item"|"end"|"error","streamId",...}``
  回帧；``$events`` 逻辑流首帧 value 为
  ``{"type":"ready","clientId","host"}``，业务事件为
  ``{"type":"emit","event","args":[...]}``；事件结果回传走
  ``POST /api/$events/result``（args 为 clientId/eventId/outcome）；服务默认
  启用进程 token（根 URL ``?token=`` 换签名的 dsh-auth Cookie）。

本模块把两代差异收敛到 :class:`DshProtocolClient` 一个入口后面：

- :meth:`DshProtocolClient.call` 接收 legacy 风格点分方法名与扁平业务参数，
  按代际自动转换成该代真实请求格式；modern 代使用
  :data:`METHOD_ARG_NAMES` 描述的具名参数映射（探测自 0.1.2-rc.1 生成的
  remotes 客户端），未登记的方法按参数名子集匹配直发，由 DSH 网关校验并
  返回可读错误。
- :meth:`DshProtocolClient.respond` 统一回答 pending 交互：legacy 走
  ``/api/respond``，modern 走 ``/api/$events/result``。
- :meth:`DshProtocolClient.stream_events` 返回统一的下行事件生成器；modern
  代内部完成 remote.mux open 帧发送并把 ``emit`` 帧转换回 ServerRequest
  形状，上层渲染层无需感知代际。

代际探测优先显式配置（``protocol_mode``），否则通过 ``host.describe`` /
``settings.describe`` 探测并缓存。
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Literal
from urllib.parse import quote, urlsplit
from uuid import uuid4

from .client import DshHttpResult, DshRpcClient, DshRpcResult, DshTransportError

_logger = logging.getLogger("dsh_adapter.protocol")

ProtocolMode = Literal["auto", "legacy", "modern"]
Dialect = Literal["legacy", "modern"]

#: modern 代每方法具名参数（探测自 0.1.2-rc.1 dsh-api-remotes 生成代码）。
#: 点分方法名 -> (namespace, wire_method, 参数名元组)；空元组表示无参方法。
METHOD_ARG_NAMES: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "session.list": ("session", "list", ("_request",)),
    "session.search": ("session", "search", ("request",)),
    "session.create": ("session", "create", ("request",)),
    "session.page": ("session", "page", ("request",)),
    "session.follow": ("session", "follow", ("request",)),
    "session.control": ("session", "control", ()),
    "session.rename": ("session", "rename", ("request",)),
    "session.fork": ("session", "fork", ("request",)),
    "session.prompt": ("session", "prompt", ("request",)),
    "session.attachment": ("session", "attachment", ("request",)),
    "session.cancel": ("session", "cancel", ("request",)),
    "session.updateQueue": ("session", "updateQueue", ("request",)),
    "session.selectModel": ("session", "selectModel", ("request",)),
    "session.modelCatalog": ("session", "modelCatalog", ()),
    "session.openWorkspacePath": ("session", "openWorkspacePath", ("request",)),
    "session.canOpenWorkspacePath": ("session", "canOpenWorkspacePath", ()),
    "subagent.list": ("subagents", "list", ("parentSessionId",)),
    "subagent.prompt": ("subagents", "prompt", ("request",)),
    "subagent.interrupt": (
        "subagents",
        "interruptByParent",
        ("childSessionId", "parentSessionId", "mode"),
    ),
    "subagent.history": ("session", "page", ("request",)),
    "workspace.list": ("workspace", "follow", ()),
    "workspace.create": ("workspace", "create", ("request",)),
    "workspace.rename": ("workspace", "rename", ("request",)),
    "workspace.delete": ("workspace", "delete", ("request",)),
    "workspace.insertBefore": ("workspace", "insertBefore", ("request",)),
    "workspace.insertSessionBefore": (
        "workspace",
        "insertSessionBefore",
        ("request",),
    ),
    "workspace.archiveSession": ("workspace", "archiveSession", ("request",)),
    "skill.list": ("skills", "list", ("request",)),
    "agentPreset.list": ("agentPresets", "list", ()),
    "agentPreset.select": ("agentPresets", "select", ("agent", "agentPreset")),
    "agentPreset.read": ("agentPresets", "read", ("agentPreset",)),
    "agentPreset.copy": ("agentPresets", "copy", ("from", "id", "name")),
    "agentPreset.remove": ("agentPresets", "deletePreset", ("id",)),
    "agentPreset.openDocument": (
        "settings",
        "openAgentPresetDirectory",
        ("agentPreset",),
    ),
    "goal.create": ("goals", "create", ("agent", "request")),
    "goal.edit": ("goals", "edit", ("agent", "ref", "request")),
    "goal.pause": ("goals", "pause", ("agent", "ref")),
    "goal.resume": ("goals", "resume", ("agent", "ref")),
    "goal.complete": ("goals", "complete", ("agent", "ref")),
    "goal.clear": ("goals", "clear", ("agent", "ref")),
    "settings.describe": ("settings", "describe", ()),
    "settings.openDocument": ("settings", "openSettingsDocument", ()),
    "settings.update": ("settings", "update", ("ns", "patch", "expectedRevision")),
    "settings.replace": (
        "settings",
        "replace",
        ("ns", "section", "expectedRevision"),
    ),
    "settings.mutate": ("settings", "mutate", ("ns", "ops", "expectedRevision")),
    "credentials.describe": ("credentials", "describe", ("refs",)),
    "credentials.set": ("credentials", "set", ("ref", "value")),
    "credentials.unset": ("credentials", "unset", ("ref",)),
    "llm.providers": ("llm", "listProviders", ()),
    "llm.models": ("llm", "listConfigurableProviders", ()),
    "llm.discoverModels": ("llm", "discoverModels", ("settingsNs", "request")),
}

#: modern 代把 legacy 扁平参数整体包进单 ``request`` 具名参数的方法。
_REQUEST_WRAPPER_METHODS: frozenset[str] = frozenset(
    {
        "session.search",
        "session.create",
        "session.page",
        "session.follow",
        "session.rename",
        "session.fork",
        "session.prompt",
        "session.attachment",
        "session.cancel",
        "session.updateQueue",
        "session.selectModel",
        "workspace.create",
        "workspace.rename",
        "workspace.delete",
        "workspace.insertBefore",
        "workspace.insertSessionBefore",
        "workspace.archiveSession",
        "skill.list",
        "subagent.prompt",
    }
)

#: modern 代 ``request`` 内必须携带客户端生成的 ``requestId`` 的方法。
_REQUEST_ID_REQUIRED_METHODS: frozenset[str] = frozenset({"session.prompt"})

#: modern 代第一个参数是 agent 会话引用（``{"sessionId": ...}``）的方法。
_AGENT_SESSION_METHODS: frozenset[str] = frozenset(
    {
        "agentPreset.select",
        "goal.create",
        "goal.edit",
        "goal.pause",
        "goal.resume",
        "goal.complete",
        "goal.clear",
    }
)

#: 两代各自支持的事件流名称。
LEGACY_EVENT_STREAMS: tuple[str, ...] = ("mux", "host")
MODERN_EVENT_STREAMS: tuple[str, ...] = ("mux",)

#: 代际探测序列：(点分方法名, 期望 dialect)。
_PROBE_SEQUENCE: tuple[tuple[str, Dialect], ...] = (
    ("host.describe", "legacy"),
    ("settings.describe", "modern"),
)

#: modern ``emit`` 事件名中带会话作用域的前缀。
_SESSION_SCOPED_EVENT_PREFIXES: tuple[str, ...] = ("api-session/", "session/")


class DshProtocolError(DshTransportError):
    """协议封装层错误（未知 dialect、认证失败等）。"""


@dataclass(frozen=True, slots=True)
class DshWireRequest:
    """一次已编码的 DSH HTTP 请求。"""

    path: str
    wire_method: str
    payload: dict[str, Any]


def encode_legacy(method: str, payload: dict[str, Any]) -> DshWireRequest:
    """legacy 编码：点分方法名直接作 endpoint 与 method。"""

    return DshWireRequest(
        path=f"/api/{quote(method, safe='._$-')}",
        wire_method=method,
        payload=dict(payload),
    )


def encode_modern(method: str, payload: dict[str, Any]) -> DshWireRequest:
    """modern 编码：斜杠 endpoint、args 具名参数包装。

    已登记方法按 :data:`METHOD_ARG_NAMES` 重组参数；未登记方法按命名空间
    拆分直发空 args，由 DSH 网关校验并返回可读错误。
    """

    mapping = METHOD_ARG_NAMES.get(method)
    if mapping is None:
        namespace, _, wire = method.partition(".")
        mapping = (namespace, wire or method, ())
    namespace, wire_method, params = mapping
    args: dict[str, Any]
    if not params:
        args = {}
    elif method in _REQUEST_WRAPPER_METHODS:
        wrapped = dict(payload)
        if method in _REQUEST_ID_REQUIRED_METHODS and not wrapped.get("requestId"):
            wrapped["requestId"] = str(uuid4())
        args = {"request": wrapped}
    elif params == ("_request",):
        args = {"_request": dict(payload)}
    elif method in _AGENT_SESSION_METHODS:
        args = _encode_agent_params(params, payload)
    else:
        args = {key: payload[key] for key in params if key in payload}
    return DshWireRequest(
        path=f"/api/{namespace}/{wire_method}",
        wire_method=f"{namespace}/{wire_method}",
        payload={"args": args},
    )


def _encode_agent_params(
    params: tuple[str, ...],
    payload: dict[str, Any],
) -> dict[str, Any]:
    """重组带 agent 会话引用的方法参数。"""

    args: dict[str, Any] = {}
    session_id = payload.get("sessionId")
    for key in params:
        if key == "agent":
            explicit = payload.get("agent")
            args["agent"] = (
                explicit
                if isinstance(explicit, dict)
                else {"sessionId": session_id if isinstance(session_id, str) else ""}
            )
        elif key in payload:
            args[key] = payload[key]
    return args


def encode_respond_legacy(rpc_id: str, result: dict[str, Any]) -> DshWireRequest:
    """legacy 回传编码：/api/respond + client-response 信封。"""

    return DshWireRequest(
        path="/api/respond",
        wire_method="respond",
        payload={
            "type": "client-response",
            "rpcId": rpc_id,
            "result": result,
        },
    )


def encode_respond_modern(rpc_id: str, result: dict[str, Any]) -> DshWireRequest:
    """modern 回传编码：$events/result + outcome 结构。

    ``result`` 可携带 ``clientId``（关联事件流客户端）与 ``outcome``（合法
    outcome 对象）；其余字段视为结果值包进 ``{"kind":"result","value":...}``。
    """

    outcome = result.get("outcome")
    if not (
        isinstance(outcome, dict)
        and outcome.get("kind") in {"next", "result", "rejected"}
    ):
        value = {k: v for k, v in result.items() if k != "clientId"}
        outcome = {"kind": "result", "value": value}
    client_id = result.get("clientId", "")
    return DshWireRequest(
        path="/api/$events/result",
        wire_method="$events/result",
        payload={
            "type": "client-request",
            "rpcId": str(uuid4()),
            "method": "$events/result",
            "args": {
                "clientId": client_id if isinstance(client_id, str) else "",
                "eventId": rpc_id,
                "outcome": outcome,
            },
        },
    )


def convert_mux_frame(
    frame: dict[str, Any],
    stream_id: str,
    client_id: str = "",
) -> list[dict[str, Any]]:
    """把 modern remote.mux 帧转换回统一 ServerRequest 事件列表。

    - ``ready`` 帧转为 bridge/stream-ready 控制事件，并携带 clientId。
    - ``emit`` 帧转为普通下行事件（事件名与原始 args 折进 payload）。
    - ``waterfall`` 帧是 DSH 发起的交互请求（提问/审批）：原始
      ``eventId`` 与本客户端 ``client_id`` 被完整保留在 payload 中，
      上层通过 ``$events/result`` 用这对 ID 回传 outcome。
    """

    if frame.get("type") == "item":
        value = frame.get("value")
        if not isinstance(value, dict):
            return []
        frame = value
    frame_type = frame.get("type")
    if frame_type == "ready":
        ready_client = frame.get("clientId")
        return [
            {
                "type": "server-request",
                "rpcId": f"{stream_id}:ready",
                "method": "events.ready",
                "payload": {
                    "type": "bridge/stream-ready",
                    "clientId": ready_client,
                    "host": frame.get("host"),
                },
            }
        ]
    if frame_type == "emit":
        event_name = frame.get("event")
        raw_args = frame.get("args") if isinstance(frame.get("args"), list) else []
        payload_arg = raw_args[-1] if raw_args else {}
        session_id = _event_session_id(raw_args)
        payload_type = event_name if isinstance(event_name, str) else "unknown"

        # Current Harness Cordis publishes session/event(session, event). The
        # first argument is a Session object rather than a string, and the
        # second argument is the typed durable event. Keep that event intact
        # under the bridge's stable session/event envelope so the MoFox renderer
        # can carry every core and plugin-contributed event type.
        if payload_type == "session/event":
            session_event = raw_args[1] if len(raw_args) > 1 else payload_arg
            if not isinstance(session_event, dict):
                return []
            payload: dict[str, Any] = {
                "type": "session/event",
                "event": dict(session_event),
            }
            if session_id:
                payload["sessionId"] = session_id
            return [
                {
                    "type": "server-request",
                    "rpcId": f"{stream_id}:{payload_type}:{uuid4().hex[:8]}",
                    "method": f"events.{payload_type}",
                    "payload": payload,
                }
            ]

        payload: dict[str, Any]
        if isinstance(payload_arg, dict):
            payload = dict(payload_arg)
        else:
            payload = {"value": payload_arg}
        if session_id:
            payload.setdefault("sessionId", session_id)
        payload.setdefault("type", payload_type)
        payload.setdefault("args", raw_args)
        return [
            {
                "type": "server-request",
                "rpcId": f"{stream_id}:{event_name}:{uuid4().hex[:8]}",
                "method": f"events.{payload_type}",
                "payload": payload,
            }
        ]
    if frame_type == "waterfall":
        event_name = frame.get("event")
        event_id = frame.get("eventId")
        agent_id = frame.get("agentId")
        request_body = frame.get("request")
        if not isinstance(event_id, str) or not event_id:
            return []
        payload_type = event_name if isinstance(event_name, str) else "unknown"
        payload = {}
        if isinstance(request_body, dict):
            payload.update(request_body)
        if isinstance(agent_id, str) and agent_id:
            payload.setdefault("sessionId", agent_id)
        payload.setdefault("type", payload_type)
        payload["eventId"] = event_id
        payload["clientId"] = client_id
        return [
            {
                "type": "server-request",
                "rpcId": event_id,
                "method": f"events.{payload_type}",
                "payload": payload,
            }
        ]
    return []


def _event_session_id(raw_args: list[Any]) -> str | None:
    """从新旧 Cordis 事件参数中解析 session 标识。"""

    for argument in raw_args:
        if isinstance(argument, str) and argument:
            return argument
        if not isinstance(argument, dict):
            continue
        for key in ("sessionId", "session_id", "agentId", "agent_id", "id"):
            value = argument.get(key)
            if isinstance(value, str) and value:
                return value
    return None


@dataclass(slots=True)
class _ProtocolState:
    """缓存已解析 dialect、modern 认证 cookie、clientId 与各自锁。"""

    dialect: Dialect | None = None
    auth_cookie_header: str | None = None
    auth_checked_at: float = 0.0
    client_id: str = ""
    dialect_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    auth_lock: asyncio.Lock = field(default_factory=asyncio.Lock)


class DshProtocolClient:
    """在 legacy 与 modern 两代 DSH Web API 之上提供统一调用面。"""

    def __init__(
        self,
        client: DshRpcClient,
        *,
        protocol_mode: ProtocolMode = "auto",
        auth_token: str = "",
        auth_recheck_seconds: float = 300.0,
    ) -> None:
        """初始化底层 HTTP 客户端与 dialect 状态。

        Args:
            client: 已配置 base_url 的 :class:`DshRpcClient`。
            protocol_mode: ``auto`` 自动探测，或固定 ``legacy``/``modern``。
            auth_token: modern 服务的进程 token（``dsh web`` 打印 URL 中
                ``?token=`` 的值）；legacy 服务忽略。
            auth_recheck_seconds: cookie 失效后的重验间隔下限。
        """

        if protocol_mode not in {"auto", "legacy", "modern"}:
            raise ValueError("protocol_mode 必须是 auto、legacy 或 modern")
        self._client = client
        self._mode: ProtocolMode = protocol_mode
        self._token = auth_token
        self._recheck = max(1.0, auth_recheck_seconds)
        self._state = _ProtocolState()

    @property
    def protocol_mode(self) -> ProtocolMode:
        """返回配置的协议模式。"""

        return self._mode

    @property
    def auth_token(self) -> str:
        """返回当前配置的 modern 进程 token。"""

        return self._token

    def set_auth_token(self, token: str) -> None:
        """更新 modern 代进程 token 并清除缓存认证。"""

        self._token = token.strip()
        self._state.auth_cookie_header = None
        self._state.auth_checked_at = 0.0

    async def dialect(self, *, force_probe: bool = False) -> Dialect:
        """解析当前服务 dialect，必要时探测。"""

        if self._mode != "auto":
            return "legacy" if self._mode == "legacy" else "modern"
        async with self._state.dialect_lock:
            if self._state.dialect is not None and not force_probe:
                return self._state.dialect
            dialect = await self._probe_dialect()
            self._state.dialect = dialect
            return dialect

    async def reset(self, *, forget_auth: bool = True) -> None:
        """清除缓存的 dialect 与认证状态（服务重启后调用）。"""

        async with self._state.dialect_lock:
            self._state.dialect = None
        if forget_auth:
            async with self._state.auth_lock:
                self._state.auth_cookie_header = None
                self._state.auth_checked_at = 0.0

    async def call(self, method: str, payload: dict[str, Any]) -> DshRpcResult:
        """以统一方法名调用任意一代 DSH 一元 RPC。

        HTTP 404/401 转为 ``ok=False`` 的业务错误结果（而非异常），让上层
        可以按代际回退（例如先 ``host.describe`` 后 ``settings.describe``）。
        """

        normalized = _normalize_method(method)
        if not isinstance(payload, dict):
            raise TypeError("payload 必须是 JSON 对象")
        dialect = await self.dialect()
        request = (
            encode_legacy(normalized, payload)
            if dialect == "legacy"
            else encode_modern(normalized, payload)
        )
        response = await self._post_wire(dialect, request)
        if response.status_code == 401 and dialect == "modern":
            await self._authenticate(force=True)
            response = await self._post_wire(dialect, request)
        if response.status_code == 404:
            return DshRpcResult(
                rpc_id="",
                ok=False,
                error={
                    "code": "gateway/endpoint-not-found",
                    "message": f"DSH 未实现该端点: {request.path}",
                    "details": {"endpoint": request.path},
                },
            )
        if response.status_code == 401:
            return DshRpcResult(
                rpc_id="",
                ok=False,
                error={
                    "code": "gateway/unauthorized",
                    "message": "DSH 拒绝访问（HTTP 401）",
                    "details": {},
                },
            )
        decoded = _decode_response(response)
        return _parse_response(decoded)

    async def respond(self, rpc_id: str, result: dict[str, Any]) -> dict[str, Any]:
        """统一回答 pending 交互。

        modern 代 ``rpc_id`` 即 waterfall 帧的原始 ``eventId``；``result``
        可携带 ``clientId``（缺省时使用本连接 ready 帧的 clientId）与合法
        ``outcome``，其余字段包进 ``{"kind":"result","value":...}``。
        """

        if not rpc_id.strip():
            raise ValueError("rpc_id 不能为空")
        if not isinstance(result, dict):
            raise TypeError("result 必须是 JSON 对象")
        dialect = await self.dialect()
        merged = dict(result)
        if "clientId" not in merged and self._state.client_id:
            merged["clientId"] = self._state.client_id
        request = (
            encode_respond_legacy(rpc_id, merged)
            if dialect == "legacy"
            else encode_respond_modern(rpc_id, merged)
        )
        response = await self._post_wire(dialect, request, raw_body=True)
        if response.status_code == 401 and dialect == "modern":
            await self._authenticate(force=True)
            response = await self._post_wire(dialect, request, raw_body=True)
        return _decode_response(response)

    async def stream_events(
        self,
        name: str,
        *,
        heartbeat_timeout: float = 0.0,
    ) -> AsyncIterator[dict[str, Any]]:
        """读取统一 ServerRequest 形状的下行事件流。

        Args:
            name: legacy 代为 ``mux``/``host``；modern 代统一映射到 ``$events``
                逻辑流（``host`` 仅为兼容旧配置，实际等价）。
            heartbeat_timeout: 大于 0 时，两帧之间超过该秒数即结束迭代。

        Yields:
            统一 ServerRequest 形状的事件字典。
        """

        dialect = await self.dialect()
        if dialect == "legacy":
            path = f"/api/events.{name}"
            async for raw in self._client.stream_events(path):
                yield _decode_frame(raw)
            return
        async for event in self._stream_modern(
            heartbeat_timeout=heartbeat_timeout,
        ):
            yield event

    async def _stream_modern(
        self,
        *,
        heartbeat_timeout: float,
    ) -> AsyncIterator[dict[str, Any]]:
        """打开 modern remote.mux ``$events`` 逻辑流并转换帧。"""

        import websockets

        parsed = urlsplit(self._client.base_url)
        ws_scheme = "wss" if parsed.scheme == "https" else "ws"
        url = f"{ws_scheme}://{parsed.netloc}/api/remote.mux"
        stream_id = f"mofox-{uuid4().hex[:12]}"
        client_id = ""
        headers = await self._auth_headers("modern")
        try:
            async with websockets.connect(
                url,
                additional_headers=headers,
                open_timeout=self._client.timeout,
                close_timeout=self._client.timeout,
                max_size=self._client.max_response_bytes,
                ping_interval=20.0,
                ping_timeout=30.0,
            ) as socket:
                await socket.send(
                    json.dumps(
                        {
                            "type": "open",
                            "streamId": stream_id,
                            "endpoint": "$events",
                            "payload": {"args": {}},
                        }
                    )
                )
                last_frame = time.monotonic()
                async for raw in socket:
                    received_at = time.monotonic()
                    text = (
                        raw.decode("utf-8", errors="replace")
                        if isinstance(raw, bytes)
                        else raw
                    )
                    try:
                        frame = json.loads(text)
                        if not isinstance(frame, dict):
                            raise ValueError("帧顶层不是对象")
                    except (json.JSONDecodeError, ValueError) as exc:
                        yield {
                            "type": "bridge/decode-error",
                            "error": str(exc),
                            "raw": text,
                        }
                        continue
                    # 从 ready 帧捕获本连接 clientId，供 waterfall 回传使用。
                    inner = frame.get("value") if frame.get("type") == "item" else frame
                    if isinstance(inner, dict) and inner.get("type") == "ready":
                        ready_id = inner.get("clientId")
                        if isinstance(ready_id, str):
                            client_id = ready_id
                            self._state.client_id = ready_id
                    for event in convert_mux_frame(frame, stream_id, client_id):
                        yield event
                    if heartbeat_timeout > 0 and (
                        received_at - last_frame > heartbeat_timeout
                    ):
                        return
                    last_frame = received_at
        except asyncio.CancelledError:
            raise
        except websockets.WebSocketException as exc:
            raise DshTransportError(f"无法连接 DSH remote.mux: {exc}") from exc

    async def _post_wire(
        self,
        dialect: Dialect,
        request: DshWireRequest,
        *,
        raw_body: bool = False,
    ) -> DshHttpResult:
        """发送一个已编码请求并附加认证头。"""

        headers = await self._auth_headers(dialect)
        body = request.payload if raw_body else _envelope(request)
        return await self._client.request(
            method="POST",
            path=request.path,
            headers=headers,
            json_body=body,
        )

    async def _authenticate(self, *, force: bool = False) -> None:
        """modern 代 token 换 cookie 并缓存 Cookie 头。"""

        async with self._state.auth_lock:
            now = time.monotonic()
            if (
                not force
                and self._state.auth_cookie_header is not None
                and now - self._state.auth_checked_at < self._recheck
            ):
                return
            if not self._token:
                raise DshProtocolError(
                    "modern DSH 服务要求认证：请在配置中设置 bridge.web_token"
                    "（dsh web 输出 URL 中 ?token= 的值），"
                    "或让适配器自动启动 Web 以便自动提取"
                )
            response = await self._client.request(
                method="GET",
                path="/",
                query={"token": self._token},
            )
            set_cookie = response.headers.get("set-cookie")
            if not set_cookie:
                raise DshProtocolError(
                    f"DSH token 交换失败（HTTP {response.status_code}）"
                )
            self._state.auth_cookie_header = set_cookie.split(";", 1)[0]
            self._state.auth_checked_at = now

    async def _auth_headers(self, dialect: Dialect) -> dict[str, str]:
        """返回当前 dialect 需要的认证头。"""

        if dialect == "legacy" or not self._token:
            return {}
        if (
            self._state.auth_cookie_header is None
            or time.monotonic() - self._state.auth_checked_at >= self._recheck
        ):
            await self._authenticate()
        header = self._state.auth_cookie_header
        return {"Cookie": header} if header else {}

    async def _probe_dialect(self) -> Dialect:
        """用代表性 RPC 探测服务代际。

        探测顺序：legacy ``host.describe``（modern 服务返回 404）→
        modern ``settings/describe``（legacy 服务返回 404）。两者都无法
        得到有效响应（例如服务只提供 WebSocket、或认证不可用）时保守回退
        ``legacy``，让事件流与调用仍可按旧协议尝试连接。
        """

        last_error = ""
        for method, dialect in _PROBE_SEQUENCE:
            request = (
                encode_legacy(method, {})
                if dialect == "legacy"
                else encode_modern(method, {})
            )
            try:
                headers = (
                    {} if dialect == "legacy" else await self._auth_headers(dialect)
                )
                response = await self._client.request(
                    method="POST",
                    path=request.path,
                    headers=headers,
                    json_body=_envelope(request),
                )
            except DshTransportError as exc:
                last_error = f"{method}: {exc}"
                continue
            if response.status_code == 404:
                continue
            if response.status_code == 401:
                return "modern"
            try:
                decoded = _decode_response(response)
            except DshTransportError as exc:
                last_error = f"{method}: {exc}"
                continue
            result = decoded.get("result")
            if isinstance(result, dict) and (
                result.get("ok") is True or isinstance(result.get("error"), dict)
            ):
                return dialect
            last_error = f"{method}: unexpected body {str(decoded)[:120]}"
        # 无法确定时保守回退 legacy：事件流与调用仍可按旧协议重试。
        _logger.debug(f"DSH 协议代际探测未命中，回退 legacy: {last_error}")
        return "legacy"


def _normalize_method(method: str) -> str:
    """规范化方法名：允许点分或斜杠输入并统一为点分键。"""

    name = method.strip()
    if not name:
        raise ValueError("method 不能为空")
    if "/" in name:
        parts = name.split("/")
        if len(parts) != 2 or not all(parts):
            raise ValueError(f"method 斜杠格式无效: {method!r}")
        return name
    return name


def _envelope(request: DshWireRequest) -> dict[str, Any]:
    """构造 client-request 信封（method 必须与 endpoint 一致）。"""

    if request.path == "/api/respond":
        return request.payload
    if request.payload.get("type") == "client-request":
        return request.payload
    return {
        "type": "client-request",
        "rpcId": str(uuid4()),
        "method": request.wire_method,
        "payload": request.payload,
    }


def _decode_response(response: DshHttpResult) -> dict[str, Any]:
    """把 HTTP 响应解码为对象并处理常见错误码。"""

    if response.status_code == 404:
        raise DshProtocolError("DSH 未实现该端点（HTTP 404）")
    if response.status_code == 401:
        raise DshProtocolError("DSH 拒绝访问（HTTP 401）")
    try:
        decoded = json.loads(response.body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise DshTransportError("DSH 返回的响应不是有效 JSON") from exc
    if not isinstance(decoded, dict):
        raise DshTransportError("DSH 返回的 JSON 顶层不是对象")
    return decoded


def _parse_response(decoded: dict[str, Any]) -> DshRpcResult:
    """解析 server-response 信封为 DshRpcResult。"""

    if decoded.get("type") != "server-response":
        raise DshTransportError("DSH 返回了无效的响应类型")
    result = decoded.get("result")
    if not isinstance(result, dict) or not isinstance(result.get("ok"), bool):
        raise DshTransportError("DSH 返回了无效的 result")
    rpc_id = decoded.get("rpcId")
    if not isinstance(rpc_id, str):
        rpc_id = ""
    if result["ok"]:
        return DshRpcResult(rpc_id=rpc_id, ok=True, value=result.get("value"))
    error = result.get("error")
    if not isinstance(error, dict):
        raise DshTransportError("DSH 返回了无效的业务错误")
    return DshRpcResult(rpc_id=rpc_id, ok=False, error=error)


def _decode_frame(raw: str) -> dict[str, Any]:
    """解码单帧 WebSocket 文本为事件字典。"""

    try:
        decoded = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise DshTransportError("DSH WebSocket 事件不是有效 JSON") from exc
    if not isinstance(decoded, dict):
        raise DshTransportError("DSH WebSocket 事件顶层不是对象")
    return decoded


__all__ = [
    "Dialect",
    "LEGACY_EVENT_STREAMS",
    "METHOD_ARG_NAMES",
    "MODERN_EVENT_STREAMS",
    "ProtocolMode",
    "DshProtocolClient",
    "DshProtocolError",
    "DshWireRequest",
    "convert_mux_frame",
    "encode_legacy",
    "encode_modern",
    "encode_respond_legacy",
    "encode_respond_modern",
]
