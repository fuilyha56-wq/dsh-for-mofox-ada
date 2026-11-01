"""DSH Adapter 的 FastAPI HTTP 接口。"""

from __future__ import annotations

import hmac
from typing import Any, Protocol, cast

from fastapi import Depends, Header, HTTPException, Request
from pydantic import BaseModel, Field

from src.app.plugin_system.base import BaseRouter

from .config import DshBridgeConfig
from .operations import DshOperationDispatcher, SUPPORTED_OPERATIONS


class _DshAdapterPluginProtocol(Protocol):
    """Router 依赖的最小插件接口。"""

    config: DshBridgeConfig
    dispatcher: DshOperationDispatcher


class OperationRequest(BaseModel):
    """通用 DSH 操作请求。"""

    operation: str = Field(description="DSH Adapter 操作名")
    parameters: dict[str, Any] = Field(default_factory=dict)


class RpcRequest(BaseModel):
    """任意 DSH RPC 请求。"""

    method: str
    payload: dict[str, Any] = Field(default_factory=dict)


class HeadlessRequest(BaseModel):
    """DSH headless 任务请求。"""

    task: str
    cwd: str | None = None
    timeout: float | None = None


class MoFoxSendRequest(BaseModel):
    """向一个 Neo-MoFox 平台会话发送文本。"""

    platform: str = Field(min_length=1, max_length=64)
    text: str = Field(min_length=1)
    user_id: str | None = None
    group_id: str | None = None
    reply_to: str | None = None


class DshAdapterRouter(BaseRouter):
    """通过 Neo-MoFox HTTP 服务器暴露 DSH Adapter。"""

    name = "dsh_adapter"
    description = "DeepSeek Harness 完整桥接 HTTP API"
    custom_route_path = "/api/dsh-adapter"

    @property
    def adapter_plugin(self) -> _DshAdapterPluginProtocol:
        """返回带具体类型的插件实例。"""

        return cast(_DshAdapterPluginProtocol, self.plugin)

    async def _authorize(
        self,
        request: Request,
        token: str | None = Header(default=None, alias="X-DSH-Bridge-Token"),
    ) -> None:
        """允许环回请求，远程请求必须满足显式配置策略。"""

        config = self.adapter_plugin.config.router
        host = request.client.host if request.client is not None else ""
        expected = config.shared_token
        if expected:
            if token is not None and hmac.compare_digest(token, expected):
                return
            raise HTTPException(status_code=403, detail="DSH Adapter 访问令牌无效")
        if host in {"127.0.0.1", "::1", "localhost", "testclient"}:
            return
        if config.allow_remote_without_token:
            return
        raise HTTPException(status_code=403, detail="DSH Adapter 远程访问被拒绝")

    def register_endpoints(self) -> None:
        """注册 DSH 桥接、消息发送与 headless 端点。"""

        authorize = self._authorize

        @self.app.get("/operations")
        async def operations(_: None = Depends(authorize)) -> dict[str, Any]:
            """列出支持的完整操作集合。"""

            return {"operations": list(SUPPORTED_OPERATIONS)}

        @self.app.get("/status")
        async def status(_: None = Depends(authorize)) -> dict[str, Any]:
            """返回 DSH 与桥接状态。"""

            return await self.adapter_plugin.dispatcher.execute("status")

        @self.app.post("/execute")
        async def execute(
            payload: OperationRequest,
            _: None = Depends(authorize),
        ) -> dict[str, Any]:
            """执行任意桥接操作。"""

            try:
                return await self.adapter_plugin.dispatcher.execute(
                    payload.operation,
                    payload.parameters,
                )
            except (KeyError, TypeError, ValueError, PermissionError) as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc
            except FileNotFoundError as exc:
                raise HTTPException(status_code=404, detail=str(exc)) from exc

        @self.app.post("/rpc")
        async def rpc(
            payload: RpcRequest,
            _: None = Depends(authorize),
        ) -> dict[str, Any]:
            """调用任意 DSH 一元 RPC。"""

            return await self.adapter_plugin.dispatcher.execute(
                "rpc_call",
                {"method": payload.method, "payload": payload.payload},
            )

        @self.app.post("/headless")
        async def headless(
            payload: HeadlessRequest,
            _: None = Depends(authorize),
        ) -> dict[str, Any]:
            """运行一次 DSH headless 任务。"""

            parameters: dict[str, Any] = {"task": payload.task}
            if payload.cwd is not None:
                parameters["cwd"] = payload.cwd
            if payload.timeout is not None:
                parameters["timeout"] = payload.timeout
            return await self.adapter_plugin.dispatcher.execute("headless", parameters)

        @self.app.post("/send")
        async def send_to_mofox(
            payload: MoFoxSendRequest,
            _: None = Depends(authorize),
        ) -> dict[str, Any]:
            """由启用互控模式的 DSH 工具复用 MoFox 原生发送 API。"""

            config = self.adapter_plugin.config.mutual_control
            if not config.enabled:
                raise HTTPException(
                    status_code=403,
                    detail="Neo-MoFox mutual_control.enabled 未启用",
                )
            platform = payload.platform.strip()
            text = payload.text
            user_id = payload.user_id.strip() if payload.user_id else ""
            group_id = payload.group_id.strip() if payload.group_id else ""
            if not platform:
                raise HTTPException(status_code=400, detail="platform 不能为空")
            if bool(user_id) == bool(group_id):
                raise HTTPException(
                    status_code=400,
                    detail="必须且只能指定 user_id 或 group_id",
                )
            if not text.strip():
                raise HTTPException(status_code=400, detail="text 不能为空")
            if len(text) > config.max_text_characters:
                raise HTTPException(
                    status_code=413,
                    detail=(
                        "text 超出 mutual_control.max_text_characters="
                        f"{config.max_text_characters}"
                    ),
                )
            allowed_platforms = {
                item.strip().casefold()
                for item in config.allowed_platforms
                if isinstance(item, str) and item.strip()
            }
            if allowed_platforms and platform.casefold() not in allowed_platforms:
                raise HTTPException(
                    status_code=403,
                    detail=f"平台 {platform!r} 不在 mutual_control.allowed_platforms 白名单中",
                )

            from src.app.plugin_system.api import send_api, stream_api

            try:
                stream = await stream_api.get_or_create_stream(
                    platform=platform,
                    user_id=user_id,
                    group_id=group_id,
                    chat_type="group" if group_id else "private",
                )
                sent = await send_api.send_text(
                    text,
                    stream_id=stream.stream_id,
                    platform=platform,
                    reply_to=payload.reply_to.strip() if payload.reply_to else None,
                )
            except (TypeError, ValueError) as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc
            except Exception as exc:
                raise HTTPException(
                    status_code=502,
                    detail="Neo-MoFox message delivery failed",
                ) from exc
            if not sent:
                raise HTTPException(
                    status_code=502,
                    detail="Neo-MoFox adapter rejected the message",
                )
            return {
                "ok": True,
                "platform": platform,
                "stream_id": stream.stream_id,
            }
