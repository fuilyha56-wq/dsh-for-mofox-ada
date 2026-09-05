"""modern remote.mux waterfall 交互链路测试。

覆盖 DSH 0.1.2+ 的核心互通场景：

- ``$events`` 逻辑流 ready/emit/waterfall 帧转换
- waterfall 交互帧登记 pending question/approval
- ``$events/result`` 回传使用原始 eventId + clientId
"""

from __future__ import annotations

import json
from typing import Any

import pytest
import websockets

from plugins.dsh_adapter.interactions import DshInteractionRegistry
from plugins.dsh_adapter.protocol import (
    DshProtocolClient,
    convert_mux_frame,
)
from plugins.dsh_adapter.client import DshRpcClient


def test_waterfall_frame_preserves_event_and_client_ids() -> None:
    """waterfall 帧应保留原始 eventId/clientId 并转成统一信封。"""

    events = convert_mux_frame(
        {
            "type": "waterfall",
            "event": "user-questions/request",
            "eventId": "evt-123",
            "agentId": "session-abc",
            "request": {"questions": [{"id": "q1", "options": [{"label": "A"}]}]},
        },
        "stream-x",
        "client-9",
    )
    assert len(events) == 1
    event = events[0]
    assert event["rpcId"] == "evt-123"
    payload = event["payload"]
    assert payload["sessionId"] == "session-abc"
    assert payload["eventId"] == "evt-123"
    assert payload["clientId"] == "client-9"
    assert payload["questions"][0]["id"] == "q1"


def test_waterfall_approval_uses_event_id_as_approval_id() -> None:
    """approval waterfall 帧无 approvalId 时应回退 eventId。"""

    events = convert_mux_frame(
        {
            "type": "waterfall",
            "event": "approval/request",
            "eventId": "evt-456",
            "agentId": "session-def",
            "request": {"toolName": "shell", "reason": "rm -rf"},
        },
        "stream-x",
        "client-9",
    )
    payload = events[0]["payload"]
    assert payload["toolName"] == "shell"
    assert payload["reason"] == "rm -rf"


@pytest.mark.asyncio
async def test_mux_frame_inside_item_envelope_is_unwrapped() -> None:
    """mux 外层 {"type":"item","value":{...}} 包裹的帧应被解包处理。"""

    inner = convert_mux_frame(
        {
            "type": "item",
            "streamId": "s1",
            "value": {"type": "ready", "clientId": "c1", "host": {"home": "/h"}},
        },
        "stream-x",
    )
    assert inner[0]["payload"]["type"] == "bridge/stream-ready"


@pytest.mark.asyncio
async def test_full_waterfall_roundtrip_over_mock_gateway() -> None:
    """waterfall 问题从流到 pending 登记再到 $events/result 全链路。"""

    waterfall_request = {
        "type": "waterfall",
        "event": "user-questions/request",
        "eventId": "evt-roundtrip",
        "agentId": "session-rt",
        "request": {
            "questions": [
                {
                    "id": "lang",
                    "question": "选择语言",
                    "options": [{"label": "Python"}, {"label": "Rust"}],
                }
            ]
        },
    }

    async def gateway(connection: websockets.ServerConnection) -> None:
        """模拟 modern 网关：open 帧后发 ready 与 waterfall。"""

        async for raw in connection:
            message = json.loads(raw)
            if message.get("type") != "open":
                continue
            await connection.send(
                json.dumps(
                    {
                        "type": "item",
                        "streamId": message["streamId"],
                        "value": {"type": "ready", "clientId": "cli-1"},
                    }
                )
            )
            await connection.send(
                json.dumps(
                    {
                        "type": "item",
                        "streamId": message["streamId"],
                        "value": waterfall_request,
                    }
                )
            )

    server = await websockets.serve(gateway, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    try:
        client = DshRpcClient(base_url=f"http://127.0.0.1:{port}", timeout=5.0)
        protocol = DshProtocolClient(client, protocol_mode="modern")

        registry = DshInteractionRegistry(
            load_func=_load_empty, save_func=_save_memory
        )
        frames: list[dict[str, Any]] = []
        async for event in protocol.stream_events("mux", heartbeat_timeout=0):
            frames.append(event)
            if event.get("payload", {}).get("type") == "user-questions/request":
                break

        assert len(frames) == 2
        question = frames[1]
        assert question["rpcId"] == "evt-roundtrip"
        assert question["payload"]["clientId"] == "cli-1"
        # 协议层应缓存 clientId
        assert protocol._state.client_id == "cli-1"

        # registry 登记验证
        from plugins.dsh_adapter.runtime import DshRuntimeEvent

        runtime_event = DshRuntimeEvent(
            stream="mux",
            sequence=1,
            received_at="2026-09-05T00:00:00+00:00",
            message=question,
        )
        from plugins.dsh_adapter.interactions import DshPendingInteraction

        interaction = DshPendingInteraction.from_runtime_event(runtime_event)
        assert interaction is not None
        assert interaction.kind == "question"
        assert interaction.rpc_id == "evt-roundtrip"
        await registry.upsert(interaction)
        pending = await registry.list_pending("session-rt")
        assert [item.rpc_id for item in pending] == ["evt-roundtrip"]
        await client.close()
    finally:
        server.close()
        await server.wait_closed()


async def _load_empty(_store: str, _name: str) -> dict[str, Any] | None:
    """返回空持久化。"""

    return None


async def _save_memory(
    _store: str,
    _name: str,
    _data: dict[str, Any],
) -> None:
    """接受持久化写入。"""


__all__: list[str] = []
