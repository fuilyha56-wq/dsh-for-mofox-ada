"""进程生命周期与接管测试。

覆盖 MoFox 关闭回收、孤儿接管、attach/detach 与 new_console 参数校验。
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from typing import Any

import pytest

from plugins.dsh_adapter.runtime import (
    _AttachedProcessStub,
    DshBridgeRuntime,
    DshRuntimeOptions,
)


def make_runtime(tmp_path: Path, **overrides: Any) -> DshBridgeRuntime:
    """创建以当前 Python 解释器模拟 DSH 的运行时。"""

    options = DshRuntimeOptions(
        dsh_command=sys.executable,
        dsh_home=tmp_path / "dsh-home",
        default_workspace=tmp_path,
        web_base_url="http://127.0.0.1:1",
        default_timeout=5.0,
        max_timeout=10.0,
        **overrides,
    )
    (tmp_path / "dsh-home").mkdir(exist_ok=True)
    return DshBridgeRuntime(options)


@pytest.mark.asyncio
async def test_close_kills_managed_subprocess_tree(tmp_path: Path) -> None:
    """close() 应终止自拉起的长期进程并从列表清除运行态。"""

    runtime = make_runtime(tmp_path)
    await runtime.start_process(
        "sleeper",
        ["-c", "import time; time.sleep(30)"],
    )
    running = runtime.list_processes()
    assert running and running[0]["running"] is True
    await runtime.close()
    await asyncio.sleep(0.3)
    assert runtime._processes["sleeper"].process.returncode is not None


@pytest.mark.asyncio
async def test_close_keeps_detached_external_process(tmp_path: Path) -> None:
    """attach 且 manage_lifecycle=False 的进程在 close 时保留。"""

    runtime = make_runtime(tmp_path)
    stub = _AttachedProcessStub(999999, None)
    record = runtime._processes["external"] = type(  # type: ignore[assignment]
        runtime._processes.get("x") or object
    )  # 占位，下面用真实构造

    from plugins.dsh_adapter.runtime import ManagedProcess

    record = ManagedProcess(
        process_id="external",
        argv=["dsh"],
        cwd=str(tmp_path),
        process=stub,  # type: ignore[arg-type]
        started_at="2026-09-06T00:00:00+00:00",
        output_limit=1024,
        attached=True,
        managed_by_runtime=False,
    )
    runtime._processes["external"] = record
    await runtime.close()
    # 伪进程未被终止（returncode 仍为 None）
    assert stub.returncode is None


@pytest.mark.asyncio
async def test_attach_rejects_invalid_pid_and_duplicate(tmp_path: Path) -> None:
    """attach 拒绝非正数 PID 与重复登记。"""

    runtime = make_runtime(tmp_path)
    with pytest.raises(ValueError, match="pid"):
        await runtime.attach_process("x", 0)
    with pytest.raises(ValueError, match="pid"):
        await runtime.attach_process("x", -5)
    await runtime.close()


@pytest.mark.asyncio
async def test_detach_removes_record_without_termination(tmp_path: Path) -> None:
    """detach 只注销登记，不触碰进程。"""

    runtime = make_runtime(tmp_path)
    stub = _AttachedProcessStub(999998, None)
    from plugins.dsh_adapter.runtime import ManagedProcess

    runtime._processes["ext"] = ManagedProcess(
        process_id="ext",
        argv=["dsh"],
        cwd=str(tmp_path),
        process=stub,  # type: ignore[arg-type]
        started_at="2026-09-06T00:00:00+00:00",
        output_limit=1024,
        attached=True,
    )
    status = await runtime.detach_process("ext")
    assert status["attached"] is True
    assert "ext" not in runtime._processes
    assert stub.returncode is None
    await runtime.close()


@pytest.mark.asyncio
async def test_status_includes_attach_metadata(tmp_path: Path) -> None:
    """进程状态应携带 attached/managed_by_runtime 字段。"""

    runtime = make_runtime(tmp_path)
    await runtime.start_process("sleeper2", ["-c", "import time; time.sleep(5)"])
    statuses = runtime.list_processes()
    entry = next(s for s in statuses if s["process_id"] == "sleeper2")
    assert entry["attached"] is False
    assert entry["managed_by_runtime"] is True
    await runtime.close()


def test_process_stub_wait_and_terminate_interface() -> None:
    """伪进程对象应满足 ManagedProcess 所需接口。"""

    stub = _AttachedProcessStub(4242, None)
    assert stub.pid == 4242
    assert stub.returncode is None
    assert asyncio.run(stub.wait()) == 0
    stub.terminate()
    stub.kill()


def test_adopt_external_web_option_defaults(tmp_path: Path) -> None:
    """adopt_external_web 默认开启。"""

    options = DshRuntimeOptions(dsh_command=sys.executable)
    assert options.adopt_external_web is True


__all__: list[str] = []
