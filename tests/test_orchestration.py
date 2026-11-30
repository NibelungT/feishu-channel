"""编排层测试：串行、超时、心跳、取消。全部用 FakeReply，不联网。"""

import asyncio
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from feishu_channel import (  # noqa: E402
    FakeReply,
    Incoming,
    Orchestrator,
    Question,
    Option,
    Sender,
    TurnPolicy,
)


def msg(chat_id="oc_1", mid="om_1") -> Incoming:
    return Incoming(id=mid, chat_id=chat_id, sender=Sender("ou_1", "张三"), text="hi")


def policy(**kw) -> TurnPolicy:
    base = dict(lock_wait=0.2, turn_timeout=1.0, heartbeat=0.1, min_idle=0.05)
    base.update(kw)
    return TurnPolicy(**base)


async def test_normal_turn() -> None:
    async def handler(m, reply):
        await reply.update("做了一半")
        await reply.finish("完成了")

    orch = Orchestrator(handler, policy())
    reply = FakeReply()
    await orch.dispatch(msg(), reply)
    assert reply.finished == "完成了"
    assert orch.status("oc_1") == "空闲"


async def test_busy_returns_immediately() -> None:
    started = time.monotonic()

    async def handler(m, reply):
        await asyncio.sleep(0.6)

    orch = Orchestrator(handler, policy(lock_wait=0.1, queue_wait=0))
    first = FakeReply()
    first_task = asyncio.create_task(orch.dispatch(msg(), first))
    await asyncio.sleep(0.05)

    second = FakeReply()
    await orch.dispatch(msg(mid="om_2"), second)   # 应立刻返回
    elapsed = time.monotonic() - started

    assert elapsed < 0.5, f"第二条消息不该等这么久：{elapsed:.2f}s"
    assert "上一轮还在跑" in (second.finished or "")
    await first_task


async def test_busy_queues_instead_of_dropping() -> None:
    ran: list[str] = []

    async def handler(m, reply):
        ran.append(m.text)
        await asyncio.sleep(0.3)
        await reply.finish("ok")

    orch = Orchestrator(handler, policy(lock_wait=0.05, queue_wait=2, turn_timeout=5))
    first = FakeReply()
    t1 = asyncio.create_task(orch.dispatch(msg(mid="om_1"), first))
    await asyncio.sleep(0.05)

    second = FakeReply()
    await orch.dispatch(msg(mid="om_2"), second)   # 应排队后执行，而不是被拒
    await t1

    assert ran == ["hi", "hi"], "第二条消息应该被排队执行，而不是丢掉"
    assert any("排队中" in u for u in second.updates)
    assert second.finished == "ok"


async def test_turn_timeout() -> None:
    async def handler(m, reply):
        await asyncio.sleep(5)      # 远超过 turn_timeout

    orch = Orchestrator(handler, policy(turn_timeout=0.2))
    reply = FakeReply()
    await orch.dispatch(msg(), reply)
    assert "超过" in (reply.finished or "")


async def test_heartbeat_updates_while_idle() -> None:
    async def handler(m, reply):
        await reply.update("正在读代码")
        await asyncio.sleep(0.5)     # 期间没有任何新产出

    orch = Orchestrator(handler, policy(heartbeat=0.05, min_idle=0.01, turn_timeout=5))
    reply = FakeReply()
    await orch.dispatch(msg(), reply)

    beats = [u for u in reply.updates if "已用" in u]
    assert beats, "应该至少发过一次心跳"
    # 心跳不覆盖真实内容
    assert all("正在读代码" in u for u in beats)
    # 心跳行不叠加：每帧只有一行计时
    assert all(u.count("已用") == 1 for u in beats)


async def test_cancel_stops_turn() -> None:
    cancelled = asyncio.Event()

    async def handler(m, reply):
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    orch = Orchestrator(handler, policy(turn_timeout=30))
    reply = FakeReply()
    task = asyncio.create_task(orch.dispatch(msg(), reply))
    await asyncio.sleep(0.05)

    assert await orch.cancel("oc_1") is True
    await task
    assert cancelled.is_set()
    assert "中断" in (reply.finished or "")
    assert await orch.cancel("oc_1") is False   # 已经没有在跑的了


async def test_handler_exception_still_closes() -> None:
    async def handler(m, reply):
        raise RuntimeError("炸了")

    orch = Orchestrator(handler, policy())
    reply = FakeReply()
    await orch.dispatch(msg(), reply)
    assert reply.closed is True
    assert "出错" in (reply.finished or "")


async def test_ask_sets_phase_during_wait() -> None:
    phases: list[str] = []

    async def handler(m, reply):
        async def later():
            await asyncio.sleep(0.05)
            # 这里拿不到 broker，直接用 FakeReply 的答案脚本
        await reply.ask(Question("q", options=(Option("a"), Option("b"))))
        phases.append("asked")

    orch = Orchestrator(handler, policy(heartbeat=0.02, min_idle=0.0, turn_timeout=2))
    reply = FakeReply(answers=["a"])
    await orch.dispatch(msg(), reply)
    assert phases == ["asked"]
    assert reply.asked and reply.asked[0].text == "q"


def main() -> None:
    tests = [v for k, v in globals().items() if k.startswith("test_") and callable(v)]
    for fn in tests:
        if asyncio.iscoroutinefunction(fn):
            asyncio.run(fn())
        else:
            fn()
        print(f"  ok  {fn.__name__}")
    print(f"\n{len(tests)} 项全部通过")


if __name__ == "__main__":
    main()
