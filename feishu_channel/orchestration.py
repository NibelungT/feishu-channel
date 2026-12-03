"""编排：把「一次消息处理」变成有边界的一次执行。

三件事在这里做，**不属于 handler，也不属于任何 SDK**：

1. **会话串行**：同一会话同时只跑一轮，等不到锁就立刻回一句，而不是无声排队
2. **单轮超时**：到点强制结束，避免一轮挂死拖住整个会话
3. **心跳**：长时间没有产出时，把「已用 N 秒」刷到卡片上，让人分得清"在算"和"真挂了"

心跳和超时以前散在具体 runtime 里，换 SDK 就得重写一遍——所以它们在这里。
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from typing import Awaitable, Callable

from .incoming import Incoming
from .reply import Answer, Question, Reply

__all__ = ["TurnPolicy", "ProgressReply", "Orchestrator"]

logger = logging.getLogger(__name__)

Handler = Callable[[Incoming, Reply], Awaitable[None]]


@dataclass(frozen=True, slots=True)
class TurnPolicy:
    """一次执行的边界。数值都偏保守，可按场景调。"""

    lock_wait: float = 2.0        # 先等这么久，等不到就提示"排队中"
    queue_wait: float = 120.0     # 提示后再等这么久；仍拿不到锁才算失败
    turn_timeout: float = 600.0   # 单轮总时长
    heartbeat: float = 5.0        # 心跳间隔
    min_idle: float = 4.0         # 距上次产出超过这么久才发心跳，避免和真实输出抢屏
    busy_message: str = "上一轮还在跑（等了 {wait:.0f} 秒没结束）。要打断可以发 /cancel。"
    timeout_message: str = "⚠️ 这一轮超过 {minutes:.0f} 分钟没有收尾，已放弃。可以再发一次。"
    cancel_message: str = "已中断这一轮。"
    error_message: str = "⚠️ 处理这条消息时出错了，可以重试或换个说法。"


class ProgressReply:
    """`Reply` 的装饰器：记住最近一次内容，供心跳续写。

    用组合而不是继承——渠道实现不需要知道心跳的存在，
    只有编排层需要"现在卡片上是什么"。
    """

    def __init__(self, inner: Reply) -> None:
        self._inner = inner
        self._latest = ""
        self._phase = "处理中"
        self._last_activity = time.monotonic()
        self._closed = False

    async def update(self, text: str) -> None:
        self._latest = text
        self._last_activity = time.monotonic()
        await self._inner.update(text)

    async def update_thinking(self, text: str, open_: bool = True, rounds: int = 1) -> None:
        """转给渠道实现。没有这个能力的渠道直接忽略。"""
        self._last_activity = time.monotonic()
        forward = getattr(self._inner, "update_thinking", None)
        if forward is not None:
            await forward(text, open_, rounds)

    async def status(self, text: str) -> None:
        """只刷状态行，**不写 `_latest`**。

        占位提示（「⏳ 处理中…」「排队中」）如果把 `_latest` 占掉，
        心跳会拼成「⏳ 处理中… / ⏳ 处理中… 已用 7s」，同一句话出现两遍。
        """
        self._last_activity = time.monotonic()
        await self._inner.update(text)

    async def finish(self, text: str) -> None:
        if self._closed:
            return
        self._closed = True
        self._latest = text
        await self._inner.finish(text)

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        await self._inner.close()

    async def ask(self, question: Question) -> Answer:
        previous = self._phase
        self._phase = "等你确认"
        self._last_activity = time.monotonic()
        try:
            return await self._inner.ask(question)
        finally:
            self._phase = previous
            self._last_activity = time.monotonic()

    @property
    def inactive_for(self) -> float:
        return time.monotonic() - self._last_activity

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def phase(self) -> str:
        return self._phase

    def heartbeat_text(self, elapsed: float) -> str:
        line = f"⏳ {self._phase}… 已用 {int(elapsed)}s"
        return f"{self._latest}\n\n{line}" if self._latest else line

    async def push_status(self, elapsed: float) -> None:
        """只刷新计时，**不覆盖**最后一次真实内容。

        如果心跳也去改 `_latest`，下一次心跳就会把上一次的计时行叠进来，
        卡片会越滚越长。
        """
        await self._inner.update(self.heartbeat_text(elapsed))


@dataclass
class _Turn:
    """一个会话当前的执行状态。"""

    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    task: asyncio.Task | None = None
    progress: ProgressReply | None = None
    started: float = 0.0
    phase: str = "空闲"
    cancel_requested: bool = False

    def busy(self) -> bool:
        return self.task is not None and not self.task.done()


class Orchestrator:
    def __init__(self, handler: Handler, policy: TurnPolicy | None = None) -> None:
        self._handler = handler
        self._policy = policy or TurnPolicy()
        self._turns: dict[str, _Turn] = {}

    # ---- 对外 ----

    async def dispatch(self, msg: Incoming, reply: Reply) -> None:
        """入口：串行 + 超时 + 心跳 + 统一收尾。"""
        turn = self._turns.setdefault(msg.chat_id, _Turn())

        try:
            await asyncio.wait_for(turn.lock.acquire(), timeout=self._policy.lock_wait)
        except asyncio.TimeoutError:
            # 用户在上一轮没跑完时又发了一条：默认排队，而不是丢掉
            if self._policy.queue_wait <= 0:
                await reply.finish(
                    self._policy.busy_message.format(wait=self._policy.lock_wait)
                )
                return
            await reply.update(
                f"⏳ 排队中：前面还有一轮在跑，最多等 {int(self._policy.queue_wait)} 秒"
            )
            try:
                await asyncio.wait_for(
                    turn.lock.acquire(), timeout=self._policy.queue_wait
                )
            except asyncio.TimeoutError:
                await reply.finish(
                    self._policy.busy_message.format(wait=self._policy.lock_wait)
                )
                return

        progress = ProgressReply(reply)
        turn.task = asyncio.current_task()
        turn.progress = progress
        turn.started = time.monotonic()
        turn.phase = "处理中"
        turn.cancel_requested = False
        beat = asyncio.create_task(self._beat(progress, turn))
        try:
            await asyncio.wait_for(
                self._handler(msg, progress), timeout=self._policy.turn_timeout
            )
        except asyncio.TimeoutError:
            await progress.finish(
                self._policy.timeout_message.format(
                    minutes=self._policy.turn_timeout / 60
                )
            )
        except asyncio.CancelledError:
            await progress.finish(self._policy.cancel_message)
            # 用户主动 /cancel 属于正常收尾；其他取消（如进程退出）继续往外抛
            if not turn.cancel_requested:
                raise
        except Exception:
            # handler 自己会记日志；这里保证卡片一定会被收尾
            await progress.finish(self._policy.error_message)
        finally:
            beat.cancel()
            turn.task = None
            turn.phase = "空闲"
            if turn.lock.locked():
                turn.lock.release()

    async def cancel(self, chat_id: str) -> bool:
        """中断该会话当前这一轮。返回是否真的中断了什么。"""
        turn = self._turns.get(chat_id)
        if turn is None or not turn.busy():
            return False
        turn.cancel_requested = True
        turn.task.cancel()
        return True

    def status(self, chat_id: str) -> str:
        turn = self._turns.get(chat_id)
        if turn is None or not turn.busy():
            return "空闲"
        phase = turn.progress.phase if turn.progress else turn.phase
        return f"{phase}，已用 {int(time.monotonic() - turn.started)}s"

    # ---- 内部 ----

    async def _beat(self, progress: ProgressReply, turn: _Turn) -> None:
        """周期性刷新进度；一旦有真实产出就退让，不抢屏。"""
        interval = self._policy.heartbeat
        while True:
            await asyncio.sleep(interval)
            if progress.closed:
                return
            if progress.inactive_for < self._policy.min_idle:
                continue
            try:
                await progress.push_status(time.monotonic() - turn.started)
            except Exception:
                # 心跳失败不影响主流程，但一定要留痕：静默退出会让人以为"没在跑"
                logger.warning("心跳刷新失败，停止心跳", exc_info=True)
                return
