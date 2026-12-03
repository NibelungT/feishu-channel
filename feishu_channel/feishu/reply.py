"""`Reply` 的飞书实现。

只依赖一个极薄的 `FeishuApi` 协议（创建卡片 / 更新卡片 / 发送文本），
真实实现见 `api.py`，测试里换成 Fake 就能离线跑完整个生命周期。
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any, Protocol

from .. import cards
from ..interactions import InteractionBroker
from ..reply import Answer, Question, match_option, split_text

__all__ = ["FeishuApi", "FeishuReply"]

logger = logging.getLogger(__name__)


class FeishuApi(Protocol):
    """发消息所需的最小能力集。实现方负责鉴权、重试、错误日志。"""

    async def create_card(
        self, chat_id: str, card: dict[str, Any], reply_to: str | None = None
    ) -> str:
        """发送卡片，返回 message_id。"""

    async def create_text(self, chat_id: str, text: str, reply_to: str | None = None) -> str:
        """发送纯文本，返回 message_id（选项太多时的降级路径）。"""

    async def patch_card(self, message_id: str, card: dict[str, Any]) -> None:
        """用新卡片内容替换已发出的卡片。"""


class FeishuReply:
    """一次回复：首次 update 时建卡片，之后原地 patch。

    **update 不阻塞。** 写卡片是网络 IO（实测 200~500ms），以前每个增量都 await
    一次，模型吐字再快也会被飞书接口拖成一段一段，最后一帧还会压着收尾。
    现在 update 只把内容放进「待渲染槽位」并叫醒后台渲染器，由它按节流间隔取
    最新一帧去画：模型流永远不等飞书，中间帧自然合并。

    `finish` / `close` 是同步收尾：先停掉渲染器，再把最终内容写进去，
    所以调用方 await 完就一定落盘。

    所有写入串行在一把锁里：心跳、增量、收尾是三个不同的任务，并发进到
    `_render` 会同时看到 `_message_id is None`，各建一张卡——表现就是群里多出
    一张永远停在「⏳ 处理中… 已用 5s」的幽灵卡片。
    """

    def __init__(
        self,
        api: FeishuApi,
        chat_id: str,
        *,
        broker: InteractionBroker,
        reply_to: str | None = None,
        title: str = "",
        throttle: float = 0.8,
        max_chars: int = 3500,
    ) -> None:
        self._api = api
        self._chat_id = chat_id
        self._broker = broker
        self._reply_to = reply_to
        self._title = title
        self._throttle = throttle
        self._max_chars = max_chars

        self._message_id: str | None = None
        self._latest = ""
        # 思考链路和正文分开存：正文每帧都在换，思考是累积的，互相不能覆盖
        self._thinking = ""
        self._thinking_open = False
        self._thinking_rounds = 0
        self._last_patch = 0.0
        self._closed = False
        self._finishing = False
        self._lock = asyncio.Lock()
        self._pending: str | None = None  # 还没画出去的最新一帧
        self._wake = asyncio.Event()
        self._renderer: asyncio.Task | None = None

    # ---- Reply 协议 ----

    async def update(self, text: str) -> None:
        if self._closed or self._finishing:
            return
        self._latest = text
        self._pending = text
        self._ensure_renderer()
        self._wake.set()

    async def update_thinking(self, text: str, open_: bool = True, rounds: int = 1) -> None:
        """思考链路单独占一块折叠面板，不影响正文帧。

        正文还没开始时也要能先把面板画出来：`_pending` 为空就拿当前正文垫一帧，
        否则渲染器会一直等不到新帧，用户看不到「思考中」。
        """
        if self._closed or self._finishing:
            return
        self._thinking = text
        self._thinking_open = open_
        if rounds:
            self._thinking_rounds = rounds
        if self._pending is None:
            self._pending = self._latest
        self._ensure_renderer()
        self._wake.set()

    async def finish(self, text: str) -> None:
        """写入最终内容。超长时拆成多条：首段进卡片，其余按序补发。

        飞书单条消息装不下长回答，整段塞进去会被截断，所以这里主动分片，
        而不是指望卡片能显示完。
        """
        self._finishing = True
        try:
            await self._stop_renderer()
            async with self._lock:
                if self._closed:
                    return
                self._latest = text
                self._pending = None
                self._thinking_open = False  # 收尾后标题从「思考中」变「已思考」
                chunks = split_text(text, self._max_chars)
                await self._render(chunks[0], final=True)
                for chunk in chunks[1:]:
                    await self._api.create_text(
                        self._chat_id, f"（续）\n{chunk}", self._reply_to
                    )
                self._closed = True
        finally:
            self._finishing = False

    async def close(self) -> None:
        self._finishing = True
        try:
            await self._stop_renderer()
            async with self._lock:
                if self._closed:
                    return
                text = self._pending
                self._pending = None
                if text is None and self._message_id is None:
                    # 从没渲染过任何内容（例如一开始就异常），补一条失败提示
                    text = "⚠️ 这一轮没有产出内容。"
                elif text is None and self._thinking:
                    # 已经画过卡片，但停在「思考中」：补一帧把状态收尾
                    text = self._latest
                if text is not None:
                    self._thinking_open = False
                    await self._render(text)
                self._closed = True
        finally:
            self._finishing = False

    async def ask(self, question: Question) -> Answer:
        """发卡片等回答；选项太多或多选时退回编号文本。"""
        # 先把还没画出去的内容落下来：否则提问卡片会插到进度前面
        await self._flush()
        token = self._broker.open(self._chat_id)
        try:
            if cards.needs_buttons(question):
                await self._api.create_card(
                    self._chat_id, cards.choice_card(question, token), self._reply_to
                )
            else:
                await self._api.create_text(
                    self._chat_id, cards.fallback_text(question), self._reply_to
                )
            raw = await self._broker.wait(token, question.timeout)
        finally:
            self._broker.cancel_chat(self._chat_id)
        return match_option(question, raw)

    # ---- 内部 ----

    def _ensure_renderer(self) -> None:
        task = self._renderer
        if task is None or task.done():
            self._renderer = asyncio.create_task(self._render_loop())

    async def _render_loop(self) -> None:
        """后台渲染：只在有新帧时醒来，按节流间隔取最新的那一帧。"""
        try:
            while True:
                await self._wake.wait()
                self._wake.clear()
                if self._closed or self._finishing or self._pending is None:
                    continue
                async with self._lock:
                    if self._closed or self._finishing or self._pending is None:
                        continue
                    gap = self._throttle - (time.monotonic() - self._last_patch)
                    if gap > 0 and self._message_id is not None:
                        # 合并窗口：这段时间内到达的新帧会覆盖 _pending，只画最后一张
                        await asyncio.sleep(gap)
                    text = self._pending
                    if text is None or self._closed or self._finishing:
                        continue
                    self._pending = None
                    try:
                        await self._render(text)
                    except Exception:
                        # 渲染是后台任务，异常没人 await：必须在这里吃掉，
                        # 否则渲染器直接死掉，后面所有帧都不再上屏
                        logger.warning("卡片渲染失败，丢弃这一帧", exc_info=True)
                        if not self._closed and not self._finishing:
                            self._pending = text
                        continue
                    self._last_patch = time.monotonic()
        except asyncio.CancelledError:
            raise

    async def _stop_renderer(self) -> None:
        task = self._renderer
        self._renderer = None
        if task is None or task.done():
            return
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        except Exception:
            logger.warning("卡片渲染器退出异常", exc_info=True)

    async def _flush(self) -> None:
        """把待渲染帧同步画出去（收尾/提问前用）。"""
        await self._stop_renderer()
        text = self._pending
        self._pending = None
        if text is None or self._closed:
            return
        async with self._lock:
            if self._closed:
                return
            await self._render(text)
            self._last_patch = time.monotonic()

    async def _render(self, text: str, final: bool = False) -> None:
        card = cards.stream_card(
            text,
            self._title,
            thinking=self._thinking,
            thinking_open=self._thinking_open,
            thinking_rounds=self._thinking_rounds,
            final=final,
        )
        try:
            await self._push(card)
        except Exception:
            if not self._thinking:
                raise
            # 折叠面板在低版本客户端/受限租户上可能整张卡片被拒。
            # 宁可丢掉思考面板，也不能让回答发不出去——降级后重试一次，
            # 并把 thinking 清掉，避免后面每帧都失败重试。
            logger.warning("带思考面板的卡片发送失败，降级为纯正文", exc_info=True)
            self._thinking = ""
            await self._push(cards.stream_card(text, self._title, final=final))

    async def _push(self, card: dict[str, Any]) -> None:
        if self._message_id is None:
            self._message_id = await self._api.create_card(
                self._chat_id, card, self._reply_to
            )
        else:
            await self._api.patch_card(self._message_id, card)

    @property
    def closed(self) -> bool:
        return self._closed
