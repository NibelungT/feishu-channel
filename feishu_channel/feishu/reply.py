"""`Reply` 的飞书实现。

只依赖一个极薄的 `FeishuApi` 协议（创建卡片 / 更新卡片 / 发送文本），
真实实现见 `api.py`，测试里换成 Fake 就能离线跑完整个生命周期。
"""

from __future__ import annotations

import time
from typing import Any, Protocol

from .. import cards
from ..interactions import InteractionBroker
from ..reply import Answer, Question, match_option, split_text

__all__ = ["FeishuApi", "FeishuReply"]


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

    节流是必要的——模型流式输出可能每秒几十次增量，不节流会打爆接口限频。
    `finish` 不受节流影响，保证最终内容一定写进去。
    """

    def __init__(
        self,
        api: FeishuApi,
        chat_id: str,
        *,
        broker: InteractionBroker,
        reply_to: str | None = None,
        title: str = "回答",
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
        self._last_patch = 0.0
        self._closed = False

    # ---- Reply 协议 ----

    async def update(self, text: str) -> None:
        if self._closed:
            return
        self._latest = text
        now = time.monotonic()
        first = self._message_id is None
        if not first and now - self._last_patch < self._throttle:
            return  # 节流：丢弃中间帧，finish 会补上最终内容
        await self._render(text)
        self._last_patch = now

    async def finish(self, text: str) -> None:
        """写入最终内容。超长时拆成多条：首段进卡片，其余按序补发。

        飞书单条消息装不下长回答，整段塞进去会被截断，所以这里主动分片，
        而不是指望卡片能显示完。
        """
        if self._closed:
            return
        self._latest = text
        chunks = split_text(text, self._max_chars)
        await self._render(chunks[0])
        for chunk in chunks[1:]:
            await self._api.create_text(
                self._chat_id, f"（续）\n{chunk}", self._reply_to
            )
        self._closed = True

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        # 从没渲染过任何内容（例如一开始就异常），补一条失败提示
        if self._message_id is None:
            await self._render("⚠️ 这一轮没有产出内容。")

    async def ask(self, question: Question) -> Answer:
        """发卡片等回答；选项太多或多选时退回编号文本。"""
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

    async def _render(self, text: str) -> None:
        card = cards.stream_card(text, self._title)
        if self._message_id is None:
            self._message_id = await self._api.create_card(
                self._chat_id, card, self._reply_to
            )
        else:
            await self._api.patch_card(self._message_id, card)

    @property
    def closed(self) -> bool:
        return self._closed
