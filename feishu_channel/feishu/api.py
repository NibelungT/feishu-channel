"""`FeishuApi` 的真实实现：把 lark-oapi 的同步调用包成 async。

lark 客户端是同步阻塞的，统一丢到线程池，避免卡住事件循环。
lark 只在方法内部 import，保证 `import feishu_channel` 不强制安装 lark。
"""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Any

__all__ = ["LarkFeishuApi"]

logger = logging.getLogger(__name__)


class LarkFeishuApi:
    def __init__(self, client: Any) -> None:
        """client 是 lark_oapi.Client，由调用方负责构建（app_id/secret 不归本包管）。"""
        self._client = client

    async def create_card(
        self, chat_id: str, card: dict[str, Any], reply_to: str | None = None
    ) -> str:
        return await asyncio.to_thread(self._create, chat_id, card, "interactive", reply_to)

    async def create_text(self, chat_id: str, text: str, reply_to: str | None = None) -> str:
        body = {"text": text}
        return await asyncio.to_thread(self._create, chat_id, body, "text", reply_to)

    async def patch_card(self, message_id: str, card: dict[str, Any]) -> None:
        await asyncio.to_thread(self._patch, message_id, card)

    async def add_reaction(self, message_id: str, emoji: str = "SMILE") -> None:
        """收到消息先加个表情，表示"看到了"。失败不影响主流程。"""
        await asyncio.to_thread(self._react, message_id, emoji)

    # ---- 同步实现 ----

    def _create(
        self, chat_id: str, body: dict[str, Any], msg_type: str, reply_to: str | None
    ) -> str:
        from lark_oapi.api.im.v1 import (
            CreateMessageRequest,
            CreateMessageRequestBody,
            ReplyMessageRequest,
            ReplyMessageRequestBody,
        )

        content = json.dumps(body, ensure_ascii=False)
        if reply_to:
            request = (
                ReplyMessageRequest.builder()
                .message_id(reply_to)
                .request_body(
                    ReplyMessageRequestBody.builder()
                    .content(content)
                    .msg_type(msg_type)
                    .build()
                )
                .build()
            )
            response = self._client.im.v1.message.reply(request)
        else:
            request = (
                CreateMessageRequest.builder()
                .receive_id_type("chat_id")
                .request_body(
                    CreateMessageRequestBody.builder()
                    .receive_id(chat_id)
                    .msg_type(msg_type)
                    .content(content)
                    .build()
                )
                .build()
            )
            response = self._client.im.v1.message.create(request)

        if not response.success():
            logger.error("发送消息失败 code=%s msg=%s", response.code, response.msg)
            raise RuntimeError(f"发送消息失败：{response.code} {response.msg}")
        return response.data.message_id if response.data else ""

    def _patch(self, message_id: str, card: dict[str, Any]) -> None:
        from lark_oapi.api.im.v1 import PatchMessageRequest, PatchMessageRequestBody

        request = (
            PatchMessageRequest.builder()
            .message_id(message_id)
            .request_body(
                PatchMessageRequestBody.builder()
                .content(json.dumps(card, ensure_ascii=False))
                .build()
            )
            .build()
        )
        response = self._client.im.v1.message.patch(request)
        if not response.success():
            logger.error("更新卡片失败 code=%s msg=%s", response.code, response.msg)
            raise RuntimeError(f"更新卡片失败：{response.code} {response.msg}")

    def _react(self, message_id: str, emoji: str) -> None:
        from lark_oapi.api.im.v1 import (
            CreateMessageReactionRequest,
            CreateMessageReactionRequestBody,
            Emoji,
        )

        request = (
            CreateMessageReactionRequest.builder()
            .message_id(message_id)
            .request_body(
                CreateMessageReactionRequestBody.builder()
                .reaction_type(Emoji.builder().emoji_type(emoji).build())
                .build()
            )
            .build()
        )
        response = self._client.im.v1.message_reaction.create(request)
        if not response.success():
            logger.warning("加表情失败 code=%s msg=%s", response.code, response.msg)
