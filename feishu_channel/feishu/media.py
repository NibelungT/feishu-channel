"""媒体资源：把消息里的图片/文件/转发记录取成领域对象。

`MediaSource` 是协议，解析层只依赖它；真实实现走 lark，测试里换成假实现，
解析逻辑因此可以完全离线验证。
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Any, Protocol

from ..incoming import File, ForwardedChat, ForwardLine, Image

__all__ = ["MediaSource", "LarkMediaSource", "MAX_IMAGE_BYTES", "MAX_FILE_BYTES"]

logger = logging.getLogger(__name__)

MAX_IMAGE_BYTES = 10 * 1024 * 1024
MAX_FILE_BYTES = 5 * 1024 * 1024


class MediaSource(Protocol):
    async def image(self, message_id: str, key: str) -> Image | None: ...
    async def file(self, message_id: str, key: str, name: str) -> File | None: ...
    async def forward(self, message_id: str) -> ForwardedChat | None: ...


def _payload(content: str | None) -> dict[str, Any]:
    if not content:
        return {}
    try:
        data = json.loads(content)
        return data if isinstance(data, dict) else {}
    except (ValueError, TypeError):
        return {}


def _fmt_ms(value: Any) -> str:
    try:
        ts = int(value)
    except (TypeError, ValueError):
        return ""
    if ts > 10 ** 11:
        ts /= 1000
    return time.strftime("%m-%d %H:%M", time.localtime(ts))


class LarkMediaSource:
    """用 lark 客户端下载资源。构造时传入已鉴权的 client。"""

    def __init__(self, client: Any, *, max_images: int = 4) -> None:
        self._client = client
        self._max_images = max_images

    async def image(self, message_id: str, key: str) -> Image | None:
        data = await asyncio.to_thread(self._download, message_id, key, "image")
        if data is None:
            return None
        return Image(data=data, media_type="image/png")

    async def file(self, message_id: str, key: str, name: str) -> File | None:
        data = await asyncio.to_thread(self._download, message_id, key, "file")
        if data is None:
            return None
        return File(name=name or "未命名文件", data=data)

    async def forward(self, message_id: str) -> ForwardedChat | None:
        items = await asyncio.to_thread(self._fetch_forward, message_id)
        if items is None:
            return None
        return items

    # ---- 同步实现 ----

    def _download(self, message_id: str, key: str, kind: str) -> bytes | None:
        from lark_oapi.api.im.v1 import GetMessageResourceRequest

        request = (
            GetMessageResourceRequest.builder()
            .message_id(message_id)
            .file_key(key)
            .type(kind)
            .build()
        )
        response = self._client.im.v1.message_resource.get(request)
        if response is None or not response.success():
            logger.warning("下载资源失败 kind=%s code=%s", kind, getattr(response, "code", "?"))
            return None
        stream = getattr(response, "file", None)
        if stream is None:
            return None
        data = stream.getvalue() if hasattr(stream, "getvalue") else stream.read()
        limit = MAX_IMAGE_BYTES if kind == "image" else MAX_FILE_BYTES
        if not data or len(data) > limit:
            logger.warning("资源为空或超限 kind=%s size=%s", kind, len(data or b""))
            return None
        return data

    def _fetch_forward(self, message_id: str) -> ForwardedChat | None:
        from lark_oapi.api.im.v1 import GetMessageRequest

        request = GetMessageRequest.builder().message_id(message_id).build()
        response = self._client.im.v1.message.get(request)
        if response is None or not response.success() or response.data is None:
            logger.warning("读取转发记录失败 message_id=%s", message_id)
            return None

        lines: list[ForwardLine] = []
        images: list[Image] = []
        for item in response.data.items or []:
            # items[0] 是转发消息本身，子消息才带内容
            if item.message_id == message_id:
                continue
            body = _payload(item.body.content if item.body else None)
            msg_type = (item.msg_type or "").lower()
            text = self._sub_text(msg_type, body, item)

            if msg_type in ("image", "post"):
                keys = self._sub_image_keys(msg_type, body)
                for key in keys:
                    if len(images) >= self._max_images:
                        break
                    data = self._download(item.message_id, key, "image")
                    if data is None:
                        continue
                    images.append(Image(data=data))
                    marker = f"[图片#{len(images)}]"
                    text = marker if text.strip() in ("", "[图片]") else f"{text} {marker}"

            sender = getattr(item.sender, "id", "") if item.sender else ""
            lines.append(ForwardLine(_fmt_ms(item.create_time), sender[:8] or "未知", text))
        return ForwardedChat(lines=tuple(lines), images=tuple(images))

    @staticmethod
    def _sub_text(msg_type: str, body: dict[str, Any], item: Any) -> str:
        if msg_type == "text":
            text = body.get("text") or ""
            for mention in getattr(item, "mentions", None) or []:
                key, name = getattr(mention, "key", ""), getattr(mention, "name", "")
                if key and name:
                    text = text.replace(key, f"@{name}")
            return text.strip()
        if msg_type == "post":
            from .parsers import parse_post

            text, _ = parse_post(item.body.content if item.body else "")
            return text.strip()
        return {
            "image": "[图片]",
            "file": f"[文件 {body.get('file_name') or ''}]".strip(),
            "audio": "[语音]",
            "media": "[视频]",
            "sticker": "[表情]",
            "interactive": "[卡片]",
        }.get(msg_type, f"[{msg_type or '消息'}]")

    @staticmethod
    def _sub_image_keys(msg_type: str, body: dict[str, Any]) -> list[str]:
        if msg_type == "image":
            key = body.get("image_key")
            return [key] if key else []
        from .parsers import parse_post

        _, keys = parse_post(json.dumps(body, ensure_ascii=False))
        return keys
