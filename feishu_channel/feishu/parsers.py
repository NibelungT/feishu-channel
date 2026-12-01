"""把飞书的各种 msg_type 归一成 `Incoming`。

解析器注册在表里：加一种消息类型 = 加一个 `@parser("xxx")` 函数，
`_handle` 里那串 if 不再需要改动（开闭原则）。

输入是 `RawMessage`（从 lark 事件里抽出来的最小字段集），因此全部可离线测。
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any, Awaitable, Callable

from ..incoming import Incoming, Sender
from .media import MediaSource

__all__ = [
    "RawMessage",
    "Mention",
    "parse_post",
    "parse_message",
    "parser",
    "render_mentions",
    "UnsupportedMessage",
    "PARSERS",
]

_AT_TAG = re.compile(r"<at\b[^>]*>(.*?)</at>", re.S)


class UnsupportedMessage(RuntimeError):
    """当前渠道不处理的消息类型。"""


@dataclass(frozen=True, slots=True)
class Mention:
    """事件里的 @ 记录。

    `key` 是正文里的占位符（文本消息长这样：`{"text": "@_user_1 在吗"}`），
    名字和 open_id 只在这个字段里有，正文里查不到。
    """

    key: str = ""
    open_id: str = ""
    name: str = ""


@dataclass(frozen=True, slots=True)
class RawMessage:
    """从飞书事件里抽出的最小字段集，其余一概不进来。"""

    id: str
    chat_id: str
    msg_type: str
    content: str
    sender_id: str
    sender_name: str = ""
    is_p2p: bool = False
    mentioned: bool = False
    mentions: tuple[Mention, ...] = ()
    bot_open_id: str = ""


Parser = Callable[[RawMessage, MediaSource], Awaitable[Incoming]]
PARSERS: dict[str, Parser] = {}


def parser(msg_type: str) -> Callable[[Parser], Parser]:
    def register(fn: Parser) -> Parser:
        PARSERS[msg_type] = fn
        return fn

    return register


def _payload(content: str | None) -> dict[str, Any]:
    if not content:
        return {}
    try:
        data = json.loads(content)
        return data if isinstance(data, dict) else {}
    except (ValueError, TypeError):
        return {}


def _base(raw: RawMessage, **kwargs: Any) -> Incoming:
    return Incoming(
        id=raw.id,
        chat_id=raw.chat_id,
        sender=Sender(raw.sender_id, raw.sender_name),
        **kwargs,
    )


def render_mentions(text: str, mentions: tuple[Mention, ...], bot_open_id: str = "") -> str:
    """把正文里的 `@_user_1` 占位符换成人看得懂的东西。

    对自己的 @ 直接抹掉——它只是"叫醒"用的，残留在提示词里会让模型
    以为用户在念一串编号；对别人的 @ 保留成名字，模型才知道用户在跟谁说话。
    """
    for mention in mentions:
        if not mention.key:
            continue
        if not bot_open_id or mention.open_id == bot_open_id:
            text = text.replace(mention.key, " ")
        else:
            text = text.replace(mention.key, f"@{mention.name or '用户'}")
    return text


def parse_post(content: str) -> tuple[str, list[str]]:
    """飞书富文本：返回 (正文, 图片 key 列表)。

    接收事件的 post 可能带语言包装（zh_cn/en_us），优先取中文。
    """
    data = _payload(content)
    if "content" not in data and "title" not in data:
        for key in ("zh_cn", "zh_hk", "en_us", "ja_jp"):
            value = data.get(key)
            if isinstance(value, dict):
                data = value
                break

    lines: list[str] = []
    keys: list[str] = []
    for paragraph in data.get("content") or []:
        parts: list[str] = []
        for element in paragraph:
            tag = element.get("tag")
            if tag in ("text", "a", "code_block"):
                parts.append(element.get("text") or "")
            elif tag == "at":
                parts.append(f"@{element.get('user_name') or element.get('user_id') or '用户'}")
            elif tag == "img":
                key = element.get("image_key")
                if key:
                    keys.append(key)
            elif tag == "media":
                parts.append("[附件]")
            elif tag == "emotion":
                parts.append("[表情]")
        if parts:
            lines.append("".join(parts))

    title = data.get("title") or ""
    body = "\n".join(lines).strip()
    text = f"{title}\n{body}".strip() if title else body
    return text, keys


@parser("text")
async def _text(raw: RawMessage, media: MediaSource) -> Incoming:
    # 富文本风格是 <at user_id="ou_x">张三</at>，文本消息则只有 "@_user_1" 占位符
    text = _AT_TAG.sub(lambda m: f"@{m.group(1).strip()}", _payload(raw.content).get("text") or "")
    text = render_mentions(text, raw.mentions, raw.bot_open_id)
    return _base(raw, text=text.strip())


@parser("image")
async def _image(raw: RawMessage, media: MediaSource) -> Incoming:
    key = _payload(raw.content).get("image_key") or ""
    image = await media.image(raw.id, key) if key else None
    return _base(raw, images=(image,) if image else ())


@parser("post")
async def _post(raw: RawMessage, media: MediaSource) -> Incoming:
    text, keys = parse_post(raw.content)
    images = []
    for key in keys:
        got = await media.image(raw.id, key)
        if got is not None:
            images.append(got)
    return _base(raw, text=text, images=tuple(images))


@parser("file")
async def _file(raw: RawMessage, media: MediaSource) -> Incoming:
    body = _payload(raw.content)
    key = body.get("file_key") or ""
    name = body.get("file_name") or "未命名文件"
    got = await media.file(raw.id, key, name) if key else None
    return _base(raw, file=got)


@parser("merge_forward")
async def _forward(raw: RawMessage, media: MediaSource) -> Incoming:
    chat = await media.forward(raw.id)
    return _base(raw, forward=chat)


async def parse_message(raw: RawMessage, media: MediaSource) -> Incoming:
    fn = PARSERS.get(raw.msg_type)
    if fn is None:
        raise UnsupportedMessage(raw.msg_type)
    return await fn(raw, media)
