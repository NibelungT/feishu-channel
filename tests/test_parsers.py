"""解析器与责任链测试：全部离线，用 FakeMedia 代替真实下载。"""

import asyncio
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from feishu_channel import (  # noqa: E402
    AllowListGuard,
    DedupGuard,
    Delivery,
    File,
    ForwardedChat,
    ForwardLine,
    GuardChain,
    Image,
    Incoming,
    MentionGuard,
    Sender,
)
from feishu_channel.feishu.parsers import (  # noqa: E402
    RawMessage,
    UnsupportedMessage,
    parse_message,
    parse_post,
)


class FakeMedia:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []

    async def image(self, message_id, key):
        self.calls.append(("image", key))
        if key == "broken":
            return None
        return Image(b"png:" + key.encode(), caption=key)

    async def file(self, message_id, key, name):
        self.calls.append(("file", key))
        return File(name, b"log content")

    async def forward(self, message_id):
        self.calls.append(("forward", message_id))
        return ForwardedChat(lines=(ForwardLine("11-27 10:00", "张三", "报错了"),))


def raw(**kw) -> RawMessage:
    base = {"id": "om_1", "chat_id": "oc_1", "msg_type": "text", "content": "{}", "sender_id": "ou_1"}
    base.update(kw)
    return RawMessage(**base)


# ---------------- 解析器 ----------------


async def test_text_parser_converts_at_tag() -> None:
    msg = raw(content=json.dumps({"text": '<at user_id="ou_9">张三</at> 看下这个报错'}))
    incoming = await parse_message(msg, FakeMedia())
    assert incoming.text == "@张三 看下这个报错"
    assert incoming.sender == Sender("ou_1", "")


async def test_image_parser() -> None:
    media = FakeMedia()
    msg = raw(msg_type="image", content=json.dumps({"image_key": "img_1"}))
    incoming = await parse_message(msg, media)
    assert len(incoming.images) == 1
    assert incoming.images[0].data == b"png:img_1"
    assert media.calls == [("image", "img_1")]


async def test_image_parser_handles_download_failure() -> None:
    msg = raw(msg_type="image", content=json.dumps({"image_key": "broken"}))
    incoming = await parse_message(msg, FakeMedia())
    assert incoming.images == ()


async def test_post_parser_extracts_text_and_images() -> None:
    content = json.dumps(
        {
            "zh_cn": {
                "title": "报错",
                "content": [
                    [{"tag": "text", "text": "看这个"}, {"tag": "img", "image_key": "img_a"}],
                    [{"tag": "at", "user_name": "李四"}],
                ],
            }
        }
    )
    media = FakeMedia()
    incoming = await parse_message(raw(msg_type="post", content=content), media)
    assert "报错" in incoming.text and "看这个" in incoming.text
    assert "@李四" in incoming.text
    assert len(incoming.images) == 1
    assert media.calls == [("image", "img_a")]


async def test_file_parser() -> None:
    msg = raw(msg_type="file", content=json.dumps({"file_key": "fk", "file_name": "error.log"}))
    incoming = await parse_message(msg, FakeMedia())
    assert incoming.file == File("error.log", b"log content")
    assert "error.log" in incoming.prompt()


async def test_forward_parser() -> None:
    msg = raw(msg_type="merge_forward", content=json.dumps({"content": "Merged and Forwarded Message"}))
    incoming = await parse_message(msg, FakeMedia())
    assert incoming.forward is not None
    assert "报错了" in incoming.prompt()


async def test_unknown_type_raises() -> None:
    try:
        await parse_message(raw(msg_type="audio"), FakeMedia())
    except UnsupportedMessage as exc:
        assert "audio" in str(exc)
    else:
        raise AssertionError("未知类型应抛 UnsupportedMessage")


def test_parse_post_returns_keys() -> None:
    text, keys = parse_post(
        json.dumps({"content": [[{"tag": "text", "text": "hi"}, {"tag": "img", "image_key": "k1"}]]})
    )
    assert text == "hi" and keys == ["k1"]


# ---------------- 责任链 ----------------


def msg(mid="om_1", sender="ou_1") -> Incoming:
    return Incoming(id=mid, chat_id="oc_1", sender=Sender(sender), text="hi")


async def test_dedup_drops_repeat() -> None:
    guard = DedupGuard()
    assert await guard(msg("om_1"), Delivery()) is not None
    assert await guard(msg("om_1"), Delivery()) is None


async def test_allowlist() -> None:
    guard = AllowListGuard(["ou_1"])
    assert await guard(msg(sender="ou_1"), Delivery()) is not None
    assert await guard(msg(sender="ou_2"), Delivery()) is None
    assert await AllowListGuard([])(msg(sender="ou_9"), Delivery()) is not None


async def test_mention_guard() -> None:
    guard = MentionGuard(require_in_group=True)
    assert await guard(msg(), Delivery(is_p2p=True, mentioned=False)) is not None
    assert await guard(msg(), Delivery(is_p2p=False, mentioned=False)) is None
    assert await guard(msg(), Delivery(is_p2p=False, mentioned=True)) is not None


async def test_chain_stops_on_none() -> None:
    chain = GuardChain([DedupGuard(), AllowListGuard(["ou_1"]), MentionGuard()])
    assert await chain(msg(), Delivery(is_p2p=True)) is not None
    assert await chain(msg(), Delivery(is_p2p=True)) is None      # 去重命中
    assert await chain(msg(mid="om_2", sender="ou_2"), Delivery(is_p2p=True)) is None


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
