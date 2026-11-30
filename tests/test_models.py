"""接口层的行为测试。不依赖 pytest 也能直接跑：

    python tests/test_models.py
"""

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from feishu_channel import (  # noqa: E402
    Answer,
    FakeReply,
    File,
    ForwardedChat,
    ForwardLine,
    Image,
    Incoming,
    NullReply,
    Question,
    Option,
    Reply,
    Sender,
    UnsupportedInteraction,
    streaming,
)


def test_prompt_text_only() -> None:
    msg = Incoming(id="om_1", chat_id="oc_1", sender=Sender("ou_abc", "张三"), text="订单报错")
    assert msg.prompt() == "[发送者: 张三]\n订单报错"
    assert msg.attachments() == ()


def test_sender_falls_back_to_id() -> None:
    msg = Incoming(id="om_1", chat_id="oc_1", sender=Sender("ou_1234567890"), text="hi")
    assert msg.prompt().startswith("[发送者: ou_12345]")


def test_prompt_with_file() -> None:
    msg = Incoming(
        id="om_2",
        chat_id="oc_1",
        sender=Sender("ou_1", "李四"),
        file=File("error.log", b"x" * 2048),
    )
    assert "[文件: error.log（2KB）]" in msg.prompt()
    assert File("tiny.log", b"x" * 40).size_label == "40B"


def test_file_as_text_decodes_utf8_and_truncates() -> None:
    f = File("error.log", ("日志行\n" * 10).encode("utf-8"))
    text = f.as_text()
    assert text.startswith("日志行")
    assert f.as_text(limit=5).endswith("（文件较长，已截断到 5 字）")


def test_file_as_text_handles_gbk() -> None:
    f = File("gbk.log", "中文日志".encode("gb18030"))
    assert f.as_text() == "中文日志"


def test_file_as_text_rejects_binary() -> None:
    assert File("a.zip", b"PK\x03\x04\x00\x00binary").as_text() == ""


def test_prompt_includes_file_content() -> None:
    msg = Incoming(
        id="om_9",
        chat_id="oc_1",
        sender=Sender("ou_1", "张三"),
        file=File("error.log", b"java.lang.NullPointerException"),
    )
    text = msg.prompt()
    assert "--- error.log 内容 ---" in text
    assert "NullPointerException" in text


def test_forward_render_and_images_note() -> None:
    forward = ForwardedChat(
        lines=(
            ForwardLine("11-27 23:30", "张三", "报错了"),
            ForwardLine("11-27 23:31", "李四", "[图片#1]"),
        ),
        images=(Image(b"png", caption="[图片#1]"),),
    )
    msg = Incoming(
        id="om_3", chat_id="oc_1", sender=Sender("ou_1", "王五"), forward=forward
    )
    text = msg.prompt()
    assert "[转发了一段聊天记录，共 2 条]" in text
    assert "[11-27 23:30] 张三：报错了" in text
    assert "共 1 张）" in text
    assert len(msg.attachments()) == 1


def test_forward_render_truncates() -> None:
    lines = tuple(ForwardLine("11-27 10:00", "张三", "x" * 100) for _ in range(200))
    out = ForwardedChat(lines=lines).render(limit=500)
    assert "已截断" in out
    assert len(out) < 800


async def test_fake_reply_answers() -> None:
    reply = FakeReply(answers=["测试环境"])
    answer = await reply.ask(
        Question("查哪个环境？", options=(Option("测试环境"), Option("生产环境")))
    )
    assert answer.value == "测试环境"
    assert answer.index == 0
    assert bool(answer)
    assert reply.asked[0].text == "查哪个环境？"


async def test_fake_reply_empty_answer() -> None:
    reply = FakeReply()
    answer = await reply.ask(Question("随便问问"))
    assert answer == Answer("")
    assert not answer


async def test_streaming_closes_on_error() -> None:
    reply = FakeReply(fail_after=1)
    try:
        async with streaming(reply) as r:
            await r.update("第一段")
            await r.update("第二段")  # 这里抛
    except RuntimeError:
        pass
    assert reply.closed is True


async def test_finish_is_idempotent() -> None:
    reply = FakeReply()
    await reply.finish("最终")
    await reply.finish("又写一次")
    assert reply.finished == "最终"
    assert reply.text == "最终"


async def test_null_reply_cannot_ask() -> None:
    sent: list[str] = []

    async def send(text: str) -> None:
        sent.append(text)

    reply = NullReply(send)
    await reply.update("中间态")
    await reply.finish("最终")
    assert sent == ["最终"]
    try:
        await reply.ask(Question("能问吗"))
    except UnsupportedInteraction:
        pass
    else:
        raise AssertionError("NullReply 不应接受反问")


def test_protocol_is_runtime_checkable() -> None:
    assert isinstance(FakeReply(), Reply)
    assert isinstance(NullReply(lambda _: None), Reply)


def main() -> None:
    tests = [v for k, v in globals().items() if k.startswith("test_") and callable(v)]
    passed = 0
    for fn in tests:
        if asyncio.iscoroutinefunction(fn):
            asyncio.run(fn())
        else:
            fn()
        passed += 1
        print(f"  ok  {fn.__name__}")
    print(f"\n{passed} 项全部通过")


if __name__ == "__main__":
    main()
