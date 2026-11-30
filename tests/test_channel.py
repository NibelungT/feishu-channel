"""端到端（离线）：从飞书事件到 handler 到卡片回复，整条链路不用连网。"""

import asyncio
import json
import sys
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from feishu_channel import Answer, Incoming, Option, Question, Reply  # noqa: E402
from feishu_channel.feishu.channel import FeishuChannel, FeishuChannelConfig  # noqa: E402
from feishu_channel.feishu.media import MediaSource  # noqa: E402
from feishu_channel.feishu.parsers import RawMessage  # noqa: E402


class FakeApi:
    def __init__(self) -> None:
        self.cards: list[dict] = []
        self.texts: list[str] = []
        self.patches: list[tuple[str, dict]] = []
        self._n = 0

    async def create_card(self, chat_id, card, reply_to=None):
        self._n += 1
        self.cards.append(card)
        return f"om_{self._n}"

    async def create_text(self, chat_id, text, reply_to=None):
        self.texts.append(text)
        return "om_t"

    async def patch_card(self, message_id, card):
        self.patches.append((message_id, card))


class FakeMedia:
    async def image(self, message_id, key):
        return None

    async def file(self, message_id, key, name):
        return None

    async def forward(self, message_id):
        return None


def event(msg_type="text", content=None, chat_type="group", sender="ou_1", mid="om_100"):
    body = content if content is not None else json.dumps({"text": "订单报错了"})
    return SimpleNamespace(
        event=SimpleNamespace(
            message=SimpleNamespace(
                message_id=mid,
                chat_id="oc_9",
                message_type=msg_type,
                content=body,
                chat_type=chat_type,
            ),
            sender=SimpleNamespace(sender_id=SimpleNamespace(open_id=sender)),
        )
    )


def make_channel(handler, api=None, media=None):
    cfg = FeishuChannelConfig(app_id="cli_x", app_secret="sec", ack_emoji="", require_mention=False)
    return FeishuChannel(cfg, handler, api=api or FakeApi(), media=media or FakeMedia())


async def test_text_message_reaches_handler() -> None:
    seen: list[Incoming] = []
    api = FakeApi()

    async def handler(msg: Incoming, reply: Reply) -> None:
        seen.append(msg)
        await reply.finish("收到：" + msg.text)

    channel = make_channel(handler, api)
    await channel._dispatch(event())

    assert seen and seen[0].text == "订单报错了"
    assert api.cards, "应该建了一张卡片"
    # 首次渲染就是最终内容，所以落在 cards 而不是 patches
    assert "收到：订单报错了" in json.dumps(api.cards[-1], ensure_ascii=False)


async def test_group_message_without_mention_is_ignored() -> None:
    seen = []

    async def handler(msg, reply):
        seen.append(msg)

    cfg = FeishuChannelConfig(app_id="a", app_secret="b", ack_emoji="", require_mention=True)
    channel = FeishuChannel(cfg, handler, api=FakeApi(), media=FakeMedia())
    await channel._dispatch(event(chat_type="group"))
    assert seen == []


async def test_unsupported_type_replies_politely() -> None:
    api = FakeApi()

    async def handler(msg, reply):
        raise AssertionError("不该进 handler")

    channel = make_channel(handler, api)
    await channel._dispatch(event(msg_type="audio", content="{}"))
    assert api.texts and "处理不了" in api.texts[0]


async def test_handler_exception_finishes_with_notice() -> None:
    api = FakeApi()

    async def handler(msg, reply):
        raise RuntimeError("炸了")

    channel = make_channel(handler, api)
    await channel._dispatch(event())
    assert api.cards, "异常也应把卡片收尾"
    assert "出错" in json.dumps(api.cards[-1], ensure_ascii=False)


async def test_card_action_resolves_question() -> None:
    api = FakeApi()
    broker_box = {}

    async def handler(msg: Incoming, reply: Reply) -> None:
        answer = await reply.ask(
            Question("查哪个环境？", options=(Option("测试环境"), Option("生产环境")), timeout=5)
        )
        await reply.finish(f"按 {answer.value} 查")

    channel = make_channel(handler, api)
    broker_box["b"] = channel._broker

    async def click() -> None:
        for _ in range(100):
            token = channel._broker.pending_token("oc_9")
            if token:
                break
            await asyncio.sleep(0.01)
        value = {"kind": "answer", "token": token, "label": "生产环境"}
        data = SimpleNamespace(event=SimpleNamespace(action=SimpleNamespace(value=value)))
        response = channel._on_card_action(data)
        assert response.toast.content == "已选：生产环境"

    task = asyncio.create_task(click())
    await channel._dispatch(event())
    await task
    assert "按 生产环境 查" in json.dumps(api.cards[-1], ensure_ascii=False)


async def test_pre_dispatch_bypasses_busy_turn() -> None:
    """命令必须在编排层之前处理，否则上一轮占着锁时 /cancel 永远进不来。"""
    api = FakeApi()
    started = asyncio.Event()

    async def handler(msg, reply):
        started.set()
        await asyncio.sleep(0.6)

    handled: list[str] = []

    async def pre_dispatch(msg):
        handled.append(msg.text)
        return "已中断当前任务。" if msg.text == "/cancel" else None

    cfg = FeishuChannelConfig(app_id="a", app_secret="b", ack_emoji="", require_mention=False)
    channel = FeishuChannel(cfg, handler, api=api, media=FakeMedia(), pre_dispatch=pre_dispatch)

    long_task = asyncio.create_task(channel._dispatch(event()))
    await asyncio.wait_for(started.wait(), timeout=2)

    await channel._dispatch(event(content=json.dumps({"text": "/cancel"}), mid="om_101"))

    assert "已中断当前任务。" in api.texts, "命令应立即回复，不能被锁挡住"
    await long_task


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
