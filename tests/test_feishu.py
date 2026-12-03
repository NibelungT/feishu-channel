"""飞书适配层测试：卡片结构、回复生命周期、问答往返。全部离线。"""

import asyncio
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from feishu_channel import Answer, Option, Question, match_option  # noqa: E402
from feishu_channel import cards  # noqa: E402
from feishu_channel.feishu import FeishuReply  # noqa: E402
from feishu_channel.interactions import InteractionBroker  # noqa: E402


class FakeApi:
    """记录调用的假 API，行为与真实实现一致：返回递增的 message_id。"""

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
        return ""

    async def patch_card(self, message_id, card):
        self.patches.append((message_id, card))


def _card_text(card: dict) -> str:
    for el in card.get("elements", []):
        if el.get("tag") == "div":
            return el["text"]["content"]
        if el.get("tag") == "markdown":
            return el["content"]
    return ""


def _buttons(card: dict) -> list[dict]:
    for el in card.get("elements", []):
        if el.get("tag") == "action":
            return el["actions"]
    return []


# ---------------- 卡片构造 ----------------


def test_choice_card_has_buttons_with_token() -> None:
    q = Question("查哪个环境？", options=(Option("测试环境", "test-log"), Option("生产环境")))
    card = cards.choice_card(q, "tok_1")
    buttons = _buttons(card)
    assert [b["text"]["content"] for b in buttons] == ["测试环境", "生产环境"]
    assert buttons[0]["value"] == {"kind": "answer", "token": "tok_1", "label": "测试环境"}
    assert "test-log" in _card_text(card) or "test-log" in str(card)


def test_needs_buttons_threshold() -> None:
    two = Question("q", options=(Option("a"), Option("b")))
    five = Question("q", options=tuple(Option(str(i)) for i in range(5)))
    multi = Question("q", options=(Option("a"), Option("b")), multi_select=True)
    assert cards.needs_buttons(two) is True
    assert cards.needs_buttons(five) is False   # 太多，按钮排不下
    assert cards.needs_buttons(multi) is False  # 多选，退回编号文本


def test_fallback_text_is_numbered() -> None:
    q = Question("哪些？", options=(Option("a", "说明"), Option("b")), multi_select=True)
    text = cards.fallback_text(q)
    assert "1. a — 说明" in text
    assert "2. b" in text
    assert "可多选" in text


def test_resolved_card_has_no_buttons() -> None:
    card = cards.resolved_card("已选择：测试环境", "→ **测试环境**")
    assert _buttons(card) == []
    assert card["header"]["template"] == "green"


def test_stream_card_has_no_header_by_default() -> None:
    """正文回答不带 header：深色模式下彩色标题栏会变成一大块蓝底，很丑。"""
    card = cards.stream_card("正文")
    assert "header" not in card
    assert _card_text(card) == "正文"


def test_notice_card_keeps_header() -> None:
    """提示卡（失败/不支持）仍要有标题，才能一眼看出是哪种状态。"""
    card = cards.notice_card("出错了", "⚠️ 处理失败", kind="error")
    assert card["header"]["template"] == "red"
    assert card["header"]["title"]["content"] == "⚠️ 处理失败"


# ---------------- 选项归一化 ----------------


def test_match_option_variants() -> None:
    q = Question("q", options=(Option("测试环境"), Option("生产环境")))
    assert match_option(q, "1") == Answer("测试环境", 0)
    assert match_option(q, "2").value == "生产环境"
    assert match_option(q, "1,2").value == "测试环境、生产环境"
    assert match_option(q, "生产").value == "生产环境"
    assert match_option(q, "我也不知道").value == "我也不知道"
    assert not match_option(q, "")


# ---------------- 回复生命周期 ----------------


async def test_update_creates_then_patches() -> None:
    api, broker = FakeApi(), InteractionBroker()
    reply = FeishuReply(api, "oc_1", broker=broker, throttle=0)
    await reply.update("第一段")
    await asyncio.sleep(0.02)                 # 首帧建卡
    await reply.update("第一段第二段")
    await asyncio.sleep(0.05)                 # 后续帧 patch 同一张卡
    assert len(api.cards) == 1
    assert api.patches, "后续帧应该 patch 同一张卡"
    assert _card_text(api.patches[-1][1]) == "第一段第二段"


async def test_update_coalesces_into_one_frame() -> None:
    """连续快照只画最后一帧：这是 update 不阻塞后的正常行为，不是丢内容。"""
    api, broker = FakeApi(), InteractionBroker()
    reply = FeishuReply(api, "oc_1", broker=broker, throttle=0)
    for i in range(10):
        await reply.update(f"第{i}段")
    await asyncio.sleep(0.05)
    assert len(api.cards) == 1
    assert _card_text(api.cards[0]) == "第9段"


async def test_update_never_blocks_on_slow_api() -> None:
    """渲染慢不能拖住模型流：update 必须立刻返回。"""

    class SlowApi(FakeApi):
        async def create_card(self, chat_id, card, reply_to=None):
            await asyncio.sleep(0.3)
            return await super().create_card(chat_id, card, reply_to)

        async def patch_card(self, message_id, card):
            await asyncio.sleep(0.3)
            await super().patch_card(message_id, card)

    api = SlowApi()
    reply = FeishuReply(api, "oc_1", broker=InteractionBroker(), throttle=0)
    start = time.monotonic()
    for i in range(20):
        await reply.update(f"第{i}帧")
    elapsed = time.monotonic() - start

    assert elapsed < 0.1, f"update 被接口拖住了：{elapsed:.2f}s"
    await reply.finish("最终")
    assert len(api.cards) == 1, "并发渲染不该建出第二张卡"


async def test_throttle_drops_middle_frames() -> None:
    api, broker = FakeApi(), InteractionBroker()
    reply = FeishuReply(api, "oc_1", broker=broker, throttle=60)
    await reply.update("a")
    await asyncio.sleep(0.02)      # 首帧先落下来
    await reply.update("ab")       # 被节流丢弃
    await reply.finish("abc")      # 最终内容必定写入
    assert len(api.cards) == 1
    assert _card_text(api.patches[-1][1]) == "abc"
    assert all(_card_text(c) != "ab" for _, c in api.patches)


async def test_finish_is_idempotent() -> None:
    api, broker = FakeApi(), InteractionBroker()
    reply = FeishuReply(api, "oc_1", broker=broker, throttle=0)
    await reply.finish("最终")
    await reply.finish("再来一次")
    assert reply.closed is True
    assert len(api.patches) == 0 and len(api.cards) == 1


async def test_long_answer_is_split_into_messages() -> None:
    api, broker = FakeApi(), InteractionBroker()
    reply = FeishuReply(api, "oc_1", broker=broker, throttle=0, max_chars=50)
    long_text = "\n".join(f"第{i}行内容" for i in range(40))   # 远超 50 字
    await reply.finish(long_text)

    assert len(api.cards) == 1, "首段进卡片"
    assert api.texts, "其余应作为追加消息发出"
    assert all("（续）" in t for t in api.texts)
    assert all(len(t.replace("（续）\n", "")) <= 60 for t in api.texts)


async def test_short_answer_stays_in_one_card() -> None:
    api, broker = FakeApi(), InteractionBroker()
    reply = FeishuReply(api, "oc_1", broker=broker, throttle=0, max_chars=50)
    await reply.finish("短回答")
    assert api.texts == []
    assert len(api.cards) == 1


async def test_close_without_content_renders_notice() -> None:
    api, broker = FakeApi(), InteractionBroker()
    reply = FeishuReply(api, "oc_1", broker=broker)
    await reply.close()
    assert len(api.cards) == 1
    assert "没有产出" in _card_text(api.cards[0])


# ---------------- 问答往返 ----------------


async def test_ask_choice_roundtrip() -> None:
    api, broker = FakeApi(), InteractionBroker()
    reply = FeishuReply(api, "oc_1", broker=broker)
    q = Question("查哪个环境？", options=(Option("测试环境"), Option("生产环境")), timeout=5)

    async def click() -> None:
        for _ in range(50):
            if broker.has_pending("oc_1"):
                break
            await asyncio.sleep(0.01)
        # 模拟按钮回调：带 token 精确命中
        broker.resolve(broker.pending_token("oc_1"), "生产环境")

    asyncio.create_task(click())
    answer = await reply.ask(q)
    assert answer == Answer("生产环境", 1)
    assert len(api.cards) == 1


async def test_ask_falls_back_to_text() -> None:
    api, broker = FakeApi(), InteractionBroker()
    reply = FeishuReply(api, "oc_1", broker=broker)
    q = Question("选哪些？", options=(Option("a"), Option("b")), multi_select=True, timeout=5)

    async def reply_text() -> None:
        for _ in range(50):
            if broker.has_pending("oc_1"):
                break
            await asyncio.sleep(0.01)
        broker.resolve_text("oc_1", "1,2")

    asyncio.create_task(reply_text())
    answer = await reply.ask(q)
    assert answer.value == "a、b"
    assert api.texts and "可多选" in api.texts[0]


async def test_ask_timeout_returns_empty() -> None:
    api, broker = FakeApi(), InteractionBroker()
    reply = FeishuReply(api, "oc_1", broker=broker)
    answer = await reply.ask(Question("有人吗", timeout=0.1))
    assert answer == Answer("")
    assert not broker.has_pending("oc_1")


def test_all_modules_import() -> None:
    """编译期错误（比如 def 和 import 挤在一行）测试不会自动发现，这里兜住。

    之前 api.py 出过 IndentationError：只有真正发消息时才会 import 它，
    结果线上第一条消息就崩，而单元测试全绿。
    """
    import importlib

    for name in (
        "feishu_channel",
        "feishu_channel.cards",
        "feishu_channel.guards",
        "feishu_channel.incoming",
        "feishu_channel.interactions",
        "feishu_channel.orchestration",
        "feishu_channel.reply",
        "feishu_channel.feishu",
        "feishu_channel.feishu.api",
        "feishu_channel.feishu.channel",
        "feishu_channel.feishu.media",
        "feishu_channel.feishu.parsers",
        "feishu_channel.feishu.reply",
    ):
        importlib.import_module(name)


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
