"""出站回复的抽象：流式更新、选择题、最终消息。

只依赖标准库。飞书实现（卡片的创建/更新/回写）和测试替身（FakeReply）
实现同一个 Protocol，业务 handler 因此可以在不连飞书的情况下被单测。

生命周期约定：
    update()*  →  finish(text)  |  close()
`finish` 隐含 `close`；`close` 幂等，异常路径也可以放心调用。
"""

from __future__ import annotations

import re
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import AsyncIterator, Awaitable, Callable, Protocol, Sequence, runtime_checkable

__all__ = [
    "Option",
    "Question",
    "Answer",
    "Reply",
    "UnsupportedInteraction",
    "NullReply",
    "FakeReply",
    "streaming",
    "match_option",
    "split_text",
]


@dataclass(frozen=True, slots=True)
class Option:
    """选择题的一个选项。description 会作为副标题展示。"""

    label: str
    description: str = ""


@dataclass(frozen=True, slots=True)
class Question:
    """向用户提一个问题。

    options 为空表示自由文本作答；multi_select=True 时回答里允许出现多个 label。
    """

    text: str
    options: tuple[Option, ...] = ()
    header: str = ""
    multi_select: bool = False
    timeout: float = 300.0

    def labels(self) -> tuple[str, ...]:
        return tuple(o.label for o in self.options)


@dataclass(frozen=True, slots=True)
class Answer:
    """用户的回答。value 是归一化后的文本；超时或放弃时 value 为空串。"""

    value: str
    index: int | None = None

    def __bool__(self) -> bool:
        return bool(self.value.strip())


class UnsupportedInteraction(RuntimeError):
    """当前渠道不支持反问（例如纯文本落地的 NullReply）。"""


def split_text(text: str, limit: int = 3500) -> list[str]:
    """按段落边界把长文切成多段，单段不超过 limit。

    飞书单条消息装不下长回答，整段塞进去会被截断。优先在换行处切，
    避免把一句日志劈成两半；实在没有换行（比如一长串堆栈）才硬切。
    """
    if limit <= 0 or len(text) <= limit:
        return [text] if text else [""]

    chunks: list[str] = []
    buffer = ""
    for line in text.splitlines(keepends=True):
        while len(line) > limit:
            if buffer:
                chunks.append(buffer)
                buffer = ""
            chunks.append(line[:limit])
            line = line[limit:]
        if len(buffer) + len(line) > limit:
            chunks.append(buffer)
            buffer = ""
        buffer += line
    if buffer:
        chunks.append(buffer)
    return chunks


def match_option(question: Question, raw: str) -> Answer:
    """把用户的自由输入归一化成某个选项。

    支持四种回法：序号（`1` / `1,3`）、选项全称、选项前缀（"生产"→"生产环境"）、
    以及自由文本（原样返回，交给上层理解）。归一化放在这里，是为了让每个渠道
    实现不必各自抄一遍匹配逻辑。
    """
    text = (raw or "").strip()
    labels = question.labels()
    if not text:
        return Answer("")
    if not labels:
        return Answer(text)

    parts = [p for p in re.split(r"[,，、\s]+", text) if p]
    if parts and all(p.isdigit() for p in parts):
        picked = [labels[int(p) - 1] for p in parts if 1 <= int(p) <= len(labels)]
        if picked:
            index = int(parts[0]) - 1 if len(picked) == 1 else None
            return Answer("、".join(picked), index)

    for i, label in enumerate(labels):
        if not label:
            continue
        if label in text or (len(text) >= 2 and text in label):
            return Answer(label, i)
    return Answer(text)


# 发送一条纯文本的最小依赖：不让模型层知道飞书怎么发消息
SendFn = Callable[[str], Awaitable[None]]


@runtime_checkable
class Reply(Protocol):
    """一次回复的生命周期。实现方负责把文本渲染成卡片或消息。"""

    async def update(self, text: str) -> None:
        """用 text 替换当前展示内容（流式增量由调用方拼好再传）。"""

    async def update_thinking(self, text: str, open_: bool = True, rounds: int = 1) -> None:
        """展示模型的思考链路。渠道不支持时静默忽略即可。

        `text` 是**累积**的全文（和 update 一样由调用方拼好），`open_` 表示是否
        还在思考，`rounds` 是第几段思考（多轮工具调用会反复进出思考态）。
        """

    async def finish(self, text: str) -> None:
        """写入最终内容并结束。实现需保证幂等。"""

    async def close(self) -> None:
        """不写新内容，直接结束（异常路径用）。"""

    async def ask(self, question: Question) -> Answer:
        """向用户提问并等待回答；不支持时抛 UnsupportedInteraction。"""


@asynccontextmanager
async def streaming(reply: Reply) -> AsyncIterator[Reply]:
    """保证无论正常还是异常退出，回复都会被收尾。

    没有它的时候，中途抛异常会让卡片永远停在"处理中"——这个坑踩过。
    """
    try:
        yield reply
    finally:
        await reply.close()


class NullReply:
    """不支持流式的场景：update 丢弃，finish 才真正发一条消息。

    存在的意义是让 handler 不必到处写 `if reply.can_stream`。
    """

    def __init__(self, send: SendFn) -> None:
        self._send = send
        self._closed = False

    async def update(self, text: str) -> None:
        return None

    async def update_thinking(self, text: str, open_: bool = True, rounds: int = 1) -> None:
        # 纯文本渠道没有折叠面板，丢掉即可
        return None

    async def finish(self, text: str) -> None:
        if self._closed:
            return
        self._closed = True
        await self._send(text)

    async def close(self) -> None:
        self._closed = True

    async def ask(self, question: Question) -> Answer:
        raise UnsupportedInteraction("当前渠道不支持反问")


class FakeReply:
    """测试替身：记录所有 update，按脚本返回预设答案。

    用法：
        reply = FakeReply(answers=["测试环境"])
        await handler(msg, reply)
        assert reply.text == "最终内容"
        assert reply.asked[0].text == "查哪个环境？"
    """

    def __init__(
        self,
        answers: Sequence[str] | None = None,
        *,
        fail_after: int | None = None,
    ) -> None:
        self.updates: list[str] = []
        self.thinking: str = ""
        self.asked: list[Question] = []
        self.finished: str | None = None
        self.closed = False
        self._answers = list(answers or [])
        self._fail_after = fail_after

    async def update(self, text: str) -> None:
        if self._fail_after is not None and len(self.updates) >= self._fail_after:
            raise RuntimeError("模拟流式失败")
        self.updates.append(text)

    async def update_thinking(self, text: str, open_: bool = True, rounds: int = 1) -> None:
        self.thinking = text

    async def finish(self, text: str) -> None:
        if self.closed:
            return
        self.finished = text
        self.closed = True

    async def close(self) -> None:
        self.closed = True

    async def ask(self, question: Question) -> Answer:
        self.asked.append(question)
        if not self._answers:
            return Answer("")
        value = self._answers.pop(0)
        index = None
        labels = question.labels()
        if value in labels:
            index = labels.index(value)
        return Answer(value, index)

    @property
    def text(self) -> str:
        """最后呈现的内容：优先最终消息，否则最后一条流式更新。"""
        if self.finished is not None:
            return self.finished
        return self.updates[-1] if self.updates else ""
