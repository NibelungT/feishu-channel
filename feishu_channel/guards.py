"""消息进入 handler 之前的几道关。

每道关返回 `Incoming` 表示放行（可以替换成新对象），返回 `None` 表示到此为止。
这样加一道关不需要改其他任何代码，也不用在事件回调里堆 if。
"""

from __future__ import annotations

from collections import OrderedDict
from typing import Iterable, Protocol

from .incoming import Delivery, Incoming

__all__ = [
    "Guard",
    "GuardChain",
    "DedupGuard",
    "AllowListGuard",
    "MentionGuard",
]


class Guard(Protocol):
    async def __call__(self, msg: Incoming, delivery: Delivery) -> Incoming | None: ...


class GuardChain:
    """按顺序执行，遇到 None 立即终止。"""

    def __init__(self, guards: Iterable[Guard]) -> None:
        self._guards = tuple(guards)

    async def __call__(self, msg: Incoming, delivery: Delivery) -> Incoming | None:
        current: Incoming | None = msg
        for guard in self._guards:
            if current is None:
                return None
            current = await guard(current, delivery)
        return current


class DedupGuard:
    """飞书会重推事件；按 message_id 去重，只保留最近 N 条。"""

    def __init__(self, maxlen: int = 500) -> None:
        self._seen: OrderedDict[str, None] = OrderedDict()
        self._maxlen = maxlen

    async def __call__(self, msg: Incoming, delivery: Delivery) -> Incoming | None:
        if msg.id in self._seen:
            return None
        self._seen[msg.id] = None
        while len(self._seen) > self._maxlen:
            self._seen.popitem(last=False)
        return msg


class AllowListGuard:
    """白名单；为空表示不限制（个人自用场景）。"""

    def __init__(self, allowed: Iterable[str] = ()) -> None:
        self._allowed = frozenset(x for x in allowed if x)

    async def __call__(self, msg: Incoming, delivery: Delivery) -> Incoming | None:
        if not self._allowed:
            return msg
        return msg if msg.sender.id in self._allowed else None


class MentionGuard:
    """群聊必须 @ 机器人才处理；私聊直接放行。"""

    def __init__(self, require_in_group: bool = True) -> None:
        self._require = require_in_group

    async def __call__(self, msg: Incoming, delivery: Delivery) -> Incoming | None:
        if delivery.is_p2p or not self._require:
            return msg
        return msg if delivery.mentioned else None
