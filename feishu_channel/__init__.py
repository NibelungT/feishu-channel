"""飞书渠道包：把飞书的消息/卡片能力，做成任何 Agent harness 都能直接调用的库。

对外只有两个概念：
    Incoming  归一化后的入站消息
    Reply     出站回复（流式更新 / 选择题 / 最终消息）

本包不含任何 Agent SDK 依赖。
"""

from .incoming import (
    Delivery,
    File,
    ForwardedChat,
    ForwardLine,
    Image,
    Incoming,
    Sender,
)
from .guards import AllowListGuard, DedupGuard, Guard, GuardChain, MentionGuard
from .interactions import InteractionBroker
from .orchestration import Orchestrator, ProgressReply, TurnPolicy
from .reply import (
    Answer,
    FakeReply,
    NullReply,
    Option,
    Question,
    Reply,
    UnsupportedInteraction,
    match_option,
    split_text,
    streaming,
)

__version__ = "0.1.4"

__all__ = [
    "Incoming",
    "Delivery",
    "Sender",
    "Image",
    "File",
    "ForwardLine",
    "ForwardedChat",
    "Guard",
    "GuardChain",
    "DedupGuard",
    "AllowListGuard",
    "MentionGuard",
    "Reply",
    "Option",
    "Question",
    "Answer",
    "NullReply",
    "FakeReply",
    "UnsupportedInteraction",
    "streaming",
    "match_option",
    "split_text",
    "InteractionBroker",
    "Orchestrator",
    "ProgressReply",
    "TurnPolicy",
]
