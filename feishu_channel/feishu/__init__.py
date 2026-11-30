"""飞书适配层：把 `Reply` 协议落到卡片与消息上。

按需导入，避免核心包被 lark 依赖污染：

    from feishu_channel.feishu import FeishuReply, LarkFeishuApi
"""

from .reply import FeishuApi, FeishuReply

__all__ = ["FeishuApi", "FeishuReply", "LarkFeishuApi"]


def __getattr__(name: str):
    # LarkFeishuApi 需要 lark_oapi，延迟到真正使用时再导入
    if name == "LarkFeishuApi":
        from .api import LarkFeishuApi

        return LarkFeishuApi
    raise AttributeError(name)
