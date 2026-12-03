"""飞书长连接入口：收事件 → 归一化 → 过责任链 → 交给 handler。

这是包里唯一持有进程和连接的地方。handler 由调用方提供，包不知道
背后是 CodeBuddy、Qoder 还是自研 SDK。
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Iterable

# 这个模块本身就是飞书专用的，lark 直接放顶层导入：
# 放到回调里首次导入会阻塞事件循环（实测冷启动 14 秒），
# 而阻塞期间 asyncio 的定时器会逾期 → 等待用户回答的 wait_for 会误判超时。
import lark_oapi as lark
from lark_oapi.event.callback.model.p2_card_action_trigger import (
    P2CardActionTriggerResponse,
)

from ..guards import AllowListGuard, DedupGuard, Guard, GuardChain, MentionGuard
from ..incoming import Delivery, Incoming
from ..interactions import InteractionBroker
from ..orchestration import Orchestrator, TurnPolicy
from ..reply import Reply
from .. import cards
from .media import LarkMediaSource, MediaSource
from .parsers import Mention, RawMessage, UnsupportedMessage, parse_message
from .reply import FeishuApi, FeishuReply

__all__ = ["FeishuChannelConfig", "FeishuChannel", "Handler"]

logger = logging.getLogger(__name__)

Handler = Callable[[Incoming, Reply], Awaitable[None]]
# 在进入编排之前处理消息（命令、审批关键词、选择题答案）。
# 返回字符串 = 已处理，用它作为回复发出；返回 None = 继续走正常流程。
PreDispatch = Callable[[Incoming], Awaitable[str | None]]
_SILENT_EVENTS = (
    "im.message.reaction.created_v1",
    "im.message.reaction.deleted_v1",
    "im.chat.member.bot.added_v1",
    "im.chat.member.bot.deleted_v1",
)


@dataclass
class FeishuChannelConfig:
    app_id: str
    app_secret: str
    allowed_senders: tuple[str, ...] = ()
    require_mention: bool = True
    # 机器人自己的 open_id：只有 @ 了它才算"叫我"。留空则启动时自动查，
    # 查不到就退化成"群里只要有人 @"——宁可多回一句，也不要该回不回。
    bot_open_id: str = ""
    ack_emoji: str = "SMILE"
    reply_text_when_unsupported: str = "这个类型的消息我还处理不了。"
    # 卡片两帧之间的最小间隔（秒）。渲染在后台跑，不影响模型吐字；
    # 调小只是让上屏更连贯，代价是更多 patch 请求。
    reply_throttle: float = 0.8
    guards: Iterable[Guard] = field(default_factory=tuple)
    policy: TurnPolicy = field(default_factory=TurnPolicy)


class FeishuChannel:
    def __init__(
        self,
        config: FeishuChannelConfig,
        handler: Handler,
        *,
        client: Any = None,
        api: FeishuApi | None = None,
        media: MediaSource | None = None,
        broker: InteractionBroker | None = None,
        pre_dispatch: PreDispatch | None = None,
    ) -> None:
        self._config = config
        self._client = client
        self._api = api
        self._media = media
        self._broker = broker or InteractionBroker()
        self._pre_dispatch = pre_dispatch
        self._loop: asyncio.AbstractEventLoop | None = None
        self._bot_open_id = config.bot_open_id
        self._orchestrator = Orchestrator(handler, config.policy)
        self._bg_tasks: set[asyncio.Task] = set()
        self._chain = GuardChain(
            [
                DedupGuard(),
                AllowListGuard(config.allowed_senders),
                MentionGuard(config.require_mention),
                *config.guards,
            ]
        )

    # ---- 启动 ----

    def run(self) -> None:
        """建立长连接并常驻。阻塞调用，Ctrl+C 退出。

        **loop 必须用 lark 自己的那一个**：`lark_oapi.ws.client` 在模块导入时就
        `loop = asyncio.get_event_loop()` 绑定了全局 loop，`start()` 全程用它驱动。
        如果这里再 `new_event_loop()` 并设为当前 loop，就会变成两个 loop——
        lark 在 A 上收消息，我们把协程丢进从不运行的 B，消息收到了也不处理。
        """
        from lark_oapi.ws import client as ws_client

        if not self._bot_open_id:
            self._bot_open_id = self._fetch_bot_open_id()

        ws = lark.ws.Client(
            self._config.app_id,
            self._config.app_secret,
            event_handler=self.build_event_handler(),
            log_level=lark.LogLevel.INFO,
        )
        self._loop = ws_client.loop
        logger.info("飞书长连接启动")
        try:
            ws.start()
        except KeyboardInterrupt:
            logger.info("收到 Ctrl+C，长连接已停止")

    def build_event_handler(self):
        """注册事件处理器。没注册的事件只要控制台订阅了就会刷 "processor not found"。"""
        builder = lark.EventDispatcherHandler.builder("", "")
        builder.register_p2_im_message_receive_v1(self._on_message_event)
        builder.register_p2_card_action_trigger(self._on_card_action)
        for event in _SILENT_EVENTS:
            register = getattr(builder, f"register_p2_{event.replace('.', '_')}", None)
            if register is not None:
                register(lambda _: None)
        return builder.build()

    # ---- 事件入口（跑在 lark 的线程里）----

    def _on_message_event(self, data: Any) -> None:
        """把事件投递成协程执行。

        回调通常在 loop 线程里触发，此时直接 create_task；
        如果回调来自别的线程（或还没跑起来），才走线程安全的投递。
        """
        loop = self._loop
        if loop is None:
            return
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is loop:
            loop.create_task(self._dispatch(data))
        else:
            asyncio.run_coroutine_threadsafe(self._dispatch(data), loop)

    async def _dispatch(self, data: Any) -> None:
        """事件入口。任何未预料的异常都必须被吃掉并留痕。

        协程是 create_task 起出来的，异常没人 await，只会以
        "Task exception was never retrieved" 的形式延迟出现——用户侧表现就是
        "消息发出去没反应"。所以这里兜一层底：记日志 + 尽量回一句。
        """
        try:
            await self._handle_event(data)
        except Exception:
            logger.exception("处理事件失败")
            try:
                raw = self._to_raw(data)
                await self._send_text(
                    raw.chat_id, "⚠️ 处理这条消息时出错了，请看服务端日志。", raw.id
                )
            except Exception:
                logger.exception("连错误提示都没发出去")

    async def _handle_event(self, data: Any) -> None:
        try:
            raw = self._to_raw(data)
        except Exception:
            logger.exception("解析消息事件失败")
            return

        if self._config.ack_emoji:
            # 表情只是"看到了"的提示，不该挡在消息处理前面（每条约 100~300ms）
            self._fire(self._ack(raw.id))

        logger.info(
            "收到消息 chat_id=%s id=%s type=%s p2p=%s mentioned=%s",
            raw.chat_id,
            raw.id,
            raw.msg_type,
            raw.is_p2p,
            raw.mentioned,
        )

        delivery = Delivery(is_p2p=raw.is_p2p, mentioned=raw.mentioned)
        try:
            incoming = await parse_message(raw, self._media_source())
        except UnsupportedMessage:
            await self._send_text(raw.chat_id, self._config.reply_text_when_unsupported, raw.id)
            return
        except Exception:
            logger.exception("消息归一化失败 message_id=%s", raw.id)
            await self._send_text(raw.chat_id, "这条消息我没能解析出来。", raw.id)
            return

        accepted = await self._chain(incoming, delivery)
        if accepted is None:
            # 责任链拦下的消息以前是彻底无声的，线上只能看到"收到消息"然后没有下文，
            # 根本分不清是没 @ 到、还是白名单挡了、还是去重。这条日志就是为此而留。
            logger.info(
                "这条不处理 chat_id=%s id=%s p2p=%s mentioned=%s（白名单/@/去重任一未过）",
                raw.chat_id,
                raw.id,
                raw.is_p2p,
                raw.mentioned,
            )
            return

        # 命令/审批/选择题答案必须在拿会话锁之前处理：
        # 否则上一轮还占着锁，"/cancel" 会先撞上"排队中"，永远取消不掉。
        if self._pre_dispatch is not None:
            handled = None
            try:
                handled = await self._pre_dispatch(accepted)
            except Exception:
                logger.exception("pre_dispatch 处理失败 chat_id=%s", accepted.chat_id)
            if handled is not None:
                if handled:
                    await self._send_text(accepted.chat_id, handled, accepted.id)
                else:
                    logger.info("前置处理返回空内容，不发回复 id=%s", accepted.id)
                return

        reply = FeishuReply(
            self._api_source(),
            accepted.chat_id,
            broker=self._broker,
            reply_to=accepted.id,
            throttle=self._config.reply_throttle,
        )
        try:
            # 串行、超时、心跳、异常收尾都在编排层完成，这里只负责接线
            await self._orchestrator.dispatch(accepted, reply)
        except asyncio.CancelledError:
            # /cancel 触发的正常中断，卡片已由编排层收尾
            logger.info("这一轮已中断 chat_id=%s", accepted.chat_id)
        finally:
            await reply.close()

    async def cancel(self, chat_id: str) -> bool:
        """中断某会话当前这一轮（供 /cancel 之类命令调用）。"""
        return await self._orchestrator.cancel(chat_id)

    def status(self, chat_id: str) -> str:
        return self._orchestrator.status(chat_id)

    def _on_card_action(self, data: Any) -> P2CardActionTriggerResponse:
        try:
            event = data.event
            value = (event.action.value if event and event.action else None) or {}
            if value.get("kind") != "answer":
                return P2CardActionTriggerResponse({})
            label = str(value.get("label") or "")
            ok = self._broker.resolve(str(value.get("token") or ""), label)
            card = (
                cards.resolved_card(f"已选择：{label}", f"→ **{label}**", "ok")
                if ok
                else cards.resolved_card("已处理过", "这轮已经结束，不用再点。", "muted")
            )
            toast = {"type": "success", "content": f"已选：{label}"} if ok else {
                "type": "info",
                "content": "这个已经处理过了",
            }
            return P2CardActionTriggerResponse(
                {"toast": toast, "card": {"type": "raw", "data": card}}
            )
        except Exception:
            logger.exception("处理卡片回调失败")
            return P2CardActionTriggerResponse({})

    # ---- 内部 ----

    def _fetch_bot_open_id(self) -> str:
        """查机器人自己的 open_id，用来判断群里 @ 的是不是它。

        不用 lark SDK 是为了能在 `run()` 里同步调用一次；查不到就返回空串，
        由 `_mentioned` 退化成"有 @ 就处理"。
        """
        import json as _json
        import urllib.request

        try:
            token_req = urllib.request.Request(
                "https://open.feishu.cn/open-apis/auth/v3/tenant_access_token/internal",
                data=_json.dumps(
                    {
                        "app_id": self._config.app_id,
                        "app_secret": self._config.app_secret,
                    }
                ).encode("utf-8"),
                headers={"Content-Type": "application/json"},
            )
            with urllib.request.urlopen(token_req, timeout=10) as resp:
                token = _json.load(resp)["tenant_access_token"]

            info_req = urllib.request.Request(
                "https://open.feishu.cn/open-apis/bot/v3/info",
                headers={"Authorization": f"Bearer {token}"},
            )
            with urllib.request.urlopen(info_req, timeout=10) as resp:
                open_id = _json.load(resp)["bot"]["open_id"]
            logger.info("机器人 open_id=%s", open_id)
            return open_id
        except Exception:
            logger.warning(
                "获取机器人 open_id 失败，群聊退化为「有 @ 就处理」", exc_info=True
            )
            return ""

    def _to_raw(self, data: Any) -> RawMessage:
        event = data.event
        message = event.message
        sender = event.sender
        is_p2p = getattr(message, "chat_type", "") == "p2p"
        content = message.content or ""
        mentions = tuple(
            Mention(
                key=getattr(m, "key", "") or "",
                open_id=getattr(getattr(m, "id", None), "open_id", "") or "",
                name=getattr(m, "name", "") or "",
            )
            for m in (getattr(message, "mentions", None) or ())
        )
        return RawMessage(
            id=message.message_id,
            chat_id=message.chat_id,
            msg_type=message.message_type or "",
            content=content,
            sender_id=getattr(sender.sender_id, "open_id", "") if sender else "",
            is_p2p=is_p2p,
            mentioned=self._mentioned(content, mentions),
            mentions=mentions,
            bot_open_id=self._bot_open_id,
        )

    def _mentioned(self, content: str, mentions: tuple[Mention, ...]) -> bool:
        """群里 @ 的是不是机器人。

        文本消息的 @ 不在 content 里——content 只有 `{"text": "@_user_1 在吗"}`
        这种占位符，真名和 open_id 在 `message.mentions`。早先只看 content 里有没有
        `<at `（富文本的写法），结果群里 @ 了也判成没 @，消息被静默丢掉。
        """
        if not mentions:
            return "<at " in content
        if not self._bot_open_id:
            return True
        return any(m.open_id == self._bot_open_id for m in mentions)

    def _media_source(self) -> MediaSource:
        if self._media is None:
            self._media = LarkMediaSource(self._client_source())
        return self._media

    def _client_source(self) -> Any:
        if self._client is None:
            self._client = lark.Client.builder().app_id(self._config.app_id).app_secret(
                self._config.app_secret
            ).build()
        return self._client

    def _api_source(self) -> FeishuApi:
        if self._api is None:
            from .api import LarkFeishuApi

            self._api = LarkFeishuApi(self._client_source())
        return self._api

    def _fire(self, coro) -> None:
        """后台跑一个不参与主流程的协程（表情、预热之类的边角料）。"""
        task = asyncio.create_task(coro)
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)

    async def _ack(self, message_id: str) -> None:
        """加个表情表示"看到了"。失败绝不影响主流程——连取 API 都可能抛。"""
        try:
            api = self._api_source()
            add = getattr(api, "add_reaction", None)
            if add is None:
                return
            await add(message_id, self._config.ack_emoji)
        except Exception:
            logger.debug("加表情失败 message_id=%s", message_id, exc_info=True)

    async def _send_text(self, chat_id: str, text: str, reply_to: str | None = None) -> None:
        try:
            await self._api_source().create_text(chat_id, text, reply_to)
        except Exception:
            logger.exception("发送提示失败 chat_id=%s", chat_id)
