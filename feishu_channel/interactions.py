"""把 `ask()` 的等待和「用户点了按钮 / 回了文字」接起来。

飞书的交互是异步回调：卡片按钮点一下会推到长连接上，跟 ask() 的协程
不在同一个调用栈里。中间需要一块状态，这就是 Broker 的全部职责。

一个会话同时只允许一个问题在等（多题由上层串行发），因此按 chat 索引
就够了；token 用于回调定位，避免同名问题串台。
"""

from __future__ import annotations

import asyncio
import secrets

__all__ = ["InteractionBroker"]


class InteractionBroker:
    def __init__(self) -> None:
        self._futures: dict[str, asyncio.Future[str]] = {}
        self._token_chat: dict[str, str] = {}
        self._chat_token: dict[str, str] = {}

    # ---- 提问方 ----

    def open(self, chat_id: str) -> str:
        """登记一个问题，返回 token。会顺手取消该会话里没结束的旧问题。"""
        self.cancel_chat(chat_id)
        token = secrets.token_urlsafe(8)
        self._futures[token] = asyncio.get_running_loop().create_future()
        self._token_chat[token] = chat_id
        self._chat_token[chat_id] = token
        return token

    async def wait(self, token: str, timeout: float) -> str:
        """等回答；超时或没人答返回空串。"""
        future = self._futures.get(token)
        if future is None:
            return ""
        try:
            return await asyncio.wait_for(asyncio.shield(future), timeout=timeout)
        except asyncio.TimeoutError:
            return ""
        finally:
            self._forget(token)

    # ---- 回复方（飞书事件回调里调用）----

    def resolve(self, token: str, value: str) -> bool:
        future = self._futures.get(token)
        if future is None or future.done():
            return False
        future.set_result(value)
        return True

    def resolve_text(self, chat_id: str, text: str) -> bool:
        """没带 token 的文字回复：落到该会话当前等待的那个问题上。"""
        token = self._chat_token.get(chat_id)
        return self.resolve(token, text) if token else False

    def has_pending(self, chat_id: str) -> bool:
        return chat_id in self._chat_token

    def pending_token(self, chat_id: str) -> str | None:
        """当前等待中的 token（供回调侧精确 resolve，也方便测试）。"""
        return self._chat_token.get(chat_id)

    def cancel_chat(self, chat_id: str) -> None:
        token = self._chat_token.get(chat_id)
        if token is None:
            return
        future = self._futures.get(token)
        if future is not None and not future.done():
            future.set_result("")
        self._forget(token)

    # ---- 内部 ----

    def _forget(self, token: str) -> None:
        self._futures.pop(token, None)
        chat_id = self._token_chat.pop(token, None)
        if chat_id and self._chat_token.get(chat_id) == token:
            self._chat_token.pop(chat_id, None)
