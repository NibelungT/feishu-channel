"""飞书卡片 JSON 构造：纯函数，不发请求、不依赖 lark。

单独抽出来的原因是它**可以完全离线测**——卡片结构错了是肉眼最难发现、
线上最容易翻车的一类 bug。

飞书卡片 v1 结构（config + header + elements）在本项目里已经验证可用，
这里不做 2.0 schema 的迁移。折叠面板 collapsible_panel 在 v1 里同样可用，
它是官方 v1 组件（需要飞书 V7.9+ 客户端），不必为此升级到 2.0。
"""

from __future__ import annotations

import json
from typing import Any

from .reply import Option, Question

__all__ = [
    "stream_card",
    "thinking_panel",
    "notice_card",
    "choice_card",
    "resolved_card",
    "color_for",
]

# 超过这个宽度按钮会挤成一团，选项过多时由上层降级成编号文本
MAX_BUTTONS = 4

# 飞书卡片消息的请求体上限是 30KB（超了报 230025）。这里按 28KB 规划，
# 给外层请求包装留 2KB 余量。思考窗口不按字数拍死，而是量完正文再分配。
CARD_MAX_BYTES = 28 * 1024
# 流式正文：长回答要到收尾才分片，中途先把单帧截住，否则每帧 patch 都会失败
STREAM_MAX_CHARS = 3000


def color_for(kind: str) -> str:
    """状态 → header 颜色。集中在这里，避免各处硬编码颜色名。"""
    return {
        "info": "blue",
        "ok": "green",
        "warn": "orange",
        "error": "red",
        "muted": "grey",
    }.get(kind, "blue")


def _md(content: str) -> dict[str, Any]:
    return {"tag": "div", "text": {"tag": "lark_md", "content": content}}


def _md_block(content: str) -> dict[str, Any]:
    """整块正文：用 `markdown` 元素，代码围栏、表格、列表都能渲染。

    和 `_md` 的区别是这里不做 div 包装，也就没有 lark_md 的限制——
    lark_md 不认 ``` 围栏，代码会连反引号一起原样显示。
    """
    return {"tag": "markdown", "content": content}


def _note(content: str) -> dict[str, Any]:
    return {"tag": "note", "elements": [{"tag": "plain_text", "content": content}]}


def _button(label: str, value: dict[str, Any], kind: str = "default") -> dict[str, Any]:
    return {
        "tag": "button",
        "text": {"tag": "plain_text", "content": label},
        "type": kind,
        "value": value,
    }


def _card(title: str, elements: list[dict[str, Any]], color: str = "blue") -> dict[str, Any]:
    """建卡片。`title` 为空时不带 header——正文回答用这种，看起来就是普通消息，
    而不是顶着一条彩色标题栏（深色模式下会变成一大块蓝底）。"""
    card: dict[str, Any] = {
        "config": {"wide_screen_mode": True, "update_multi": True},
        "elements": elements,
    }
    if title.strip():
        card["header"] = {
            "template": color,
            "title": {"tag": "plain_text", "content": title},
        }
    return card


def _json_bytes(obj: Any) -> int:
    """按实际发出去的序列化方式算字节数（中文不转义，3 字节/字）。"""
    return len(json.dumps(obj, ensure_ascii=False).encode("utf-8"))


def _tail_bytes(text: str, budget: int) -> tuple[str, int]:
    """按**字节**预算截尾，返回 (展示内容, 被省略的字数)。

    留尾不留头是因为思考链路越往后越接近结论，开头"我先看看…"信息量低。

    不能用字数估：中文 3 字节/字，再叠加换行、引号的 JSON 转义，按字数算
    很容易估多或估少。这里直接裁 UTF-8 字节，切口落在多字节字符中间就丢掉
    残片；省略提示自身也占预算，所以迭代两次把账算平。
    """
    if budget <= 0:
        return "", len(text)
    data = text.encode("utf-8")
    if len(data) <= budget:
        return text, 0

    room = budget
    for _ in range(4):
        tail = (data[len(data) - room :] if room > 0 else b"").decode(
            "utf-8", errors="ignore"
        )
        prefix = f"…（前面 {len(text) - len(tail):,} 字已省略）…\n\n"
        new_room = budget - len(prefix.encode("utf-8"))
        if new_room == room:
            break
        room = max(0, new_room)

    tail = (data[len(data) - room :] if room > 0 else b"").decode(
        "utf-8", errors="ignore"
    )
    if not tail:
        return "", len(text)
    dropped = len(text) - len(tail)
    return f"…（前面 {dropped:,} 字已省略）…\n\n{tail}", dropped


def thinking_panel(
    text: str, open_: bool = False, rounds: int = 1, *, budget: int | None = None
) -> dict[str, Any]:
    """折叠面板：把模型的思考链路收在正文上方，默认收起。

    用官方 v1 组件 collapsible_panel（飞书 V7.9+ 客户端支持）。标题只留状态和字数，
    展开后才看得到内容——否则一张卡片会被几千字思考撑爆，回答反而要往下翻。

    `budget` 是可给内容用的字节数（由 stream_card 量完正文后算出来）；
    不传则用卡片上限的一半兜底，方便单独调用。
    """
    content, dropped = _tail_bytes(
        text, budget if budget is not None else CARD_MAX_BYTES // 2
    )
    title = f"**{'思考中' if open_ else '已思考'}**"
    if rounds > 1:
        title += f" · {rounds} 轮"
    title += f" · {len(text):,} 字"
    if dropped:
        # 这里的字数是「这一轮总共想了多少」，不是「卡片里装了多少」。
        # 不写清楚的话，看到「15,042 字」会以为展开就能看全，实际只有末尾一段。
        title += f"（展开见末尾 {len(text) - dropped:,} 字）"
    return {
        "tag": "collapsible_panel",
        "expanded": False,
        "header": {
            "title": {"tag": "markdown", "content": title},
            "vertical_align": "center",
            "icon": {
                "tag": "standard_icon",
                "token": "down-small-ccm_outlined",
                "color": "grey",
                "size": "16px 16px",
            },
            "icon_position": "right",
            "icon_expanded_angle": -180,
        },
        "border": {"color": "grey", "corner_radius": "5px"},
        "vertical_spacing": "4px",
        "padding": "8px 8px 8px 8px",
        "elements": [{"tag": "markdown", "content": content}],
    }


def stream_card(
    text: str,
    title: str = "",
    *,
    thinking: str = "",
    thinking_open: bool = False,
    thinking_rounds: int = 0,
    final: bool = False,
) -> dict[str, Any]:
    """流式输出用的卡片：思考面板（可选）+ 一段 markdown，反复 patch。

    `final=True` 是收尾帧，正文已经按分片规则处理过，不再截断。
    """
    body = text or "…"
    if not final and len(body) > STREAM_MAX_CHARS:
        body = f"{body[:STREAM_MAX_CHARS]}\n\n…（还在输出）"
    body_el = _md_block(body)
    if not thinking.strip():
        return _card(title, [body_el], "blue")

    # 先用一个空面板量出「卡片骨架 + 正文 + 面板结构」占多少字节，
    # 剩下的全部给思考内容：正文短就多放，正文长就自动让步。
    # 不再用「1600 字」这种拍出来的数字——30KB 其实能装九千汉字。
    skeleton = _card(
        title,
        [thinking_panel("", thinking_open, max(1, thinking_rounds)), body_el],
        "blue",
    )
    budget = CARD_MAX_BYTES - _json_bytes(skeleton)
    if budget <= 256:
        # 正文自己就把预算吃光了（极少见）：宁可不显示思考，也别让整条发不出去
        return _card(title, [body_el], "blue")
    panel = thinking_panel(thinking, thinking_open, max(1, thinking_rounds), budget=budget)
    return _card(title, [panel, body_el], "blue")


def notice_card(text: str, title: str = "提示", kind: str = "info") -> dict[str, Any]:
    """纯提示卡片（失败、不支持等）。"""
    return _card(title, [_md(text)], color_for(kind))


def choice_card(question: Question, token: str) -> dict[str, Any]:
    """选择题卡片：每个选项一个按钮，点了带回 token。

    不叫「审批卡」是因为包里没有审批概念——同意/拒绝也是一个两选项的 Question。
    """
    elements: list[dict[str, Any]] = []
    header = question.header.strip()
    body = f"**{header}**\n{question.text}" if header else question.text
    elements.append(_md(body))

    described = [o for o in question.options if o.description.strip()]
    if described:
        elements.append(_md("\n".join(f"- **{o.label}**：{o.description}" for o in described)))

    shown = question.options[:MAX_BUTTONS]
    if shown:
        elements.append(
            {
                "tag": "action",
                "actions": [
                    _button(
                        o.label,
                        {"kind": "answer", "token": token, "label": o.label},
                        "primary" if i == 0 else "default",
                    )
                    for i, o in enumerate(shown)
                ],
            }
        )

    hint = "也可以直接回复序号或文字"
    if question.multi_select:
        hint = "可多选：回复序号，如 1,3"
    elements.append(_note(f"{hint}；{int(question.timeout)} 秒内有效"))
    return _card("需要你确认", elements, "blue")


def resolved_card(title: str, detail: str = "", kind: str = "ok") -> dict[str, Any]:
    """处理完后原地替换的卡片：没有按钮，避免看起来还挂着待办。"""
    elements = [_md(detail)] if detail.strip() else []
    return _card(title, elements, color_for(kind))


def needs_buttons(question: Question) -> bool:
    """选项是否适合用按钮呈现（数量和是否多选共同决定）。"""
    return bool(question.options) and not question.multi_select and len(question.options) <= MAX_BUTTONS


def fallback_text(question: Question) -> str:
    """选项过多或多选时退回的编号文本。"""
    lines = []
    if question.header.strip():
        lines.append(f"【{question.header.strip()}】")
    lines.append(question.text)
    if question.options:
        lines.append("")
        for i, option in enumerate(question.options, 1):
            suffix = f" — {option.description}" if option.description else ""
            lines.append(f"{i}. {option.label}{suffix}")
    lines.append("")
    lines.append(
        "可多选：回复序号（如 1,3）" if question.multi_select else "回复序号或选项名"
    )
    lines.append(f"（{int(question.timeout)} 秒内没回复，这轮就放弃）")
    return "\n".join(lines)
