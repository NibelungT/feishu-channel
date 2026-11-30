"""渠道无关的入站消息模型。

飞书的各种 msg_type（text/post/image/file/merge_forward）在适配层被归一成
`Incoming`，业务代码从此不再接触 `message.content`、`image_key` 这类字段。

这里的对象全部是 frozen 的：handler 拿到后只能读，改不动。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping

__all__ = [
    "Sender",
    "Image",
    "File",
    "ForwardLine",
    "ForwardedChat",
    "Incoming",
    "Delivery",
]


@dataclass(frozen=True, slots=True)
class Delivery:
    """投递上下文：决定这条消息该不该处理，与消息内容无关。

    单独放一个对象，是为了让责任链的判定（私聊？@了没？）不必挤进 Incoming。
    """

    is_p2p: bool = False
    mentioned: bool = False


@dataclass(frozen=True, slots=True)
class Sender:
    """发送者。name 为空时用 id 前 8 位兜底，保证回复里能对应到人。"""

    id: str
    name: str = ""

    def display(self) -> str:
        return self.name or (self.id[:8] if self.id else "未知")


@dataclass(frozen=True, slots=True)
class Image:
    """一张已下载的图片。caption 用于转发记录里和 [图片#N] 占位对应。"""

    data: bytes
    media_type: str = "image/png"
    caption: str = ""

    @property
    def size_kb(self) -> int:
        return len(self.data) // 1024


@dataclass(frozen=True, slots=True)
class File:
    """一个已下载的文件。

    是否文本由内容自己说话：`as_text()` 遇到二进制（含 NUL 字节）返回空串，
    这样上层不用靠扩展名猜类型——`.log` 也可能是二进制，`.txt` 也有 GBK 编码。
    """

    name: str
    data: bytes

    @property
    def size_kb(self) -> int:
        return len(self.data) // 1024

    @property
    def size_label(self) -> str:
        """小于 1KB 时显示字节，否则显示 KB——日志文件常小于 1KB，报 0KB 会误导。"""
        size = len(self.data)
        return f"{size}B" if size < 1024 else f"{size // 1024}KB"

    def as_text(self, limit: int = 20000) -> str:
        """取出文本内容，供拼进 prompt；二进制返回空串。"""
        if not self.data:
            return ""
        if b"\x00" in self.data[:8192]:
            return ""          # 二进制，别硬解
        text = ""
        for encoding in ("utf-8", "gb18030"):
            try:
                text = self.data.decode(encoding)
                break
            except UnicodeDecodeError:
                continue
        else:
            text = self.data.decode("utf-8", errors="replace")
        text = text.strip()
        if len(text) > limit:
            return text[:limit] + f"\n…（文件较长，已截断到 {limit} 字）"
        return text


@dataclass(frozen=True, slots=True)
class ForwardLine:
    """合并转发里的一条子消息。图片等非文本内容已压成 [图片] 之类的占位。"""

    time: str
    sender: str
    text: str

    def render(self) -> str:
        return f"[{self.time}] {self.sender}：{self.text}"


@dataclass(frozen=True, slots=True)
class ForwardedChat:
    """一段被合并转发的聊天记录。"""

    lines: tuple[ForwardLine, ...]
    images: tuple[Image, ...] = ()

    def __len__(self) -> int:
        return len(self.lines)

    def render(self, limit: int = 8000) -> str:
        """拼成纯文本，超过 limit 截断并标注，避免把上下文撑爆。"""
        out: list[str] = []
        total = 0
        for line in self.lines:
            text = line.render()
            if total + len(text) > limit:
                out.append("……（记录较长，后面已截断）")
                break
            out.append(text)
            total += len(text)
        return "\n".join(out)


@dataclass(frozen=True, slots=True)
class Incoming:
    """一条归一化后的入站消息。

    四种形态互斥地落在不同字段上，handler 用 `if msg.file:` 判断即可，
    不需要 isinstance，也不需要知道飞书的消息类型枚举。
    """

    id: str
    chat_id: str
    sender: Sender
    text: str = ""
    images: tuple[Image, ...] = ()
    file: File | None = None
    forward: ForwardedChat | None = None
    raw: Mapping[str, Any] = field(default_factory=dict, repr=False, compare=False)

    @property
    def has_media(self) -> bool:
        return bool(self.images or self.file or self.forward)

    def prompt(self) -> str:
        """给 Agent 的默认文本表示：发送者 + 附件说明 + 正文。

        放在模型上而不是 handler 里，是为了避免每个实现各拼一遍、格式还不一致。
        """
        parts: list[str] = [f"[发送者: {self.sender.display()}]"]
        if self.file is not None:
            parts.append(f"[文件: {self.file.name}（{self.file.size_label}）]")
        if self.forward is not None:
            parts.append(f"[转发了一段聊天记录，共 {len(self.forward)} 条]")
        body = self.text.strip()
        if self.forward is not None:
            body = self.forward.render()
            if self.forward.images:
                body += (
                    f"\n\n（记录里的 [图片#N] 按顺序对应随附的第 N 张图，"
                    f"共 {len(self.forward.images)} 张）"
                )
        if body:
            parts.append(body)
        if self.file is not None:
            content = self.file.as_text()
            if content:
                # 文本文件直接把内容带上：排查问题时日志正文比文件名有用得多
                parts.append(f"--- {self.file.name} 内容 ---\n{content}")
            else:
                parts.append("（这个文件不是文本或无法解码，内容未附带）")
        return "\n".join(parts)

    def attachments(self) -> tuple[Image, ...]:
        """需要一起送进模型的所有图片（正文图 + 转发图，按顺序）。"""
        if self.forward is not None:
            return tuple(self.images) + tuple(self.forward.images)
        return tuple(self.images)
