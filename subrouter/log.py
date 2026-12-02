"""只追加的本地消息日志（路由器的事实来源）。"""

from __future__ import annotations

import time
from typing import Iterable

from .model import Message


class MessageLog:
    """按发布顺序分配单调 ``seq`` 的内存日志。

    序号即日志偏移：第 1 条消息 ``seq=1``，与列表下标差 1。
    恢复/回放时所有条件版本边界都以该序号为坐标。
    """

    def __init__(self) -> None:
        self._messages: list[Message] = []

    def append(self, topic: str, fields: dict | None = None,
               payload: object = None, *, published_at: float | None = None) -> Message:
        msg = Message(
            seq=len(self._messages) + 1,
            topic=topic,
            fields=dict(fields or {}),
            payload=payload,
            published_at=published_at if published_at is not None else time.time(),
        )
        self._messages.append(msg)
        return msg

    def append_restored(self, message: Message) -> Message:
        """从持久化日志重建时使用：校验序号连续后追加。"""
        expected = len(self._messages) + 1
        if message.seq != expected:
            raise ValueError(
                f"restored message seq {message.seq} out of order, expected {expected}"
            )
        self._messages.append(message)
        return message

    def get(self, seq: int) -> Message | None:
        if seq < 1 or seq > len(self._messages):
            return None
        return self._messages[seq - 1]

    def tail_seq(self) -> int:
        return len(self._messages)

    def window(self, start: int, end: int | None = None) -> list[Message]:
        """返回闭区间 ``[start, end]`` 内的消息（自动裁剪到日志范围）。"""
        if end is None:
            end = len(self._messages)
        start = max(1, start)
        end = min(end, len(self._messages))
        if start > end:
            return []
        return self._messages[start - 1:end]

    def all(self) -> list[Message]:
        return list(self._messages)

    def __len__(self) -> int:
        return len(self._messages)

    def __iter__(self) -> Iterable[Message]:
        return iter(self._messages)
