"""本地传输层与可脚本化的客户端模拟。

路由器只依赖 :class:`Transport` 的 ``send(conn_id, frame)``。
默认实现 :class:`InMemoryTransport` 把帧放进每个连接的内存收件箱，
并完整记录所有实际发出的帧 —— 这就是“实际派送”的物理证据。

:class:`ScriptedClient` 在其上模拟一个真实客户端：

* 从收件箱取帧；
* 可以对某条投递回 ack；
* 可用 ``drop=...`` 脚本化“确认丢失”（ack 已在客户端发出，
  但没有到达路由器），丢失事件同时记入路由器的投递记录与事件日志。
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any, Protocol


@dataclass
class SendResult:
    ok: bool = True
    error: str = ""


class Transport(Protocol):
    def send(self, conn_id: str, frame: dict[str, Any]) -> SendResult: ...


@dataclass
class SentRecord:
    at: float
    conn_id: str
    frame: dict[str, Any]


class InMemoryTransport:
    """进程内本地传输：每连接一个收件箱 + 全局发送记录。"""

    def __init__(self, *, fail_delivery_ids: set[str] | None = None) -> None:
        self.inboxes: dict[str, list[dict[str, Any]]] = {}
        self.sent_log: list[SentRecord] = []
        #: 这些 delivery_id 的发送会被注入失败（用于重试路径测试）
        self.fail_delivery_ids: set[str] = set(fail_delivery_ids or ())

    def _inbox(self, conn_id: str) -> list[dict[str, Any]]:
        return self.inboxes.setdefault(conn_id, [])

    def send(self, conn_id: str, frame: dict[str, Any]) -> SendResult:
        did = frame.get("delivery_id")
        self.sent_log.append(SentRecord(at=time.time(), conn_id=conn_id, frame=dict(frame)))
        if did in self.fail_delivery_ids:
            return SendResult(ok=False, error=f"injected transport failure for {did}")
        self._inbox(conn_id).append(dict(frame))
        return SendResult(ok=True)

    def inbox(self, conn_id: str) -> list[dict[str, Any]]:
        return self._inbox(conn_id)

    def drain(self, conn_id: str) -> list[dict[str, Any]]:
        frames = self._inbox(conn_id)
        out = list(frames)
        frames.clear()
        return out

    def frames_for_seq(self, conn_id: str, seq: int) -> list[dict[str, Any]]:
        return [f for f in self.sent_log if f.conn_id == conn_id and f.frame.get("seq") == seq]


@dataclass
class AckAttempt:
    delivery_id: str
    at: float
    dropped: bool
    reason: str = ""


class ScriptedClient:
    """绑定到一个 Router 连接的模拟客户端，支持脚本化确认丢失。"""

    def __init__(self, router: Any, conn_id: str,
                 transport: InMemoryTransport | None = None) -> None:
        self.router = router
        self.conn_id = conn_id
        self.transport = transport or InMemoryTransport()
        # 由 router.connect 登记 transport
        router.connect(conn_id, transport=self.transport)
        self.ack_attempts: list[AckAttempt] = []
        self.received_seqs: list[int] = []
        self.seen_keys: set[tuple[str, int]] = set()
        self.duplicate_frames: list[dict[str, Any]] = []

    @property
    def inbox(self) -> list[dict[str, Any]]:
        return self.transport.inbox(self.conn_id)

    def drain(self) -> list[dict[str, Any]]:
        frames = self.transport.drain(self.conn_id)
        for frame in frames:
            key = (self.conn_id, int(frame["seq"]))
            self.received_seqs.append(int(frame["seq"]))
            if key in self.seen_keys:
                self.duplicate_frames.append(frame)
            else:
                self.seen_keys.add(key)
        return frames

    def ack(self, frame_or_delivery_id: dict[str, Any] | str, *,
            drop: bool = False, reason: str = "simulated ack loss") -> bool:
        """对一帧或一个 delivery_id 发确认。

        ``drop=True`` 时模拟确认在传输中丢失：客户端记录了尝试，
        并通知路由器“该确认丢失”，但路由器状态保持未确认。
        返回 ack 是否真正到达路由器。
        """
        if isinstance(frame_or_delivery_id, dict):
            delivery_id = str(frame_or_delivery_id["delivery_id"])
            seq = int(frame_or_delivery_id.get("seq", -1))
        else:
            delivery_id = str(frame_or_delivery_id)
            seq = -1

        attempt = AckAttempt(delivery_id=delivery_id, at=time.time(),
                             dropped=drop, reason=reason if drop else "")
        self.ack_attempts.append(attempt)

        if drop:
            self.router.record_ack_loss(
                self.conn_id, delivery_id=delivery_id,
                reason=reason, detail=f"client attempted ack for seq={seq}",
            )
            return False

        self.router.handle_ack(self.conn_id, delivery_id=delivery_id)
        return True

    def drain_and_ack(self, *, drop_delivery_ids: set[str] | None = None,
                      drop_all: bool = False) -> list[bool]:
        """取空收件箱并逐帧确认；可按 delivery_id 脚本化丢 ack。"""
        drop_ids = set(drop_delivery_ids or ())
        results: list[bool] = []
        for frame in self.drain():
            did = frame["delivery_id"]
            results.append(self.ack(frame, drop=drop_all or did in drop_ids))
        return results
