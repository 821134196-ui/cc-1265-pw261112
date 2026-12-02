"""本地订阅路由器核心。

语义总览（与需求逐条对应）：

1. 一个 :class:`Connection` 上可挂任意多个**条件组**（``add_group``），
   条件之间允许重叠；
2. 匹配以 ``(conn_id, seq)`` 为去重锚点：一条消息即使命中 N 个组，
   也只生成一条 :class:`DeliveryRecord`、只派发一帧，
   但记录里保留全部组的匹配证据；
3. 每个条件组维护**只追加的版本时间线**，修改条件时以日志尾序号为
   边界：边界之前的历史回放用旧版本，边界之后的新消息用新版本
   （见 :meth:`GroupState.version_for_seq`）；
4. 暂停期间路由器不做增量派发；``resume`` 触发 :meth:`recover`，
   从 ``min(扫描位点, 最早未确认投递序号)`` 重放整个窗口：
   未扫描的消息按版本时间线判定，已发出但确认丢失的投递
   追加新的派送尝试（at-least-once），已确认的不重复派送；
5. :meth:`trace` 把“逐组匹配证据 -> 去重决策 -> 派送尝试 ->
   回执/丢确认”串成一条可查询的完整链路。
"""

from __future__ import annotations

import functools
import threading
import time
from dataclasses import dataclass
from typing import Any

from .journal import EventJournal
from .log import MessageLog
from .model import (
    AckLoss,
    Attempt,
    Connection,
    DeliveryRecord,
    DeliveryStatus,
    GroupEvidence,
    GroupState,
    Receipt,
)
from .predicate import compile_condition
from .trace import build_trace
from .transport import InMemoryTransport


def _synchronized(fn):
    """让公共方法在路由器级可重入锁内执行（TCP 前端多线程安全）。"""

    @functools.wraps(fn)
    def wrapper(self: "Router", *args: Any, **kwargs: Any) -> Any:
        with self._lock:
            return fn(self, *args, **kwargs)

    return wrapper


@dataclass
class RecoveryReport:
    conn_id: str
    from_seq: int
    to_seq: int
    scanned: int
    dispatched: int
    redelivered: int
    created: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "conn_id": self.conn_id,
            "from_seq": self.from_seq,
            "to_seq": self.to_seq,
            "scanned": self.scanned,
            "dispatched": self.dispatched,
            "redelivered": self.redelivered,
            "created": self.created,
        }


class Router:
    def __init__(self, journal: EventJournal | None = None) -> None:
        self.log = MessageLog()
        # 注意：不能写 ``journal or EventJournal()`` —— EventJournal 定义了
        # __len__，空日志在布尔上下文里为 False，会把传入的持久化 journal 丢掉。
        self.journal = journal if journal is not None else EventJournal()
        self.connections: dict[str, Connection] = {}
        self._ack_seq = 0
        self._lock = threading.RLock()

    # ------------------------------------------------------------------
    # 连接管理
    # ------------------------------------------------------------------

    @_synchronized
    def connect(self, conn_id: str, transport: Any | None = None, *,
                start_seq: int = 1, replay: bool = True) -> Connection:
        """建立一个本地连接并登记传输层。

        ``replay=True``（默认）时立即回放 ``[start_seq, 当前日志尾]``
        的历史消息；新连接在空日志上建立时无副作用。
        """
        if conn_id in self.connections:
            raise KeyError(f"connection already exists: {conn_id}（如需重连请用新 id 或先 close）")
        conn = Connection(
            conn_id=conn_id,
            transport=transport or InMemoryTransport(),
            state="active",
            start_seq=start_seq,
            scan_pos=max(1, start_seq),
        )
        self.connections[conn_id] = conn
        self.journal.record(
            "connection.opened", conn_id=conn_id,
            data={"start_seq": start_seq, "replay": replay,
                  "transport": type(conn.transport).__name__},
        )

        tail = self.log.tail_seq()
        if replay and start_seq <= tail:
            self._scan(conn, start_seq, tail, reason="subscribe-replay")
            self._pump_pending(conn)
            conn.scan_pos = tail + 1
            self._cursor_advance(conn)
        else:
            # 不回放历史：增量位点直接放到日志尾之后
            conn.scan_pos = tail + 1
            self._cursor_advance(conn)
        return conn

    @_synchronized
    def close(self, conn_id: str) -> None:
        conn = self._get(conn_id)
        conn.state = "closed"
        self.journal.record("connection.closed", conn_id=conn_id)

    @_synchronized
    def attach_transport(self, conn_id: str, transport: Any) -> None:
        """替换连接的传输层（进程重启恢复后挂接新的内存收件箱）。"""
        conn = self._get(conn_id)
        conn.transport = transport

    def _get(self, conn_id: str) -> Connection:
        if conn_id not in self.connections:
            raise KeyError(f"unknown connection: {conn_id}")
        return self.connections[conn_id]

    # ------------------------------------------------------------------
    # 条件组管理（重叠条件 + 版本时间线）
    # ------------------------------------------------------------------

    @_synchronized
    def add_group(self, conn_id: str, group_id: str, spec: Any, *,
                  note: str = "") -> GroupState:
        """在连接上订阅一个条件组。同 id 的活动组已存在时应改用 update_group。"""
        conn = self._get(conn_id)
        if group_id in conn.groups and conn.groups[group_id].active:
            raise ValueError(f"group {group_id!r} already active on {conn_id}；请使用 update_group")
        tail = self.log.tail_seq()
        if group_id in conn.groups:
            # 删除后重新加入：在原时间线后追加新版本并重新激活
            gs = conn.groups[group_id]
            version = gs.add_version(spec, installed_seq=tail, note=note)
            gs.active = True
            self.journal.record(
                "group.added", conn_id=conn_id, group_id=group_id,
                data={"reactivated": True, "version": version.version_info()},
            )
        else:
            gs = GroupState(group_id=group_id)
            version = gs.add_version(spec, installed_seq=tail, note=note)
            conn.groups[group_id] = gs
            self.journal.record(
                "group.added", conn_id=conn_id, group_id=group_id,
                data={"reactivated": False, "version": version.version_info()},
            )
        return gs

    @_synchronized
    def update_group(self, conn_id: str, group_id: str, spec: Any, *,
                     note: str = "") -> GroupState:
        """修改条件：旧版本保留并继续管辖边界之前的历史序号。"""
        conn = self._get(conn_id)
        gs = conn.groups.get(group_id)
        if gs is None or not gs.active:
            raise KeyError(f"active group {group_id!r} not found on {conn_id}")
        tail = self.log.tail_seq()
        old_rev = gs.current.rev
        version = gs.add_version(spec, installed_seq=tail, note=note)
        self.journal.record(
            "group.updated", conn_id=conn_id, group_id=group_id,
            seq=tail,
            data={
                "old_rev": old_rev,
                "cutoff_seq": tail,          # seq <= cutoff 仍走旧条件
                "since_seq": version.since_seq,  # seq >= since 走新条件
                "version": version.version_info(),
            },
        )
        return gs

    @_synchronized
    def remove_group(self, conn_id: str, group_id: str) -> GroupState:
        """删除一个重叠条件组。

        只把该组从“当前判定”中摘除；版本时间线与历史投递证据保留，
        其它条件组及其已产生的投递不受影响（删除回归的核心保证）。
        """
        conn = self._get(conn_id)
        gs = conn.groups.get(group_id)
        if gs is None:
            raise KeyError(f"group {group_id!r} not found on {conn_id}")
        gs.active = False
        self.journal.record(
            "group.removed", conn_id=conn_id, group_id=group_id,
            data={"rev": gs.current.rev, "tail_seq": self.log.tail_seq()},
        )
        return gs

    @_synchronized
    def groups(self, conn_id: str) -> dict[str, GroupState]:
        return self._get(conn_id).groups

    # ------------------------------------------------------------------
    # 暂停 / 恢复（窗口重放）
    # ------------------------------------------------------------------

    @_synchronized
    def pause(self, conn_id: str) -> None:
        conn = self._get(conn_id)
        conn.state = "paused"
        self.journal.record("connection.paused", conn_id=conn_id,
                           data={"scan_pos": conn.scan_pos, "tail": self.log.tail_seq()})

    @_synchronized
    def resume(self, conn_id: str) -> RecoveryReport:
        conn = self._get(conn_id)
        conn.state = "active"
        self.journal.record("connection.resumed", conn_id=conn_id,
                            data={"scan_pos": conn.scan_pos, "tail": self.log.tail_seq()})
        return self.recover(conn_id)

    def recovery_window_start(self, conn: Connection) -> int:
        """恢复重放窗口起点。

        取增量扫描位点与“最早未确认投递”序号的较小值：
        既覆盖暂停期间从未扫描的新消息，也覆盖已派送但确认丢失的窗口。
        """
        starts = [conn.scan_pos]
        starts.extend(d.seq for d in conn.deliveries.values()
                       if d.status != DeliveryStatus.ACKED)
        return max(1, min(starts))

    @_synchronized
    def recover(self, conn_id: str) -> RecoveryReport:
        """重放对应窗口并重新派送所有未确认投递（幂等、按 seq 有序）。"""
        conn = self._get(conn_id)
        tail = self.log.tail_seq()
        start = self.recovery_window_start(conn)
        unacked_before = sum(
            1 for d in conn.deliveries.values() if d.status != DeliveryStatus.ACKED
        )
        self.journal.record(
            "recovery.started", conn_id=conn_id, seq=start,
            data={"from_seq": start, "to_seq": tail, "unacked_records": unacked_before,
                  "state": conn.state},
        )

        existed = set(conn.deliveries.keys())
        touched = self._scan(conn, start, tail, reason="recovery")
        created = sum(1 for rec in touched if rec.seq not in existed)

        dispatched = 0
        redelivered = 0
        if conn.state == "active":
            for rec in sorted(conn.deliveries.values(), key=lambda d: d.seq):
                if rec.status == DeliveryStatus.ACKED:
                    continue
                is_redelivery = len(rec.attempts) > 0
                if self._dispatch(conn, rec):
                    dispatched += 1
                    if is_redelivery:
                        redelivered += 1

        conn.scan_pos = max(conn.scan_pos, tail + 1)
        self._cursor_advance(conn)
        report = RecoveryReport(
            conn_id=conn_id, from_seq=start, to_seq=tail,
            scanned=len(self.log.window(start, tail)),
            dispatched=dispatched, redelivered=redelivered, created=created,
        )
        self.journal.record("recovery.finished", conn_id=conn_id, seq=report.from_seq,
                            data=report.to_dict())
        return report

    # ------------------------------------------------------------------
    # 消息发布与扫描
    # ------------------------------------------------------------------

    @_synchronized
    def publish(self, topic: str, fields: dict[str, Any] | None = None,
                payload: Any = None) -> Any:
        """发布一条消息到本地日志，并对所有活动连接做增量判定与派送。"""
        msg = self.log.append(topic, fields=fields, payload=payload)
        self.journal.record(
            "message.published", seq=msg.seq,
            data={"topic": topic, "fields": _json_safe(fields or {}),
                  "payload": _json_safe(payload)},
        )
        for conn in list(self.connections.values()):
            if conn.state != "active":
                continue
            self._scan(conn, conn.scan_pos, msg.seq, reason="live")
            conn.scan_pos = msg.seq + 1
            self._cursor_advance(conn)
            self._pump_pending(conn)
        return msg

    def _cursor_advance(self, conn: Connection) -> None:
        self.journal.record("cursor.advance", conn_id=conn.conn_id,
                            data={"scan_pos": conn.scan_pos})

    def _evaluate(self, conn: Connection, msg: Any, reason: str) -> list[GroupEvidence]:
        """对一条消息、该连接当前所有**活动**条件组做版本感知求值。"""
        evals: list[GroupEvidence] = []
        for group_id, gs in conn.groups.items():
            if not gs.active:
                continue
            version = gs.version_for_seq(msg.seq)
            result = version.predicate.evaluate(msg)
            evidence = GroupEvidence(
                group_id=group_id,
                rev=version.rev,
                since_seq=version.since_seq,
                installed_seq=version.installed_seq,
                description=result.description or version.description,
                matched=result.matched,
                clauses=[c.to_dict() for c in result.clauses],
                active=True,
            )
            evals.append(evidence)
            self.journal.record(
                "evaluation", conn_id=conn.conn_id, group_id=group_id, seq=msg.seq,
                data={
                    "reason": reason,
                    "rev": version.rev,
                    "since_seq": version.since_seq,
                    "matched": result.matched,
                    "description": evidence.description,
                    "clauses": evidence.clauses,
                },
            )
        return evals

    def _scan(self, conn: Connection, start: int, end: int, reason: str) -> list[DeliveryRecord]:
        """扫描日志区间，按版本时间线匹配并 upsert 投递记录（不直接派发）。"""
        if start > end:
            return []
        touched: list[DeliveryRecord] = []
        for msg in self.log.window(start, end):
            evals = self._evaluate(conn, msg, reason)
            matched = [e for e in evals if e.matched]
            if not matched:
                continue

            rec = conn.deliveries.get(msg.seq)
            if rec is None:
                delivery_id = f"{conn.conn_id}#{msg.seq}"
                rec = DeliveryRecord(
                    delivery_id=delivery_id,
                    conn_id=conn.conn_id,
                    seq=msg.seq,
                    evaluations=evals,
                    status=DeliveryStatus.PENDING,
                )
                conn.deliveries[msg.seq] = rec
                self.journal.record(
                    "delivery.created", conn_id=conn.conn_id, seq=msg.seq,
                    data={
                        "delivery_id": delivery_id,
                        "reason": reason,
                        "matched_groups": [
                            {"group_id": e.group_id, "rev": e.rev,
                             "description": e.description}
                            for e in matched
                        ],
                        "match_group_count": len(matched),
                        "evaluations": [e.to_dict() for e in evals],
                    },
                )
            else:
                rec.eval_runs.append({
                    "at": time.time(), "reason": reason,
                    "matched_group_ids": [e.group_id for e in matched],
                })
            touched.append(rec)
        return touched

    def _pump_pending(self, conn: Connection) -> None:
        """把所有 PENDING 投递按 seq 顺序交给传输层。"""
        if conn.state != "active":
            return
        for rec in sorted(conn.deliveries.values(), key=lambda d: d.seq):
            if rec.status == DeliveryStatus.PENDING:
                self._dispatch(conn, rec)

    def _build_frame(self, conn: Connection, rec: DeliveryRecord) -> dict[str, Any]:
        msg = self.log.get(rec.seq)
        return {
            "type": "delivery",
            "delivery_id": rec.delivery_id,
            "conn_id": conn.conn_id,
            "seq": rec.seq,
            "topic": msg.topic if msg else None,
            "fields": dict(msg.fields) if msg else {},
            "payload": msg.payload if msg else None,
            "attempt": len(rec.attempts) + 1,
            "dedup_key": f"{conn.conn_id}:{rec.seq}",
            "match_group_count": len(rec.matched_evaluations),
            "matched_group_ids": rec.matched_group_ids,
            "matched_groups": [e.to_dict() for e in rec.matched_evaluations],
        }

    def _dispatch(self, conn: Connection, rec: DeliveryRecord) -> bool:
        """执行一次实际派送尝试并记录证据。"""
        attempt_no = len(rec.attempts) + 1
        frame = self._build_frame(conn, rec)
        ok, error = True, ""
        try:
            result = conn.transport.send(conn.conn_id, frame)
            if hasattr(result, "ok"):
                ok = bool(result.ok)
                error = getattr(result, "error", "") or ""
            elif isinstance(result, dict):
                ok = bool(result.get("ok", True))
                error = str(result.get("error", ""))
        except Exception as exc:  # 传输层异常 -> 失败可重试
            ok, error = False, repr(exc)

        at = time.time()
        if ok:
            rec.attempts.append(Attempt(no=attempt_no, at=at, outcome="sent",
                                        detail="", frame=frame))
            rec.status = DeliveryStatus.SENT
            self.journal.record(
                "delivery.attempted", conn_id=conn.conn_id, seq=rec.seq,
                data={"delivery_id": rec.delivery_id, "attempt_no": attempt_no,
                      "outcome": "sent", "matched_group_ids": rec.matched_group_ids},
            )
        else:
            rec.attempts.append(Attempt(no=attempt_no, at=at, outcome="error",
                                        detail=error, frame=frame))
            rec.status = DeliveryStatus.FAILED
            self.journal.record(
                "delivery.attempted", conn_id=conn.conn_id, seq=rec.seq,
                data={"delivery_id": rec.delivery_id, "attempt_no": attempt_no,
                      "outcome": "error", "detail": error},
            )
        rec.updated_at = at
        return ok

    # ------------------------------------------------------------------
    # 回执与确认丢失
    # ------------------------------------------------------------------

    def _find_record(self, conn: Connection, *, delivery_id: str | None,
                     seq: int | None) -> DeliveryRecord:
        if delivery_id is not None:
            for rec in conn.deliveries.values():
                if rec.delivery_id == delivery_id:
                    return rec
        if seq is not None:
            rec = conn.deliveries.get(int(seq))
            if rec is not None:
                return rec
        raise KeyError(
            f"unknown delivery: conn={conn.conn_id} delivery_id={delivery_id} seq={seq}"
        )

    @_synchronized
    def handle_ack(self, conn_id: str, *, delivery_id: str | None = None,
                   seq: int | None = None, ack_id: str | None = None
                   ) -> tuple[DeliveryRecord, bool]:
        """处理客户端回执。返回 (投递记录, 是否重复回执)。"""
        conn = self._get(conn_id)
        rec = self._find_record(conn, delivery_id=delivery_id, seq=seq)
        if rec.status == DeliveryStatus.ACKED:
            self.journal.record("ack.duplicate", conn_id=conn_id, seq=rec.seq,
                                data={"delivery_id": rec.delivery_id})
            return rec, True
        self._ack_seq += 1
        ack_id = ack_id or f"ack-{conn_id}-{rec.seq}-{self._ack_seq}"
        rec.receipt = Receipt(
            ack_id=ack_id, at=time.time(),
            via="router.handle_ack", attempt_no=len(rec.attempts),
        )
        rec.status = DeliveryStatus.ACKED
        rec.updated_at = time.time()
        conn.acked_seqs.add(rec.seq)
        self.journal.record(
            "ack.received", conn_id=conn_id, seq=rec.seq,
            data={"delivery_id": rec.delivery_id, "ack_id": ack_id,
                  "attempt_no": len(rec.attempts)},
        )
        return rec, False

    @_synchronized
    def record_ack_loss(self, conn_id: str, *, delivery_id: str | None = None,
                        seq: int | None = None, reason: str = "ack lost in transit",
                        detail: str = "") -> AckLoss:
        """登记一次“客户端已确认但路由器未收到”的丢失。

        路由器侧投递状态保持 ``SENT``，因此恢复窗口会重放它。
        """
        conn = self._get(conn_id)
        rec = self._find_record(conn, delivery_id=delivery_id, seq=seq)
        loss = AckLoss(at=time.time(), reason=reason, detail=detail)
        rec.ack_losses.append(loss)
        rec.updated_at = time.time()
        self.journal.record(
            "ack.lost", conn_id=conn_id, seq=rec.seq,
            data={"delivery_id": rec.delivery_id, "reason": reason,
                  "detail": detail, "at": loss.at},
        )
        return loss

    # ------------------------------------------------------------------
    # 查询
    # ------------------------------------------------------------------

    @_synchronized
    def trace(self, conn_id: str, seq: int):
        """返回某连接某条消息“证据 -> 去重 -> 派送 -> 回执”的完整链路。"""
        return build_trace(self, conn_id, seq)

    @_synchronized
    def list_deliveries(self, conn_id: str, *, status: DeliveryStatus | str | None = None
                        ) -> list[DeliveryRecord]:
        conn = self._get(conn_id)
        out = list(conn.deliveries.values())
        if status is not None:
            wanted = status.value if isinstance(status, DeliveryStatus) else str(status)
            out = [d for d in out if d.status.value == wanted]
        return sorted(out, key=lambda d: d.seq)

    @_synchronized
    def inbox_frames(self, conn_id: str) -> list[dict[str, Any]]:
        conn = self._get(conn_id)
        transport = conn.transport
        if isinstance(transport, InMemoryTransport):
            return list(transport.inbox(conn_id))
        raise TypeError("current transport is not InMemoryTransport; inspect it directly")

    # ------------------------------------------------------------------
    # 从 JSONL 事件日志重建（进程重启恢复）
    # ------------------------------------------------------------------

    @_synchronized
    def restore_from_journal(self) -> dict[str, int]:
        """把 ``self.journal`` 中已有事件折叠回路由器状态。

        用于“本地进程重启后恢复”：消息日志、连接、条件版本时间线、
        投递台账、尝试、回执与丢确认记录全部重建；之后调用
        :meth:`resume` 即可重放仍未确认的窗口。
        """
        restored_msgs = 0
        for ev in self.journal.events:
            if ev.kind == "message.published":
                msg = self.log.append(
                    ev.data.get("topic", "?"),
                    fields=ev.data.get("fields") or {},
                    payload=ev.data.get("payload"),
                    published_at=ev.at,
                )
                # append 会按顺序分配 seq；校验与事件 seq 一致
                if msg.seq != ev.seq:
                    raise RuntimeError(
                        f"journal seq mismatch: event={ev.seq} log={msg.seq}"
                    )
                restored_msgs += 1

        for ev in self.journal.events:
            if ev.kind == "connection.opened":
                conn = Connection(
                    conn_id=ev.conn_id or "?",
                    transport=InMemoryTransport(),
                    state="active",
                    start_seq=int(ev.data.get("start_seq", 1)),
                    scan_pos=int(ev.data.get("start_seq", 1)),
                    created_at=ev.at,
                )
                self.connections[conn.conn_id] = conn
            elif ev.kind == "cursor.advance" and ev.conn_id in self.connections:
                self.connections[ev.conn_id].scan_pos = int(ev.data["scan_pos"])
            elif ev.kind == "connection.paused" and ev.conn_id in self.connections:
                self.connections[ev.conn_id].state = "paused"
            elif ev.kind == "connection.resumed" and ev.conn_id in self.connections:
                self.connections[ev.conn_id].state = "active"
            elif ev.kind == "connection.closed" and ev.conn_id in self.connections:
                self.connections[ev.conn_id].state = "closed"
            elif ev.kind in ("group.added", "group.updated") and ev.conn_id in self.connections:
                conn = self.connections[ev.conn_id]
                gid = ev.group_id or "?"
                gs = conn.groups.get(gid)
                if gs is None:
                    gs = GroupState(group_id=gid, created_at=ev.at)
                    conn.groups[gid] = gs
                vd = ev.data["version"]
                gs.versions.append(_version_from_dict(vd))
                gs.active = True
            elif ev.kind == "group.removed" and ev.conn_id in self.connections:
                gs = self.connections[ev.conn_id].groups.get(ev.group_id or "")
                if gs is not None:
                    gs.active = False
            elif ev.kind == "delivery.created" and ev.conn_id in self.connections:
                conn = self.connections[ev.conn_id]
                seq = int(ev.seq)
                if seq in conn.deliveries:
                    continue
                evals = [GroupEvidence(**e) for e in ev.data.get("evaluations", [])]
                rec = DeliveryRecord(
                    delivery_id=ev.data["delivery_id"], conn_id=ev.conn_id, seq=seq,
                    evaluations=evals, status=DeliveryStatus.PENDING, created_at=ev.at,
                )
                conn.deliveries[seq] = rec
            elif ev.kind == "delivery.attempted" and ev.conn_id in self.connections:
                conn = self.connections[ev.conn_id]
                rec = conn.deliveries.get(int(ev.seq)) if ev.seq is not None else None
                if rec is None:
                    continue
                d = ev.data
                rec.attempts.append(Attempt(
                    no=int(d.get("attempt_no", len(rec.attempts) + 1)),
                    at=ev.at, outcome=d.get("outcome", "sent"),
                    detail=d.get("detail", ""),
                ))
                rec.status = (DeliveryStatus.SENT if d.get("outcome") == "sent"
                              else DeliveryStatus.FAILED)
                rec.updated_at = ev.at
            elif ev.kind == "ack.received" and ev.conn_id in self.connections:
                conn = self.connections[ev.conn_id]
                rec = conn.deliveries.get(int(ev.seq)) if ev.seq is not None else None
                if rec is None:
                    continue
                rec.receipt = Receipt(
                    ack_id=ev.data.get("ack_id", f"ack-restored-{ev.eid}"),
                    at=ev.at, via="journal-restore",
                    attempt_no=ev.data.get("attempt_no"),
                )
                rec.status = DeliveryStatus.ACKED
                conn.acked_seqs.add(rec.seq)
            elif ev.kind == "ack.lost" and ev.conn_id in self.connections:
                conn = self.connections[ev.conn_id]
                rec = conn.deliveries.get(int(ev.seq)) if ev.seq is not None else None
                if rec is not None:
                    rec.ack_losses.append(AckLoss(
                        at=ev.at, reason=ev.data.get("reason", "ack lost"),
                        detail=ev.data.get("detail", ""),
                    ))
        return {
            "messages": restored_msgs,
            "connections": len(self.connections),
            "events": len(self.journal.events),
        }


def _version_from_dict(vd: dict[str, Any]):
    from .model import ConditionVersion

    return ConditionVersion(
        rev=int(vd["rev"]),
        predicate=compile_condition(vd.get("spec")),
        installed_seq=int(vd.get("installed_seq", 0)),
        since_seq=int(vd.get("since_seq", 1)),
        installed_at=float(vd.get("installed_at", time.time())),
        spec=vd.get("spec"),
        note=vd.get("note", ""),
    )


def _json_safe(value: Any) -> Any:
    try:
        import json

        json.dumps(value, ensure_ascii=False, default=str)
        return value
    except (TypeError, ValueError):
        return str(value)
