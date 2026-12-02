"""核心领域模型：消息、条件版本、投递记录。"""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from .predicate import Predicate, compile_condition


def _utc_now() -> float:
    return time.time()


def new_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:12]}"


@dataclass(frozen=True)
class Message:
    """路由器的不可变消息，``seq`` 是日志内单调递增的位置（从 1 开始）。"""

    seq: int
    topic: str
    fields: dict[str, Any] = field(default_factory=dict)
    payload: Any = None
    published_at: float = field(default_factory=_utc_now)

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "topic": self.topic,
            "fields": self.fields,
            "payload": self.payload,
            "published_at": self.published_at,
        }


@dataclass
class ConditionVersion:
    """一个条件组的某个修订版本。

    时间线语义（本系统的关键约定）：

    * ``rev`` 从 1 开始，每次 ``update_group`` 追加一个新版本；
    * 安装新版本时，日志当前尾序号为 ``installed_seq``（截止点），
      新版本从 ``since_seq = installed_seq + 1`` 开始管辖；
    * 因此回放任意历史序号 ``seq`` 时，用
      :meth:`GroupState.version_for_seq` 选到的正是“该消息发生时生效”
      的条件版本 —— 修改前的历史消息走旧条件，修改后的新消息走新条件。
    """

    rev: int
    predicate: Predicate
    installed_seq: int
    since_seq: int
    installed_at: float = field(default_factory=_utc_now)
    spec: Any = None
    note: str = ""

    @property
    def description(self) -> str:
        return self.predicate.describe()

    def version_info(self) -> dict[str, Any]:
        return {
            "rev": self.rev,
            "since_seq": self.since_seq,
            "installed_seq": self.installed_seq,
            "installed_at": self.installed_at,
            "description": self.description,
            "spec": self.spec,
            "note": self.note,
        }


class DeliveryStatus(str, Enum):
    PENDING = "pending"    # 已产生匹配证据，尚未成功交给传输层
    SENT = "sent"          # 已交给客户端传输，等待回执
    ACKED = "acked"        # 已收到客户端确认（终态）
    FAILED = "failed"      # 传输失败，可在恢复时重试


@dataclass
class Attempt:
    """一次实际派送尝试（同一投递记录可因重放/重传有多次尝试）。"""

    no: int
    at: float
    outcome: str  # "sent" | "error"
    detail: str = ""
    frame: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "attempt_no": self.no,
            "at": self.at,
            "outcome": self.outcome,
            "detail": self.detail,
            "frame": self.frame,
        }


@dataclass
class AckLoss:
    """一次“客户端已发出但未到达路由器”的确认（模拟/真实丢包）。"""

    at: float
    reason: str
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {"at": self.at, "reason": self.reason, "detail": self.detail}


@dataclass
class Receipt:
    """路由器收到的实际回执。"""

    ack_id: str
    at: float
    via: str = "router.handle_ack"
    attempt_no: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "ack_id": self.ack_id,
            "at": self.at,
            "via": self.via,
            "attempt_no": self.attempt_no,
        }


@dataclass
class GroupEvidence:
    """单个条件组对某条消息的求值证据。"""

    group_id: str
    rev: int
    since_seq: int
    installed_seq: int
    description: str
    matched: bool
    clauses: list[dict[str, Any]] = field(default_factory=list)
    active: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "group_id": self.group_id,
            "rev": self.rev,
            "since_seq": self.since_seq,
            "installed_seq": self.installed_seq,
            "description": self.description,
            "matched": self.matched,
            "clauses": self.clauses,
            "active": self.active,
        }


@dataclass
class DeliveryRecord:
    """一条 ``(连接, 消息)`` 维度的唯一投递记录 —— 去重的锚点。

    多个重叠条件组同时命中时，只创建/保留这一条记录，
    ``evaluations`` 保存所有组的匹配证据，``matched_group_ids``
    是其中命中的组。重放丢确认只会追加 :class:`Attempt`，
    不会新建第二条投递记录。
    """

    delivery_id: str
    conn_id: str
    seq: int
    evaluations: list[GroupEvidence] = field(default_factory=list)
    status: DeliveryStatus = DeliveryStatus.PENDING
    attempts: list[Attempt] = field(default_factory=list)
    receipt: Receipt | None = None
    ack_losses: list[AckLoss] = field(default_factory=list)
    eval_runs: list[dict[str, Any]] = field(default_factory=list)
    created_at: float = field(default_factory=_utc_now)
    updated_at: float = field(default_factory=_utc_now)

    @property
    def matched_evaluations(self) -> list[GroupEvidence]:
        return [e for e in self.evaluations if e.matched]

    @property
    def matched_group_ids(self) -> list[str]:
        return [e.group_id for e in self.matched_evaluations]

    @property
    def acked(self) -> bool:
        return self.status == DeliveryStatus.ACKED

    def to_dict(self, include_frames: bool = False) -> dict[str, Any]:
        return {
            "delivery_id": self.delivery_id,
            "conn_id": self.conn_id,
            "seq": self.seq,
            "status": self.status.value,
            "matched_group_ids": self.matched_group_ids,
            "matched_groups": [e.to_dict() for e in self.matched_evaluations],
            "all_evaluations": [e.to_dict() for e in self.evaluations],
            "attempts": [a.to_dict() if include_frames else
                         {k: v for k, v in a.to_dict().items() if k != "frame"}
                         for a in self.attempts],
            "receipt": self.receipt.to_dict() if self.receipt else None,
            "ack_losses": [l.to_dict() for l in self.ack_losses],
            "eval_runs": self.eval_runs,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }


@dataclass
class GroupState:
    """一个连接上的一个条件组及其完整版本时间线（删除后仍保留用于溯源）。"""

    group_id: str
    versions: list[ConditionVersion] = field(default_factory=list)
    active: bool = True
    created_at: float = field(default_factory=_utc_now)

    @property
    def current(self) -> ConditionVersion:
        return self.versions[-1]

    def version_for_seq(self, seq: int) -> ConditionVersion:
        """选择管辖日志序号 ``seq`` 的条件版本（旧条件管历史，新条件管后续）。"""
        chosen = self.versions[0]
        for version in self.versions:
            if version.since_seq <= seq:
                chosen = version
            else:
                break
        return chosen

    def add_version(self, spec: Any, installed_seq: int, note: str = "") -> ConditionVersion:
        rev = len(self.versions) + 1
        version = ConditionVersion(
            rev=rev,
            predicate=compile_condition(spec),
            installed_seq=installed_seq,
            since_seq=installed_seq + 1 if rev > 1 else 1,
            spec=spec,
            note=note,
        )
        self.versions.append(version)
        return version


@dataclass
class Connection:
    conn_id: str
    transport: Any
    state: str = "active"  # active | paused | closed
    start_seq: int = 1
    scan_pos: int = 1     # 增量扫描下一个待评估序号
    groups: dict[str, GroupState] = field(default_factory=dict)
    deliveries: dict[int, DeliveryRecord] = field(default_factory=dict)
    acked_seqs: set[int] = field(default_factory=set)
    created_at: float = field(default_factory=_utc_now)

    def delivery_for_seq(self, seq: int) -> DeliveryRecord | None:
        return self.deliveries.get(seq)
