"""事件日志：路由器所有关键动作的只追加记录。

它既是“从匹配证据到实际回执”查询的时间线来源，也可选地落盘为
JSONL，供进程重启后重建路由状态（见 :meth:`Router.restore_from_journal`）。
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterator


@dataclass
class Event:
    eid: int
    at: float
    kind: str
    conn_id: str | None = None
    group_id: str | None = None
    seq: int | None = None
    data: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "eid": self.eid,
            "at": self.at,
            "kind": self.kind,
            "conn_id": self.conn_id,
            "group_id": self.group_id,
            "seq": self.seq,
            "data": self.data,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "Event":
        return cls(
            eid=int(raw["eid"]),
            at=float(raw.get("at", time.time())),
            kind=str(raw["kind"]),
            conn_id=raw.get("conn_id"),
            group_id=raw.get("group_id"),
            seq=raw.get("seq"),
            data=dict(raw.get("data") or {}),
        )


class EventJournal:
    """内存事件列表 + 可选 JSONL 追加文件。

    传入 ``path`` 时：构造会先读取已有 JSONL（用于重启恢复），
    之后每条新事件以一行 JSON 追加落盘并 flush。
    """

    def __init__(self, path: str | Path | None = None) -> None:
        self.path = Path(path) if path is not None else None
        self.events: list[Event] = []
        self._next_eid = 1
        self._fh = None
        if self.path is not None:
            if self.path.exists():
                self._load_existing()
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self._fh = self.path.open("a", encoding="utf-8")

    def _load_existing(self) -> None:
        with self.path.open("r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                ev = Event.from_dict(json.loads(line))
                self.events.append(ev)
                self._next_eid = max(self._next_eid, ev.eid + 1)

    def record(self, kind: str, *, conn_id: str | None = None,
               group_id: str | None = None, seq: int | None = None,
               data: dict[str, Any] | None = None, at: float | None = None) -> Event:
        ev = Event(
            eid=self._next_eid,
            at=at if at is not None else time.time(),
            kind=kind,
            conn_id=conn_id,
            group_id=group_id,
            seq=seq,
            data=data or {},
        )
        self._next_eid += 1
        self.events.append(ev)
        if self._fh is not None:
            self._fh.write(json.dumps(ev.to_dict(), ensure_ascii=False, default=str) + "\n")
            self._fh.flush()
        return ev

    def query(self, *, kind: str | None = None, conn_id: str | None = None,
              group_id: str | None = None, seq: int | None = None) -> list[Event]:
        out: list[Event] = []
        for ev in self.events:
            if kind is not None and ev.kind != kind:
                continue
            if conn_id is not None and ev.conn_id != conn_id:
                continue
            if group_id is not None and ev.group_id != group_id:
                continue
            if seq is not None and ev.seq != seq:
                continue
            out.append(ev)
        return out

    def __iter__(self) -> Iterator[Event]:
        return iter(self.events)

    def __len__(self) -> int:
        return len(self.events)

    def close(self) -> None:
        if self._fh is not None:
            self._fh.close()
            self._fh = None

    def __enter__(self) -> "EventJournal":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    @classmethod
    def read_file(cls, path: str | Path) -> list[Event]:
        """只读方式加载 JSONL 事件（不追加）。"""
        events: list[Event] = []
        p = Path(path)
        if not p.exists():
            return events
        with p.open("r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line:
                    events.append(Event.from_dict(json.loads(line)))
        return events
