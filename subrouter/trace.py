"""交付链路查询：从匹配证据到实际回执。

:func:`build_trace` 为 ``(conn_id, seq)`` 组装一份完整、可 JSON 序列化
的链路档案：

* ``message``：消息本体；
* ``condition_evaluations``：该连接**所有**条件组（含已删除组）在
  ``seq`` 这个日志位置上应使用的版本及其逐子句判定 —— 版本选择按
  时间线进行，因此能解释“为什么历史消息按旧条件命中”；
* ``matched_groups`` / ``dedup``：哪些组命中、多组重叠如何合并成
  一条投递；
* ``delivery``：投递台账状态、每一次实际派送尝试；
* ``receipt`` / ``ack_losses``：实际回执与丢失的确认；
* ``timeline``：事件日志中与该消息相关的全部事件（按 eid 排序）。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .model import DeliveryStatus
from .predicate import compile_condition


@dataclass
class Trace:
    conn_id: str
    seq: int
    data: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return self.data

    def to_json(self, indent: int = 2) -> str:
        import json

        return json.dumps(self.data, ensure_ascii=False, indent=indent, default=str)

    def pretty(self) -> str:
        return render_trace(self.data)


def build_trace(router: Any, conn_id: str, seq: int) -> Trace:
    conn = router._get(conn_id)
    msg = router.log.get(seq)
    if msg is None:
        raise KeyError(f"message seq {seq} not found in log")

    # 1) 版本感知的全量条件判定（含已删除组，用于完整证据）
    evaluations: list[dict[str, Any]] = []
    for group_id, gs in conn.groups.items():
        version = gs.version_for_seq(seq)
        result = version.predicate.evaluate(msg)
        evaluations.append({
            "group_id": group_id,
            "active_now": gs.active,
            "version": version.version_info(),
            "matched": result.matched,
            "description": result.description,
            "clauses": [c.to_dict() for c in result.clauses],
        })
    evaluations.sort(key=lambda e: e["group_id"])

    matched_now = [e["group_id"] for e in evaluations if e["matched"] and e["active_now"]]

    rec = conn.deliveries.get(seq)

    # 2) 事件时间线（证据链的原始记录）
    events = router.journal.query(conn_id=conn_id, seq=seq)
    timeline = [
        {"eid": ev.eid, "at": ev.at, "kind": ev.kind,
         "group_id": ev.group_id, "data": ev.data}
        for ev in events
    ]

    # 连接级生命周期/恢复事件（暂停、恢复、窗口重放等），用于还原上下文
    lifecycle_kinds = {
        "connection.opened", "connection.paused", "connection.resumed",
        "connection.closed", "recovery.started", "recovery.finished",
    }
    connection_timeline = [
        {"eid": ev.eid, "at": ev.at, "kind": ev.kind, "seq": ev.seq, "data": ev.data}
        for ev in router.journal.query(conn_id=conn_id)
        if ev.kind in lifecycle_kinds
    ]

    delivery = None
    if rec is not None:
        delivery = rec.to_dict(include_frames=True)

    data: dict[str, Any] = {
        "conn_id": conn_id,
        "seq": seq,
        "message": msg.to_dict(),
        "connection_state": conn.state,
        "condition_evaluations": evaluations,
        "matched_groups_at_query": matched_now,
        "dedup": {
            "key": f"{conn_id}:{seq}",
            "rule": "同一连接对同一消息只建立一条投递记录；多组命中合并为一次派送",
            "matched_group_count_on_record": len(rec.matched_group_ids) if rec else 0,
            "matched_group_ids_on_record": rec.matched_group_ids if rec else [],
            "delivery_record_exists": rec is not None,
            "frames_sent": len(rec.attempts) if rec else 0,
        },
        "delivery": delivery,
        "receipt": rec.receipt.to_dict() if rec and rec.receipt else None,
        "ack_losses": [l.to_dict() for l in rec.ack_losses] if rec else [],
        "timeline": timeline,
        "connection_timeline": connection_timeline,
        "verdict": _verdict(rec, evaluations),
    }
    return Trace(conn_id=conn_id, seq=seq, data=data)


def _verdict(rec: Any, evaluations: list[dict[str, Any]]) -> str:
    if rec is None:
        matched = [e["group_id"] for e in evaluations if e["matched"]]
        active_matched = [e["group_id"] for e in evaluations
                           if e["matched"] and e["active_now"]]
        if active_matched:
            return "命中当前条件但尚无投递记录（可能尚未扫描/恢复窗口未覆盖）"
        if matched:
            return f"仅命中已删除/停用条件组 {matched}，当前不应派送"
        return "未命中任何条件组，不产生投递"
    if rec.status == DeliveryStatus.ACKED:
        return f"已完成：{len(rec.matched_group_ids)} 组重叠命中合并为 1 次派送，回执 {rec.receipt.ack_id} 已收到"
    if rec.status == DeliveryStatus.SENT:
        if rec.ack_losses:
            return f"已派送 {len(rec.attempts)} 次；有 {len(rec.ack_losses)} 次确认丢失记录，恢复时将重放"
        return f"已派送 {len(rec.attempts)} 次，等待客户端回执"
    if rec.status == DeliveryStatus.FAILED:
        return "派送失败，可在恢复时重试"
    return "已匹配，等待派送"


def render_trace(data: dict[str, Any]) -> str:
    lines: list[str] = []
    sep = "=" * 72
    lines.append(sep)
    lines.append(f"交付链路查询  conn={data['conn_id']}  seq={data['seq']}")
    lines.append(sep)
    msg = data["message"]
    lines.append(f"消息: seq={msg['seq']} topic={msg['topic']} fields={msg['fields']}")
    lines.append("")
    lines.append("【匹配证据：逐组 × 版本 × 子句】")
    for ev in data["condition_evaluations"]:
        v = ev["version"]
        flag = "命中" if ev["matched"] else "未中"
        active = "活动" if ev["active_now"] else "已删除/停用"
        lines.append(
            f"  - 组 {ev['group_id']} [{active}] rev={v['rev']} "
            f"管辖 seq>={v['since_seq']}（修改边界 cutoff={v['installed_seq']}）"
        )
        lines.append(f"      条件: {ev['description']}")
        lines.append(f"      判定: {flag}")
        for c in ev["clauses"]:
            mark = "✓" if c["matched"] else "✗"
            lines.append(
                f"        {mark} {c['field']} {c['op']} "
                f"expected={c['expected']!r} actual={c['actual']!r}"
                + (f"  ({c['note']})" if c.get("note") else "")
            )
    lines.append("")
    d = data["dedup"]
    lines.append(
        f"【去重】key={d['key']}；投递记录存在={d['delivery_record_exists']}；"
        f"记录上合并的命中组={d['matched_group_ids_on_record']}；"
        f"实际发出帧数(尝试数)={d['frames_sent']}"
    )
    delivery = data.get("delivery")
    if delivery:
        lines.append("")
        lines.append(f"【投递台账】delivery_id={delivery['delivery_id']} status={delivery['status']}")
        for a in delivery["attempts"]:
            lines.append(
                f"  尝试#{a['attempt_no']} @ {a['at']:.3f} -> {a['outcome']} {a.get('detail','')}"
            )
        if data.get("ack_losses"):
            for loss in data["ack_losses"]:
                lines.append(f"  ⚠ 确认丢失 @ {loss['at']:.3f}: {loss['reason']} ({loss['detail']})")
        if data.get("receipt"):
            r = data["receipt"]
            lines.append(f"【实际回执】ack_id={r['ack_id']} @ {r['at']:.3f} via={r['via']}")
        else:
            lines.append("【实际回执】尚无（未收到确认）")
    else:
        lines.append("【投递台账】无投递记录")
    lines.append("")
    lines.append(f"【结论】{data['verdict']}")
    lines.append(sep)
    return "\n".join(lines)
