"""路由器核心语义测试：重叠去重、版本边界、暂停恢复、丢确认重放、链路查询。"""

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from subrouter import (
    EventJournal,
    InMemoryTransport,
    Router,
    ScriptedClient,
)
from subrouter.model import DeliveryStatus

A = "g_amount"
B = "g_region"
A_OLD = {"topic": "tick", "amount__gte": 100}
A_NEW = {"topic": "tick", "amount__gte": 200}
B_CN = {"topic": "tick", "region": "cn"}


def make_router(*, journal_path=None):
    journal = EventJournal(journal_path) if journal_path else EventJournal()
    return Router(journal=journal), journal


def attach_client(router, conn_id="c1", transport=None):
    return ScriptedClient(router, conn_id, transport=transport)


class OverlapDedupTests(unittest.TestCase):
    def setUp(self):
        self.router, _ = make_router()
        self.client = attach_client(self.router)
        self.router.add_group("c1", A, A_OLD)
        self.router.add_group("c1", B, B_CN)

    def test_multi_group_match_delivers_exactly_once(self):
        self.router.publish("tick", {"amount": 200, "region": "cn"})
        conn = self.router.connections["c1"]
        # 只有一条投递记录，键是 seq
        self.assertEqual(list(conn.deliveries.keys()), [1])
        rec = conn.deliveries[1]
        self.assertEqual(set(rec.matched_group_ids), {A, B})
        self.assertEqual(rec.status, DeliveryStatus.SENT)
        # 传输层只收到一帧（尽管两组都命中）
        frames = self.client.transport.sent_log
        self.assertEqual(len(frames), 1)
        frame = frames[0].frame
        self.assertEqual(frame["match_group_count"], 2)
        self.assertEqual(frame["matched_group_ids"], [A, B])
        self.assertEqual(frame["dedup_key"], "c1:1")
        self.assertEqual(len(self.client.inbox), 1)

    def test_overlap_matrix_routes_to_right_records(self):
        table = [
            ({"amount": 200, "region": "cn"}, {A, B}),   # 双命中
            ({"amount": 50, "region": "cn"}, {B}),       # 仅 B
            ({"amount": 200, "region": "us"}, {A}),       # 仅 A
            ({"amount": 10, "region": "us"}, set()),      # 都不中
            ({"amount": 150, "region": "cn"}, {A, B}),   # 双命中
        ]
        for i, (fields, expected_groups) in enumerate(table, start=1):
            self.router.publish("tick", fields)
            rec = self.router.connections["c1"].deliveries.get(i)
            if not expected_groups:
                self.assertIsNone(rec, f"seq{i} 不应投递: {fields}")
            else:
                self.assertIsNotNone(rec, f"seq{i} 应投递: {fields}")
                self.assertEqual(set(rec.matched_group_ids), expected_groups,
                                 f"seq{i} 命中组错误")
        delivered_seqs = sorted(self.router.connections["c1"].deliveries)
        self.assertEqual(delivered_seqs, [1, 2, 3, 5])
        # 每条记录都只有一次派送尝试
        for rec in self.router.connections["c1"].deliveries.values():
            self.assertEqual(len([a for a in rec.attempts if a.outcome == "sent"]), 1)

    def test_same_conditions_as_two_groups_still_one_delivery(self):
        # 两组条件完全相同（极端重叠）
        self.router.add_group("c1", "dup1", {"topic": "tick"})
        self.router.add_group("c1", "dup2", {"topic": "tick"})
        self.router.publish("tick", {"amount": 200, "region": "cn", "x": 1})
        rec = self.router.connections["c1"].deliveries[1]
        self.assertEqual(len(rec.matched_group_ids), 4)  # A,B,dup1,dup2
        self.assertEqual(len(self.client.transport.sent_log), 1)

    def test_separate_connections_have_independent_deliveries(self):
        c2 = attach_client(self.router, "c2")
        self.router.add_group("c2", A, A_OLD)
        self.router.add_group("c2", B, B_CN)
        self.router.publish("tick", {"amount": 200, "region": "cn"})
        self.assertEqual(len(self.router.connections["c1"].deliveries), 1)
        self.assertEqual(len(self.router.connections["c2"].deliveries), 1)
        self.assertEqual(len(self.client.transport.sent_log), 1)
        self.assertEqual(len(c2.transport.sent_log), 1)


class ConditionVersionBoundaryTests(unittest.TestCase):
    def test_history_uses_old_new_messages_use_new(self):
        router, journal = make_router()
        client = attach_client(router)
        router.add_group("c1", A, A_OLD)

        # seq1：旧阈值 100 命中（amount=150）
        router.publish("tick", {"amount": 150, "region": "us"})
        self.assertEqual(router.trace("c1", 1).data["delivery"]["matched_group_ids"], [A])

        # 在日志尾=1 时修改条件，边界 cutoff=1，新版 rev2 从 seq2 起管辖
        router.update_group("c1", A, A_NEW)
        upd = [e for e in journal.events if e.kind == "group.updated"][0]
        self.assertEqual(upd.data["cutoff_seq"], 1)
        self.assertEqual(upd.data["since_seq"], 2)
        self.assertEqual(upd.data["version"]["rev"], 2)

        # seq2：同样 amount=150，新阈值 200 不命中 -> 不投递
        router.publish("tick", {"amount": 150, "region": "us"})
        self.assertIsNone(router.connections["c1"].deliveries.get(2))
        t2 = router.trace("c1", 2)
        ev = next(e for e in t2.data["condition_evaluations"] if e["group_id"] == A)
        self.assertEqual(ev["version"]["rev"], 2)
        self.assertFalse(ev["matched"])
        amount_clause = next(c for c in ev["clauses"] if c["field"] == "amount")
        self.assertEqual(amount_clause["actual"], 150)
        self.assertEqual(amount_clause["expected"], 200)

        # seq3：amount=250 新条件命中，证据版本 rev=2
        router.publish("tick", {"amount": 250, "region": "us"})
        rec3 = router.connections["c1"].deliveries[3]
        self.assertEqual(rec3.matched_evaluations[0].rev, 2)

        # 回查 seq1 的证据：必须仍然是旧版 rev=1 且命中
        t1 = router.trace("c1", 1)
        ev1 = next(e for e in t1.data["condition_evaluations"] if e["group_id"] == A)
        self.assertEqual(ev1["version"]["rev"], 1)
        self.assertTrue(ev1["matched"])
        amount_clause_1 = next(c for c in ev1["clauses"] if c["field"] == "amount")
        self.assertEqual(amount_clause_1["expected"], 100)
        # 客户端实际收到 seq1 与 seq3，没收到 seq2
        seqs = [r.frame["seq"] for r in client.transport.sent_log]
        self.assertEqual(seqs, [1, 3])

    def test_replay_after_multiple_changes_picks_each_segment(self):
        router, _ = make_router()
        attach_client(router)
        router.add_group("c1", A, {"amount__gte": 100})
        router.publish("tick", {"amount": 150})          # seq1 -> v1
        router.update_group("c1", A, {"amount__gte": 200})  # cutoff 1 -> v2 seq>=2
        router.publish("tick", {"amount": 250})          # seq2 -> v2
        router.update_group("c1", A, {"amount__gte": 300})  # cutoff 2 -> v3 seq>=3
        router.publish("tick", {"amount": 350})          # seq3 -> v3

        self.assertEqual(router.trace("c1", 1).data["condition_evaluations"][0]["version"]["rev"], 1)
        self.assertEqual(router.trace("c1", 2).data["condition_evaluations"][0]["version"]["rev"], 2)
        self.assertEqual(router.trace("c1", 3).data["condition_evaluations"][0]["version"]["rev"], 3)
        # seq2 在 v2(>=200) 下命中 250；seq3 在 v3(>=300) 下命中 350
        self.assertEqual(sorted(router.connections["c1"].deliveries), [1, 2, 3])


class PauseResumeRecoveryTests(unittest.TestCase):
    def test_pause_stops_dispatch_resume_replays_window(self):
        router, journal = make_router()
        client = attach_client(router)
        router.add_group("c1", A, A_OLD)
        router.add_group("c1", B, B_CN)

        router.publish("tick", {"amount": 200, "region": "cn"})  # seq1 活动期
        self.assertEqual(len(client.transport.sent_log), 1)
        client.drain_and_ack()  # seq1 已确认，不进入恢复窗口

        router.pause("c1")
        router.publish("tick", {"amount": 50, "region": "cn"})   # seq2 B
        router.publish("tick", {"amount": 200, "region": "us"})  # seq3 A
        router.publish("tick", {"amount": 10, "region": "us"})  # seq4 无

        # 暂停期间不扫描、不派发：传输层仍只有 seq1 的一帧，台账也只有 seq1
        self.assertEqual(len(client.transport.sent_log), 1)
        self.assertEqual(set(router.connections["c1"].deliveries.keys()), {1})

        report = router.resume("c1")
        self.assertEqual((report.from_seq, report.to_seq), (2, 4))
        self.assertEqual(report.scanned, 3)
        self.assertEqual(report.created, 2)   # seq2, seq3
        # 窗口帧按序到达（seq1 已取走并确认，收件箱里只有 seq2/3）
        frames = client.transport.drain("c1")
        self.assertEqual([f["seq"] for f in frames], [2, 3])
        self.assertEqual(sorted(router.connections["c1"].deliveries), [1, 2, 3])

        # 事件日志记录了恢复过程
        kinds = {e.kind for e in journal.events}
        self.assertIn("recovery.started", kinds)
        self.assertIn("recovery.finished", kinds)

    def test_lost_ack_during_pause_is_replayed_with_same_record(self):
        router, journal = make_router()
        client = attach_client(router)
        router.add_group("c1", A, A_OLD)
        router.add_group("c1", B, B_CN)

        # seq1 双命中，活动期派送
        router.publish("tick", {"amount": 200, "region": "cn"})
        frame1 = client.drain()[0]
        # 暂停；客户端在暂停窗口内处理 seq1，ack 丢失
        router.pause("c1")
        self.assertFalse(client.ack(frame1, drop=True, reason="network drop"))

        # 暂停期间的窗口消息 + 条件修改
        router.publish("tick", {"amount": 150, "region": "us"})  # seq2 旧 A
        router.update_group("c1", A, A_NEW)                      # 边界 cutoff=2
        router.publish("tick", {"amount": 150, "region": "us"})  # seq3 新 A 不中

        report = router.resume("c1")
        # 起点回退到最早未确认 seq=1
        self.assertEqual(report.from_seq, 1)
        self.assertEqual(report.redelivered, 1)  # D1 重投
        self.assertEqual(report.created, 1)      # D2

        rec1 = router.connections["c1"].deliveries[1]
        self.assertEqual(rec1.delivery_id, "c1#1")
        self.assertEqual(len(rec1.attempts), 2)          # 同一记录两次尝试
        self.assertEqual([a.outcome for a in rec1.attempts], ["sent", "sent"])
        self.assertEqual(len(rec1.ack_losses), 1)
        self.assertIsNone(rec1.receipt)                  # 第一次 ack 丢失，仍未确认

        # 客户端第二次收到 seq1（识别为重复帧），随后 ack 成功
        frames = client.drain()
        self.assertEqual([f["seq"] for f in frames], [1, 2])
        self.assertEqual(frames[0]["attempt"], 2)
        self.assertEqual(len(client.duplicate_frames), 1)
        self.assertTrue(client.ack(frames[0]))           # 重投的 ack 到达
        self.assertTrue(client.ack(frames[1]))
        self.assertEqual(rec1.status, DeliveryStatus.ACKED)
        self.assertIsNotNone(rec1.receipt)

        # 链路事件完整
        timeline_kinds = [e.kind for e in journal.query(conn_id="c1", seq=1)]
        for kind in ("delivery.created", "delivery.attempted", "ack.lost",
                     "recovery.started", "recovery.finished", "ack.received"):
            self.assertIn(kind, timeline_kinds, f"seq1 时间线缺少 {kind}: {timeline_kinds}")

        # seq2 的证据必须是旧 A rev1（暂停期修改边界之前的历史）
        t2 = router.trace("c1", 2)
        ev = next(e for e in t2.data["condition_evaluations"] if e["group_id"] == A)
        self.assertEqual(ev["version"]["rev"], 1)
        self.assertTrue(ev["matched"])

    def test_acked_messages_are_not_redelivered_on_recovery(self):
        router, _ = make_router()
        client = attach_client(router)
        router.add_group("c1", A, A_OLD)
        router.publish("tick", {"amount": 200, "region": "us"})  # seq1
        client.drain_and_ack()
        self.assertEqual(router.connections["c1"].deliveries[1].status, DeliveryStatus.ACKED)

        router.pause("c1")
        router.publish("tick", {"amount": 200, "region": "us"})  # seq2
        report = router.resume("c1")
        self.assertEqual(report.from_seq, 2)           # 已 ack 的 seq1 不在窗口
        self.assertEqual(report.dispatched, 1)
        rec1 = router.connections["c1"].deliveries[1]
        self.assertEqual(len(rec1.attempts), 1)         # 没有重投
        self.assertEqual([f["seq"] for f in client.drain()], [2])

    def test_transport_failure_then_recovery_retries_same_record(self):
        class FlakyTransport(InMemoryTransport):
            def __init__(self, fail_once_ids):
                super().__init__()
                self.fail_once_ids = set(fail_once_ids)

            def send(self, conn_id, frame):
                if frame["delivery_id"] in self.fail_once_ids:
                    self.fail_once_ids.discard(frame["delivery_id"])
                    return type("R", (), {"ok": False, "error": "connection reset"})()
                return super().send(conn_id, frame)

        router = Router()
        transport = FlakyTransport({"c1#1"})
        client = ScriptedClient(router, "c1", transport=transport)
        router.add_group("c1", A, A_OLD)
        router.publish("tick", {"amount": 200, "region": "us"})
        rec = router.connections["c1"].deliveries[1]
        self.assertEqual(rec.status, DeliveryStatus.FAILED)
        self.assertEqual(rec.attempts[-1].outcome, "error")

        report = router.recover("c1")
        self.assertEqual(report.dispatched, 1)
        self.assertEqual(rec.status, DeliveryStatus.SENT)
        self.assertEqual(len(rec.attempts), 2)
        self.assertEqual(rec.attempts[0].outcome, "error")
        self.assertEqual(rec.attempts[1].outcome, "sent")


class TraceQueryTests(unittest.TestCase):
    def test_trace_is_json_serializable_and_chain_complete(self):
        from subrouter.scenario import build_canonical_scenario
        result = build_canonical_scenario()
        router = result.router
        trace = router.trace("c1", 1)
        payload = json.loads(trace.to_json())  # 不抛异常即可序列化
        self.assertEqual(payload["conn_id"], "c1")
        self.assertEqual(payload["seq"], 1)
        self.assertIn("condition_evaluations", payload)
        self.assertIn("dedup", payload)
        self.assertIn("delivery", payload)
        self.assertIn("receipt", payload)
        self.assertIn("ack_losses", payload)
        self.assertIn("timeline", payload)
        # 人读渲染包含关键环节
        text = trace.pretty()
        for token in ("匹配证据", "去重", "投递台账", "实际回执", "确认丢失"):
            self.assertIn(token, text)

    def test_trace_for_unmatched_message_explains_evidence(self):
        router, _ = make_router()
        attach_client(router)
        router.add_group("c1", A, A_NEW)
        router.publish("tick", {"amount": 10, "region": "us"})  # seq1 不命中
        trace = router.trace("c1", 1)
        self.assertIsNone(trace.data["delivery"])
        self.assertIn("未命中", trace.data["verdict"])
        clauses = trace.data["condition_evaluations"][0]["clauses"]
        amount_clause = next(c for c in clauses if c["field"] == "amount")
        self.assertFalse(amount_clause["matched"])
        self.assertEqual(amount_clause["actual"], 10)

    def test_trace_unknown_seq_raises(self):
        router, _ = make_router()
        attach_client(router)
        with self.assertRaises(KeyError):
            router.trace("c1", 999)


class JournalRestoreTests(unittest.TestCase):
    def test_restart_from_jsonl_replays_window_with_version_evidence(self):
        from subrouter.scenario import CONN_ID, GROUP_A, GROUP_B, OLD_A_SPEC, B_SPEC, NEW_A_SPEC
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "journal.jsonl"

            j1 = EventJournal(path)
            r1 = Router(journal=j1)
            c1 = ScriptedClient(r1, CONN_ID)
            r1.add_group(CONN_ID, GROUP_A, OLD_A_SPEC)
            r1.add_group(CONN_ID, GROUP_B, B_SPEC)
            r1.publish("tick", {"amount": 200, "region": "cn"})   # seq1
            f1 = c1.drain()[0]
            c1.ack(f1, drop=True)                                  # ack 丢失
            r1.pause(CONN_ID)
            r1.publish("tick", {"amount": 150, "region": "us"})   # seq2 旧 A
            r1.update_group(CONN_ID, GROUP_A, NEW_A_SPEC)          # 边界 cutoff=2
            r1.publish("tick", {"amount": 250, "region": "us"})   # seq3 新 A
            j1.close()

            # 模拟进程重启：新 Router 打开同一 JSONL
            j2 = EventJournal(path)
            r2 = Router(journal=j2)
            info = r2.restore_from_journal()
            self.assertEqual(info["messages"], 3)
            self.assertEqual(info["connections"], 1)
            conn = r2.connections[CONN_ID]
            self.assertEqual(conn.state, "paused")
            self.assertEqual([v.rev for v in conn.groups[GROUP_A].versions], [1, 2])
            self.assertEqual(conn.deliveries[1].status, DeliveryStatus.SENT)
            self.assertEqual(len(conn.deliveries[1].ack_losses), 1)

            fresh = InMemoryTransport()
            r2.attach_transport(CONN_ID, fresh)
            report = r2.resume(CONN_ID)
            self.assertEqual(report.from_seq, 1)
            frames = fresh.drain(CONN_ID)
            self.assertEqual([f["seq"] for f in frames], [1, 2, 3])
            self.assertEqual(frames[0]["attempt"], 2)
            for f in frames:
                r2.handle_ack(CONN_ID, delivery_id=f["delivery_id"])

            # 重启后的链路查询仍能给出正确版本证据与回执
            t2 = r2.trace(CONN_ID, 2)
            ev = next(e for e in t2.data["condition_evaluations"] if e["group_id"] == GROUP_A)
            self.assertEqual(ev["version"]["rev"], 1)
            self.assertTrue(ev["matched"])
            t1 = r2.trace(CONN_ID, 1)
            self.assertIsNotNone(t1.data["receipt"])
            self.assertEqual(len(t1.data["ack_losses"]), 1)
            j2.close()

            # JSONL 文件本身是逐行 JSON，可独立审计
            lines = path.read_text(encoding="utf-8").strip().splitlines()
            self.assertGreater(len(lines), 10)
            for line in lines:
                json.loads(line)


if __name__ == "__main__":
    unittest.main()
