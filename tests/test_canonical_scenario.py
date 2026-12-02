"""规范化场景的端到端不变量（需求总验收）。

这里把中文需求的每一条都落成可执行断言：
重叠多组只派一次、版本边界、暂停窗口重放、丢确认重投、
证据->回执链路、删除重叠条件不丢另一个条件的消息。
"""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from subrouter.scenario import (
    CONN_ID,
    GROUP_A,
    GROUP_B,
    build_canonical_scenario,
)


class CanonicalScenarioTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.result = build_canonical_scenario()
        cls.router = cls.result.router
        cls.client = cls.result.client

    def test_frame_sequence_and_dedup(self):
        # 所有实际发出的帧序号（seq1 因丢确认重投出现两次）
        frame_seqs = [rec.frame["seq"] for rec in self.client.transport.sent_log
                      if rec.conn_id == CONN_ID]
        self.assertEqual(frame_seqs,
                         [1, 1, 2, 3, 4, 5, 8, 9, 10, 12, 13, 14, 16])
        # 客户端视角：seq1 是唯一的重复帧
        self.assertEqual(self.client.received_seqs, frame_seqs)
        self.assertEqual([f["seq"] for f in self.client.duplicate_frames], [1])

    def test_one_record_per_message_with_coalesced_evidence(self):
        deliveries = self.router.list_deliveries(CONN_ID)
        self.assertEqual([d.seq for d in deliveries],
                         [1, 2, 3, 4, 5, 8, 9, 10, 12, 13, 14, 16])
        by_seq = {d.seq: d for d in deliveries}
        # 双命中消息都只有一条记录
        for seq in (1, 4, 10):
            self.assertEqual(len(by_seq[seq].matched_group_ids), 2,
                             f"seq{seq} 应合并两个命中组")
            self.assertEqual(len(by_seq[seq].attempts),
                             2 if seq == 1 else 1)
        # seq1 的两次尝试对应“丢失的 ack”与“恢复重投”
        d1 = by_seq[1]
        self.assertEqual(len(d1.ack_losses), 1)
        self.assertEqual(d1.status.value, "acked")
        self.assertIsNotNone(d1.receipt)
        self.assertEqual(d1.receipt.attempt_no, 2)
        # 其余全部 acked
        for seq, d in by_seq.items():
            if seq != 1:
                self.assertEqual(d.status.value, "acked", f"seq{seq} 应已回执")

    def test_version_boundary_evidence(self):
        # 历史窗口 seq5（amount=150, us）：旧 A 阈值 100 命中（rev1）
        t5 = self.router.trace(CONN_ID, 5).data
        a5 = next(e for e in t5["condition_evaluations"] if e["group_id"] == GROUP_A)
        self.assertEqual(a5["version"]["rev"], 1)
        self.assertTrue(a5["matched"])
        amount_clause = next(c for c in a5["clauses"] if c["field"] == "amount")
        self.assertEqual(amount_clause["expected"], 100)
        self.assertEqual(amount_clause["actual"], 150)

        # 边界后的 seq7（同样 150/us）：新 A 阈值 200 不命中，且 B 也不命中
        t7 = self.router.trace(CONN_ID, 7).data
        self.assertIsNone(t7["delivery"])
        a7 = next(e for e in t7["condition_evaluations"] if e["group_id"] == GROUP_A)
        self.assertEqual(a7["version"]["rev"], 2)
        self.assertFalse(a7["matched"])

        # seq8（250/us）由新 A rev2 派送
        t8 = self.router.trace(CONN_ID, 8).data
        self.assertEqual(t8["delivery"]["matched_group_ids"], [GROUP_A])
        self.assertEqual(t8["delivery"]["matched_groups"][0]["rev"], 2)

        # seq10 是跨版本重叠：A rev2 + B rev1
        t10 = self.router.trace(CONN_ID, 10).data
        revs = {e["group_id"]: e["version"]["rev"]
                for e in t10["condition_evaluations"]}
        self.assertEqual(revs, {GROUP_A: 2, GROUP_B: 1})
        self.assertEqual(t10["dedup"]["matched_group_ids_on_record"],
                         [GROUP_A, GROUP_B])

    def test_recovery_reports(self):
        self.assertEqual(self.result.recovery_main.from_seq, 1)
        self.assertEqual(self.result.recovery_main.to_seq, 6)
        self.assertEqual(self.result.recovery_main.redelivered, 1)
        self.assertEqual(self.result.recovery_main.created, 4)  # seq2..5
        self.assertEqual(self.result.recovery_deletion.from_seq, 11)
        self.assertEqual(self.result.recovery_deletion.to_seq, 13)
        self.assertEqual(self.result.recovery_deletion.dispatched, 2)

    def test_deletion_does_not_lose_b_messages(self):
        """需求点名验证：删掉 A 后，B 应收到的消息一条不少、每条一次。"""
        counts: dict[int, int] = {}
        for rec in self.client.transport.sent_log:
            if rec.conn_id == CONN_ID:
                counts[rec.frame["seq"]] = counts.get(rec.frame["seq"], 0) + 1

        # 所有 region=cn 的消息（无论金额、无论删除前后）都必须送达
        cn_seqs = [1, 2, 4, 9, 10, 12, 13, 14, 16]
        for seq in cn_seqs:
            self.assertIn(seq, counts, f"B 仍应收到 seq{seq}")
            # seq1 有一次丢确认导致的重投，其余恰好一帧
            self.assertEqual(counts[seq], 2 if seq == 1 else 1,
                             f"seq{seq} 派送帧数异常: {counts[seq]}")

        # 删除 A 之后：仅 A 能命中的 seq11(300/us) 与 seq15(999/us) 不送达；
        # B 窗口 seq12/13 与实时 seq14/16 各一帧且已回执
        for seq in (11, 15):
            self.assertNotIn(seq, counts)
        for seq in (12, 13, 14, 16):
            rec = self.router.connections[CONN_ID].deliveries[seq]
            self.assertEqual(rec.matched_group_ids, [GROUP_B])
            self.assertEqual(rec.status.value, "acked")
            self.assertEqual(counts[seq], 1)

        # A 组当前已删除，但历史证据与回执仍可查询
        self.assertFalse(self.router.groups(CONN_ID)[GROUP_A].active)
        t8 = self.router.trace(CONN_ID, 8).data
        self.assertFalse(next(e for e in t8["condition_evaluations"]
                              if e["group_id"] == GROUP_A)["active_now"])
        self.assertIsNotNone(t8["receipt"])

    def test_ack_attempt_accounting(self):
        dropped = [a for a in self.client.ack_attempts if a.dropped]
        self.assertEqual(len(dropped), 1)
        self.assertEqual(dropped[0].delivery_id, "c1#1")
        # 13 帧 = 1 次丢失 ack 的尝试 + 12 条投递记录的成功回执
        self.assertEqual(len(self.client.ack_attempts), 13)
        ack_events = self.router.journal.query(kind="ack.received", conn_id=CONN_ID)
        self.assertEqual(len(ack_events), 12)
        loss_events = self.router.journal.query(kind="ack.lost", conn_id=CONN_ID)
        self.assertEqual(len(loss_events), 1)


if __name__ == "__main__":
    unittest.main()
