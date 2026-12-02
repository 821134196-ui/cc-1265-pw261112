"""删除重叠条件的回归验证（需求明确点名的场景）。

核心保证：删掉一个重叠条件组，**不会丢掉另一个条件组仍应收到的消息**，
且每条消息在每个投递轮次中仍只派送一次、证据链可查。
"""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from subrouter import Router, ScriptedClient
from subrouter.scenario import CONN_ID, GROUP_A, GROUP_B

A_SPEC = {"topic": "tick", "amount__gte": 100}
B_SPEC = {"topic": "tick", "region": "cn"}


def fresh_pair():
    router = Router()
    client = ScriptedClient(router, CONN_ID)
    router.add_group(CONN_ID, GROUP_A, A_SPEC)
    router.add_group(CONN_ID, GROUP_B, B_SPEC)
    return router, client


def sent_seqs_once_per_seq(router, client):
    """返回 {seq: 实际发出的帧数}（按传输发送记录）。"""
    counts: dict[int, int] = {}
    for rec in client.transport.sent_log:
        if rec.conn_id == CONN_ID:
            counts[rec.frame["seq"]] = counts.get(rec.frame["seq"], 0) + 1
    return counts


class DeleteOverlapGroupTests(unittest.TestCase):
    def test_delete_a_while_active_b_keeps_receiving(self):
        """活动状态下删除 A：B 的消息（含重叠期已投递的）不受影响。"""
        router, client = fresh_pair()

        # 删除前：三条消息覆盖 A-only / B-only / 双命中
        router.publish("tick", {"amount": 200, "region": "us"})  # seq1 A-only
        router.publish("tick", {"amount": 50, "region": "cn"})   # seq2 B-only
        router.publish("tick", {"amount": 200, "region": "cn"})  # seq3 A+B
        client.drain_and_ack()
        self.assertEqual({d.seq for d in router.list_deliveries(CONN_ID)}, {1, 2, 3})

        # 删除重叠组 A，B 继续订阅
        router.remove_group(CONN_ID, GROUP_A)
        self.assertFalse(router.groups(CONN_ID)[GROUP_A].active)
        self.assertTrue(router.groups(CONN_ID)[GROUP_B].active)

        # 删除后的新消息：B 仍应收到 cn 的两条；A-only 的不再投递
        router.publish("tick", {"amount": 10, "region": "cn"})    # seq4 B
        router.publish("tick", {"amount": 500, "region": "us"}) # seq5 原 A-only
        router.publish("tick", {"amount": 300, "region": "cn"})  # seq6 B（A 已删）
        client.drain_and_ack()

        counts = sent_seqs_once_per_seq(router, client)
        # B 应收到的全部 cn 消息：seq2,3（删除前）+ seq4,6（删除后）
        for seq in (2, 3, 4, 6):
            self.assertIn(seq, counts, f"删除 A 后 B 仍应收到 seq{seq}")
            self.assertEqual(counts[seq], 1, f"seq{seq} 不应因重叠/重放重复派送")
        # 删除后仅 A 能命中的 seq5 没有任何帧
        self.assertNotIn(5, counts)
        # 删除前 A-only 的 seq1 历史投递与证据仍在、回执完整
        rec1 = router.connections[CONN_ID].deliveries[1]
        self.assertEqual(rec1.matched_group_ids, [GROUP_A])
        self.assertTrue(rec1.acked)
        trace1 = router.trace(CONN_ID, 1)
        ev_a = next(e for e in trace1.data["condition_evaluations"]
                   if e["group_id"] == GROUP_A)
        self.assertFalse(ev_a["active_now"])      # 组已删除
        self.assertTrue(ev_a["matched"])          # 历史证据仍成立
        self.assertIsNotNone(trace1.data["receipt"])

        # 删除后 B 的 seq4/6 投递记录上只有 B 证据，且均已回执
        for seq in (4, 6):
            rec = router.connections[CONN_ID].deliveries[seq]
            self.assertEqual(rec.matched_group_ids, [GROUP_B])
            self.assertTrue(rec.acked)

    def test_delete_during_pause_then_resume_replays_b_window(self):
        """暂停期间删除 A，恢复窗口必须把 B 窗口消息各投递一次。"""
        router, client = fresh_pair()

        # 基线：一条双命中消息并确认
        router.publish("tick", {"amount": 200, "region": "cn"})  # seq1
        client.drain_and_ack()

        router.pause(CONN_ID)
        # 暂停窗口内三条：B-only、A-only、双命中
        router.publish("tick", {"amount": 10, "region": "cn"})   # seq2 B-only
        router.publish("tick", {"amount": 200, "region": "us"})  # seq3 A-only
        router.publish("tick", {"amount": 200, "region": "cn"})  # seq4 双命中
        router.remove_group(CONN_ID, GROUP_A)

        report = router.resume(CONN_ID)
        self.assertEqual((report.from_seq, report.to_seq), (2, 4))
        frames = client.drain()
        seqs = [f["seq"] for f in frames]
        # 关键断言：B 仍应收到 seq2 与 seq4；A-only 的 seq3 不再派送
        self.assertEqual(seqs, [2, 4])
        self.assertEqual([f["matched_group_ids"] for f in frames],
                         [[GROUP_B], [GROUP_B]])
        for f in frames:
            client.ack(f)

        counts = sent_seqs_once_per_seq(router, client)
        self.assertEqual(counts[2], 1)
        self.assertEqual(counts[4], 1)
        self.assertNotIn(3, counts)
        # 两条 B 消息都拿到实际回执
        for seq in (2, 4):
            self.assertEqual(router.connections[CONN_ID].deliveries[seq].status.value, "acked")

        # seq4 的链路查询：投递证据来自 B；查询期全量判定显示已删除的 A
        # 在该序号版本下“原本也会命中”，但删除动作使其不再参与当前派送
        t4 = router.trace(CONN_ID, 4)
        self.assertEqual(t4.data["dedup"]["matched_group_ids_on_record"], [GROUP_B])
        a_eval = next(e for e in t4.data["condition_evaluations"] if e["group_id"] == GROUP_A)
        self.assertFalse(a_eval["active_now"])
        self.assertTrue(a_eval["matched"])
        self.assertIn("已删除/停用", t4.pretty())
        self.assertIsNotNone(t4.data["receipt"])

    def test_delete_b_instead_keeps_a_receiving(self):
        """反向删除：删掉 B（region），A（amount）的消息一条不丢。"""
        router, client = fresh_pair()
        router.pause(CONN_ID)
        router.publish("tick", {"amount": 200, "region": "cn"})  # seq1 双命中
        router.publish("tick", {"amount": 50, "region": "cn"})   # seq2 仅 B
        router.publish("tick", {"amount": 300, "region": "us"})  # seq3 仅 A
        router.remove_group(CONN_ID, GROUP_B)
        router.resume(CONN_ID)
        frames = client.drain()
        self.assertEqual([f["seq"] for f in frames], [1, 3])  # seq2 随 B 删除而不投递
        for f in frames:
            client.ack(f)
        for seq in (1, 3):
            rec = router.connections[CONN_ID].deliveries[seq]
            self.assertEqual(rec.matched_group_ids, [GROUP_A])
            self.assertTrue(rec.acked)

    def test_delete_all_groups_then_re_add_does_not_duplicate_ledger(self):
        router, client = fresh_pair()
        router.publish("tick", {"amount": 200, "region": "cn"})  # seq1
        client.drain_and_ack()
        router.remove_group(CONN_ID, GROUP_A)
        router.remove_group(CONN_ID, GROUP_B)
        # 所有组删除后，新消息无投递
        router.publish("tick", {"amount": 999, "region": "cn"})  # seq2
        self.assertEqual(len(client.transport.sent_log), 1)
        # 重新加回 B：新消息恢复投递，旧台账不受影响
        router.add_group(CONN_ID, GROUP_B, B_SPEC)
        router.publish("tick", {"amount": 1, "region": "cn"})   # seq3
        client.drain_and_ack()
        counts = sent_seqs_once_per_seq(router, client)
        self.assertEqual(counts.get(3), 1)
        self.assertEqual(counts.get(1), 1)


if __name__ == "__main__":
    unittest.main()
