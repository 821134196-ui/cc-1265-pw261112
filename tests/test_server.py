"""TCP JSONL 前端的端到端冒烟测试（真实 socket + 线程）。"""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from subrouter.server import JsonLineClient, RouterServer


class TcpServerTests(unittest.TestCase):
    def test_full_protocol_over_socket_including_deletion_recovery(self):
        with RouterServer(host="127.0.0.1", port=0) as server:
            port = server.port
            with JsonLineClient("127.0.0.1", port) as a, \
                 JsonLineClient("127.0.0.1", port) as b:
                # 两个 TCP 连接各自成为路由器连接
                info_a = a.call("connect", conn_id="tcp-a")
                info_b = b.call("connect", conn_id="tcp-b")
                self.assertEqual(info_a["conn_id"], "tcp-a")
                self.assertEqual(info_b["conn_id"], "tcp-b")

                a.call("subscribe", group="gA",
                       spec={"topic": "tick", "amount__gte": 100})
                a.call("subscribe", group="gB",
                       spec={"topic": "tick", "region": "cn"})
                b.call("subscribe", group="gA",
                       spec={"topic": "tick", "amount__gte": 100})

                # 路由器内部发布一条双命中消息 -> 两个 socket 各自收到一帧
                msg = server.router.publish("tick", {"amount": 200, "region": "cn"})
                self.assertEqual(msg.seq, 1)

                frame_a = a.next_frame(timeout=5)
                frame_b = b.next_frame(timeout=5)
                self.assertEqual(frame_a["seq"], 1)
                self.assertEqual(frame_a["match_group_count"], 2)
                self.assertEqual(set(frame_a["matched_group_ids"]), {"gA", "gB"})
                self.assertEqual(frame_b["matched_group_ids"], ["gA"])
                self.assertEqual(a.drain_frames(), [])
                self.assertEqual(b.drain_frames(), [])

                # 通过 socket 回执 -> 路由器收到实际 ack
                ack_data = a.call("ack", delivery_id=frame_a["delivery_id"])
                self.assertEqual(ack_data["status"], "acked")
                status = a.call("status")
                self.assertEqual(status["deliveries"][0]["status"], "acked")
                self.assertIsNotNone(status["deliveries"][0]["receipt"])

                # 暂停 + 窗口消息 + 删除重叠组 + 恢复：只剩 gB 的消息
                a.call("pause")
                server.router.publish("tick", {"amount": 10, "region": "cn"})   # seq2 gB
                server.router.publish("tick", {"amount": 200, "region": "us"})  # seq3 gA
                a.call("unsubscribe", group="gA")
                report = a.call("resume")
                self.assertEqual((report["from_seq"], report["to_seq"]), (2, 3))
                self.assertEqual(report["dispatched"], 1)

                frame2 = a.next_frame(timeout=5)
                self.assertEqual(frame2["seq"], 2)
                self.assertEqual(frame2["matched_group_ids"], ["gB"])
                # seq3 随 gA 删除不再派送；客户端不应再收到帧
                self.assertEqual(a.drain_frames(), [])
                a.call("ack", delivery_id=frame2["delivery_id"])

                # trace 命令走完整查询链路（JSON 可序列化）
                trace = a.call("trace", seq=2)
                self.assertEqual(trace["delivery"]["matched_group_ids"], ["gB"])
                self.assertTrue(trace["receipt"] is not None)
                groups = {e["group_id"]: e["active_now"]
                          for e in trace["condition_evaluations"]}
                self.assertEqual(groups, {"gA": False, "gB": True})

                # 协议错误不断连，返回 ok:false
                bad = a.call("ping")
                self.assertEqual(bad, {"pong": True})
                # 原始坏行：直接发一个非法 JSON
                a.sock.sendall(b"not-json\n")
                # 下一条正常命令仍可用
                self.assertEqual(a.call("ping"), {"pong": True})

    def test_auto_conn_id_and_unknown_command(self):
        with RouterServer(host="127.0.0.1", port=0) as server:
            with JsonLineClient("127.0.0.1", server.port) as c:
                data = c.call("connect")  # 自动分配 conn_id
                self.assertTrue(data["conn_id"].startswith("tcp-"))
                with self.assertRaises(RuntimeError):
                    c.call("bogus-cmd")
                self.assertEqual(c.call("ping"), {"pong": True})


if __name__ == "__main__":
    unittest.main()
