"""规范化端到端场景：重叠条件 / 版本边界 / 暂停改条件 / 确认丢失 / 删除回归。

``build_canonical_scenario`` 按固定脚本驱动路由器与脚本化客户端，
返回 :class:`ScenarioResult`，供 ``verify.py``、演示 CLI 与单元测试
共同使用，保证“演示的故事”和“被验证的行为”是同一份事实。

脚本时间线（seq 为消息日志位置）::

    连接 c1，订阅两个重叠组：
      gA = amount >= 100          （之后改为 amount >= 200）
      gB = region == "cn"

    seq1  amount=200 region=cn   活动期发布 -> 命中 A+B，派送 #1
    pause c1
      客户端处理 seq1 的回执，但 ack 被脚本丢弃（确认丢失）
    seq2  amount=50  region=cn     暂停期发布 -> 仅旧 A? 否；B 命中
    seq3  amount=200 region=us   暂停期发布 -> 旧 A 命中
    seq4  amount=150 region=cn    暂停期发布 -> 旧 A+B 重叠
    seq5  amount=150 region=us   暂停期发布 -> 仅旧 A 命中（边界关键：
                                  新 A 阈值 200 下不应命中，证明回放用旧条件）
    seq6  amount=80  region=us  暂停期发布 -> 都不命中
    修改 gA -> amount >= 200（边界 cutoff=6，新版 rev2 管辖 seq>=7）
    resume -> 恢复窗口 [1,6]：
      seq1 重放（同一条投递的第 2 次尝试，补送丢失的确认窗口）
      seq2..5 产生投递；seq5 的证据必须是 gA rev1（旧条件）
      客户端收齐并全部 ack
    seq7  amount=150 region=us   新条件下 A 不命中、B 不命中 -> 不投递
    seq8  amount=250 region=us    -> 新 A(rev2) 命中
    seq9  amount=150 region=cn   -> B 命中
    seq10 amount=250 region=cn   -> 新 A(rev2)+B 重叠，合并为一条
    pause
    seq11 amount=300 region=us  -> 删除 A 后无人命中（A 已删）
    seq12 amount=10  region=cn   -> B 仍应收到（删除回归关键点）
    seq13 amount=200 region=cn -> B 仍应收到（A 已删，不再作为当前条件）
    remove gA
    resume -> 窗口 [11,13] 仅按 gB 判定 -> seq12/13 各投递一次
    seq14 amount=5   region=cn   删除后新消息：B 照常
    seq15 amount=999 region=us  -> 无命中
    seq16 amount=500 region=cn  -> B 照常
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .journal import EventJournal
from .router import RecoveryReport, Router
from .transport import ScriptedClient

CONN_ID = "c1"
GROUP_A = "g_amount_threshold"
GROUP_B = "g_region_cn"

OLD_A_SPEC = {"topic": "tick", "amount__gte": 100}
NEW_A_SPEC = {"topic": "tick", "amount__gte": 200}
B_SPEC = {"topic": "tick", "region": "cn"}


@dataclass
class ScenarioResult:
    router: Router
    client: ScriptedClient
    journal_path: str | None
    steps: list[str] = field(default_factory=list)
    messages: dict[int, Any] = field(default_factory=dict)
    recovery_main: RecoveryReport | None = None
    recovery_deletion: RecoveryReport | None = None

    def step(self, text: str) -> None:
        self.steps.append(text)


def build_canonical_scenario(*, journal_path: str | Path | None = None,
                             journal: EventJournal | None = None) -> ScenarioResult:
    if journal is None:
        journal = EventJournal(journal_path) if journal_path is not None else EventJournal()
    router = Router(journal=journal)
    client = ScriptedClient(router, CONN_ID)
    result = ScenarioResult(
        router=router, client=client,
        journal_path=str(journal_path) if journal_path is not None else None,
    )

    router.add_group(CONN_ID, GROUP_A, OLD_A_SPEC, note="初始金额阈值 100")
    router.add_group(CONN_ID, GROUP_B, B_SPEC, note="中国区")
    result.step("连接 c1 建立，订阅重叠组 g_amount_threshold(A) 与 g_region_cn(B)")

    def publish(seq_hint: int, amount: int, region: str) -> int:
        msg = router.publish("tick", {"amount": amount, "region": region})
        result.messages[msg.seq] = msg
        return msg.seq

    # ---- 阶段 1：活动期第一条重叠消息，随后暂停，确认丢失发生在暂停窗口 ----
    s1 = publish(1, 200, "cn")
    result.step(f"seq{s1}: amount=200 region=cn，命中 A+B，生成唯一投递 {CONN_ID}#{s1}（尝试#1）")
    router.pause(CONN_ID)
    result.step("c1 暂停：路由器停止向客户端推送")

    f1 = client.drain()[0]
    ack_reached = client.ack(f1, drop=True, reason="暂停期间 ack 帧在本地传输中丢失")
    assert ack_reached is False
    result.step("客户端处理 seq1 并发出 ack，但该确认被脚本丢弃（router 未收到，投递保持 sent）")

    # ---- 阶段 2：暂停期间消息流入 + 修改条件 ----
    publish(2, 50, "cn")
    publish(3, 200, "us")
    publish(4, 150, "cn")
    publish(5, 150, "us")
    publish(6, 80, "us")
    result.step("暂停期间发布 seq2..seq6（日志持续追加，路由器未增量派发）")

    router.update_group(CONN_ID, GROUP_A, NEW_A_SPEC, note="阈值收紧到 200")
    result.step("修改 A：amount>=100 -> amount>=200；边界 cutoff=6，A rev2 管辖 seq>=7，"
                "seq<=6 的历史回放仍用 A rev1")

    # ---- 阶段 3：恢复，重放窗口 [1,6] ----
    report = router.resume(CONN_ID)
    result.recovery_main = report
    result.step(
        f"resume：恢复窗口 [{report.from_seq},{report.to_seq}]，"
        f"扫描 {report.scanned} 条，派发 {report.dispatched} 次"
        f"（其中旧未确认重投 {report.redelivered} 次，新建投递 {report.created} 条）"
    )
    frames = client.drain()
    for f in frames:
        client.ack(f)
    result.step(f"客户端收到恢复窗口帧 {[f['seq'] for f in frames]}（seq1 为丢失确认后的重投），"
                f"本次全部 ack 到达路由器")

    # ---- 阶段 4：新条件管辖的后续消息 ----
    publish(7, 150, "us")
    publish(8, 250, "us")
    publish(9, 150, "cn")
    publish(10, 250, "cn")
    frames = client.drain_and_ack()
    phase4_seqs = sorted({
        rec.frame["seq"] for rec in client.transport.sent_log
        if rec.conn_id == CONN_ID and rec.frame["seq"] >= 7 and rec.frame["seq"] <= 10
    })
    result.step(f"新条件下发布 seq7..10；实际派送 seq={phase4_seqs}，ack 到达结果 {frames}")

    # ---- 阶段 5：再次暂停 + 删除重叠条件 + 恢复窗口 ----
    router.pause(CONN_ID)
    publish(11, 300, "us")
    publish(12, 10, "cn")
    publish(13, 200, "cn")
    result.step("再次暂停，发布 seq11..13；其中 seq12/13 只依赖 B（region=cn）")
    router.remove_group(CONN_ID, GROUP_A)
    result.step("删除重叠条件组 A（g_amount_threshold）；B 保持订阅")

    del_report = router.resume(CONN_ID)
    result.recovery_deletion = del_report
    result.step(
        f"删除后 resume：窗口 [{del_report.from_seq},{del_report.to_seq}]，"
        f"仅按活动组 B 判定，派发 {del_report.dispatched} 次"
    )
    frames = client.drain()
    for f in frames:
        client.ack(f)
    result.step(f"删除回归窗口客户端收到 seq={[f['seq'] for f in frames]} 并全部回执")

    # ---- 阶段 6：删除后的实时消息 ----
    publish(14, 5, "cn")
    publish(15, 999, "us")
    publish(16, 500, "cn")
    client.drain_and_ack()
    result.step("删除后实时发布 seq14..16：B 仍命中 seq14/16，seq15 无命中")

    return result
