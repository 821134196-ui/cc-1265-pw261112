"""端到端演示 + 自检：运行规范化场景，打印叙事与关键链路，并执行硬性断言。

用法::

    python3 -m subrouter demo          # 演示 + 自检（失败则退出码 1）
    python3 verify.py                  # 等价的仓库根目录入口
"""

from __future__ import annotations

import sys
from dataclasses import dataclass

from .scenario import CONN_ID, GROUP_A, GROUP_B, build_canonical_scenario


@dataclass
class Check:
    name: str
    ok: bool
    detail: str = ""


def run_demo(*, verbose: bool = True) -> int:
    result = build_canonical_scenario()
    router = result.router
    client = result.client
    checks: list[Check] = []

    def check(name: str, condition: bool, detail: str = "") -> bool:
        checks.append(Check(name, bool(condition), detail))
        return bool(condition)

    if verbose:
        print("=" * 78)
        print("本地订阅路由器 · 端到端演示（重叠条件 / 版本边界 / 暂停恢复 / 删除回归）")
        print("=" * 78)
        for i, step in enumerate(result.steps, 1):
            print(f"[步骤 {i:02d}] {step}")
        print()

    # ---- 硬性验收断言（与 tests/ 下 unittest 同源语义） ----
    frame_seqs = [rec.frame["seq"] for rec in client.transport.sent_log
                  if rec.conn_id == CONN_ID]
    check("多组重叠命中只派送一次（帧序列）",
          frame_seqs == [1, 1, 2, 3, 4, 5, 8, 9, 10, 12, 13, 14, 16],
          f"实际帧 seq 序列={frame_seqs}（seq1 因 ack 丢失重投一次）")

    by_seq = {d.seq: d for d in router.list_deliveries(CONN_ID)}
    check("每条消息只有一条投递记录（去重锚点 = 连接+序号）",
          sorted(by_seq) == [1, 2, 3, 4, 5, 8, 9, 10, 12, 13, 14, 16],
          f"记录序号={sorted(by_seq)}")
    check("seq1/4/10 双组重叠合并为一条投递且证据齐全",
          all(len(by_seq[s].matched_group_ids) == 2 for s in (1, 4, 10)))
    check("seq1 经历 1 次确认丢失 + 恢复重投，最终收到回执",
          len(by_seq[1].attempts) == 2 and len(by_seq[1].ack_losses) == 1
          and by_seq[1].acked and by_seq[1].receipt.attempt_no == 2)
    check("其余 11 条投递均已收到实际回执",
          all(by_seq[s].acked for s in by_seq if s != 1))

    t5 = router.trace(CONN_ID, 5).data
    a5 = next(e for e in t5["condition_evaluations"] if e["group_id"] == GROUP_A)
    amount5 = next(c for c in a5["clauses"] if c["field"] == "amount")
    check("修改条件后的历史回放按旧条件处理（seq5 用 A rev1, 阈值100, 150 命中）",
          a5["version"]["rev"] == 1 and a5["matched"]
          and amount5["expected"] == 100 and amount5["actual"] == 150)

    t7 = router.trace(CONN_ID, 7).data
    a7 = next(e for e in t7["condition_evaluations"] if e["group_id"] == GROUP_A)
    check("修改后的后续消息按新条件判定（seq7 用 A rev2, 阈值200, 150 不命中且无投递）",
          a7["version"]["rev"] == 2 and not a7["matched"] and t7["delivery"] is None)

    t10 = router.trace(CONN_ID, 10).data
    revs = {e["group_id"]: e["version"]["rev"]
            for e in t10["condition_evaluations"]}
    check("跨版本重叠消息 seq10 的证据版本为 A rev2 + B rev1",
          revs == {GROUP_A: 2, GROUP_B: 1}
          and t10["dedup"]["matched_group_ids_on_record"] == [GROUP_A, GROUP_B])

    counts: dict[int, int] = {}
    for rec in client.transport.sent_log:
        if rec.conn_id == CONN_ID:
            counts[rec.frame["seq"]] = counts.get(rec.frame["seq"], 0) + 1
    cn_seqs = [1, 2, 4, 9, 10, 12, 13, 14, 16]
    check("删除重叠条件 A 后，B 仍应收到的 9 条 cn 消息一条不丢、每条至多重投 1 次",
          all(counts.get(s) == (2 if s == 1 else 1) for s in cn_seqs),
          f"各 seq 帧数={counts}")
    check("删除 A 后仅 A 命中的 seq11/seq15 不再派送",
          11 not in counts and 15 not in counts)
    check("删除窗口 seq12/13 与删除后实时 seq14/16 均由 B 独立投递并回执",
          all(by_seq[s].matched_group_ids == [GROUP_B] and by_seq[s].acked
              and counts[s] == 1 for s in (12, 13, 14, 16)))
    check("已删除组 A 的历史证据与回执仍可查询（不被删除动作抹除）",
          not router.groups(CONN_ID)[GROUP_A].active
          and router.trace(CONN_ID, 8).data["receipt"] is not None)

    if verbose:
        # 打印三条代表性链路：丢确认重投、旧条件历史证据、删除后的 B 投递
        for seq in (1, 5, 13):
            print(router.trace(CONN_ID, seq).pretty())
        print("=" * 78)
        print("自检结果")
        print("=" * 78)
        for c in checks:
            mark = "PASS" if c.ok else "FAIL"
            line = f"[{mark}] {c.name}"
            if c.detail and (not c.ok or True):
                line += f"\n        {c.detail}"
            print(line)
        passed = sum(1 for c in checks if c.ok)
        print("-" * 78)
        print(f"共 {len(checks)} 项检查，通过 {passed} 项，失败 {len(checks) - passed} 项。")
        if passed == len(checks):
            print("ALL CHECKS PASSED ✅  （删除一个重叠条件不会丢掉另一个条件应收的消息）")
        else:
            print("SOME CHECKS FAILED ❌")
    return 0 if all(c.ok for c in checks) else 1


def main(argv: list[str] | None = None) -> int:
    return run_demo(verbose=True)


if __name__ == "__main__":
    sys.exit(main())
