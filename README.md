# subrouter —— 本地订阅路由器

一个零第三方依赖（Python 3.10+ 标准库）的本地订阅路由器实现，围绕六条
明确的语义要求构建，并附带**可执行的验收脚本与 36 个自动化测试**：

1. 同一个连接可订阅**多组重叠条件**；
2. 一条消息即使被多组条件同时命中，也**只派送一次**，但保留全部匹配证据；
3. 修改条件后，**历史回放按旧条件、后续消息按新条件**判定（版本时间线 +
   日志序号边界）；
4. 暂停期间发生条件修改与客户端确认丢失时，恢复过程**重放对应窗口**
   （幂等、按序、at-least-once）；
5. 提供**从匹配证据到实际回执的完整链路查询**（`Router.trace`）；
6. 专项验证：**删掉一个重叠条件不会丢掉另一个条件仍应收到的消息**。

---

## 快速开始

```bash
# 一键自检：12 项端到端硬性检查 + 打印关键链路（退出码 0 = 全部通过）
python3 verify.py

# 等价入口（带中文叙事与 trace 渲染）
python3 -m subrouter demo

# 查看某条消息的完整链路（可选序号 1/5/7/10/13）
python3 -m subrouter trace --seq 1
python3 -m subrouter trace --seq 13 --json

# 运行全部 36 个 unittest（pytest 亦可：pytest tests/）
python3 -m unittest discover -s tests -v
bash run_checks.sh          # verify.py + 全部测试

# 启动本地 JSONL over TCP 路由器（默认 127.0.0.1:8765）
python3 -m subrouter serve --host 127.0.0.1 --port 8765
```

所有代码与测试都在本仓库内，不访问网络、不依赖第三方包。

---

## 需求 → 实现 → 验证 映射

| 需求 | 实现位置 | 关键验证 |
| --- | --- | --- |
| 同一连接多组重叠条件 | `Router.add_group`，`Connection.groups: dict[group_id, GroupState]` | `test_router_core.OverlapDedupTests`、`test_core.PredicateDSLTests` |
| 多组命中只派送一次 | 去重锚点 `(conn_id, seq)`：每条消息每连接只有一条 `DeliveryRecord`；多组证据合并进同一条记录与同一帧 | `test_multi_group_match_delivers_exactly_once`、`test_same_conditions_as_two_groups_still_one_delivery`、`test_canonical_scenario.test_frame_sequence_and_dedup` |
| 改条件：历史走旧、后续走新 | `GroupState.versions` 只追加版本线；修改时以日志尾序号 `cutoff` 为界，新版 `since_seq=cutoff+1`；`version_for_seq(seq)` 选管辖版本 | `test_condition_version_boundary` 系列、`test_version_boundary_evidence`（seq5 旧版 rev1 命中 150；seq7 新版 rev2 拒绝同值消息） |
| 暂停期改条件 + ack 丢失 → 恢复重放窗口 | `Router.pause/resume/recover`；窗口起点 `min(scan_pos, 最早未确认投递 seq)`；`ScriptedClient.ack(drop=True)` 模拟丢确认；丢 ack 的投递保持 `sent`，恢复时追加尝试而非新建记录 | `test_lost_ack_during_pause_is_replayed_with_same_record`、`test_pause_stops_dispatch_resume_replays_window`、`JournalRestoreTests`（JSONL 重启恢复） |
| 匹配证据 → 实际回执查询 | `Router.trace(conn_id, seq)` → `Trace`（JSON 可序列化 + 中文 `pretty()`）：逐组×版本×子句判定、去重决策、每次派送尝试、丢确认、回执、事件时间线 | `TraceQueryTests`、`test_trace_is_json_serializable_and_chain_complete`、`verify.py` 打印 seq 1/5/13 |
| 删重叠条件不丢另一条件的消息 | `Router.remove_group` 只把组标记 `active=False`（保留版本线与台账）；恢复扫描只判定活动组，既有投递/证据/回执不被抹除 | `tests/test_deletion.py` 4 个用例（活动删除、暂停窗口删除、反向删除 B、全删后重加）、`test_canonical_scenario.test_deletion_does_not_lose_b_messages`、TCP 协议用例 |

---

## 核心语义

### 1. 消息日志与序号坐标

`MessageLog` 是只追加的事实来源，消息发布即分配单调 `seq`（从 1 开始，
等于列表下标 +1）。条件版本边界、恢复窗口、投递台账全部以 `seq` 为坐标，
因此回放是确定性的、可审计的。

### 2. 条件 DSL

条件规格是 JSON 可序列化的 dict：

```python
{"topic": "tick", "amount__gte": 100, "region": "cn"}          # 裸键 = eq；__op 后缀
{"$all": [{"a__gt": 1}, {"$any": [{"b": "x"}, {"c__lt": 9}]}]} # 组合
{"$not": {"region": "cn"}}
{} / None                                                        # 匹配全部
```

支持操作符：`eq/ne/gt/gte/lt/lte/in/nin/contains/not_contains/exists/
regex/between`，字段支持 `a.b.c` 点路径（`fields`/`payload`）。每次求值
产出逐子句 `ClauseResult(field, op, expected, actual, matched, note)`，
这是匹配证据的最小单元；字段缺失也只产生“未命中 + 说明”，不抛异常。

### 3. 重叠去重：一个连接 × 一条消息 = 一条投递

`_scan` 对每条消息评估该连接的全部活动条件组。只要至少一组命中，就按
`delivery_id = f"{conn_id}#{seq}"` 取得/创建**唯一** `DeliveryRecord`：

- `evaluations` 保存所有组（含未命中组）的版本化判定证据；
- `matched_group_ids` 是命中的组；
- `_dispatch` 每次只构造**一帧**（帧内带 `matched_groups` 证据列表）
  交给传输层；
- 因此“命中 N 组”在派送层恒等于 1 次。恢复重放/丢确认重传会向同一
  记录追加 `Attempt`（at-least-once），但绝不会新建第二条记录 ——
  “多组去重”与“重放重传”是两个不同机制，trace 中分别可见。

### 4. 条件版本时间线（旧条件管历史，新条件管后续）

每个条件组持有只追加的 `versions: list[ConditionVersion]`：

- 初次订阅：`rev=1, since_seq=1`（管辖全部被扫描的序号）；
- 每次 `update_group` 时取当前日志尾 `T = log.tail_seq()`，追加
  `rev=k+1, installed_seq=T, since_seq=T+1`；
- `GroupState.version_for_seq(seq)` 选择最后一个 `since_seq <= seq`
  的版本。

于是边界语义被精确表达为：**`seq <= T` 的历史回放走旧版本，
`seq >= T+1` 的后续消息走新版本**。多次修改形成多段时间线，
每段各归其版本。删除组不删除版本线，所以事后查询任意历史 seq 的证据
仍能还原“当时到底按哪个条件判定”。

规范化场景中的决定性例子（把 A 从 `amount>=100` 收紧到 `>=200`，
边界 cutoff=6）：

| seq | amount/region | 正确判定 | 结果 |
| --- | --- | --- | --- |
| 5 | 150 / us | 历史窗口，A **rev1(≥100)** 命中 | 投递（证据 rev=1） |
| 7 | 150 / us | 后续消息，A **rev2(≥200)** 不命中、B 也不命中 | 不投递 |
| 8 | 250 / us | A rev2 命中 | 投递（证据 rev=2） |
| 10 | 250 / cn | A rev2 + B rev1 重叠 | 合并为 1 条投递 |

### 5. 暂停与恢复窗口

- `pause(conn)` 后，`publish` 不再对该连接增量扫描/派发（消息照常入日志）；
- `resume(conn)` 置为 active 并调用 `recover`：

```
from_seq = min(conn.scan_pos, 所有 status != acked 的投递 seq)
窗口     = [from_seq, log.tail_seq]
```

  这一个起点同时覆盖两类缺口：暂停期间从未扫描的新消息（由
  `scan_pos` 代表），以及已发出但 ack 丢失/传输失败的在途投递
  （由最早未确认记录代表）。
- 窗口扫描使用版本时间线重新判定；已存在的投递记录幂等复用；
  随后按 seq 顺序对所有**未 ACKED** 记录执行派送：新记录首发、
  `sent`/`failed` 记录追加尝试（重投）；已 ACKED 的不重复派送。
- 恢复过程写 `recovery.started/finished`（带 `from_seq/to_seq/
  dispatched/redelivered/created`）事件与 `RecoveryReport`。

确认丢失由 `ScriptedClient.ack(frame, drop=True)` 显式建模：客户端
记录了 ack 尝试，但路由器只收到 `ack.lost` 事件与 `AckLoss` 证据，
投递状态保持 `sent` —— 下次恢复必然重放该窗口。真实部署中把
`InMemoryTransport` 换成 socket/队列传输即可，路由器核心不变。

### 6. 删除重叠条件的保证

`remove_group` 仅置 `GroupState.active=False`：

- 未来扫描不再评估该组，因此只靠被删组命中的新消息不再投递
  （这是删除的预期效果）；
- 其它活动组的判定、投递台账、派送尝试、回执全部原样保留；
- 暂停窗口中删除后恢复，窗口按剩余组重新判定，剩余组应得消息
  每条恰好一帧、逐一可回执；
- `trace` 查询时会对**所有组（含已删除）**按版本时间线复算证据，
  并标注 `active_now=false`，于是可以同时看到“被删组在历史位置
  原本也会命中”与“实际投递由仍存活的组产生”。

专项回归（`tests/test_deletion.py` + 规范化场景断言）覆盖：

- 活动状态删 A：B 的删除前/后消息（seq 2,3,4,6）全部各一帧且已回执；
  删除后仅 A 命中的 seq5 不投递；A 的历史投递 seq1 证据与回执仍在；
- 暂停期间删 A 再恢复：窗口 `[2,4]` 只收到 B 的 seq2/seq4，
  A-only 的 seq3 不投递，各一帧；
- 反向删除 B：A 的双命中/A-only 消息（seq1/3）照常；
- 两组全删后重新加回 B：旧台账不重复、新消息恢复。

### 7. 链路查询 `Router.trace`

```python
trace = router.trace("c1", 1)          # seq=1 的完整链路
trace.to_dict()                        # 纯 JSON 可序列化字典
print(trace.pretty())                  # 中文人读报告
trace.to_json()                        # JSON 字符串
```

档案包含：

- `message`：消息本体；
- `condition_evaluations`：每个组（含已删除）在该 seq 上的**管辖版本**、
  条件描述、逐子句 expected/actual/matched；
- `dedup`：去重键、记录上合并的组、投递记录是否存在、实际帧数；
- `delivery`：状态机、每次 `Attempt`（序号/时间/结果/帧）、
  `receipt`（ack_id/时间/到达方式）、`ack_losses`；
- `timeline` / `connection_timeline`：与该消息相关的全部事件及
  连接级暂停/恢复事件，按 eid 排序；
- `verdict`：一句话结论。

底层 `EventJournal` 记录全部领域事件（发布、开连接、组增改删、
每次求值、投递创建/尝试、ack 收到/丢失、暂停/恢复、游标推进），
也可直接 `router.journal.query(kind=..., conn_id=..., seq=...)` 审计。

### 8. 持久化与进程重启恢复（可选）

`EventJournal(path="journal.jsonl")` 以 JSONL 追加落盘（每行一个事件，
flush）。新进程用同一文件构造 `EventJournal`（自动载入历史）→
`Router(journal=...).restore_from_journal()` 折叠出消息日志、连接、
条件版本线、投递台账/尝试/回执/丢确认 → 挂接新传输 → `resume()`
即可重放未确认窗口。`tests/test_router_core.py::JournalRestoreTests`
验证了“Router A 暂停 + 丢 ack + 改条件后关闭 → Router B 重建并恢复”
的完整链路。

### 9. TCP JSONL 前端（可选）

`python3 -m subrouter serve` 启动多线程 TCP 服务；每行一个 JSON：

```jsonc
// 请求
{"id":"1","cmd":"connect","conn_id":"c1"}
{"id":"2","cmd":"subscribe","group":"gA","spec":{"topic":"tick","amount__gte":100}}
{"id":"3","cmd":"update","group":"gA","spec":{"topic":"tick","amount__gte":200}}
{"id":"4","cmd":"unsubscribe","group":"gA"}
{"id":"5","cmd":"pause"} / {"cmd":"resume"}
{"id":"6","cmd":"ack","delivery_id":"c1#1"}
{"id":"7","cmd":"trace","seq":1}
{"id":"8","cmd":"status"} / {"cmd":"publish","topic":"tick","fields":{...}}
// 响应与异步推送
{"type":"response","id":"1","ok":true,"data":{...}}
{"type":"delivery","delivery_id":"c1#1","seq":1,"matched_group_ids":[...],"attempt":1,...}
```

`subrouter.server.JsonLineClient` 是带后台读线程的测试/脚本客户端
（自动分离响应与 delivery 帧）；`tests/test_server.py` 在真实 socket
上验证了协议、异步推送、ack、暂停-删除-恢复与 trace 命令；
另有 4 订阅者 × 50 消息的并发压测（全部按序送达、回执落账）。

---

## 编程示例

```python
from subrouter import Router, ScriptedClient

router = Router()
client = ScriptedClient(router, "alice")          # 内部用 InMemoryTransport 并 connect

router.add_group("alice", "orders_high",
                 {"topic": "order", "amount__gte": 100})
router.add_group("alice", "orders_cn",
                 {"topic": "order", "region": "cn"})

router.publish("order", {"amount": 200, "region": "cn"})  # 命中两组 -> 一帧
frame = client.drain()[0]
assert frame["match_group_count"] == 2
assert frame["matched_group_ids"] == ["orders_high", "orders_cn"]

client.ack(frame)                                  # 回执到达
trace = router.trace("alice", frame["seq"])        # 证据 -> 回执全链路
print(trace.pretty())

# 修改条件：边界之前的历史回放仍用旧条件
router.update_group("alice", "orders_high", {"topic": "order", "amount__gte": 200})

# 暂停 / 丢 ack / 恢复重放
router.pause("alice")
router.publish("order", {"amount": 150, "region": "us"})
router.resume("alice")                             # 重放窗口
```

---

## 目录结构

```
/workspace
├── verify.py                  # 根目录验收入口（12 项断言 + 链路打印）
├── run_checks.sh              # verify.py + unittest 一键全检
├── pyproject.toml             # 包元数据 / pytest pythonpath
├── conftest.py                # 保证 pytest 下可 import subrouter
├── README.md
├── subrouter/
│   ├── __init__.py            # 公开 API 导出
│   ├── predicate.py           # 条件 DSL、编译、逐子句匹配证据
│   ├── model.py               # Message / ConditionVersion / DeliveryRecord /
│   │                          #   GroupState(版本时间线) / Attempt / Receipt ...
│   ├── log.py                 # 只追加消息日志（seq 坐标）
│   ├── journal.py             # 事件日志 + JSONL 持久化
│   ├── transport.py           # InMemoryTransport + ScriptedClient（含丢 ack 脚本）
│   ├── router.py              # 路由核心：订阅/版本边界/去重台账/暂停恢复/ack/重建
│   ├── trace.py               # 证据→回执链路查询与中文渲染
│   ├── scenario.py            # 规范化端到端脚本（演示与测试共用同一份事实）
│   ├── demo.py                # demo/verify 自检（12 项检查）
│   ├── server.py              # 可选 TCP JSONL 服务 + JsonLineClient
│   ├── cli.py / __main__.py   # python -m subrouter {demo,verify,trace,tests,serve}
└── tests/
    ├── test_core.py            # DSL 操作符/组合/证据 + 版本时间线选版
    ├── test_router_core.py     # 去重/版本边界/暂停恢复/丢ack/失败重试/trace/重启
    ├── test_deletion.py        # ★ 删除重叠条件回归（4 用例，含双向/暂停窗口）
    ├── test_canonical_scenario.py  # 规范化场景总验收（7 用例）
    └── test_server.py          # 真实 TCP socket 协议集成测试
```

## 测试与验证结果

- `python3 -m unittest discover -s tests`：**36 tests OK**
  （pytest 9 下同样 `36 passed, 15 subtests passed`）；
- `python3 verify.py`：**12/12 检查 PASS**，退出码 0；
- TCP 并发压测：4 连接 × 50 消息全部按序送达并回执；
- JSONL 重启恢复用例通过（见 `JournalRestoreTests`）。

## 设计边界说明

- 核心路由器是**进程内、单日志、本地**的实现；传输层是可替换接口
  （`Transport.send`），默认内存实现与可选 TCP JSONL 前端；
- 去重保证的粒度是「同一连接对同一消息的一次投递世代」：多组重叠
  合并为一条记录/一帧；丢确认后的恢复属于 at-least-once 重传，
  以 `Attempt` 次数显式记录，客户端可按 `dedup_key`/`(conn,seq)`
  做幂等去重（`ScriptedClient.duplicate_frames` 会标注重复帧）；
- 时间戳使用本机 `time.time()`，测试不依赖真实时钟间隔。
