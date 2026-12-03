# Ops Handoff Ledger（运维指令交接器）

记录一批部署命令的三种事实：**已请求**（`REQUESTED`，从未发给执行端）、
**真正生效**（`EFFECTIVE`，执行端确认有副作用）、以及**只收到部分回执**
（`PARTIAL` / `INFLIGHT`，结果未知）。核心约束只有一条：

> 一条命令一旦可能到达执行端，在查证出结果之前，账本不允许任何终端再次
> 发送它。结果未知时“重跑一次”正是部署被应用两次的原因。

交班时，新终端可以把**从未发送**的命令直接接手执行；对于**结果待确认**的
命令，只允许查证（probe），不允许执行。所有状态、回执、查证与交接都落在
SQLite（WAL，`synchronous=FULL`）里，因此杀进程、拔电、换终端都不会丢事实。

## 快速开始

```bash
python3 -m ops_handoff.cli init --db ledger.db --executor executor.db
python3 -m ops_handoff.cli executor --db ledger.db --executor executor.db host web1
python3 -m ops_handoff.cli executor --db ledger.db --executor executor.db host web2

# 提交一批命令，按主机交接
python3 -m ops_handoff.cli --db ledger.db --executor executor.db --terminal A \
  submit --batch release-42 --mode host \
  --plan-json '[{"command":"systemctl reload nginx","host":"web1"},
                {"command":"systemctl reload nginx","host":"web2"}]'

python3 -m ops_handoff.cli --db ledger.db --executor executor.db --terminal A \
  claim --batch release-42
python3 -m ops_handoff.cli --db ledger.db --executor executor.db --terminal A \
  run --attempt 'release-42#000'
```

`run` 在命令已经发过、但结果未确认时以退出码 **4** 拒绝，并打印必须查证的
`execution_ids`；`verify` 才能把它推进。

每次部署前的安全检查（主机可达、非维护态）都在账本事务里先查执行端；失败时
**不会**留下任何 run 记录，所以仍然可以安全地稍后重试。

## 命令生命周期

```
REQUESTED ──dispatch──> INFLIGHT ──receipt──> PARTIAL ──receipt──> EFFECTIVE
    │                      │  │                                     (终态, 禁止重跑)
    │                      │  └──receipt──> FAILED                 (需人工决定)
    │                      │
    │                      ├──cancel──> CANCELLED_UNSETTLED ──ack(aborted)──> CANCELLED_SETTLED
    │                      │                     └──晚到 EFFECTIVE──> EFFECTIVE
    │                      └──probe────> UNKNOWN / EFFECTIVE / NOT_EXECUTED
    │
    └──cancel──> CANCELLED_SETTLED          NOT_EXECUTED ──dispatch──> INFLIGHT
```

* `NOT_EXECUTED` 只在一个可证明的情况下产生：run 记录先于发送落盘（write-ahead），
  但该 run 从未收到执行端 ack，且执行端根本没有这个 `execution_id`。也就是说，
  进程恰好死在“写完意图、还没发送”之间。
* 只要 run 收到过 ack，即使执行端说没见过这个 id，也只能是 `UNKNOWN`——宁可
  人工查证，也不重发。
* `EFFECTIVE` 一旦确认就是终态。晚到的 `FAILED` 回执被忽略并记为 anomaly；
  晚到的 `EFFECTIVE` 可以推翻 `CANCELLED_UNSETTLED` / `CANCELLED_SETTLED`，
  因为副作用已经发生。
* 取消只在命令**尚未开始**时才算数。已经开始、取消被“确认”但未中止的命令保持
  `CANCELLED_UNSETTLED`，直到查证确认没有副作用。

## 交接的两种粒度

| | `--mode batch` | `--mode host` |
|---|---|---|
| 锁 | 整批一把租约 | 每台主机一把租约 |
| 崩溃后 | 活着的终端必须等租约到期才能碰**任何**命令 | 立即可接手未触碰的主机 |
| 竞争 | 串行，无并发 | 多终端可同时推进不同主机 |
| 风险 | 恢复慢；租约短则更慢 | 需要按主机顺序 claim，多了协调开销 |

两种模式共用同一套“先查证后执行”规则，所以 benchmark 测到的差异只是锁粒度，
不是用安全性换速度。

### 交接流程

```bash
# 新终端 B：claim 能拿到的单位，列出哪些可直接跑、哪些只能查证
python3 -m ops_handoff.cli ... --terminal B handoff --batch release-42

# 一步到位：claim → 对自己名下待确认命令逐一 verify → 执行剩余可执行命令
python3 -m ops_handoff.cli ... --terminal B handoff --batch release-42 --execute
```

`handoff` 的输出把命令分成 `executable` / `verify` / `blocked` / `done`，
并给出每把租约是否仍被旧终端持有（`live`）。`verify` 只允许当前持有单位租约的
终端调用；否则拿到 `not_owner`。

## 多终端竞争、日志乱序、取消后晚回执

本地执行端 `ops_handoff/executor.py` 是一个**文件后端**的模拟器，专门制造真实
分布式系统的坏情况：

* 每个发送都带调用方生成的 `execution_id`。同一个 id 重发会被去重；两个终端
  生成两个 id 则真的会应用两次——双副作用会被账本标记为 `double_effect` 阻塞性
  anomaly。
* 副作用与回执解耦：`lose_effective` 让副作用真的发生但 EFFECTIVE 回执永远不来，
  这只能靠 `verify` 补回来。
* `reorder` 让低序号回执延迟到达。账本按 `(execution_id, seq)` 单调应用，乱序到达
  的旧回执被记为 `stale_receipt`，绝不回退已确认状态。
* 取消后晚回执：取消只在命令开始前有效；开始后的取消被确认也不会 Settle，
  直到 probe 证明没有副作用。晚到的 EFFECTIVE 会正确推翻取消。

CLI 可直接驱动这些场景，例如：

```bash
python3 -m ops_handoff.cli executor --db ... --executor ... plan \
  --attempt 'release-42#000' --json '{"lose_effective": true, "reorder": 800}'
python3 -m ops_handoff.cli executor --db ... --executor ... advance --ms 1000
python3 -m ops_handoff.cli --db ... --executor ... --terminal A \
  verify --attempt 'release-42#000'
```

## 测试

```bash
python3 -m unittest discover -s tests -t .
```

* `tests/test_lifecycle.py` — 生命周期不变量：部分回执、丢失回执、写前崩溃可安全
  重发、已 ack 的 id 丢失不可重发、失败不隐式重试、双副作用 anomaly。
* `tests/test_cancel_handoff.py` — 取消竞争、晚到回执、乱序日志、交接
  verify-before-execute、force 抢占冻结旧终端命令、非所有者被拒。
* `tests/test_concurrency.py` — 真实多进程抢同一 SQLite 文件，验证不会重复执行、
  不丢行、每个 attempt 恰好一次 dispatch。
* `tests/test_cli.py` — 端到端 CLI 会话、交接子命令、显式 requeue 审计。
* `tests/test_executor.py` — 故障注入本体：副作用与回执解耦、同 id 去重、双 id
  双副作用、取消只在开始前生效、乱序保持日志时间。

## 基准：整批锁 vs 按主机交接

```bash
python3 -m ops_handoff.bench --hosts 12 --crash-after 3 --lease-ms 300000
```

模拟：终端 A 连续发送 3 条命令后崩溃（不再心跳、不查证），终端 B 立刻到达。
指标是 B **能发出第一条 A 没发过的命令**的时间：

* `batch`：B 必须等 A 的租约到期（上例 5 分钟）才能碰整批，包括 A 从未触碰的主机。
* `host`：B 立即接手未触碰的主机，时间是 0；A 在飞行的主机仍然只能 verify，
  等副作用确认后才可能执行。

两者都不会重发 A 已发送且结果未知的命令，每个命令副作用最多 1 次。

结论：按主机交接把“恢复可执行”从**租约时长**解耦为**旧任务实际完成时间**；
整批锁简单，但崩溃后整批等待一段固定租约。租约越短恢复越快、但误抢活终端的
概率越高——这是这里唯一的调参权衡。

## 目录

```
ops_handoff/
  state.py     生命周期状态、转换守卫、结构化错误
  db.py        SQLite schema、WAL 连接、BEGIN IMMEDIATE 写事务
  receipts.py  回执按 (execution_id, seq) 单调应用；矛盾记 anomaly
  ledger.py    批次建档、claim/lease、dispatch、verify、cancel、handoff plan
  executor.py  本地文件后端模拟执行端（丢回执/乱序/取消竞争/双应用）
  cli.py       操作员命令
  bench.py     两种交接粒度的恢复速度基准
tests/         生命周期、取消/交接、多进程竞争、CLI
```

## 明确的非目标

* 这不是一个任务队列：它不重试、不调度、不自动重放。`FAILED` 需要人决定是否
  重试，`UNKNOWN` 需要人查证。
* 模拟执行端不是生产执行端。真实环境应把 `dispatch`/`probe`/`cancel` 换成对
  Ansible/Kubernetes/SSH 的适配器，并保持同样的“带执行 id、效果与回执分离、
  按 id 查证”契约。
* 租约用墙钟时间。跨机器时钟漂移较大时应把 `db.now` 的时钟源换成单调时钟加
  共享基准。
