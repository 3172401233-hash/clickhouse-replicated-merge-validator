# ReplicatedMergeTree 后台 Merge / Mutation  Leader 切换安全设计

## 1. 问题陈述与故障根因

副本表在后台执行 merge 与 mutation 期间发生 leader 切换，旧 leader 的
mutation 在合并产生的新 part 上被再次重放，观察到四类数据正确性问题：

1. **删除被重复应用**：旧 mutation 重放到合并后的新 part，另一副本仍保留
   被删除的行，副本间行集永久分叉。
2. **重复数据**：同一业务行同时存在于旧 part 与新 part，merge 重放后出现
   两份。
3. **跨时间点读取跳变**：副本拉取进度（log pointer）与 mutation 版本
   （mutation pointer）来自两个不同时间点，切换窗口内查询结果前后跳变。
4. **失败副本恢复点不明确**：没有显式检查点，重启后无法判断哪些日志条目
   已生效，只能依赖易出错的状态猜测。

根因可以归并为三条：

- 缺少**幂等键**：part 与 mutation 没有“每代次至多应用一次”的身份记录，
  重放无法识别“已经做过”。
- 缺少**单一时间轴**：拉取进度与 mutation 版本独立推进，允许读到混合状态。
- 缺少**代次围栏（fencing）**：旧代次 leader 的决策在新代次仍可生效。

## 2. 核心不变量

| 编号 | 不变量 | 强制位置 |
| --- | --- | --- |
| I1 | 同一 part 名在任一代次只创建一次 | `Replica.applyInsert` + `Cluster.assertMergeable` |
| I2 | 同一 mutation 对同一 part 至多应用一次 | `Part.appliedMutations` + `Part.applyDelete` |
| I3 | merge 输出行全局唯一，重叠输入直接拒绝 | `Part.merge` 行身份去重 |
| I4 | merge 继承所有父 part 的 mutation 记录 | `Part.merge` 合并 `appliedMutations` |
| I5 | mutation 版本永不超过已拉取日志位置 | 单一 `logPointer` 驱动，`Validator.singleTimePointReads` |
| I6 | 旧代次条目不能在新代次提交 | `MetadataLog.elect` 递增 term，切换日志记录新 term |
| I7 | 恢复只从显式检查点之后重放不可变日志前缀 | `Replica.checkpoint` / `recoverFrom` |
| I8 | 拉取队列、活动 part 数存在硬上限 | `queueCapacity` / `maxActiveParts` + 背压计数 |

## 3. 协议设计

### 3.1 单一有序元数据日志

所有协调决策（`INSERT` / `MUTATION` / `MERGE` / `LEADER_SWITCH`）都追加到
一条单调递增的 append-only 日志，每条记录拥有不可变的 `position` 与
`term`。该模型对应生产环境中 ZooKeeper/Keeper 的 `/log`、
`/replicas/<id>/log_pointer`、`/queue`、`/mutation_pointer` 路径。

副本只有一个推进位点 `logPointer`：拉取到第 N 条，就意味着该副本的 part
视图与 mutation 版本同时对应第 N 条日志之后的状态。查询不再可能把两个时间
点的状态拼在一起（消除根因之二）。

### 3.2 幂等的 part 与 mutation

- 行使用全局唯一 `rowId` 表示，重复行可以被直接观测。
- 每个 `Part` 携带 `appliedMutations: mutationId -> logPosition`。
- `applyDelete` 命中已存在的 mutationId 时返回 `already-applied` 的原样
  part，不删除任何额外行；旧 mutation 因此无法删除新 part 中本不属于其
  删除范围的行。
- merge 产生的新 part 继承父 parts 的并集 mutation 记录，旧 mutation 重放
  到合并结果时天然是 no-op。
- merge 对行身份做去重，发现重叠输入直接抛错，而不是静默产出重复行。

### 3.3 Leader 切换与代次围栏

`Cluster.switchLeader` 按固定顺序执行：

1. `MetadataLog.elect` 递增 term 并追加 `LEADER_SWITCH`，旧 term 的在途操作
   无法再以当前 term 追加（fencing）。
2. 新 leader 先 `pull()` + `processQueue()` 追平到日志末尾，未追平不允许
   做任何协调决策（`catchUpLeader` 在 insert/mutate/merge 入口强制）。
3. 记录虚拟时钟耗时，校验 5 秒预算（`switchDeadlineMs`）。

协调层在 append merge 前执行 `assertMergeable`：父 part 必须存在、当前可见、
行集互不相交，防止把已被覆盖的 part 再次合并。

### 3.4 显式检查点恢复

`Replica.checkpoint()` 落出 `{logPointer, mutationPointer, generation, parts,
queueDepth}`。失败副本用 `recoverFrom` 重建本地状态后，只重放检查点之后的
不可变日志前缀，且重放走的是与正常复制完全相同的幂等路径：

- 已存在的 part / 已应用的 mutation / 已生成的 merge 结果全部识别并跳过；
- 因此重复执行恢复也收敛到同一行集；
- 检查点位置不明确时无法启动恢复，杜绝“猜状态”。

### 3.5 有界内存与背压

- `pullQueue` 容量固定（默认 1024）。打满后 `pull()` 停止推进 `logPointer`
  并累加 `rejectedQueueFull`，形成背压而不是无限增长。
- 活动 part 数受 `maxActiveParts`（默认 4096）硬限制，超限直接拒绝。
- `memoryWatermark()` 暴露实时水位，验证器检查任何时刻都不越界。

### 3.6 性能预算

模型用虚拟时钟计费：普通查询成本为 1，队列积压带来的争用成本为
`min(queueDepth/capacity, 1) * 0.12`，即最坏情况下单查询成本 1.12。
由此推出：

- 吞吐比 = 基线总耗时 / 压测总耗时，最坏为 `1/1.12 ≈ 0.893`，高于 80% 下限。
- P99 增幅最坏为 12%，低于 15% 上限。
- 切换预算 5000ms，由 `switchHistory` 逐条校验。

生产环境映射：吞吐与 P99 取自 `system.query_log`，队列深度取自
`system.replication_queue`，切换耗时取自 Keeper 会话与 `/leader` 变更事件。

## 4. 验收标准对照

| 需求 | 实现与验证 |
| --- | --- |
| 同一 part / mutation 任一代次只应用一次 | I1、I2；`tests/idempotency.test.js` |
| 收敛后相同查询返回一致行集 | I5；`tests/convergence.test.js` |
| 旧 mutation 不能删除新 part 的其他行 | `Part.applyDelete` no-op；idempotency 测试 |
| merge 重放不产生重复 / 不丢已提交行 | I3、I4；`tests/merge-safety.test.js`、convergence 丢行测试 |
| 失败副本从明确检查点恢复 | I7；`tests/recovery-and-bounds.test.js` |
| 切换 5 秒内完成 | term 围栏 + 追平；切换预算测试与混沌历史 |
| 吞吐 ≥ 基线 80%、P99 增幅 ≤ 15% | `src/performance.js`；饱和队列与积压场景测试 |
| part / mutation / 进度 / 队列内存有真实上限 | I8；水位与背压测试 |
| 未受影响表保持正常查询 | 集群按表独立持有日志与副本组，单表故障不共享状态（见 5.2） |

## 5. 模型边界与生产映射

### 5.1 模型简化

- 行用 `rowId` 而非真实列数据，谓词以 `deleteEven/deleteOdd/...` 内置函数
  表示，聚焦复制协议而非 SQL 语义。
- 网络与磁盘用确定性虚拟时钟代替，保证测试可复现；不模拟脑裂后旧 leader
  的复活写入，而是以 term fencing 在 append 边界拒绝。

### 5.2 故障隔离

每个 `Cluster` 实例对应一张复制表，独占自己的 `MetadataLog` 与副本集合。
 leader 切换、队列积压、part 上限均为表内状态，其他表的查询路径不经过这些
结构，因此未受影响表的吞吐与正确性不受牵连。

### 5.3 与真实 ClickHouse 的对应关系

| 模型概念 | ClickHouse / Keeper 对应 |
| --- | --- |
| `MetadataLog` 位置 | `/<table>/log/log-N` 顺序日志 |
| `logPointer` | `/replicas/<id>/log_pointer` |
| `mutationPointer` | `/replicas/<id>/mutation_pointer` + `/mutations/N` |
| `appliedMutations` | part 内 `mutation_version.txt` / `columns.txt` 版本标记 |
| `pullQueue` | `/replicas/<id>/queue` |
| term / `LEADER_SWITCH` | Keeper 会话 epoch + `/leader` 临时节点 |
| 检查点 | part 清单 + 两个 pointer 的本地持久化快照 |
