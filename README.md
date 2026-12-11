# clickhouse-replicated-merge-validator

确定性模型与验证器，用于验证 ReplicatedMergeTree 在后台 merge / mutation
进行中发生 leader 切换时的数据正确性、恢复语义、内存上限与性能预算。

零依赖，基于 Node.js 内置 `node:test`，要求 Node >= 20。

## 快速开始

```bash
npm test          # 运行全部属性 / 场景测试（23 个）
npm run demo      # 对照演示：旧引擎故障复现 + 安全引擎修复
npm run chaos     # 随机交错的混沌演练（可传种子：node src/chaos.js 2026）
```

## 目录结构

| 路径 | 职责 |
| --- | --- |
| `src/metadata-log.js` | 单调 append-only 元数据日志（term + position），对应 Keeper `/log` |
| `src/part.js` | 不可变 part、行身份去重、每 part 的 mutation 幂等记录 |
| `src/replica.js` | 副本状态机：单一 `logPointer` 驱动、有界队列、检查点恢复 |
| `src/cluster.js` | 复制表集群：leader 选举、term 围栏、merge 前合法性校验 |
| `src/legacy-unsafe-engine.js` | 修复前引擎，确定性复现重复删除 / 重复行 / 跨时间点读取 |
| `src/validator.js` | 八条安全不变量的属性校验器 |
| `src/performance.js` | 吞吐 / P99 / 切换耗时预算（80%、15%、5s） |
| `src/chaos.js` | 可复现随机混沌与大积压场景 |
| `tests/` | 幂等、merge 安全、收敛、恢复与上限、性能与混沌测试 |
| `docs/design.md` | 中文设计文档：根因、不变量、协议、验收映射 |

## 保证的安全属性

- 同一 part / mutation 在任一代次至多应用一次，重放为幂等 no-op。
- merge 继承父 part 的 mutation 记录，旧 mutation 无法删除新 part 的行。
- 拉取进度与 mutation 版本来自同一日志位置，查询不混合两个时间点。
- merge 按行身份去重，不产生重复行，不丢失已提交行，收敛后行集一致。
- 失败副本从显式检查点重放不可变日志前缀恢复。
- 拉取队列与活动 part 数有硬上限并施加背压；切换在 5 秒预算内。
- 压测口径下吞吐 >= 基线 80%，P99 增幅 <= 15%。
