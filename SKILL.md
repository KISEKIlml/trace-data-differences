---
name: trace-data-differences
description: 双端数据差异追溯：两套环境（如 环境迁移前后、新旧集群、主备链路）同一张表同一分区的字段对不上时，沿实际生产 SQL 的字段血缘逐层下钻，基于双端只读查询回执找出首个产生差异的表/字段（首差层），并输出可审计的 CSV/JSON 证据账本。用户提到"数据对不上""双端对数""迁移核对""差异溯源""定位首差层/哪一层开始不一致"时使用。只做取证和定位，不修数、不改作业。
---

# 双端数据差异追溯

## 先决条件

- 将 `$TRACE` 设为本文件同目录下 `trace` 的绝对路径。
- **依赖**：Python ≥ 3.9 和 `sqlglot==30.38.0`。本机 `python3` 已装这个版本时直接用它（可离线运行）；
  否则用 `uv` 运行（第一次需要联网）；两者都不满足时先执行 `pip install sqlglot==30.38.0`。
- 线上取数使用已登录的 `trace-query-cli`。`trace auto`、`trace dispatch` 和新迁移批次默认在本地选定实际引擎。
  程序把能验证方言兼容的轻量取样交给 Presto，把长查询、复杂关联、窗口和 Spark 专用表达式交给 Spark。
  每个环境的 PRESTO、SPARK 分别按入队顺序领取两个名额。`alpha` 和 `beta` 都有两类就绪查询时，共可运行八条。
  需要指定引擎时可用 `--engine PRESTO` 或 `--engine SPARK`，逐请求和逐端选项见[输入格式](references/inputs.md)。
  回执的 `env`、`engine` 和 `queryId` 对应实际提交，恢复时按原编号取回。
- **可选直连**：仅在明确配置专用工作目录和 HTTPS 主机时启用 Presto 直连。环境和身份配置见 [README](README.md)。直连失败不改投其他网关。
- **自检**：`$TRACE selftest` 运行离线回归。

## 实时看板

运行 `"$TRACE" dashboard --work .`，打开输出的本机地址。看板每 5 秒读一次本地队列和账本。字段实线表示可解析的生产依赖，虚线表示样本或参考路径。登记首差、样本首差与分区首差分别展示，表回执不等于字段已比对。

新迁移批次按行核对目标 SQL 的表、分区条件及字段，范围不符会拒绝入队。恢复时重新核对实际执行分支，冲突行会隔离并停止发布。上游样本和窗口保留独立范围。

新迁移批次默认写入批次目录下的 `trace/private/trace.db`。保存每行的表、字段、分区、判定、生产计划和各分支双端查询 ID。共用同一请求的字段可用 `trace_rows` 明确入队归属。中断后使用 `"$TRACE" ledger --work <批次>/evidence` 恢复。旧批次可由 `"$TRACE" archive --work <项目>` 建立独立历史索引。详见 [接入与验证](README.md)。

## 工作目录约定

所有产物都放在用户项目目录下，不要放进 skill 目录：

```
<项目>/trace/
  inputs.json          # auto 输入（含交付差异、表结构、读授权、生产 SQL）
  private/trace.db     # 证据账本（含原始样本值，权限 0600，不外发）
  private/work/        # 查询队列、提交与取回回执
  out/                 # 可分享的报告（主键和值已做 HMAC 脱敏）
```

一个账本只能绑定一种执行来源：`--fixture` 演练和 `--onesql` 线上取数要用不同的 `--db`。

## 标准流程（优先使用 auto）

1. **离线演练格式**：
   ```
   $TRACE example auto > inputs.json
   $TRACE example rows > rows.json
   $TRACE auto inputs.json --fixture rows.json --db private/demo.db --work private/demo --out out-demo
   $TRACE dashboard --work private/demo --db private/demo.db
   ```
2. **收集真实输入**，按 [references/inputs.md](references/inputs.md) 填写 `inputs.json`：
   - `fields`：差异行，包括目标表、目标字段、原分区、两端环境名，以及抽样主键或整个分区。
   - `tables`：链路上每张表的业务主键、分区列和列类型。请从已授权的元数据目录获取。
   - `reads`：每个环境 × 表 × 分区的读取授权标识 `permission`、输出版本 `snapshot`，以及可见范围。
   - `producers`：两端写入每张表的**调度实例实际执行的 SQL** 及元数据（实例 ID、`output_version`、
     `input_versions`）。缺少的信息要找用户或调度平台确认，**不要编造或用模板 SQL 代替**。
3. **线上追溯**（只读，只会提交 SELECT）：
   ```
   $TRACE auto inputs.json --onesql --db private/trace.db --work private/work --out out
   ```
   查询会被中断或卡在 pending 时，用 `$TRACE resume --onesql --work private/work` 继续，不要重新提交。
   提交结果不明确时，到对应集群或网关核实后用 `$TRACE reconcile <execution> --onesql --work private/work --query-id <id>`
   （或 `--rejected`）补上结论。读取失败或被拒、补齐权限后重试时，加 `--retry <新尝试ID>`。
4. **汇报结果**：读 `out/fields.csv`（每行一个结论）和 `out/steps.csv`（每一步的回执），
   按下方状态表向用户说明结论、证据范围和下一步。缺权限的汇总在 `out/permissions.json`。

## 结果状态

| state | 含义 | 下一步 |
|---|---|---|
| `confirmed_partition` | 已确认首差，证据覆盖整个分区 | 检查首差表的生产 SQL 和输入差异 |
| `confirmed_selection` | 已确认首差，但只覆盖抽样主键 | 如需整分区结论，把 selection 改为 `all` 并提供分区可见性 |
| `upstream_observed` | 上游有差异，但还不能证明哪一层是首差 | 按 `next_inputs` 补齐上游的生产 SQL 和读取绑定 |
| `explained` | 差异已被规则回放解释（如排序取一条导致的不确定） | 把 `rules` 中的证据转述给用户 |
| `blocked` | 缺输入，阻塞原因见 `blocked[].reason` | 见下方阻塞表 |
| `handoff` | 规则或证据无法自动判定 | 把 `handoff.questions` 交给用户判断 |
| `equal` / `unresolved` | 目标字段两端一致，或尚无结论 | 核对差异行的分区和主键是否填对 |

常见阻塞原因：`missing_version`（没有输出版本）、`missing_permission_scope` / `missing_read_binding`
（缺读取授权或读取绑定）、`missing_schema_or_keys`（缺表结构或主键）、`partition_metadata_mismatch`
（分区列不一致）、`sample_key_unobserved`（抽样主键在两端都查不到）、
`execution_failed`。每种都要告诉用户缺什么、去哪里拿；不要绕过。

## 手动/分步命令（auto 不适用时）

- `$TRACE plan scope.json`：为两端各生成一条限定分区和主键的 SELECT。
- 先把同表同分区的字段放进一条统计 SQL。把同一轮已就绪的单行统计、分组统计和按键取样一次交给 `dispatch`，给计算列取小写别名。新建普通逐表统计时保留默认合并行为。明确需要独立执行的请求才加 `solo`，大结果或慢查询用 `long`。依赖上一步样本的查询留到下一轮。
- SQL 逐条产生时，已有独立分支可立即入队。需要在多次调用间合并同一任务的积压查询时，共用 `--work` 并指定相同的 `--queue-group`。空闲槽立即执行，不等后续请求。若下一条必须等上一条结果，按依赖顺序执行，没有重叠就没有合并收益。
- 默认保留双槽并行。队尾两条独立查询可以同时跑，多个查询能共用一次扫描时仍优先共扫。不要为了减少请求数调低并发，或把耗时未知的查询标记成 `lightweight`。检查优化效果时，在相同到达顺序、依赖和并发下，先逐批比较最后一条完成的时间，再比较总提交次数，计入失败重试和超限补跑。
- `$TRACE dispatch ready.json --dry-run --work private/work` 假设输入同时就绪。查看 `summary.estimated_executions` 和 `plans`，不要拿它预测逐条到达的提交数。`solo_review` 只模拟移除普通单查标记的效果。真实执行前核对分区、权限和[合并条件](references/inputs.md#dispatch-输入)。
- `$TRACE dispatch ready.json --onesql --work private/work` 批量执行对比查询。用 `summary.new_executions` 核对本进程本次发起的执行次数。按执行端和 `queryId` 去重统计，Presto 直连单列。
- `$TRACE cache instance.json producer.sql --db private/trace.db`：缓存一个实际执行过的作业，返回缓存 ID。
  `cached db.table` 按表查缓存 ID，`lineage <缓存ID> <列>` 解析字段的上游输入。
- `$TRACE record step.json --db private/trace.db --out out`：手工写入一步证据并刷新报告。
  更新已有分支时必须带 `replaces`。
- `$TRACE export --db ... --out ...`：从账本重建报告；`inspect <revision>` 查看某一步的原始样本（含敏感值）。
- `$TRACE preview result.json`：统计 auto/dispatch 结果中的决策数和实际执行次数。

## 约束

- 只提交只读 SELECT，且限定在原分区内；需要读原分区以外的数据会被记成 `range_blockers`，需要用户授权。
- 结论只来自"实际执行的 SQL + 版本一致的双端回执"；证据不够时宁可报"首差待定"，不要推测。
- `out/` 可以分享；`private/` 和 `inspect` 的输出含原始业务数据，不要贴到群聊或文档里。
