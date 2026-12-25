# 输入格式参考

所有示例都可用 `trace example <shape>` 生成，以生成结果为准；本文只解释字段含义。

## auto 输入（`trace example auto`）

顶层四个键：`fields`、`tables`、`reads`、`producers`。

### fields[]：待追溯的差异行（一行 = 一个目标字段在一个分区上的差异）

| 键 | 必填 | 含义 |
|---|---|---|
| `id` | 是 | 原差异行 ID。同一 ID 的内容一旦写入账本就不可改；要改内容就换新 ID |
| `table` / `column` | 是 | 目标表（`db.table`）与目标字段 |
| `partition` | 是 | 原业务分区，如 `{"ds": "2030-12-02"}`；所有追溯步骤都被冻结在这个分区 |
| `source` | 是 | 差异来源说明（对数报表、工单链接等），只用于留痕 |
| `environments` | 是 | `{"left": "<环境A>", "right": "<环境B>"}`，两端必须不同。走 OneSQL 时原样作为 `--region`，可选的 Presto 路由见下文。 |
| `selection` | 是 | `{"mode": "keys", "keys": [[主键值, ...], ...]}` 抽样键，或 `{"mode": "all"}` 整个分区 |
| `keys` | 否 | 覆盖 `tables` 里的业务主键 |
| `engines` | 否 | 按端指定读取引擎，例如 `{"left":"PRESTO","right":"SPARK"}`。省略时程序逐层选引擎 |
| `output_versions` | 否 | `{"left": ..., "right": ...}` 交付时两端目标表的输出版本 |
| `visibility` | 否 | 交付时两端可见范围，结构同 reads[].visibility |
| `fresh` | 否 | `true` 时不复用历史回执，强制重跑 |

### tables{"db.table"}：涉及的每张物理表

| 键 | 含义 |
|---|---|
| `keys` | 业务主键列（逐键对比依据） |
| `partition_keys` | 分区列，必须与 `fields[].partition` 的键集合一致 |
| `columns` | `{列名: 类型}`，须包含主键、分区列和被追溯字段 |
| `lightweight` | `true` 表示小表，可整分区读取并与其他请求合批 |
| `long` | `true` 表示查询很重，单独提交 |
| `origin` | 源头表（如 ODS）的外部来源说明；追到这里没有生产作业也视为终点 |

### reads[]：每个环境 × 表 × 分区的读取授权与版本

| 键 | 含义 |
|---|---|
| `environment` / `table` / `partition` | 三者唯一确定一条读取绑定，重复会报 `Ambiguous read authorization` |
| `permission` | 已获授权的读取范围标识（如权限申请单号）；缺失会被阻塞为 `missing_permission_scope` |
| `snapshot` | 该分区当前的输出版本；必须与写入它的作业 `output_version` 一致 |
| `visibility` | `{"extent": "partition", "source": "<依据>"}` 表示能看到整个分区；只有这样才可能得出"整分区"结论 |
| `producer_id` | 可选，指定绑定哪个已缓存的作业 |
| `engine` | 可选，该环境、表和分区的读取引擎。与字段的显式约束须一致，生产作业的引擎单独保存在 `producers` 中 |

### producers[]：实际执行过的生产作业（as-run）

`metadata` 必填键：`environment`、`engine`、`instance`（作业实例 ID）、`table`、`partition`、
`dialect`（如 `spark`）、`source`（日志/调度平台链接）、`output_version`、`kind: "as_run"`、
`status: "succeeded"`。建议同时提供 `target_columns`（INSERT 目标列顺序）和
`input_versions`（`{上游表: 上游版本}`，用于证明两端读的是同一版本的输入）。可选 `sql_sha256`，
提供时必须与 `sql` 一致。

`sql`：调度实例真实执行的 `INSERT OVERWRITE ... PARTITION(...) SELECT ...`，不能用代码仓库里的模板 SQL。
同一 `环境+引擎+实例+表+分区` 的 SQL 或元数据一经缓存不可修改。

## dispatch 输入

`trace example dispatch` 输出输入示例。每条请求包含 `name`、`env`、`sql`，可选 `permission`、`snapshot`、`lightweight`、`schema` 等字段。
`sql` 必须是只读 SELECT（会被 `validate_read` 校验）；`schema` 含 `partitionKeys`、`sampleKeys`、`columns`。
用于只跑一批对比查询、不做追溯的场景。

`requests[].engine` 可选 `PRESTO`、`SPARK` 或 `AUTO`，默认按请求路由。显式选择时传入该引擎的原生 SQL。
自动模式兼容历史 Spark SQL，在可安全转换的单表投影、限定分区与业务键的读取、小结果 LIMIT 或常量查询上选 Presto。
`long: true` 使自动路由选择 Spark 并独立执行。`solo: true` 只控制独立执行。`--engine` 为未指定引擎的请求或字段提供默认值。
在同一环境和实际引擎内，优先合并能共用一次扫描的取样查询。其他单表查询按以下方式打包。

- 同一轮已就绪的查询通过 `UNION ALL` 一起提交。保留各自的筛选条件、类型和回执，每组最多 4 条，合计最多 64 个输出列、16,384 个输入字符。计算列使用唯一的小写别名。打包减少提交次数，各分支仍要读取原表。
- 单行统计自成一组。可识别 `COUNT`、`SUM`、`MIN`、`MAX`、`AVG`、条件计数、Spark 的 `SUM(hash(...))` 和 Presto 的 `checksum` 等表达式。
- 分组统计和明细取样可以同组。优先给出 `schema.partitionKeys`、`schema.sampleKeys` 或对应的 `meta/<库.表>.json`。取样用等值或最多 512 个常量的 `IN` 限定业务键。没有声明样本键时，调度器也会识别 `roleid`、`accountid`、`order_id` 等常用键。默认要求有分区或日期条件；只有已知返回行数少的查询才标记 `lightweight: true`。调度器不会补充分区条件，仍需自行限定获准读取的范围。
- 每条分组或取样查询最多试读 4,097 行。前 4,096 行以内可直接使用，读到第 4,097 行时丢弃该分支试读结果，保留同组其他完整结果，只按原 SQL 补跑超限分支。`attempts` 中的 `row_limit` 表示该次结果未用作证据。
- 关联、窗口、排序、限制行数、复杂表达式、长 SQL 和已打包的任务保留独立执行。`solo`、`long`、`fresh` 用于明确要求隔离或重查的请求。合并失败或回执拆分不完整时，逐条回退一次。提交状态未知时先核对网关，不能盲目重提。
- 已核实的读取范围和版本可逐条填 `permission`、`snapshot`，或在输入顶层 `scopes` 中按环境提供这两个字段。未给顶层配置时可从 `TRACE_SCOPES` 指向的 JSON 文件读取同样的映射。某条请求自行指定任一字段时，这一对都按该请求处理。各表版本不同时逐条传入，无确切证据就留空。
- 合并要求两项标识分别相同。缺少标识时，默认只在同一次入队内打包。显式指定同一任务的队列分组后，兼容的等待查询可以跨次打包。分组不提供读取权限或版本信息，也不解除缓存、在途共享或 `auto` 的读取绑定要求。

### 动态入队

同一任务的多个调用方可在 `dispatch` 或 `auto` 中指定相同的 `--queue-group`，或仅为这组进程设置 `TRACE_QUEUE_GROUP`。例如 `--queue-group migration-1214-check`。标识限 128 个字符，可用字母、数字、下划线、短横线和分段的点号。不同任务使用不同标识。已登记的请求保留原分组，重启用 `resume`，不要修改旧任务的分组。

只有在同一工作目录、执行身份、环境、引擎、读取范围和快照内才会合并。每个环境和引擎最多同时执行两条。槽位空出时，以队首为起点查看已就绪的前 24 条，至多合并 4 条。已经领取的查询保持原计划。串行调用每次等上一个结果才生成 SQL 时，不会为了凑批而延迟提交。

### 耗时优先

- 缓存、在途共享和能共用一次表扫描的查询优先。对需要分别读表的 `UNION ALL`，双槽按当前积压量分组。两个槽都空闲且只剩两条时分开执行。4、5、6 条同类查询尽量按 2+2、3+2、3+3 分配。第一组运行时若剩余任务发生变化，下一次领取会重新核对。
- 普通多行查询在双槽队尾少于 4 条时优先分开。已确认结果小的 `lightweight` 查询可放宽这一点。Spark 多行查询要求每条至多 16 个输出列，日期及声明的分区条件只能取单值，组内入队时间跨度不超过 1 秒。这一秒是检查已有积压的条件，不会等待。缺少分区信息时只考虑明确标记为轻量的查询。单行聚合继续按每组最多 64 列控制，有大扫描风险时使用 `long`。
- `summary.standalone` 中的 `parallel_tail` 表示为并行留出任务，`spark_range`、`spark_wide`、`spark_arrival_span` 分别表示范围、输出宽度或入队时间跨度不适合合并。预演与正式执行应指定相同的 `--workers`。预演假定同一轮的两槽都可调度，实际次数会随空槽出现的时机、失败和超限变化。

`trace dispatch ready.json --dry-run` 在临时队列中预估一个新批次，不发请求。`arrival_model=all_ready_together` 表示全部输入同时就绪。可选 `--work` 只读取该目录的 `meta/`。`plans` 展示每组任务，`summary.standalone` 汇总单独执行的原因，`linked` 列出相同请求的共享关系。预估不计历史缓存、后续到达的任务、超限补跑和失败重试。

如果普通 `solo` 请求还有合并空间，`solo_review` 会在独立的临时队列中模拟去掉该标记后的提交量，保留 `fresh`、`long` 和原有读取范围。这一项只供检查请求生成方式，不会修改请求文件或执行计划。

迁移批次的 `u9.dispatch`、`run.run` 等入口在新工作目录默认使用这个队列。`engine="SPARK"` 可指定整批，
`engines={"请求名":"PRESTO"}` 可指定单项。已有 FIFO 票据的旧批次沿用原有接续入口。
按 [配置说明](../README.md) 启用直连后，请保留分页回执，在原工作目录内恢复。
同一台机器同一系统用户的工作进程使用 `$XDG_STATE_HOME/trace-data-differences/onesql-slots`
共享名额，默认状态根目录为 `~/.local/state`。已提交且待核实的尝试持续占位，可在原 `--work` 目录用 `resume` 或 `reconcile` 接续。

## record 输入（`trace example packet`）

`{"field": {...}, "steps": [{"scope": {...}, "pair": {...}, "producers": {...}, "block": {...}}], "replaces": {...}}`

- `field`：同 auto 的 fields[]，另需 `engines`。
- 每个 step 至少给出 `pair`（两端回执）、`producers`（`{"left": 缓存ID, "right": 缓存ID}`）或 `block`
  （`{kind, detail, resume}`，`kind` 不能是 `permission`，权限拒绝要用真实的拒绝回执）之一。
- `pair.<side>` 必须带 `sql_sha256`（等于 `trace plan` 生成的 SQL 的摘要）、`snapshot`、`query_id`、
  `complete: true`、`status` 和 `rows`。
- 同一分支（表、字段、键、选样、分区、环境相同）已有记录时，必须在 `replaces` 中写上被替换的 revision，
  否则报 `Stale or concurrent update`。

## 离线 fixture（`trace example rows`）

`{"rows": {环境: {"db.table": [行, ...]}}, "schemas": {...}, "errors": {环境: {表: 错误信息}}, "recordings": {...}}`。
查询会在内存 SQLite 中执行，用于演练和回归，不接触网关。

### 迁移任务的字段归属

在批次 `evidence` 下执行 `dispatch` 时，目标任务从 `targets.json` 的 `keys` 或 `sets` 读取行号。上游请求可带 `"trace_rows": ["41","52"]`。行号只标记请求归属，不参与合并、授权或复用判断。已接入的批次执行器也可用 `dispatch(jobs, trace_rows={"job_name":["41","52"]})`。未知关联留空，不按表名猜测。最终证明中的分支仍需与各端实际查询 ID 匹配。
