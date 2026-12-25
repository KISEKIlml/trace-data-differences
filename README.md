# Trace 数据差异追溯

从两套环境的同分区数据出发，沿 SQL 血缘逐层定位首个发生差异的字段。可作为独立命令行工具运行，也可安装为 Skill。命令和输入示例见 [SKILL.md](SKILL.md)。

## 离线验证

需要 Python 3.9 以上和 sqlglot 30.38.0，或使用 uv 解析脚本的内联依赖。以下命令在仓库根目录执行。

```sh
./trace selftest
TRACE="$PWD/trace"
demo=$(mktemp -d)
cd "$demo"
"$TRACE" example auto > inputs.json
"$TRACE" example rows > fixture.json
"$TRACE" auto inputs.json --fixture fixture.json --work private/work
"$TRACE" dashboard --work . --port 0
```

## 环境配置

默认可用内置模拟数据完成离线演练。在线查询需要自行提供兼容的命令行客户端，并在本机完成授权。默认客户端名称 `trace-query-cli` 是示例，可通过 `--cli` 指定兼容的可执行文件，客户端需支持异步提交、按查询编号取回以及 JSON 输出。接口见 [查询适配器](scripts/trace_onesql.py)。

双端迁移示例使用环境别名 `alpha` 和 `beta`。直连默认关闭。如需为 alpha 的 Presto 查询启用直连，请同时设置以下环境变量，重启或续取时保持配置一致。

- TRACE_PRESTO_ROOT 指向单独的工作目录，使用绝对路径。
- TRACE_PRESTO_HOST 指向已授权的 HTTPS 协调器主机名，使用端口 443。不要填入协议、路径或凭据。

直连从本机 `~/.config/trace-client/session.json` 读取本人登录名 `nick`，只适用于具备相应身份验证机制的环境。其他请求仍经命令行网关。此仓库不含网关客户端、生产配置或原始批次。迁移接入脚本供匹配模板使用，离线示例无需这些模板。

## 迁移项目

全表导图的搜索框和快捷键 `/` 都会打开右侧目录。查表名、字段或行号时，导图高亮结果对应的表。勾选「仅追溯相关」可隐藏无关分支，保留中间依赖。帮助菜单中可以按状态筛选。

实心黄三角表示已有分区或样本首差结论。空心黄三角表示迁移批次用原规则重新计算后，证明内容吻合。红实线沿字段或复核样本路径绘制，虚线仅表示表依赖。灰色空心三角表示只有登记或仍待复核，不绘制对应的红线。点击「首差表」可以查看当前范围内的去重清单，包括附加分支和没有依赖路径的表。每张表按最强依据归组，各字段保留自己的判定。

### 迁移规则重放

受信任的批次执行器可以在重新读取双端结果、独立执行原规则后，调用 `migration_ledger.sync(evidence_dir, replays={行号字符串: 新计算的证明字典})`。调用方负责执行规则，不能把原证明直接作为重放结果。写入端校验目标差异、首差对象、补充分支、样本、双端回执及结果和实际 SQL 的摘要。计划清单、说明或查询清单变化会单独提示。样本或结论冲突会拒绝写入。该接口不执行批次脚本，不提交查询。

重放结果作为独立的 `ruleReplay` 信息追加到账本，保留原 `decision` 和 `extent`。一般的 `trace ledger` 同步只在原事件不变时保留重放信息。新批次没有提供独立重放结果时仍按登记展示。

历史批次用 `trace_archive.archive(root, batch, replays={行号字符串: 新计算的证明字典})` 离线更新索引，传入要求与新批次相同。合并请求按实际 SQL 中唯一的分支标识识别来源表，核验父结果、拆分结果与回执。无法绑定双端读取或复算结果不一致时，索引单独记录待核原因。常规重建仅在历史输入与请求索引未变化时沿用复核结果。原批次记录保持不变。

### 批次接入

已接入的模板复制后默认写账本。旧模板首次接入时使用下列命令。第二个安装命令仅用于双零写入脚本。验证命令把模板复制到临时目录，只用离线数据。

```sh
python3 integrations/install_migration.py "$BATCH/evidence"
python3 integrations/install_migration.py "$BATCH/zero-trace/zero_ledger.py"
python3 integrations/verify_migration.py "$BATCH/evidence"
```

- `trace auto`、`record` 在同一 SQLite 事务内保存步骤和看板字段视图。迁移程序通过目标清单、分支名、环境和查询 ID 绑定请求。上游任务可以在入队时传 `trace_rows`，否则在提交逐行证明时绑定。调度和重试仍以队列的任务编号为准。
- 迁移目标先登记到 `targets.json`。入队和恢复都要核对该行对应分支的表、字段及等值分区条件。无法核实的目标会阻止发布，修正后用新任务名重试。前日累计按扫描条件解析，只有表、任务、实际分区、先后时间及唯一计划均匹配时才从早期批次补入中间写入计划。
- 迁移和双零的结果按来源与行号隔离。确认范围由执行端判定。计划中的 UDF 仅能说明输入来源。不同分区、多个计划映射不一致、无法识别的表达式都会保留断点。
- 中断后运行 `trace ledger --work "$BATCH/evidence"` 或 `trace ledger --work "$BATCH/zero-trace/private"`，从落盘记录恢复视图，不会重新发查询。未知的线上提交状态须按 Skill 说明先核对原编号。
- `trace archive --work "$PROJECT"` 为已结束的旧批次生成独立索引，可加 `--batch YYYY-MM-DD`。原始文件或任务指纹变化后回到兼容读取。升级解析规则后可重建索引。处理历史数据时保留原始输入。
- 账本、队列、回执、样本和历史索引均留在本地。看板只监听本机回环地址。
