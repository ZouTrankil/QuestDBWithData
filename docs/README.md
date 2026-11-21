# 文档从这里看

想了解项目，先看前面三篇。要改代码，再看开发规范和对应功能的说明。

| 想了解什么 | 看哪篇 |
| --- | --- |
| 各模块做什么，代码从哪里看 | [代码结构](code-structure.md) |
| 领域、数据层、系统架构和核心流程图 | [项目设计图解](architecture-diagrams.md) |
| A 股模块的目录、模型、入口和当前能力 | [markets/cn 介绍](../markets/cn/README.md) |
| 数据库地址、账号、日志、启动命令在哪里配 | [配置和启动](configuration.md) |
| 用 IDEA 打断点，入口、参数和调用链怎么选 | [本地 Debug](debug.md) |
| 数据同步在哪做，怎么判断增量完成 | [同步和因子计算](data-pipeline.md) |
| 哪些正式同步已经接通、接管还缺什么 | [A 股正式同步接管清单](formal-sync-takeover.md) |
| 三个市场怎样处理日期和时间 | [市场时间](market-time.md)、[数据集归属](dataset-markets.md) |
| 美股、核心 ETF、BTC/ETH 和部分 ITCH 怎么采集及核验 | [美股与跨资产基础行情](us-market-data.md) |
| 先用已验收的美股及跨资产核心数据 | [首批读取范围、截止日和限制](us-market-data.md#首批从这里读取) |
| 用小数据学习财报、宏观、链上和基线验证 | [研究 Playbook、Notebook 与报告](../research/README.md) |
| 给自己或 AI 扩展项目时要守哪些规则 | [项目规范](project-structure-and-standards.md)、[AI 入口](../AGENTS.md) |
| 怎么分包，怎么检查依赖 | [分包和依赖检查](architecture-rules.md) |
| 新增字段、模型或数据集 | [模型和新增数据集](model-schema-conventions.md) |
| QuestDB 怎么读写，表和视图怎么选 | [QuestDB 使用说明](questdb-usage.md) |
| 程序怎么列出实库数据、说明和标签，如何导出目录 | [数据目录接口](data-catalog.md) |
| 怎么改表结构 | [数据库迁移](flyway-schema-management.md) |
| 怎么维护 MV，旧 meta 表怎么处理 | [QuestDB 维护](questdb-maintenance.md) |
| Batch 怎么采集、盘后运行和恢复 | [批处理说明](batch.md)、[接口定义](batch/openapi.yaml)、[Batch 设计图解](batch-architecture-diagrams.md) |
| ETF 行情写到一半怎么恢复 | [ETF 行情恢复](etf-daily-recovery.md) |
| 主策略做了哪些计算，Java 和 Python 怎么配合 | [主策略数据链路](main-strategy-java-data.md) |
| 通联 L2 日包怎么转存、核验和查询 | [通联 L2 研究转存](l2-tonglian-research.md) |
| 本地 L2 文件怎么导入 | [L2 文件导入](l2-native-parquet-ingestion.md) |
| 实时 L2 怎么部署 | [实时 L2 部署](../deploy/l2-live/README.md) |

`architecture-exceptions.tsv` 是架构检查使用的清单，保留原有格式。

## 这次清理了什么

- 删除 `工作.md`：旧待办和清表清单，不能再当作执行指令。
- 删除 `view.md`：早期对话和连接排障；表、视图的区别已放进 QuestDB 使用说明。
- 删除 `factor-incremental-pipeline-20261011.md`：一千多行临时进度、运行编号和性能记录；仍有用的流程放进同步说明。
- 删除 `questdb-maintenance-record-20261017.md`：操作流水和过时排障；维护方法、财务增量接管及验收范围放进维护说明。
- 将 `java-batch-20260929/` 的三篇说明合并为 `batch.md`；接口定义移到 `batch/openapi.yaml`。
- 将 `model-development-workflow.md` 合并到模型说明，避免同一规则写两份。

已经提交的旧内容可以从 Git 历史查看。运行日志、验收报告留在各自的产物目录，不再不断追加到使用说明里。

## 本轮补齐的入口

- [财务增量同步](financial-sync.md)
- [宏观统计期同步](macro-observation-sync.md)
- [利率观测同步](interest-observation-sync.md)
- [每日筹码及胜率同步](cyq-perf-sync.md)
- [期货日频同步](futures-day-sync.md)
- [评分来源组装](strategy-source-coverage.md)和[历史时点输入](strategy-point-in-time.md)
- [盘后因子来源认证](factor-source-certification.md)
- [L2 日归档、空间检查和负载工具](../deploy/l2-live/README.md#分日归档与存储检查)
- [来源认证和 L2 归档的设计决定](decisions/2026-10-17-来源认证与L2归档.md)

- [采集模型字段注释与导出](collected-field-documentation.md)

- [BTC 官方归档采集](btc-data.md)

- [有限范围的资料与公告同步](contract-table-sync.md)

- [回购和大宗范围快照](snapshot-event-sync.md)：显式v2迁移、重复记录、整窗修订和原重命名恢复。

- [指数日线正式v2入口](index-daily-market-sync.md)：显式布局、只读来源核查及原版本恢复。

- [汇总表已发布运行的显式收尾](margin-all-run-recovery.md)：原件核验、账本认证、原锁解除和剩余分支。
- [融资融券汇总正式范围发布](margin-all-sync.md)：完整交易所来源、非去重发布与恢复限制。
- [融资融券标的名单正式窗口补数](margin-secs-sync.md)：正式 v2、原 v1 恢复和整日失败留锁。
- [同花顺资金流正式有界补数](moneyflow-ths-sync.md)：逐日完整来源、旧请求兼容和整日失败留锁。
- [ETF目录正式准入与完整回读](etf-basic-sync.md)：来源、保留旧行、观察时间与原锁保护。
