# AI 开发入口

本文件适用于整个仓库。开始修改前，先读 [项目结构与开发规范](docs/project-structure-and-standards.md)，再阅读本次任务涉及的专题文档。用户当前明确要求优先；保留共享工作区中其他工作已有的修改。

## 文档怎么写

- 后续新增或修改的文档全部用中文，包括 README、使用说明、设计和迁移记录、提交及交付说明。
- 用口语和短句，先说结论；能一句说清就别写一段，不写套话，不重复。
- 只写必要的内容、操作步骤和限制；精简时保留关键事实。
- 代码、命令、路径、配置项和协议名保留原文。用户明确要求其他语言时，以用户要求为准。

## 代码注释怎么写

- 新增或修改的注释用中文，口语化、简短，不逐行复述代码。
- 新增或修改核心逻辑时必须补齐注释：算法、业务规则、时间边界、写入与恢复流程等，说明用途、原因和关键限制。
- 逻辑改了，注释同步改；技术名称保留原文。只改注释时，不顺带改业务行为。

## 当前结构

- 顶层业务工程为 `platform`、`markets`；市场位于 `markets/cn`、`markets/us`、`markets/btc`。A 股数据与 Batch 共用常驻入口，主策略、实时 L2 仍独立启动，实际 Gradle 路径见 `settings.gradle`。
- `platform/core` 主代码只用 JDK；Tushare、分页和执行能力在 `platform/engine`，A 股模型和 L2 类型在市场库。引擎的 source、questdb、batch 子项目分别隔离来源、数据读写和批处理依赖。
- `platform/app-support` 是公共 API 支持库，无市场依赖、无启动入口。A 股数据入口在 `markets/cn/data-app`；Batch 由这个入口的常驻进程按配置托管；主策略不依赖入口包。
- 市场通过 `SourcePolicyProvider` 注册来源、`DataCatalogProvider` 注册目录说明，不互调业务实现；市场应用按需复用公共鉴权、目录和 schema 配置。
- 美股保留利率来源，另有 `markets/us/data-app` 的有限日线、分钟线、挂牌快照和部分 ITCH 入口；BTC 的 `markets/btc/data-app` 采集公开现货及永续行情。字段、编译或少数样本成功不能代表全市场或全部历史已齐备，实际范围以来源队列及逐字段回读为准。
- 新模块须接入 Gradle、测试、资源、运行入口及边界检查；所有构建产物仍在根 build。

## 必须保持的设计

1. **市场归属**：A 股清洗、特征、主策略和实时/离线 L2 归 A 股。市场业务通过明确的数据契约共享输入，不互调另一市场的具体业务实现。
2. **时间**：真实时间点用 `Instant` 和 UTC；业务日期用 `LocalDate`。A 股业务时钟为 `Asia/Shanghai`，美股交易日和会话按 `America/New_York`，BTC 默认 UTC 并遵守交易所切分。禁止整库加 8 小时，禁止把现有 UTC 零点日期标记当作事件时间转换。
3. **core**：目标是通用纯模型和接口，市场特有表模型归对应市场。core 不放客户端、框架、数据库或 A 股专有类型。
4. **分层**：domain 保存值和规则，application 编排，port 定义依赖，mapper 显式转换，storage/client 实现外部访问。CLI/Web 保持薄入口。
5. **写入责任**：Java 负责来源同步、QuestDB 维护和已迁入 Java 的正式生产链路；Python 对 QuestDB 只读，承担研究和训练。策略、订单、成交等记录使用本地 SQLite，不重建 QuestDB 记录表。同一正式产物只保留一个写入方。
6. **L2 存储**：实时归一化数据和累计状态使用类型化 Parquet，SQLite 保留原始接收 WAL 和提交索引；恢复及备份同时保留两者。不能恢复为主要依赖 JSON/BLOB 的结果存储。
7. **完整性与恢复**：来源完整证据、业务键/值回读、WAL 和稳定版本核验后才推进检查点。`MAX(date)`、行数相同、发送确认和进程成功退出不能独立证明完成。未决写入不自动重发或解锁。
8. **MV 与清理**：区分普通表、普通视图和原生 MV；关联表修订须有明确刷新机制。stage/backup 按真实依赖和恢复归属处理。删除 meta 或迁移 SQLite 不等于增量任务已接管。
9. **配置与说明**：配置只维护根 `config/`。公共值在 `application.yml`，市场值在 `markets/`，应用值在 `apps/`，由入口选择 profile；新增配置须接入导入、分发和加载测试。保留可修改的实际默认值和标准覆盖方式。文档、日志及交付说明不复制真实凭据。关键注释使用中文；翻译注释不顺带修改业务代码和字符串。
10. **验证**：按影响范围验证，区分编译、单元样本、保留样本及真实来源验收。缺失账号、方案文件或原始证据时如实说明，不伪造就绪结果。

## 阅读入口

- [当前代码结构](docs/code-structure.md)
- [当前分层与自动检查](docs/architecture-rules.md)
- [配置和启动](docs/configuration.md)
- [模型、时间和业务键](docs/model-schema-conventions.md)
- [全部文档](docs/README.md)
- [同步和因子计算](docs/data-pipeline.md)
- [Batch 来源和恢复](docs/batch.md)
- [主策略正式数据链路](docs/main-strategy-java-data.md)
- [实时 L2](deploy/l2-live/README.md)

## 工作与交付

先确认市场、时间语义、业务键、唯一写入方、来源覆盖和消费者，再扩展现有执行器及端口。保持原有任务、物理目标和恢复协议；迁包不混入未说明的数据迁移。

文档或注释改动做对应检查，不默认启动全量测试或外部作业。行为变更执行相关模块测试，涉及模块/依赖时检查 `architectureTest`、`verifyModuleBoundaries` 和相应发行包。具体命令与验收范围见[验证和交付](docs/project-structure-and-standards.md#怎么验证和交付)。

交付说明修改内容、验证结果和剩余限制。已授权范围内持续完成工作，不另加重复确认流程；涉及重要设计变化时同步更新主规范并留下设计决定记录。



ssh questdb

tailscale ssh zouqiang@100.86.91.120 -o Hostname=100.86.91.120
