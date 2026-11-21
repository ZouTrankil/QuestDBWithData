# 项目设计图解

这份资料用图帮助大家认识当前设计。图是概念和流程概览，不代表所有来源、历史数据或生产链路都已验收。具体字段、任务状态和恢复条件以链接的专题说明和代码为准。图使用 Mermaid，可在支持 Mermaid 的 Markdown 工具中查看。

## 领域图

这张图表达业务概念和归属，不是数据库 ER 图，也不代表实体之间都有物理外键。市场间通过明确的数据产品和契约共享输入，不互调业务实现。

```mermaid
flowchart LR
    subgraph CN[A 股]
        CNREF[证券、ETF、指数与交易日历]
        CNMARKET[行情、财务、资金流等来源数据]
        CNL2[L2 实时与离线数据]
        CNFACTOR[清洗、特征和因子]
        STRATEGY[主策略评分与正式计划]
        CNREF --> CNMARKET
        CNMARKET --> CNFACTOR
        CNL2 --> CNFACTOR
        CNFACTOR --> STRATEGY
        CNREF --> STRATEGY
    end
    subgraph US[美股及美国数据]
        USDATA[利率、有限行情与部分 ITCH]
    end
    subgraph BTC[加密市场]
        CRYPTO[BTC / ETH 现货与永续行情]
    end
    CONTRACT[版本化数据契约与时间语义]
    USDATA -. 明确契约的输入 .-> STRATEGY
    CN --- CONTRACT
    US --- CONTRACT
    BTC --- CONTRACT
```

- 真实时刻用 UTC `Instant`，业务日期用 `LocalDate`。A 股业务时间为 `Asia/Shanghai`，美股会话按 `America/New_York`，BTC 默认 UTC 并遵循交易所切分。
- 美股和 BTC 入口是有限采集能力；来源范围、逐字段回读和实际验收决定可用范围。
- 领域及数据集归属见[数据集归属](dataset-markets.md)，时间细节见[市场时间](market-time.md)。

## 数据层图

```mermaid
flowchart TB
    SOURCES[外部行情、资料和日历来源] --> JAVA[Java 来源同步与正式写入]
    JAVA --> QDB[(QuestDB<br/>共享时序数据、表与原生 MV)]
    JAVA --> RUNDB[(本地 SQLite<br/>运行记录、锁与恢复状态)]
    JAVA --> ARCHIVE[来源归档与核验证据]
    QDB --> API[市场 API / 有界读取]
    API --> PY[Python 研究与训练]
    QDB --> STRATEGY[Java 主策略数据准备与评分]
    STRATEGY --> PLAN[正式评分、输入包与计划]
    STRATEGY --> TRADEDB[(本地 SQLite<br/>策略、订单、成交和持仓记录)]
    MQTT[供应商 MQTT] --> LIVE[独立实时 L2]
    LIVE --> L2SQL[(SQLite<br/>原始接收 WAL、状态与提交引用)]
    LIVE --> L2PQ[类型化 Parquet<br/>原文、事件、分钟和累计检查点]
    L2SQL -. 提交引用 .-> L2PQ
```

图中的连线表示主要职责，不表示每个任务都会使用所有存储。Python 对 QuestDB 只读；同一正式产物只有一个写入方。表、普通视图和原生 MV 要分开看，JOIN 右侧的历史修订需要明确刷新和核验。实时 L2 的 SQLite 与引用的 Parquet 要一起备份；未收到的 MQTT QoS 0 报文无法靠本地重放补回。见[同步和因子计算](data-pipeline.md)、[QuestDB 使用说明](questdb-usage.md)和[实时 L2](../deploy/l2-live/README.md)。

## 系统架构图

箭头表示主要调用或依赖方向；这是分组示意，不是完整 Gradle 依赖图。实际模块清单以 [settings.gradle](../settings.gradle) 为准。

```mermaid
flowchart TB
    subgraph ENTRY[运行入口]
        CNAPP[A 股 data-app<br/>常驻时按配置托管 Batch]
        MAIN[主策略独立入口]
        L2[实时 L2 独立入口]
        USAPP[美股 data-app]
        BTCAPP[BTC data-app]
    end
    subgraph MARKET[市场业务]
        CNDATA[A 股数据与来源]
        CNBATCH[A 股 Batch]
        USLIB[美股模型与来源]
        BTCLIB[BTC 模型与来源映射]
    end
    subgraph PLATFORM[公共平台]
        API[app-support<br/>鉴权、目录和 schema 支持]
        ENGINE[engine<br/>通用执行、来源、QuestDB、Batch]
        RUNTIME[runtime-support<br/>配置、日志和时钟装配]
        CORE[core<br/>通用模型、契约和时间接口]
    end
    CNAPP --> CNDATA
    CNAPP --> CNBATCH
    CNAPP --> API
    MAIN --> CNDATA
    MAIN --> CNBATCH
    MAIN --> USLIB
    USAPP --> USLIB
    BTCAPP --> BTCLIB
    CNDATA --> ENGINE
    CNBATCH --> ENGINE
    USLIB --> ENGINE
    API --> ENGINE
    ENGINE --> CORE
    BTCLIB --> CORE
    L2 --> CORE
    L2 --> RUNTIME
    CNAPP --> RUNTIME
    MAIN --> RUNTIME
    USAPP --> RUNTIME
    BTCAPP --> RUNTIME
```

Batch 在 A 股常驻进程内使用独立 Spring 容器；有限 CLI 不启动 Batch。`app-support` 是无市场依赖的库，没有独立入口；主策略不依赖 A 股入口包。来源规则和目录说明分别通过 `SourcePolicyProvider`、`DataCatalogProvider` 注册。模块与分层规则见[代码结构](code-structure.md)和[架构检查](architecture-rules.md)。

## 核心场景：来源同步与恢复

这是共同的验收原则，不替代各任务自己的状态机、空源规则或恢复入口。

```mermaid
sequenceDiagram
    actor Operator as 运行方
    participant Job as 同步任务
    participant Source as 外部来源
    participant Ledger as 运行账本和锁
    participant DB as QuestDB
    Operator->>Job: 提交范围、版本和预算
    Job->>Ledger: 固定请求并取得所属范围
    Job->>Source: 分页采集并保存来源证据
    Source-->>Job: 数据和分页结果
    Job->>Job: 核对分页、覆盖及业务键
    alt 来源完整且允许写入
        Job->>Ledger: 保存写入意图
        Job->>DB: 发送本次数据
        Job->>DB: 等待 WAL 并按完整业务键和值回读
        DB-->>Job: 回读及版本状态
        alt 键值、WAL 和来源及目标版本均通过
            Job->>Ledger: 记录成功并推进检查点
        else 核验失败或结果不确定
            Job->>Ledger: 保留原运行、证据和锁
        end
    else 来源不完整或异常
        Job->>Ledger: 记录失败，不推进检查点
    end
```

发送确认、行数相同或 `MAX(date)` 都不能独立证明完成。未决写入先核对原进程、原来源和原物理目标，不能自动重发或解锁。具体恢复见[同步说明](data-pipeline.md)及对应任务文档。

## 核心场景：Batch 来源与盘后任务

```mermaid
sequenceDiagram
    actor Operator as 运行方
    participant Batch as Batch
    participant Source as 外部来源
    participant Archive as 来源归档
    participant DB as 隔离 QuestDB 目标
    Operator->>Batch: collect：固定日期、证券范围和版本
    Batch->>Source: 采集并检查完整性
    Source-->>Batch: 分页结果
    Batch->>Archive: 保存来源，返回 fingerprint
    Operator->>Batch: run：引用 fingerprint 和定义版本
    Batch->>Archive: 读取并核对冻结来源
    Batch->>DB: 按写入协议提交并回读
    DB-->>Batch: 核验结果
    Batch-->>Operator: 运行状态和检查点
    Note over Batch,Archive: 盘后任务另需冻结计划，全部必需来源通过后才继续
```

`collect` 不写 QuestDB；当前 `source_*` 使用 `jdb_test_*` 隔离目标，托管或调度不等于正式接管。盘后 15 源计划尚未通过真实来源整链验收。恢复范围和状态见[Batch 说明](batch.md)。

## 核心场景：主策略日批

```mermaid
flowchart LR
    A[Sources<br/>准备并核验来源] --> B[市场情绪日数据]
    B --> C[市场状态监控特征]
    C --> D[核验 mv_backtest_daily]
    D --> E[核验及按协议补齐 L2 日特征]
    E --> F[评分和覆盖结果]
    F --> G[正式周计划]
    G --> H[主策略验收]
```

每个阶段都要满足自身的输入与验收条件。评分依赖已批准的来源覆盖、方案和训练文件；历史计划绑定原评分和训练身份。新日批 v4 与历史 v3 按各自冻结协议恢复。详见[主策略数据链路](main-strategy-java-data.md)。

## 核心场景：实时 L2 落盘与重放

```mermaid
sequenceDiagram
    participant MQTT as MQTT 来源
    participant Live as 实时 L2 采集器
    participant SQLite as SQLite 原始日志及账本
    participant Files as Parquet 批次
    MQTT->>Live: 原始报文
    Live->>SQLite: FULL 提交原始接收记录
    Live->>Live: 解析、累计并冻结批次
    Live->>Files: 写临时文件并逐列回读核验
    Live->>SQLite: 冻结文件摘要和提交引用
    Live->>Files: 原子发布批次目录
    Live->>SQLite: 提交批次和累计检查点
    Note over Live,SQLite: 发布后、账本提交前崩溃时，重启复用原批次
```

四个文件和 SQLite 引用共同构成恢复所需的数据；丢失文件或摘要变化会阻止推进。实时盘口分钟产品还有独立文件和索引，备份也要包含。详见[实时 L2 部署与存储](../deploy/l2-live/README.md)。

## 更新这些图

模块、存储责任、正式数据流或恢复协议变化时，同时检查本页和对应专题文档。新增来源或通过单次测试时，不要把图改成全市场或全部历史已就绪；以本次来源证据和验收结果为准。
