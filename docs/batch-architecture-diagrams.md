# A 股 Batch 设计图解

这份图解聚焦 `markets/cn/batch/src/main/java/com/zoutrankil/batch`，同时画出它调用的公共引擎和外部系统。图用于理解现有代码，不表示所有来源、阶段或生产数据已验收。操作、参数和当前限制以 [Batch 采集和恢复](batch.md) 为准。

## 领域图

下面是业务概念关系，不是数据库表关系图。一次实例的身份、输入和修订由请求确定；一次实例可以有多个触发和阶段。采集归档是来源任务的输入，不能因为采集成功就认为产品已就绪。

```mermaid
flowchart LR
    REQUEST[运行请求<br/>日期、范围、定义版本、revision、输入指纹] --> INSTANCE[业务运行实例]
    TRIGGER[手工、调度或恢复触发] --> INSTANCE
    INSTANCE --> STAGE[阶段及业务状态]
    PLAN[盘后冻结计划<br/>日历、范围、来源版本] --> INSTANCE
    PLAN --> SOURCE[核心来源任务]
    COLLECT[来源采集请求<br/>预期证券及范围版本] --> ARCHIVE[冻结来源归档与 fingerprint]
    ARCHIVE --> SOURCE
    SOURCE --> EVIDENCE[来源和写后核验证据]
    EVIDENCE --> READY[DataReady]
    READY --> PRODUCT[因子、策略及复核阶段]
    L2ARCHIVE[离线 L2 原始归档] --> L2PRODUCT[解析产物与可选写入]
```

`logicalDate` 是业务日期；盘后日历和调度使用 `Asia/Shanghai`，重试保留原业务范围和版本。业务就绪与 Spring Batch 技术执行状态分开判断。

## 数据层图

```mermaid
flowchart TB
    TUSHARE[Tushare / 中债等来源] --> COLLECT[NativeSourceService<br/>SourceCollector]
    COLLECT --> FILES[来源归档、冻结计划与证据文件<br/>archive-root]
    COLLECT --> SQL[(SQLite 元数据<br/>来源探测、业务账本与审计)]
    LAUNCH[LaunchService / Batch Jobs] --> SQL
    LAUNCH --> FRAME[(同一 SQLite 数据源<br/>Spring Batch 和 Quartz 元数据)]
    FILES --> WRITER[SourceProductRunner<br/>DurableWriter]
    WRITER --> SQL
    WRITER --> QDB[(QuestDB<br/>source_* 的 jdb_test_* 隔离目标)]
    L2INPUT[离线 L2 文件或归档] --> L2[L2 解析、计算及归档作业]
    L2 --> L2FILES[结果、manifest、摘要与检查点文件]
    L2 -. 已配置时按协议写入 .-> L2DB[(QuestDB L2 目标)]
    L2 --> SQL
    EXTERNAL[外部阶段执行或观察] --> SQL
```

SQLite 负责运行、调度及恢复元数据，来源和计算文件保存在归档或输出目录；实际文件路径按配置和请求确定。SQLite 事务不与 QuestDB 写入合并，远程采集和落库不占用长 SQLite 事务。`source_*` 当前只写隔离目标；图中的离线 L2 是不同作业，不能据此推断它与来源任务使用同一目标。正式 owner 和接管范围见[清单](formal-sync-takeover.md)。

## 系统架构图

```mermaid
flowchart TB
    USER[操作人员 / 自动化] --> CLI[BatchControl CLI]
    USER --> HTTP[ManagementServer API]
    CLI --> HTTP
    HOST[A 股 data-app 常驻进程] --> CONFIG[RuntimeConfiguration<br/>独立 Batch Spring 容器]
    CONFIG --> HTTP
    CONFIG --> QUARTZ[Quartz / ScheduleCatalog]
    HTTP --> LAUNCH[LaunchService]
    QUARTZ --> LAUNCH
    QUARTZ --> RECOVERY[PostCloseRecoveryCoordinator]
    RECOVERY --> LAUNCH
    HTTP --> NATIVE[NativeSourceService]
    LAUNCH --> FANOUT[CoreSourceFanout]
    FANOUT --> NATIVE
    FANOUT --> LAUNCH
    LAUNCH --> JOBS[BatchJobs / Spring Batch]
    JOBS --> READY[DataReadiness / StageExecutor]
    JOBS --> L2ARCHIVE[L2 归档准入、物化及可选摄取]
    JOBS --> RUNNER[SourceProductRunner]
    NATIVE --> COLLECTOR[SourceCollector]
    RUNNER --> DURABLE[DurableWriter]
    LAUNCH --> LEDGER[SqliteLedger]
    RECOVERY --> LEDGER
```

`SourceCollector` 位于 `platform/engine/source`；`SourceProductRunner`、`DurableWriter`、`SqliteLedger` 和 `StageExecutor` 位于 `platform/engine/batch`。图中的箭头表示主要调用或装配关系，不是完整依赖图。常驻入口按 `jdb.enabled` 启用 Batch；有限 CLI 不启动 Batch 容器。主策略还有独立运行入口，不等于上图中的通用 `post_close`。

## UML 类关系：一次盘后运行

只列出理解调用链所需的类型，省略字段、方法和部分装配细节。虚线表示调用关系，箭头不是继承关系。

```mermaid
classDiagram
    class ManagementServer
    class LaunchService {
        +launch(RunRequest)
    }
    class RunRequest
    class SqliteLedger
    class CoreSourceFanout {
        +execute(request, launcher)
    }
    class NativeSourceService {
        +collect(requestId, request)
    }
    class SourceCollector
    class BatchJobs
    class PostCloseGraph
    class StageExecutor {
        <<interface>>
        +execute(request, stage)
    }
    class DataReadiness
    class PostCloseRecoveryCoordinator
    ManagementServer ..> LaunchService
    ManagementServer ..> NativeSourceService
    LaunchService ..> RunRequest
    LaunchService ..> SqliteLedger
    LaunchService ..> CoreSourceFanout
    CoreSourceFanout ..> NativeSourceService
    CoreSourceFanout ..> LaunchService : 回调启动来源任务
    NativeSourceService ..> SourceCollector
    BatchJobs ..> PostCloseGraph
    BatchJobs ..> StageExecutor
    DataReadiness ..|> StageExecutor
    PostCloseRecoveryCoordinator ..> LaunchService
    PostCloseRecoveryCoordinator ..> SqliteLedger
```

入口和主要装配见 [LaunchService](../markets/cn/batch/src/main/java/com/zoutrankil/batch/job/LaunchService.java)、[BatchJobs](../markets/cn/batch/src/main/java/com/zoutrankil/batch/job/BatchJobs.java) 和 [RuntimeConfiguration](../markets/cn/batch/src/main/java/com/zoutrankil/batch/config/RuntimeConfiguration.java)。

## 核心场景一：采集来源并运行写入任务

```mermaid
sequenceDiagram
    actor User as 操作方
    participant API as ManagementServer
    participant Native as NativeSourceService
    participant Collector as SourceCollector
    participant Ledger as SqliteLedger
    participant Launch as LaunchService
    participant Job as source_* Batch Job
    participant Runner as SourceProductRunner
    participant DB as QuestDB 隔离目标
    User->>API: collect（请求及 Idempotency-Key）
    API->>Native: collect
    Native->>Ledger: 登记或复用来源探测
    Native->>Collector: 按来源契约采集并冻结归档
    Collector-->>Native: 采集状态和 fingerprint
    Native->>Ledger: 保存结果
    Native-->>User: 返回采集结果
    User->>API: run（引用 inputFingerprint）
    API->>Launch: launch(RunRequest)
    Launch->>Collector: 读取归档，核对日期、范围和版本
    Launch->>Ledger: 注册实例、取得锁并记录运行状态
    Launch->>Job: JobOperator 启动
    Job->>Runner: 执行冻结来源写入
    Runner->>Ledger: 按协议记录意图和状态
    Runner->>DB: 写入并核验
    Job->>Ledger: 记录业务结果
    Launch-->>User: 返回实例详情
```

`collect` 不写 QuestDB。分页、预期证券、重复键、日期和空源证据均影响来源完整性；写入后还要核验完整业务键、字段和 WAL，才能推进检查点。未决结果保留原记录，不自动重发。

## 核心场景二：盘后来源和阶段依赖

来源扇出在启用时先读取冻结计划，依次采集并启动来源子任务；`stk_limit` 排在其他来源之后，以配合回测 MV 的触发关系。任何子任务不就绪都会阻断后续盘后阶段。

```mermaid
sequenceDiagram
    actor Trigger as 手工或 Quartz 触发
    participant Launch as LaunchService
    participant Plan as PostCloseSourcePlan
    participant Fanout as CoreSourceFanout
    participant Source as 来源采集及 source_* 子任务
    participant Batch as post_close Job
    participant Ledger as SqliteLedger
    Trigger->>Launch: 提交冻结的 post_close 请求
    Launch->>Ledger: 注册实例并记录 RUNNING
    Launch->>Fanout: 执行来源计划
    Fanout->>Plan: 读取并验证计划与摘要
    loop 逐个来源，stk_limit 最后
        Fanout->>Source: 采集、冻结并启动子任务
        Source-->>Fanout: 业务状态及证据
    end
    alt 全部来源就绪
        Fanout-->>Launch: ready
        Launch->>Batch: 启动盘后阶段
        Batch->>Ledger: 根据依赖记录阶段结果
    else 来源阻断或结果未决
        Fanout->>Ledger: 记录 BLOCKED 或 IN_DOUBT
        Fanout-->>Launch: 不继续阶段
    end
```

```mermaid
flowchart LR
    DR[DataReady] --> FM[FuturesMarket<br/>非关键]
    DR --> FR[FactorReady<br/>关键、外部]
    FR --> MET[FactorMetrics<br/>非关键、外部]
    FR --> SP[StrategyPublished<br/>关键、外部]
    SP --> ETF[EtfDailyReview<br/>非关键、外部]
    SP --> EX[ExecutionComplianceReview<br/>非关键、外部]
    SP --> PEND[PendingTargetReview<br/>非关键、外部]
```

这是 `PostCloseGraph` 的依赖关系；`BatchJobs` 按定义顺序执行步骤并检查依赖。关键阶段不就绪会阻断；非关键阶段不就绪可能使整次结果为 `PARTIAL`。外部阶段是否接通要看实际配置与证据，`FactorReady` 不能代表其他因子链路已完整接通。完整 15 源计划尚未通过真实来源整链验收。

## 核心场景三：盘后有限恢复

```mermaid
sequenceDiagram
    participant Q as Quartz 恢复触发器
    participant R as PostCloseRecoveryCoordinator
    participant L as SqliteLedger
    participant S as LaunchService
    Q->>R: probe（计划和触发时间、日历）
    R->>L: 查找当日未被替代的候选实例
    R->>R: 检查日期、日历版本、状态、窗口和冷却
    alt 符合恢复条件
        R->>L: 领取一次恢复尝试
        R->>S: 按原日期、范围、版本和指纹重新触发
        S-->>R: 返回原实例结果
        R->>L: 记录审计
    else 不符合条件
        R->>L: 记录跳过原因
    end
```

只对 `BLOCKED`、`PARTIAL`、`WAITING_SOURCE`、`WAITING_UPSTREAM` 做有界重试；`RUNNING`、`IN_DOUBT`、`FAILED` 不自动重放。每天最多 21 次，触发器初始暂停；确切时间与条件见 [Batch 恢复说明](batch.md#失败后怎么处理)。

## 核心场景四：离线 L2 归档

```mermaid
sequenceDiagram
    actor User as 操作方
    participant Job as l2_archive_integrity Job
    participant Admission as L2ArchiveAdmission
    participant Materializer as L2ArchiveMaterializer
    participant Ingestor as L2ArchiveQuestDbIngestor
    participant DB as QuestDB
    User->>Job: 提供 archivePath
    Job->>Admission: 检查归档并冻结身份
    Admission-->>Job: 摘要、交易日和质量信息
    alt 交易日检查通过
        Job->>Materializer: 解析并物化结果与 manifest
        Materializer-->>Job: 产物与摘要
        opt 已配置摄取目标
            Job->>Ingestor: 按协议摄取及核验
            Ingestor->>DB: 写入并回读
            Ingestor-->>Job: 凭证和状态
        end
    else 日期不匹配
        Job-->>User: 记录数据质量失败
    end
```

归档检查、语义物化和可选摄取是不同阶段；没有配置写入目标时不会报告写入已验证。日特征批计算另有文件结果、摘要和检查点协议，见 [L2 文件导入](l2-native-parquet-ingestion.md)及 [L2DailyFeatureBatchService](../markets/cn/batch/src/main/java/com/zoutrankil/batch/l2/application/L2DailyFeatureBatchService.java)。

## 维护时核对

变更任务定义、状态、依赖、来源版本、目标或恢复规则时，同步检查本页、[Batch 说明](batch.md)和对应代码与测试。图是阅读入口；单次样本、成功退出或已配置调度不证明完整来源或正式生产接管。
