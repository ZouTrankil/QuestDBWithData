# A 股离线 L2

这里处理离线 L2 文件，有两条独立流程：一条计算日特征，另一条检查归档、解析原始数据，并按配置写入隔离表。它们的输入和产物不同，不会互相自动接续。

日特征以交易日和证券为单位生成文件；正式日特征写入由 A 股数据应用单独执行。归档摄取写入归档专用的 `jdb_test_l2_*` 表，不代表正式日特征已经导入。

## 先看哪里

| 目录 | 作用 | 阅读入口 |
| --- | --- | --- |
| `cli/` | 解析命令行参数，启动日特征计算 | [批量入口](cli/L2DailyFeatureBatchCli.java)、[单次入口](cli/L2DailyFeatureCli.java)、[新来源入口](cli/L2NewSourceBatchCli.java) |
| `application/` | 发现任务、并发计算、发布结果和记录状态 | [批处理服务](application/L2DailyFeatureBatchService.java)、[特征流水线](application/L2DailyFeaturePipeline.java) |
| `feature/` | 盘口、成交、委托与统计特征 | [成交宽表](feature/L2WideFeatures.java)、[特征数据](feature/L2FeatureData.java) |
| `source/` | 发现证券目录、计算输入摘要、读取来源 | [东方财富来源](source/L2DailyFeatureFileSource.java)、[新格式来源](source/L2NewSourceFileSource.java) |
| `checkpoint/` | 文件发布、检查点和计算指纹 | [文件检查点](checkpoint/L2FileCheckpointStore.java)、[计算指纹](checkpoint/L2ComputationFingerprint.java) |
| `archive/` | 归档准入、CSV 解析、物化和 QuestDB 摄取 | [准入](archive/L2ArchiveAdmission.java)、[物化](archive/L2ArchiveMaterializer.java)、[摄取](archive/L2ArchiveQuestDbIngestor.java) |
| `archive/baidu/` | 分享转存及本地下载 | [转存](archive/baidu/BaiduL2Subscription.java)、[下载](archive/baidu/BaiduL2ArchiveDownloader.java) |

前五个目录按职责整理文件，Java 包名仍是 `com.zoutrankil.batch.l2`。`archive/` 和 `archive/baidu/` 使用各自的原有包名。这个兼容安排保留了现有包内访问和命令入口。

## 日特征怎么计算

```text
解压后的证券目录
    → 发现证券并固定来源摘要
    → 可选：核对并复用检查点
    → 解析成交、委托和盘口
    → 生成成交宽表及各组特征
    → 发布单证券结果和检查点
    → 汇总当日 JSONL 和 manifest
```

东方财富来源按日期和证券目录读取 `逐笔成交.csv`、`逐笔委托.csv` 和 `行情.csv`。读取器会记录文件是否存在及其摘要；具体行校验见 [DfcfCsvParser](archive/DfcfCsvParser.java)。批处理把不同目录名归一到证券代码：同一证券的别名内容不一致时会失败。

[L2DailyFeaturePipeline](application/L2DailyFeaturePipeline.java) 先把来源记录转换为计算数据，再生成成交宽表。宽表把成交关联到不晚于成交时刻的盘口，供质量和强度等特征复用。其余计算包括订单生命周期、盘中分段、成交方向、盘口变化、微观结构、GMM 和主力强度。各计算类的文件名对应其职责；输出字段由 `L2DailyFeatureField` 约束，重复字段或未知字段会报错。

交易日是业务日期。日特征中的时间计算使用交易日内的毫秒偏移；归档入库时，来源本地事件时间按 `Asia/Shanghai` 转为 UTC 时刻。不要把日期标记当成事件时刻整体加减时差。

### 运行示例

以下命令在仓库根目录执行。先把路径、日期和证券替换成自己的实际输入。需要 JDK 24 和 Gradle Wrapper。

单次计算指定证券：

```sh
./gradlew l2DailyFeatureCompute --args='--source-root /path/to/input --date 20260924 --symbols 510300.SH,000001.SZ --output /path/to/output.jsonl'
```

批量计算一个或多个日期：

```sh
./gradlew l2DailyFeatureBatch -Pl2BatchHeap=6g --args='--source-root /path/to/input --dates 20260924,20260925 --output-root /path/to/output --workers 4 --resume true'
```

`--source-root` 可以是日期目录的父目录，也可以是本次日期目录本身。批处理的来源和输出目录必须分开，不能互相嵌套。`--workers` 为 1～32，默认 1；`--resume` 默认 `false`；单个来源文件默认上限 512 MiB，可用 `--max-bytes-per-file` 调整。批处理 JVM 默认最大堆为 24 GiB，可用 `-Pl2BatchHeap` 覆盖。

可选的 `--symbols-file` 使用 UTF-8，每行一个证券代码；空行和 `#` 开头的行会跳过。名单中未发现的证券记在清单的 `selection.requestedNotPresent`。因此，`COMPLETE` 只表示已选任务没有失败且至少一项成功，不证明名单或全市场覆盖完整。

新格式来源需要当天的证券交易所映射，且一次只处理一个交易日。映射格式、价格和方向约定见 [新格式清洗说明](../../../../../../../../../../docs/l2-native-parquet-ingestion.md#11-月新格式怎么清洗)。

### 输出和恢复

批处理在输出根目录下按 `YYYYMMDD` 建目录：

```text
YYYYMMDD/
├── features/                 每只证券的 JSON 结果
├── state/                    每只证券的检查点
├── progress.jsonl            完成记录
├── errors.jsonl              失败记录
├── manifest.json             范围、状态、摘要和统计
└── l2_daily_features.jsonl   成功证券的汇总结果
```

只有已选证券无失败且至少一个成功时，才发布当次汇总并把清单标为 `COMPLETE`。失败时先看 `manifest.json` 和 `errors.jsonl`；目录里若有旧汇总文件，不能仅凭文件存在判断本次成功。

启用恢复后，程序核对交易日、证券、来源摘要、计算指纹和结果摘要；检查点无效时重新计算。计算前后也会复查来源摘要。取消时关闭发布闸门，再停止 worker，避免取消后的任务继续发布。

日特征 JSONL 不会由此入口直接写入正式表。正式导入会另行检查清单、摘要、键值和目标，见 [L2 文件导入](../../../../../../../../../../docs/l2-native-parquet-ingestion.md)。

## 归档怎么处理

```text
本地 ZIP / 7z
    → 稳定性与完整性准入
    → 按内容摘要冻结原件
    → 日期检查通过后语义解析
    → 原子发布压缩产物和清单
    → 如已配置写入：分批写入隔离表并核验
    → 全部分批通过后发布摄取凭证
```

[BatchJobs](../job/BatchJobs.java) 的 `l2_archive_integrity` 作业负责串联这些步骤，接收 `archivePath`。准入会观察文件大小、修改时间和摘要，并在稳定窗口后扫描归档。交易日期不匹配时，作业记录质量失败，不进入语义物化。

物化阶段生成压缩的成交、委托和行情数据，以及记录摘要和行数的清单。已有物化结果先核验，再决定是否复用。没有配置 QuestDB 写入时，产物仍保留在本地，状态不会报告写入已验证。配置写入后，摄取器保留分批文件和写入意图，等待每批达到 `VERIFIED`，全部通过后才发布覆盖凭证。

百度来源先把分享归档转存到自有网盘，再下载到本地。下载返回 `DOWNLOADED_UNVALIDATED`，还要单独执行归档准入。上次转存结果未决时，先核对原目标；无法证明结果时不自动重发。

## 测试和相关说明

只修改文档时检查链接和文本即可。修改代码后，可按影响范围运行：

```sh
./gradlew :markets:cn:batch:test --tests 'com.zoutrankil.batch.l2.*'
```

涉及模块边界或依赖时，还要按[项目验证规范](../../../../../../../../../../docs/project-structure-and-standards.md#怎么验证和交付)检查架构、模块边界和发行包。测试样本位于 [L2 测试目录](../../../../../../test/java/com/zoutrankil/batch/l2)。

- [Batch 采集和恢复](../../../../../../../../../../docs/batch.md)
- [L2 文件导入和正式写入](../../../../../../../../../../docs/l2-native-parquet-ingestion.md)
- [实时 L2 部署与归档](../../../../../../../../../../deploy/l2-live/README.md)

单证券样本、文件生成、归档下载或作业成功都不能单独证明全市场来源完整。真实覆盖和正式可用性仍要结合来源、清单和回读证据核对。
