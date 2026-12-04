# 通联 A 股 Level 2 研究转存

用 Java 把通联 7z 日包里的四类 CSV 转成独立的研究 Parquet。输入只读，输出没有 QuestDB、实时 L2 或因子任务依赖。Java 负责转换和逐成员全字段回读。

## 怎么运行

需要 JDK 24。在仓库根目录执行。日期范围含首尾，只处理目录中实际存在的 `YYYYMMDD.7z`。忽略 DOCX，六位代码按源值筛选。

```sh
input=/home/zouqiang/Projects/data
out=var/l2-research/tonglian
symbols=000725,000726,000727,600191,600192

# 盘点 10 个日包。每包每表抽查前 3 个表头。
./gradlew -q :markets:cn:l2-research:run --args="inspect --input $input --from 2026-11-09 --to 2026-11-20 --headers 3"

# 两日五股试转。小行组和小分片用于跑通读端裁剪。
./gradlew -q :markets:cn:l2-research:run --args="convert --input $input --output $out --from 2026-11-19 --to 2026-11-20 --symbols $symbols --row-group-mib 1 --part-mib 2"

# 这个范围由上面的五个代码排序后计算，convert 也会打印。
sample=sample-570f6cacf9df316a9562dc7bb0e2a9b0762bcf37dee329e6871261ef06b0b905
./gradlew -q :markets:cn:l2-research:run --args="verify --output $out --scope $sample --from 2026-11-19 --to 2026-11-20"

# 整日范围使用独立输出范围。首次完整日核验后打印对其余日期的估算。
./gradlew -q -Pl2ResearchHeap=4g :markets:cn:l2-research:run --args="convert --input $input --output $out --from 2026-11-09 --to 2026-11-20 --workers 12"
./gradlew -q -Pl2ResearchHeap=4g :markets:cn:l2-research:run --args="verify --input $input --output $out --scope full --from 2026-11-09 --to 2026-11-20 --workers 8"
```

`inspect` 全量盘点成员路径、证券和四表覆盖。默认每表每包读一个表头，`--headers all` 可读取每个成员的表头，solid 日包耗时会明显增加。`--symbols` 可限定表头抽查及缺表核对。`convert` 核对所有选中成员的表头和每一行，发现缺表或请求的证券缺失时列出证券和表，当天停止发布。

默认配置在 [l2-research.properties](../config/apps/l2-research.properties)。行组目标 16 MiB，分片滚动目标 128 MiB，Zstd，7z 解码器内存预算 256 MiB。每张表最多一个 writer，实际分片大小受压缩率和最后一个行组影响。可用 `--row-group-mib`、`--part-mib`、`--temp-mib`、`--archive-memory-mib` 和 `--codec` 覆盖。JVM 默认 `-Xms128m -Xmx1g`，Gradle 可用 `-Pl2ResearchHeap=2g` 调整。大行组会同时占用多张表的缓冲。

可运行 `./gradlew :markets:cn:l2-research:installDist` 生成独立启动脚本 `build/modules/markets/cn/l2-research/_output/install/l2-research/bin/l2-research`。参数同上。发行包把默认配置打进 jar，也在 `config/` 提供一份。修改发行包配置后可用 `JAVA_OPTS=-Dl2.research.config=/绝对路径/l2-research.properties` 加载。

## 文件和字段

每个已发布日期目录包含 `manifest.json`、`manifest.sha256` 和清单列出的分片。

```text
输出/schema=tonglian-v1/scope=<full 或 sample-摘要>/YYYY-MM-DD/
  manifest.json
  manifest.sha256
  table=<deal|order_raw|order|snapshot>/trade_date=YYYY-MM-DD/part-000001.parquet
```

- `deal` 保存逐笔成交，`order_raw` 保存原始委托，`order` 保存处理后委托，`snapshot` 保存 75 列行情快照。保留重复记录、源内顺序、原生单位、方向、委托类型、频道和哨兵值。零价有量记录与其他行使用相同的转存规则。
- `manifest.tables` 按源列序列出中文名、英文名、物理名、类型和 Parquet schema。`manifest.members` 给出每个成员实际使用的表头、编码、BOM、原包内路径、证券目录、记录数和两种摘要。UTF-8 中文或英文固定表头可带 BOM，也识别 GB18030 中文表头。ASCII 英文表头按 UTF-8 解释。
- `symbol_raw` 保留前导零，`source_trading_day` 是源自然日字符串。编号、整数价格、频道、快照累计量等用 INT64。逐笔数量、快照金额和加权价用 `DECIMAL(38,18)`，按精确十进制解析，精度或整数范围超限时给出源位置。小数尾零、数值的其他拼法、引号和行末字节仍可从原归档恢复。
- CSV 省略的尾列是 null。数值列的显式空串和空白在 `source_blanks` 中按从 0 开始的源列序存储，对应数值物理列为 null。数值 0 留在数值列。连续逗号会产生空字段。引号内换行计入同一逻辑记录。
- 成交时间、委托时间、快照时间分别保存为 `deal_time`、`order_time`、`tick_time`。左补零至 9 位按 `HHmmssSSS` 校验，用该行的自然日和 `Asia/Shanghai` 派生 `event_ts`，类型为 `TIMESTAMP(MILLIS, true)`。它只表示源行情时间。缺失或空白源时间使 `event_ts` 为空并计数。当前样本和列说明未发现可确认的数字时间哨兵，其他非法编码报错。
- `source_member_id` 为 `YYYYMMDD/六位代码/表名`，`source_row` 从表头后第一条逻辑记录开始计 1。同行号只在该成员内有顺序含义。不同表中出现相同的记录继续各自保存。

同一表同一天按裸代码排序。同一证券的源记录连续，大证券可跨分片。按日、版本和范围从清单取文件列表即可读成一张逻辑表。分区列 `trade_date` 与文件内的 `source_trading_day` 分别表示日期分区和发行方原字段。

## 两个查询怎么跑

查询结果按行输出 JSON 到 stdout，统计输出到 stderr。默认最多 500,000 条读入结果，可用 `--max-rows` 修改。

```sh
# 同一股票跨日快照，按事件时间、成员和源行号排序。
./gradlew -q :markets:cn:l2-research:run --args="query-single --output $out --scope $sample --from 2026-11-19 --to 2026-11-20 --symbols 000726 --table snapshot"

# 同日多股快照。每 5 秒取截至网格时点的最近快照，最大滞后 2.5 秒。
./gradlew -q :markets:cn:l2-research:run --args="query-window --output $out --scope $sample --date 2026-11-20 --symbols 000726,000727,600191 --session morning --start 10:00 --end 10:01 --step-ms 5000 --max-lag-ms 2500"
```

- 跨日查询保留实际日内、午休和隔夜间隔。裸代码仅是这个供应商的筛选键。跨市场或长历史需要按日关联证券主数据。
- 窗口为 `[start,end)`。向后对齐可读到窗口开始前的记录，只回看同一天同一指定会话，最早读取到 `start - max-lag-ms` 和会话起点中较晚的位置。实际滞后输出到 `lagMs`。超过上限或找不到记录时 `recent`、`lagMs` 都为空。同一证券同一毫秒取该快照成员内最后一行。跨证券并列按成员字符串排序只为了输出可复现。
- 查询打开所选表和日期的已发布清单及 footer。用 `symbol_raw`、`event_ts` 的行组 min/max 排除候选，再读取投影的列块和逐行过滤。`projectedChunkBytesEstimate` 是候选列块元数据估计。`parquetBytesRead` 是 Parquet 文件流实际取得的字节数，包含 footer、投影和重读，受系统缓存影响。

## 发布、核验和成本

同一输出目录同一时刻只允许一个转换进程。日期按顺序处理。若 7z 顺序已经满足同表证券排序，直接读入 Parquet。否则按包内顺序仅展开当前日的选中成员，再排序写出。默认临时 CSV 上限 80 GiB，实际峰值写入成本报告。solid 归档始终按包内顺序访问。

`--workers 12 --read-ahead-mib 768 --range-packed-mib 64` 开启日内并行。建议从 `-Pl2ResearchHeap=4g` 起测。通过独立 LZMA2 块和 CRC 目录检查的包，由一个读取线程按物理偏移读取压缩数据。worker 按连续证券区间解压、转存，写完再分区间回读。预读预算按在途压缩缓冲区大小计算，实际 worker 数受预算限制。识别到 solid 或不兼容目录时走原读取路径。

并行时每 30 秒向 stderr 输出阶段、已处理字节数和行数、已核验行数、归一化 JVM CPU 和堆使用量。stdout 的 `performance` 汇总首尾整包摘要、转换和回读阶段。用 `cost.selectedCsvBytes / 1048576 / cost.totalSeconds` 计算包含整包摘要的端到端吞吐。用 `iostat -dx sda 5` 观察物理盘，文件流取得的字节可能由系统缓存提供。

先在隐藏暂存目录写出，再检查分片摘要、Parquet schema、行组统计、成员行号和所有字段值。源 CSV 字节 SHA-256 与类型化值摘要分别保存。后者包含行号、列边界、类型、空值和派生时间。核验完成后原子重命名日期目录，清单和文件一起可见。整日发布范围指所选供应商日包的全部成员。样本带独立范围，查询和核验须显式指定。中止时已发布日期可继续消费。强制终止留下的 `.stage-*` 隐藏目录可在确认该进程已退出后清理。

重复运行同输入、同范围和同 schema 时，会核验已发布结果并报 `REUSED`。归档摘要不同或发布文件损坏会报冲突并保留原结果。独立 `verify` 按指定日期范围列出通过核验的实际日期。它以已发布清单为基准，可以在源归档离线时运行。

全量完成后给 `verify` 加上 `--input /home/zouqiang/Projects/data --workers 8`，同时核对源包和发布日期集合、整包 SHA-256、成员覆盖及实际分片清单。连续分片如果包含同一证券，会放在同一个回读任务里核验行号和摘要。

每个日期的 `manifest.cost` 记录包字节数、归档全部 CSV 展开字节数、本次选中 CSV 展开字节数、Parquet 实际字节数、总行数、文件和行组数、临时展开峰值和 JVM 设置。`parquetOverCsv` 为 Parquet 除以当次选中 CSV 展开字节。全流程吞吐为展开 CSV MiB 除以从开始取解压流到完成 Parquet 回读核验的秒数。直接流式读取时，解压与转换在一个阶段测量。成本还记录包含源归档前后两次 SHA-256 的总耗时。多日整包任务以第一个通过核验的完整日和剩余包目录里的展开量估算耗时及新增 Parquet 磁盘。小样本不参与外推。

真实数据、查询实测和限制见 [验收记录](l2-tonglian-research-acceptance.md)。

## 从 Parquet 计算日特征

在仓库根目录运行。32 GiB 机器可从 8 个 worker、10 GiB 堆上限起步。循环每天启动一个 JVM，等当天退出再启动下一天。退出时堆和解码缓冲都会释放。

```sh
for day in 2026-11-09 2026-11-10; do
  ./gradlew --no-daemon :markets:cn:l2-research:dailyFeatures -Pl2DailyHeap=10g \
    --args="var/l2-research/tonglian var/l2-research/tonglian-daily-features 8 $day full" || break
done
```

入口读取已发布的 `tonglian-v1` 清单并核对分片摘要。按交易日串行运行，日内用多个 worker 读取连续证券区间。读取时按证券范围裁剪分片和行组，只解析计算所需列。每个 worker 一次保留一只证券的数据。

成交和快照按源行序读取。证券代码只接受本批覆盖的 `00`、`30`、`60`、`68` 前缀，按板块归属补齐沪深后缀。沪市使用处理后委托，深市使用原始委托。CSV 和 Parquet 共用通联字段映射，再进入现有 `v1.3` 日特征流水线。

输出按 `YYYYMMDD` 分目录。每个目录有 `l2_daily_features.jsonl`、`manifest.json` 和 `errors.jsonl`。业务键为交易日和证券。一行包含原 110 个字段，解析器版本为 `tonglian_parquet_v1`。本地文件供研究回读。

需要补入 QuestDB 正式表时，按[正式导入流程](l2-native-parquet-ingestion.md#离线归档的-jsonl-也能导入)提交当天结果和原始 Parquet 清单。

程序核对结果的业务键、字段和来源稳定性后原子发布。清单记录输入摘要、计算指纹、结果摘要、证券覆盖和分段耗时。重跑只复用计算指纹及摘要匹配的完整日。出现拒收证券时保留 `PARTIAL` 和错误明细。

Linux 上长时间运行可由独立的 `systemd` 用户服务启动上述循环，让批任务和桌面应用使用不同进程组。可用 `-Pl2DailyGcLog=/绝对路径/当天.gc.log` 保留 GC 日志。系统内存包含 JVM 堆、原生缓冲和文件缓存，观察进程峰值和系统内存压力时也要计入这些开销。

### 10 个交易日实测

2026 年 11 月 9 日至 20 日的 10 个交易日全部通过回读。输入分片共 69.57 GiB，产出 52,173 条股票日特征，拒收 0 条。回读核对了证券覆盖、110 个字段、来源清单与输出摘要。结果保存在本地 JSONL。

Java 日任务累计耗时 53 分 49 秒，其中分片核验 9 分 55 秒，读取和计算 43 分 47 秒。累计耗时包含发布，排除 Gradle 启动和中断时间。本轮只测 Parquet 源。

前两天使用 12 个 worker、14 GiB 堆上限。后 8 天使用独立的 `systemd` 用户服务，每天启动一个 JVM，配置 8 个 worker、10 GiB 堆上限。后 8 天单日耗时 5 分 05 秒至 6 分 02 秒。采到的 JVM RSS 最高约 10.1 GiB，服务内存峰值约 14.0 GiB（含文件缓存），未发生内存杀进程。
