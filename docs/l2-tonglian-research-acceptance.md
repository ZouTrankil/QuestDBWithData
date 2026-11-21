# 通联 Level 2 真实样本验收

2026-11-21 跑完 10 个日包的目录盘点，以及 19 日、20 日的真实样本。Java 逐成员全字段核验共通过 64 个 CSV、3,549,240 行、48 个 Parquet 分片、109 个行组。两日五股原批次保留。为确认 10:00 至 10:01 窗口实际读取多分片，另转了 20 日六只与原批次无重叠的证券，只用于该查询验收。

## 目录和表头

`inspect --from 2026-11-09 --to 2026-11-20 --headers 3` 覆盖 10 个 7z。按日期顺序，各包证券数为 5,218、5,218、5,219、5,218、5,216、5,217、5,217、5,217、5,217、5,216。每包四类成员各自的数量与当天证券数一致，合计 208,692 个 CSV。前缀见到日期目录和 `sinle_csv`。目录层面未发现缺表、重复成员或非法路径。

每包每表抽查 3 个表头，共 120 个，均为无 BOM 的 UTF-8 中文表头。实转的 64 个成员另做了全表头、解码、自然日和证券核对。标题说明用于校对列名，数量和方向以 CSV 为准。其余成员的表头和内容留待整日转换逐一核对。

## 转换和核验

五股范围为 `000725,000726,000727,600191,600192`。补充范围为 `000729,000731,000733,600196,600197,600198`。均用 JDK 24.0.2+12、`-Xms128m -Xmx1g`、Zstd、1 MiB 行组目标。五股的分片目标为 2 MiB，补充范围为 1 MiB。这三次均直接从 7z 流式转存，临时展开 CSV 峰值为 0。

| 日期及样本 | 7z 字节 | 整包 CSV 展开字节 | 选中 CSV 展开字节 | Parquet 字节 | 行数 | 分片 / 行组 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 11-19 五股 | 6,427,877,284 | 47,724,531,196 | 80,754,589 | 11,355,586 | 1,151,055 | 10 / 33 |
| 11-20 五股 | 7,047,787,445 | 51,965,243,807 | 116,848,347 | 15,807,560 | 1,698,197 | 13 / 42 |
| 11-20 六股 | 7,047,787,445 | 51,965,243,807 | 54,427,283 | 8,545,394 | 699,988 | 25 / 34 |

| 日期及样本 | 总耗时 s | 流式解压和转换 s | Java 回读核验 s | 解压至核验结束 s | Parquet / 选中 CSV | 选中 CSV MiB/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 11-19 五股 | 114.41 | 8.06 | 3.26 | 11.32 | 14.06% | 6.80 |
| 11-20 五股 | 77.01 | 10.39 | 4.48 | 14.87 | 13.53% | 7.49 |
| 11-20 六股 | 26.17 | 5.82 | 2.36 | 8.18 | 15.70% | 6.35 |

总耗时包含读取原 7z 计算发布前后的 SHA-256。流水线吞吐以选中 CSV 展开量除以解压至核验完成的时间。三个样本都没有空事件时间。独立执行 `verify` 同样通过，分别用时 4.15、4.21、3.19 秒。另从归档独立取出 64 个 CSV 比对 SHA-256 和文件字节数，全部相符。

19 日 `000726` 成交第 1 行读回 `DealID=78807, BuyID=78770, SellID=0, Price=0, Volume=100, Side=-1`。20 日 `000725` 成交第 5491 行读回 `1395384, 986458, 0, 0, 22800, -1`，源时间为 `93044920`。处理后委托第 19607 行保留同源时间、`OrderID=986458`、`DBOrderID=-99`、`OrderType=-1`、`Price=0`、`Volume=22800`。两表各自保留记录。定向测试另覆盖 `831, 830, 0, 0, 100, -1` 的六字段回读及原始委托独立保存。

## 查询实测

两条查询均选 `snapshot`，仅投影 `symbol_raw`、`source_trading_day`、`tick_time`、`price`、`volume`、`source_member_id`、`source_row`、`event_ts`。目录和候选范围来自已发布清单及 Parquet footer。用独立 CSV 读取程序重算 UTC 时间、切窗、排序和网格对齐，逐条比对所有投影值、源行号及输出顺序。

| 查询 | 日期分区 | 文件总数 / 候选 | 行组总数 / 候选 / 裁掉 | 列表文件字节 | 候选列块估计字节 | Parquet 文件流实读字节 | Java 查询 s | 行数 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `000726` 11-19 到 11-20 | 2 | 4 / 2 | 28 / 6 / 22 | 2,661,329 | 69,954 | 239,134 | 1.22 | 7,139 |
| 11-20 10:00 至 10:01 六股 | 1 | 9 / 8 | 18 / 9 / 9 | 1,684,851 | 99,941 | 221,248 | 1.23 | 116 |

同窗为上海时间左闭右开。每 5 秒向后对齐，最大滞后 2,500 毫秒。72 个网格结果中 5 个为空，全部与独立筛选相符。候选计数和列块字节来自元数据。实读字节来自 Java 文件流，包含 footer 和已有缓存可能服务的读取，无法据此推算机械盘的物理 I/O。

## 实际跑过的命令

下面的路径指向此次保留的本地产物。正常使用及全量命令见 [使用说明](l2-tonglian-research.md)。

```sh
input=/home/zouqiang/Projects/data
out=build/l2-research-acceptance/published
sample=sample-570f6cacf9df316a9562dc7bb0e2a9b0762bcf37dee329e6871261ef06b0b905
window=sample-56faed2e9fe1d963f047e81205a3bbc23e34f5982c91512152c52b525ddd892c
extra=000729,000731,000733,600196,600197,600198

./gradlew -q :markets:cn:l2-research:run --args="inspect --input $input --from 2026-11-09 --to 2026-11-20 --headers 3"
./gradlew -q :markets:cn:l2-research:run --args="convert --input $input --output $out --from 2026-11-19 --to 2026-11-20 --symbols 000725,000726,000727,600191,600192 --row-group-mib 1 --part-mib 2"
./gradlew -q :markets:cn:l2-research:run --args="convert --input $input --output $out --from 2026-11-20 --to 2026-11-20 --symbols $extra --row-group-mib 1 --part-mib 1"
./gradlew -q :markets:cn:l2-research:run --args="verify --output $out --scope $sample --from 2026-11-19 --to 2026-11-20"
./gradlew -q :markets:cn:l2-research:run --args="verify --output $out --scope $window --from 2026-11-20 --to 2026-11-20"
./gradlew -q :markets:cn:l2-research:run --args="query-single --output $out --scope $sample --from 2026-11-19 --to 2026-11-20 --symbols 000726 --table snapshot"
./gradlew -q :markets:cn:l2-research:run --args="query-window --output $out --scope $window --date 2026-11-20 --symbols $extra --session morning --start 10:00 --end 10:01 --step-ms 5000 --max-lag-ms 2500"

./gradlew :markets:cn:l2-research:test :markets:cn:batch:test --tests 'com.zoutrankil.batch.l2.archive.*' \
  architectureTest verifyModuleBoundaries verifyDependencyVersionCompatibility verifyBatchDistributionDatabaseDrivers \
  :markets:cn:l2-research:installDist :markets:cn:l2-research:distZip
```

新模块 6 个定向测试通过，Batch 归档 46 个测试通过，2 个实库用例按环境跳过。架构、模块边界、依赖和发行包均通过。最终安装包再次盘点、核验和查询，结果一致。盘点、成本、独立回读、查询结果和源对照在 `build/l2-research-acceptance/`。

上面的吞吐是抽样结果。整日估算使用下文的完整日实测。

## 完整日并行实测

11 月 19 日以 12 个 worker、768 MiB 压缩预读、64 MiB 压缩任务目标和 4 GiB JVM 堆完成四表转存和全字段回读。展开 CSV 为 44.45 GiB，Parquet 为 6.58 GiB，比例为 14.81%。临时 CSV 为 0。当天 20,868 个成员、623,523,090 行随 392 个分片原子发布。

写入耗时 498.0 秒，吞吐 91.4 MiB/s。回读耗时 207.4 秒。含两次整包 SHA-256 的端到端耗时 792.1 秒，吞吐 57.5 MiB/s。写入和回读阶段 JVM 平均 CPU 分别为 57.4% 和 59.6%。同盘写入阶段 SATA 忙碌度 P95 为 68.2%，堆使用 P95 为 2,462 MiB。下一日改为 16 个 worker 和 1 GiB 预读。
