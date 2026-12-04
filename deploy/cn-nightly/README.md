# A 股基础数据凌晨同步

Linux 用户定时器每天北京时间 02:00 运行。机器关机或服务停着错过触发时，恢复后会补跑。机器需要开机，用户服务在注销后继续运行需要启用 linger。

日频行情只处理截至昨天的完整交易日。股票和 ETF 按本机正式交易日历取数。受管日期从 `config/apps/cn-nightly.json` 的 `coverageStart` 开始，漏过的交易日会顺序补回。

- 股票日线、每日指标、技术因子、停牌、ST、涨跌停、资金流、同花顺资金流、沪深港通资金流、两融、中债，以及 ETF 行情、复权、技术因子和份额。
- 核对原生回测视图和 ETF 市场概览。涨跌停最后写入回测链路，触发原生刷新。
- 重查近期 SHIBOR、HIBOR 和 LPR。按统计期等待 CPI、PPI、PMI、货币供应量、社融和 GDP 发布。
- 每周刷新股票档案、ETF 目录、中金所合约目录和已结束季度的披露日历。
- 目前仍需原始档案、正式写入范围或接管回执的数据，继续沿各自原入口处理。包括 L2、指数日线、财务报表、期货行情明细和黄金现货。

调度沿用本机 QuestDB、原 Java owner、原 SQLite 账本和原来源归档。遇到保留锁就等待原恢复流程。部分来源未完成时记录 `INCOMPLETE`，下次触发继续核对。

## 安装和检查

先在忽略的 `config/cn-nightly-local.yml` 放入现有 `app.tushare.token`、`app.questdb.username`、`app.questdb.password`，权限设为 0600。用 Java 24 安装发行包和用户定时器。平时运行直接用已安装的发行包。

```bash
bash deploy/cn-nightly/install.sh
systemctl --user list-timers questdb-cn-nightly.timer
/usr/bin/python3 deploy/cn-nightly/run.py --check
cat var/cn-nightly/last-run.json
journalctl --user -u questdb-cn-nightly.service -n 80
```

`last-run.json` 在正式执行后生成，包含截止日、核验过的任务、待核对项目和日志目录。变更节点、物理表或运行包后，先做部署检查。原未决的恢复步骤见 [数据同步说明](../../docs/data-pipeline.md)。
