#!/usr/bin/env python3
"""按实际日历编排正式 Java owner。仅通过 HTTP 查询，不直接写 QuestDB。"""

import argparse
import fcntl
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
from contextlib import closing
from datetime import date, datetime, timedelta
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import ProxyHandler, build_opener
from uuid import uuid4
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[2]
STATE = ROOT / "var/cn-nightly"
LEDGER = ROOT / "var/sync-ledger.sqlite3"
PRIVATE = ROOT / "config/cn-nightly-local.yml"
ZONE = ZoneInfo("Asia/Shanghai")
ONE_DAY = timedelta(days=1)
VERIFIED = {"VERIFIED", "VERIFIED_EMPTY"}
BACKTEST = ("daily", "daily_basic", "stk_suspend", "stk_st_daily", "stk_factor", "stk_limit")
MARKET = (
    "moneyflow", "moneyflow_ths", "moneyflow_hsgt", "margin_detail", "margin_secs",
    "etf_daily", "etf_adj", "etf_factor", "etf_share", "cn_bond_yield_curve",
)
SPARSE = {"stk_suspend", "stk_st_daily", "moneyflow_hsgt"}
RATES = {"shibor": "timestamp", "hibor": "timestamp", "shibor_lpr": "date"}
MACRO = ("cn_cpi", "cn_ppi", "cn_pmi", "cn_m", "sf_month", "cn_gdp")
REFERENCES = ("stock_detail_info", "etf_basic", "fut_basic", "disclosure_date")
QDB = build_opener(ProxyHandler({}))


def query(sql):
    url = "http://127.0.0.1:9000/exec?" + urlencode({"query": sql, "limit": "0,20000"})
    with QDB.open(url, timeout=90) as response:
        return json.load(response)["dataset"]


def wait_for_database():
    deadline = time.monotonic() + 300
    while True:
        try:
            if query("SELECT 1") == [[1]]:
                return
        except (OSError, ValueError):
            if time.monotonic() >= deadline:
                raise
        if time.monotonic() >= deadline:
            raise RuntimeError("本机 QuestDB 尚未就绪")
        time.sleep(5)


def days(first, last):
    return [first + timedelta(days=i) for i in range((last - first).days + 1)]


def dates(table, column, first, last):
    return {
        date.fromisoformat(row[0][:10])
        for row in query(f"""SELECT DISTINCT "{column}" FROM "{table}"
            WHERE "{column}">='{first}' AND "{column}"<'{last + ONE_DAY}'""")
    }


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False, mode="w") as temp:
        json.dump(value, temp, ensure_ascii=False, indent=2)
        temp.write("\n")
        temp.flush()
        os.fsync(temp.fileno())
    os.replace(temp.name, path)
    fd = os.open(path.parent, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def ledger():
    return sqlite3.connect(f"{LEDGER.as_uri()}?mode=ro", uri=True, timeout=5)


def table_state(names):
    selected = ",".join(f"'{name}'" for name in names)
    rows = query(f"""SELECT t.table_name,t.id,t.directoryName,w.writerTxn,w.sequencerTxn,
                    w.bufferedTxnSize,w.suspended,t.walEnabled
                    FROM tables() t LEFT JOIN wal_tables() w ON w.name=t.table_name
                    WHERE t.table_name IN ({selected}) ORDER BY t.table_name""")
    if {row[0] for row in rows} != set(names):
        raise RuntimeError("找不到完整的正式表")
    # 股票档案使用原 owner 的非 WAL 隔离表发布，正式表身份仍要核对。
    if any(row[7] is not True and row[0] != "stock_detail_info" or row[7] is True
           and (row[3] is None or row[3] != row[4] or row[5] != 0 or row[6]) for row in rows):
        raise RuntimeError("正式表 WAL 尚未结清")
    return rows


def command_for(dataset, first, last, as_of):
    window = ["--from", str(first), "--to", str(last), "--logical-date", str(as_of)]
    bounded = window + ["--mode", "BACKFILL"]
    if dataset in RATES:
        return ["run-interest-observations", "--dataset", dataset, *window]
    if dataset in MACRO:
        return ["run-macro-observations", "--dataset", dataset, *bounded]
    if dataset == "cn_bond_yield_curve":
        return ["run-cn-bond-yield-curve-job", *window]
    if dataset == "exchange_calendar":
        return ["run-exchange-calendar", "--exchanges", "SSE,SZSE", *bounded]
    if dataset == "stock_detail_info":
        return ["run-stock-detail-job", "--discover", "true", "--logical-date", str(as_of)]
    if dataset == "etf_basic":
        return ["run-etf-basic-job", "--logical-date", str(as_of)]
    if dataset in {"fut_basic", "disclosure_date"}:
        code = "CFFEX" if dataset == "fut_basic" else "ALL"
        return ["run-contract-table", "--dataset", dataset, "--code", code, *bounded]
    return [f"run-{dataset.replace('_', '-')}-job", *bounded]


class Nightly:
    def __init__(self, runtime, report, run_dir):
        self.runtime = runtime
        self.report = report
        self.run_dir = run_dir
        self.environment = {
            **os.environ,
            "APP_LOCAL_CONFIG": f"file:{PRIVATE}",
            "APP_QUESTDB_HOST": "127.0.0.1",
            "APP_QUESTDB_HTTP_URL": "http://127.0.0.1:9000",
            "APP_SYNC_LEDGER_PATH": str(LEDGER),
            "SPRING_DATASOURCE_HIKARI_MAXIMUM_POOL_SIZE": "1",
            "SPRING_DATASOURCE_HIKARI_MINIMUM_IDLE": "0",
        }
        self.environment.update({
            f"APP_SYNC_{table.upper()}_TABLE": table
            for table in (*BACKTEST, *MARKET, "etf_basic")
        })
        self.environment.update(
            APP_SYNC_STOCK_DETAIL_TABLE="stock_detail_info",
            APP_SYNC_MONEYFLOW_THS_WRITE_TABLE="moneyflow_ths",
            APP_SYNC_MARGIN_SECS_WRITE_TABLE="margin_secs",
            APP_SYNC_ETF_DAILY_SCHEMA_VERSION="1",
            APP_SYNC_ETF_ADJ_SCHEMA_VERSION="1",
            APP_SYNC_ETF_SHARE_SCHEMA_VERSION="1",
            APP_SYNC_STK_SUSPEND_SCHEMA_VERSION="1",
            APP_SYNC_STK_ST_DAILY_SCHEMA_VERSION="1",
        )

    def save(self):
        write_json(STATE / "last-run.json", self.report)

    def log(self, dataset, first, last, argv):
        path = self.run_dir / f"{dataset}-{first}-{last}.log"
        with path.open("x") as log:
            result = subprocess.run(argv, cwd=ROOT, env=self.environment, stdout=log,
                                    stderr=subprocess.STDOUT, check=False)
        if result.returncode:
            raise RuntimeError(f"退出码 {result.returncode}，查看 {path}")
        return path

    def guard(self, dataset):
        # 沿用正式账本和互斥锁；旧提交未决时等待原恢复流程。
        with closing(ledger()) as db:
            active = db.execute(
                "SELECT run_id FROM sync_interval_locks WHERE dataset_id=? "
                "OR (?='etf_share' AND dataset_id LIKE 'etf_share%') LIMIT 1",
                (dataset, dataset),
            ).fetchone()
        if active:
            raise RuntimeError(f"保留原锁，先核对 {active[0]}")

    def confirmation(self, dataset, day):
        path = STATE / "confirmed" / dataset / f"{day}.json"
        return json.loads(path.read_text()) if path.is_file() else {}

    def owner(self, dataset, first, last, as_of, completed_days, column=None, review_through=None,
              force=False):
        stamp = STATE / "confirmed" / dataset
        identity = table_state((dataset,))[0][1:3]
        presence = dates(dataset, column, first, last) if column else None
        needed = set()
        for day in completed_days:
            prior = self.confirmation(dataset, day)
            if (prior.get("identity") != identity or (presence is not None and day not in presence)
                    or review_through and prior.get("reviewedThrough") != str(review_through)):
                needed.add(day)
        if not needed and not force:
            return
        self.guard(dataset)
        launcher = "main-strategy" if dataset == "cn_bond_yield_curve" else "cn-data"
        path = self.log(dataset, first, last, [
            self.runtime / launcher / "bin" / launcher, *command_for(dataset, first, last, as_of),
        ])
        text = path.read_text(errors="replace")
        decoder = json.JSONDecoder()
        result = None
        offset = 0
        for line in text.splitlines(keepends=True):
            if line.startswith("{"):
                try:
                    value, _ = decoder.raw_decode(text, offset)
                    if value.get("state") in VERIFIED and value.get("runId"):
                        result = value
                except json.JSONDecodeError:
                    pass
            offset += len(line)
        if result is None:
            raise RuntimeError(f"缺少正式运行核验结果，查看 {path}")
        with closing(ledger()) as db:
            recorded = db.execute("SELECT state FROM sync_entries WHERE id=? AND kind='RUN'",
                                  (result["runId"],)).fetchone()
        if recorded != (result["state"],):
            raise RuntimeError(f"运行和原账本状态不一致 {result['runId']}")
        identity_after = table_state((dataset,))[0][1:3]
        if identity != identity_after and dataset not in {"stk_suspend", "stock_detail_info"}:
            raise RuntimeError(f"正式表身份变化，查看 {path}")
        if column and (result["state"] != "VERIFIED"
                       or not set(completed_days) <= dates(dataset, column, first, last)):
            raise RuntimeError(f"正式表缺少请求日期，查看 {path}")
        receipt = {"identity": identity_after, "runId": result["runId"], "state": result["state"],
                   "reviewedThrough": str(review_through) if review_through else None}
        for day in completed_days:
            write_json(stamp / f"{day}.json", receipt)
        self.report["verified"].append({"dataset": dataset, "from": str(first), "to": str(last),
                                        "runId": result["runId"], "state": result["state"]})
        print(f"{dataset} {first}..{last} {result['state']} {result['runId']}", flush=True)
        self.save()

    def step(self, dataset, function):
        try:
            function()
            return True
        except Exception as error:
            self.report["pending"].append({"dataset": dataset, "reason": str(error)})
            print(f"{dataset} 待核对 {error}", flush=True)
            self.save()
            return False

    def refresh_etf(self, day):
        java = os.environ["JAVA_HOME"] + "/bin/java"
        lib = self.runtime / "cn-data/lib/*"
        self.guard("etf_share")
        self.guard("etf_daily")
        self.log("etf-overview", day, day, [
            java, "-cp", str(lib), "com.zoutrankil.data.maintenance.cli.QuestDbMaintenanceCli",
            "refresh-etf-overview",
        ])
        verify_view("mv_etf_market_overview_daily", "etf_share", day)


def verify_view(view, base, day):
    deadline = time.monotonic() + 120
    while True:
        rows = query(f"""SELECT view_status,base_table_name,refresh_base_table_txn,base_table_txn
                         FROM materialized_views() WHERE view_name='{view}'""")
        measures = "count(),count_distinct(ts_code)" if view == "mv_backtest_daily" else "count()"
        latest = query(f"""SELECT {measures} FROM "{view}" WHERE trade_date>='{day}'
                           AND trade_date<'{day + ONE_DAY}'""")
        if (len(rows) == 1 and rows[0][0:2] == ["valid", base] and rows[0][2] == rows[0][3]
                and latest[0][0] and len(set(latest[0])) == 1):
            table_state((view, base))
            return
        if time.monotonic() >= deadline:
            raise RuntimeError(f"{view} 尚未覆盖 {day}")
        time.sleep(3)


def verify_backtest(day, compare_source):
    view = "mv_backtest_daily"
    verify_view(view, "stk_limit", day)
    if not compare_source:
        return
    objects = (*BACKTEST, view)
    before = table_state(objects)
    end = day + ONE_DAY
    sql = (ROOT / "deploy/backtest-post-close/verify-source.sql").read_text()
    source = sql.replace("{from}", str(day)).replace("{until}", str(end))
    fields = ("trade_date,ts_code,open,high,low,close,vol,amount,adj_factor,"
              "up_limit,down_limit,cast(is_suspended as LONG) is_suspended,is_st")
    actual = f"SELECT {fields} FROM {view} WHERE trade_date>='{day}' AND trade_date<'{end}'"
    for left, right in ((f"SELECT * FROM ({source})", actual), (actual, f"SELECT * FROM ({source})")):
        if query(f"SELECT count() FROM ({left} EXCEPT ALL {right})") != [[0]]:
            raise RuntimeError(f"{view} 的业务键或字段与原表不一致，日期 {day}")
    if table_state(objects) != before:
        raise RuntimeError(f"{view} 核验期间原表或视图变化")


def calendar_days(nightly, first, last, today, check):
    all_days = set(days(first, last))
    if not all_days:
        return []

    def actual():
        rows = query(f"""SELECT cal_date,is_open FROM exchange_calendar WHERE exchange='SSE'
                      AND cal_date>='{first}' AND cal_date<'{last + ONE_DAY}' ORDER BY cal_date""")
        result = {date.fromisoformat(row[0][:10]): row[1] for row in rows}
        if len(rows) != len(result) or set(result.values()) - {0, 1}:
            raise RuntimeError("交易日历包含重复日期或未知状态")
        return result

    calendar = actual()
    if set(calendar) != all_days:
        if check:
            raise RuntimeError("交易日历有缺口，正式运行会调用原日历作业")
        for day in sorted(all_days - set(calendar)):
            nightly.owner("exchange_calendar", day, day, today, (day,))
        calendar = actual()
    if set(calendar) != all_days:
        raise RuntimeError("交易日历尚未补齐")
    return sorted(day for day, opened in calendar.items() if opened == 1)


def months(first, today):
    month = first.replace(day=1)
    while month < today.replace(day=1):
        next_month = (month.replace(day=28) + timedelta(days=4)).replace(day=1)
        yield month, next_month - ONE_DAY
        month = next_month


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="只检查部署和正式目标")
    args = parser.parse_args()
    os.umask(0o077)
    STATE.mkdir(parents=True, exist_ok=True)
    with (STATE / "run.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return run(args.check)


def run(check):
    cfg = json.loads((ROOT / "config/apps/cn-nightly.json").read_text())
    first = date.fromisoformat(cfg["coverageStart"])
    today = datetime.now(ZONE).date()
    through = today - ONE_DAY
    runtime = STATE / "runtime"
    if not PRIVATE.is_file() or PRIVATE.stat().st_mode & 0o077:
        raise RuntimeError("本机同步凭据文件缺失或权限不是仅当前用户可读")
    for name in ("cn-data", "main-strategy"):
        if not os.access(runtime / name / "bin" / name, os.X_OK):
            raise RuntimeError(f"{name} 发行包未部署")
    if check:
        table_state((*BACKTEST, *MARKET, *RATES, *MACRO, *REFERENCES,
                     "exchange_calendar", "mv_backtest_daily", "mv_etf_market_overview_daily"))
        trade_days = calendar_days(None, min(first, through), through, today, True)
        print(json.dumps({"state": "READY", "through": str(through),
                          "coverageStart": str(first), "tradingDays": len(trade_days)},
                         ensure_ascii=False))
        return 0

    run_dir = STATE / "runs" / f"{today}-{uuid4().hex[:10]}"
    run_dir.mkdir(parents=True)
    report = {"state": "RUNNING", "through": str(through), "logDirectory": str(run_dir),
              "startedAt": datetime.now(ZONE).isoformat(),
              "verified": [], "pending": []}
    nightly = Nightly(runtime, report, run_dir)
    nightly.save()
    try:
        wait_for_database()
        trade_days = calendar_days(nightly, first, through, today, False)
        report["latestTradingDay"] = str(trade_days[-1]) if trade_days else None
        # 停牌和 ST 可能合法为空。其他行情同时检查实际日期，发现缺日就另由原 owner 补回。
        columns = {
            dataset: "timestamp" if dataset in {"etf_daily", "etf_adj", "etf_share"} else "trade_date"
            for dataset in (*BACKTEST, *MARKET) if dataset not in SPARSE
        }
        inventories = {}
        identities = {}
        def inspect(dataset):
            nightly.guard(dataset)
            identity = table_state((dataset,))[0][1:3]
            if dataset in columns:
                inventories[dataset] = dates(dataset, columns[dataset], first, through)
            identities[dataset] = identity

        if trade_days:
            for dataset in (*BACKTEST, *MARKET):
                nightly.step(dataset, lambda d=dataset: inspect(d))

        def needs_day(dataset, day):
            return (nightly.confirmation(dataset, day).get("identity") != identities[dataset]
                    or dataset in inventories and day not in inventories[dataset])

        def daily(dataset, day, force=False):
            nightly.owner(dataset, day, day, today, (day,), columns.get(dataset), force=force)

        backtest_dates = dates("mv_backtest_daily", "trade_date", first, through) if trade_days else set()
        for day in trade_days:
            if any(dataset not in identities for dataset in BACKTEST):
                break
            work = [dataset for dataset in BACKTEST[:-1] if needs_day(dataset, day)]
            pending_view = STATE / "backtest-pending" / f"{day}.json"
            if work or needs_day("stk_limit", day) or day not in backtest_dates:
                write_json(pending_view, {"date": str(day)})
            if not all(nightly.step(dataset, lambda d=dataset: daily(d, day)) for dataset in work):
                break
            # JOIN 来源补写后，最后再写同日涨跌停，交给原生视图按基表事务刷新。
            write_limit = pending_view.is_file()
            if write_limit and not nightly.step("stk_limit", lambda: daily("stk_limit", day, force=True)):
                break
            if ((write_limit or day == trade_days[-1])
                    and not nightly.step("mv_backtest_daily", lambda: verify_backtest(day, write_limit))):
                break
            if write_limit:
                pending_view.unlink()
        for dataset in MARKET:
            if dataset not in identities:
                continue
            for day in trade_days:
                if needs_day(dataset, day) and not nightly.step(dataset, lambda: daily(dataset, day)):
                    break
        if trade_days and not any(item["dataset"] in {"etf_share", "etf_daily"} for item in report["pending"]):
            nightly.step("mv_etf_market_overview_daily", lambda: nightly.refresh_etf(trade_days[-1]))

        for dataset in RATES:
            review = cfg["lprReviewDays" if dataset == "shibor_lpr" else "rateReviewDays"]
            end = first
            while end <= through:
                last = min(end + timedelta(days=30), through)
                # 重查近期空日和修订，只推进 Java 已核验的窗口。
                recent = max(end, through - timedelta(days=review - 1))
                historic = days(end, min(last, recent - ONE_DAY))
                if historic and not nightly.step(dataset, lambda: nightly.owner(dataset, historic[0], historic[-1], today, historic)):
                    break
                if recent <= last and not nightly.step(dataset, lambda: nightly.owner(
                        dataset, recent, last, today, days(recent, last), review_through=through)):
                    break
                end = last + ONE_DAY

        for dataset in MACRO:
            start = (first.replace(day=1) - ONE_DAY).replace(day=1)
            if dataset == "cn_gdp":
                start = start.replace(month=((start.month - 1) // 3) * 3 + 1)
            for month, end in months(start, today):
                if dataset == "cn_gdp" and month.month not in {3, 6, 9, 12}:
                    continue
                period = end if dataset == "cn_gdp" else month
                column = "report_date" if dataset == "cn_gdp" else "month"
                nightly.step(dataset, lambda: nightly.owner(dataset, period, period, today, (period,), column))

        if through >= first:
            week = today - timedelta(days=today.weekday())
            quarter = today.replace(month=((today.month - 1) // 3) * 3 + 1, day=1) - ONE_DAY
            for dataset in REFERENCES:
                observation = quarter if dataset == "disclosure_date" else today
                nightly.step(dataset, lambda: nightly.owner(dataset, observation, observation, today, (week,)))
    except Exception as error:
        report["pending"].append({"dataset": "scheduler", "reason": str(error)})
        print(f"同步待核对 {error}", flush=True)
    report["state"] = "INCOMPLETE" if report["pending"] else "VERIFIED"
    report["finishedAt"] = datetime.now(ZONE).isoformat()
    nightly.save()
    return bool(report["pending"])


if __name__ == "__main__":
    sys.exit(main())
