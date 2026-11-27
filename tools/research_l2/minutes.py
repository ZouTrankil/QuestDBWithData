"""把快照投影成研究分钟和盘口基线。"""

import argparse
import hashlib
import json
from pathlib import Path

import duckdb


ROOT = Path("var/l2-research")
RAW = ROOT / "tonglian/schema=tonglian-v1/scope=full"
DAILY = ROOT / "tonglian-daily-features"
OUTPUT = ROOT / "microstructure-initial"
DAYS = tuple(f"2026-11-{day:02}" for day in (9, 10, 11, 12, 13, 16, 17, 18, 19, 20))
SCOPE = "tonglian-v1"


def connect(threads=6):
    return duckdb.connect(config={"threads": threads, "memory_limit": "5GB"})


def manifest(root, day):
    path = root / day / "manifest.json"
    payload = path.read_bytes()
    digest = hashlib.sha256(payload).hexdigest()
    if digest != path.with_name("manifest.sha256").read_text().split()[0]:
        raise ValueError(f"{day} 来源清单摘要不符")
    value = json.loads(payload)
    if value["date"] != day or value["scope"] != "full" or value["schemaVersion"] != SCOPE:
        raise ValueError(f"{day} 来源范围或版本不符")
    return value, digest


def parts(root, day, metadata, table, symbols=()):
    result = []
    for part in metadata["parts"]:
        if part["table"] != table:
            continue
        bounds = part["range"]
        if symbols and not any(bounds["minSymbol"] <= s <= bounds["maxSymbol"] for s in symbols):
            continue
        path = root / day / part["path"]
        if path.stat().st_size != part["bytes"]:
            raise ValueError(f"{path} 大小与清单不符")
        result.append(str(path))
    if not result:
        raise ValueError(f"{day} {table} 无可读分片")
    return result


def seconds(column):
    return f"({column}//10000000 * 3600 + {column}//100000 % 100 * 60 + {column}//1000 % 100)"


def minute_query():
    # 只在同会话内，针对相邻有效快照计算带价格变化的各档 OFI。
    levels = tuple(range(1, 6))
    columns = [
        f"{side}_{name}_{level}"
        for level in levels
        for side in ("bid", "ask")
        for name in ("price", "volume")
    ]
    lagged = ", ".join(f"lag({col}) over w as prev_{col}" for col in ["sec", *columns])
    flow = []
    for level in levels:
        bid, ask = f"bid_price_{level}", f"ask_price_{level}"
        bv, av = f"bid_volume_{level}", f"ask_volume_{level}"
        flow.append(f"""
            case when sec-prev_sec between 0 and 9
                and {bid}>0 and {ask}>{bid} and prev_{bid}>0 and prev_{ask}>prev_{bid}
                and {bv}>=0 and {av}>=0 and prev_{bv}>=0 and prev_{av}>=0
            then (case when {bid}>=prev_{bid} then {bv} else 0 end)
                - (case when {bid}<=prev_{bid} then prev_{bv} else 0 end)
                - (case when {ask}<=prev_{ask} then {av} else 0 end)
                + (case when {ask}>=prev_{ask} then prev_{av} else 0 end)
            end as of{level}""")
    depth = [" + ".join(f"greatest({side}_volume_{i},0)" for i in levels) for side in ("bid", "ask")]
    return f"""
    WITH q AS (
        SELECT symbol_raw AS symbol, {seconds('tick_time')} AS sec, tick_time, source_row,
            CASE WHEN tick_time < 120000000 THEN 0 ELSE 1 END AS session,
            cast(total_turnover AS double) AS turnover, {', '.join(columns)}
        FROM read_parquet(?)
        WHERE ((tick_time >= 93000000 AND tick_time < 113000000)
                OR (tick_time >= 130000000 AND tick_time < 145700000))
            AND bid_price_1 > 0 AND ask_price_1 > bid_price_1
            AND bid_volume_1 > 0 AND ask_volume_1 > 0
    ), lagged AS (
        SELECT *, {lagged} FROM q
        WINDOW w AS (PARTITION BY symbol,session ORDER BY tick_time, source_row)
    ), quotes AS (
        SELECT *, (bid_price_1 + ask_price_1)/2.0 AS mid,
            bid_volume_1+ask_volume_1 AS depth,
            ({depth[0]}) AS bids, ({depth[1]}) AS asks,
            CASE WHEN sec-prev_sec BETWEEN 0 AND 9
                 THEN bid_volume_1-prev_bid_volume_1-(ask_volume_1-prev_ask_volume_1) END AS qty_of,
            {', '.join(flow)}
        FROM lagged
    ), grouped AS (
        SELECT symbol, session, sec//60 AS minute, count(*) AS quotes, min(sec) AS first_sec,
            max(sec) AS last_sec, max(sec-prev_sec) FILTER (WHERE prev_sec//60=sec//60) AS max_gap,
            arg_min(mid, struct_pack(t:=tick_time, r:=source_row)) AS first_mid,
            arg_max(mid, struct_pack(t:=tick_time, r:=source_row)) AS mid,
            min(mid) AS low, max(mid) AS high,
            arg_max(turnover, struct_pack(t:=tick_time, r:=source_row)) AS turnover,
            avg((ask_price_1-bid_price_1)/mid)*10000 AS spread,
            avg(depth) AS depth1, avg(bids+asks) AS depth5,
            arg_max((bid_volume_1-ask_volume_1)/depth, struct_pack(t:=tick_time,r:=source_row)) AS obi1,
            arg_max((bids-asks)/nullif(bids+asks,0), struct_pack(t:=tick_time,r:=source_row)) AS obi5,
            sum(qty_of)/avg(depth) AS old_ofi,
            sum(of1)/avg(depth) AS ofi1,
            {', '.join(f'sum(of{i})/avg(bids+asks) AS ofi{i}_depth5' for i in levels)}
        FROM quotes GROUP BY symbol,session,minute
    )
    SELECT *, ofi1_depth5+ofi2_depth5+ofi3_depth5+ofi4_depth5+ofi5_depth5 AS ofi5
    FROM grouped ORDER BY symbol,minute
    """


def build(con, root, output, day):
    metadata, sha = manifest(root, day)
    target = output / f"minutes-{day}.parquet"
    stage = target.with_suffix(".tmp")
    receipt = target.with_suffix(".json")
    code_sha = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    if target.exists() and receipt.exists():
        previous = json.loads(receipt.read_text())
        if previous["manifest_sha256"] == sha and previous["code_sha256"] == code_sha:
            return previous
    con.execute(f"COPY ({minute_query()}) TO ? (FORMAT parquet, COMPRESSION zstd)",
                [parts(root, day, metadata, "snapshot"), str(stage)])
    count, valid_keys, num_symbols = con.execute(
        "SELECT count(*),count(DISTINCT (symbol,minute)),count(DISTINCT symbol) FROM read_parquet(?)",
        [str(stage)],
    ).fetchone()
    if count != valid_keys or count == 0:
        raise ValueError(f"{day} 分钟键不唯一或空")
    stage.replace(target)
    info = {"date": day, "rows": count, "symbols": num_symbols,
            "manifest_sha256": sha, "code_sha256": code_sha}
    receipt.write_text(json.dumps(info) + "\n")
    return info


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw", type=Path, default=RAW)
    parser.add_argument("--out", type=Path, default=OUTPUT)
    parser.add_argument("--days", nargs="+", choices=DAYS, default=DAYS)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    with connect() as con:
        for day in args.days:
            print(json.dumps(build(con, args.raw, args.out, day)), flush=True)


if __name__ == "__main__":
    main()
