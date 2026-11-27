"""补跑跨日事件证据、披露对照和初验统计。"""

import argparse
from collections import defaultdict
from itertools import product
import json
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.stats import spearmanr

from .minutes import DAILY, DAYS, OUTPUT, RAW, connect
from .propagation import HORIZONS as EVENT_HORIZONS, SOURCE, load_minutes, phase
from .replay import BATTERY, asof, by_symbol, load_day, sessions, timeline


REPLAY_DATES = ("2026-11-10", "2026-11-11", "2026-11-13", "2026-11-16", "2026-11-20")
DISCLOSURES = {
    ("2026-11-19", "603617"): {"disclosed_shares": 300_000, "disclosed_cny": 1_712_100,
                               "disclosure_date": "2026-11-20"},
    ("2026-11-19", "605020"): {"disclosed_shares": 171_500, "disclosed_cny": 4_760_600,
                               "disclosure_date": "2026-11-21"},
    ("2026-11-20", "605020"): {"disclosed_shares": 171_900, "disclosed_cny": 4_354_200,
                               "disclosure_date": "2026-11-21"},
}


def event_replays(con, root, out):
    prop = json.loads((out / "propagation.json").read_text())
    results, evidence = [], []
    # 每个固定日期只回放首个留足报价窗口的事件。顺序规则跨日相同。
    for day in REPLAY_DATES:
        same = [x for x in prop["events"] if x["day"] == day and
                (x["session"] == 0 and x["minute"] <= 683 or x["session"] == 1 and x["minute"] <= 890)]
        if not same:
            continue
        minute = same[0]["minute"]
        symbols = (*BATTERY, *prop["matches"][day].values())
        q, d, a, c, _ = load_day(con, root, day, symbols)
        rows, detail = timeline(day, symbols, minute, tuple(map(by_symbol, (q, d, a, c))))
        results.extend(rows)
        detail.insert(0, "day", day)
        evidence.append(detail)
    pd.DataFrame(results).to_csv(out / "replication_timelines.csv", index=False)
    pd.concat(evidence).to_csv(out / "replication_timeline_evidence.csv", index=False)


def disclosures(con, root, daily, out):
    values = []
    for day in ("2026-11-19", "2026-11-20"):
        wanted = [s for date, s in DISCLOSURES if date == day]
        # 加一个深市固定样本用于共用的沪深读取器。
        q, d, _, _, _ = load_day(con, root, day, (*wanted, SOURCE))
        jsonl = daily / day.replace("-", "") / "l2_daily_features.jsonl"
        by_code = {r["symbol"].split(".")[0]: r for r in map(json.loads, jsonl.read_text().splitlines())}
        for symbol in wanted:
            tape = d.loc[(d.symbol == symbol) & (sessions(d.t) >= 0)]
            quote = q.loc[(q.symbol == symbol) & (sessions(q.t) >= 0)]
            pieces = DISCLOSURES[day, symbol]
            values.append({"day": day, "symbol": symbol, **pieces,
                           "market_shares": tape.qty.sum(), "market_cny": tape.signed_amount.abs().sum(),
                           "active_net_cny": tape.signed_amount.sum(),
                           "price_low": tape.price.min()/100, "price_high": tape.price.max()/100,
                           "mid_return_bp": 10000*np.log(quote.mid.iloc[-1]/quote.mid.iloc[0]),
                           "q2_cny": by_code[symbol]["q2_accumulation"]})
    output = pd.DataFrame(values)
    output["disclosed_pct_volume"] = 100*output.disclosed_shares/output.market_shares
    output.to_csv(out / "disclosure_comparison.csv", index=False)


def field_audit(daily, out):
    fields = defaultdict(lambda: {"rows": 0, "missing": 0, "zero": 0, "nonfinite": 0})
    by_day = []
    for day in DAYS:
        items = 0
        path = daily / day.replace("-", "") / "l2_daily_features.jsonl"
        with path.open() as source:
            for line in source:
                row = json.loads(line)
                if len(row) != 110:
                    raise ValueError(f"{day} 日特征列数不符")
                items += 1
                for name, value in row.items():
                    count = fields[name]
                    count["rows"] += 1
                    count["missing"] += value is None
                    count["zero"] += type(value) in (int, float) and value == 0
                    count["nonfinite"] += type(value) is float and not np.isfinite(value)
        by_day.append({"day": day, "rows": items})
    pd.DataFrame.from_dict(fields, orient="index").rename_axis("field").reset_index().to_csv(
        out / "daily_field_audit.csv", index=False,
    )
    assert sum(x["rows"] for x in by_day) == next(iter(fields.values()))["rows"]
    pd.DataFrame(by_day).to_csv(out / "daily_feature_coverage.csv", index=False)


def sign_flip(values):
    values = np.asarray(values)
    observed = abs(values.mean())
    permutations = np.array(list(product((-1, 1), repeat=len(values))))
    return float((abs((permutations*values).mean(1)) >= observed-1e-12).mean())


def event_tests(out):
    events = pd.read_csv(out / "event_targets.csv", dtype={"symbol": str, "peer": str})
    results = []
    for kind, subset in events.groupby("kind"):
        for drop_byd in (False, True):
            if drop_byd:
                subset = subset.loc[subset.peer != "002594"]
            for h in EVENT_HORIZONS:
                value = f"excess{h}"
                paired = subset.pivot(index=["day", "minute", "peer"], columns="group",
                                      values=value).dropna()
                diff = paired["同行"] - paired["匹配对照"]
                day_means = diff.groupby("day").mean()
                results.append({"kind": kind, "exclude_byd": drop_byd, "horizon": h,
                                "pairs": len(diff), "days": len(day_means),
                                "peer_median_bp": paired["同行"].median(),
                                "control_median_bp": paired["匹配对照"].median(),
                                "peer_down_or_flat": int((paired["同行"] <= 0).sum()),
                                "control_down_or_flat": int((paired["匹配对照"] <= 0).sum()),
                                "day_mean_delta_bp": day_means.mean(),
                                "negative_days": int((day_means < 0).sum()),
                                "p_day_signflip": sign_flip(day_means)})
    frame = pd.DataFrame(results)
    focus = frame.loc[(frame.kind == "真实") & ~frame.exclude_byd, "p_day_signflip"].sort_values()
    frame["p_holm_main"] = np.nan
    frame.loc[focus.index, "p_holm_main"] = np.minimum(1, np.maximum.accumulate(
        focus.to_numpy() * np.arange(len(focus), 0, -1),
    ))
    frame.to_csv(out / "event_tests.csv", index=False)


def minute_sensitivity(con, out):
    pool, _ = load_minutes(con, out)
    pool = pool.loc[pool.symbol.isin(BATTERY)].copy()
    pool["next"] = pool.groupby(["day", "symbol", "session"]).r1.shift(-1).where(
        pool.groupby(["day", "symbol", "session"]).minute.shift(-1) == pool.minute+1,
    )
    pool["phase"] = phase(pool.minute)
    rows = []
    for (day, name), group in pool.groupby(["day", "phase"]):
        for field in ("old_ofi", "ofi1", "ofi5", "obi1"):
            for target in ("r1", "next"):
                sample = group[[field, target]].dropna()
                rows.append({"day": day, "phase": name, "signal": field, "target": target,
                             "n": len(sample), "spearman": spearmanr(sample[field], sample[target]).statistic})
    pd.DataFrame(rows).to_csv(out / "ofi_sensitivity.csv", index=False)


def markout_sample(con, root, out):
    estimates = []
    for day in ("2026-11-11", "2026-11-13", "2026-11-20"):
        q, d, _, _, _ = load_day(con, root, day, (SOURCE, "300014", "600519"))
        for symbol, trades in d.groupby("symbol"):
            quote = q.loc[q.symbol == symbol]
            t = trades.t.to_numpy()
            qt = quote.t.to_numpy()
            same = sessions(t)
            passive_matched = np.where(trades.side == 1, trades.buy_link, trades.sell_link)
            before = asof(qt, t, strict=True)
            fresh = (before >= 0) & (t-qt[before] <= 3000)
            same_before = (sessions(qt[before]) == same) & (same >= 0)
            for h in (30, 60, 300):
                minutes = t + h*1000
                after = asof(qt, minutes, future=True)
                clipped = np.minimum(after, len(qt)-1)
                ok = (passive_matched & fresh & same_before & (after < len(qt))
                      & (qt[clipped]-minutes <= 6000) & (sessions(qt[clipped]) == same))
                for side in (1, 0):
                    sel = ok & (trades.side == side).to_numpy()
                    price = trades.price.to_numpy()[sel]
                    sign = 1 if side == 1 else -1
                    e = quote.mid.to_numpy()[before[sel]]
                    f = quote.mid.to_numpy()[after[sel]]
                    beta = 10_000*sign*(f/e-1)
                    pnl = 10_000*sign*(f/price-1)
                    estimates.append({"day": day, "symbol": symbol, "horizon": h,
                                      "passive_side": "买" if side == 1 else "卖", "n": int(sel.sum()),
                                      "mid_markout_bp": float(np.median(beta)),
                                      "fill_markout_bp": float(np.median(pnl)),
                                      "adverse_share": float((beta < 0).mean())})
    pd.DataFrame(estimates).to_csv(out / "passive_markout.csv", index=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw", type=Path, default=RAW)
    parser.add_argument("--out", type=Path, default=OUTPUT)
    parser.add_argument("--daily", type=Path, default=DAILY)
    args = parser.parse_args()
    field_audit(args.daily, args.out)
    event_tests(args.out)
    with connect(4) as con:
        event_replays(con, args.raw, args.out)
        disclosures(con, args.raw, args.daily, args.out)
        markout_sample(con, args.raw, args.out)
        minute_sensitivity(con, args.out)
    print("补充统计完成", flush=True)


if __name__ == "__main__":
    main()
