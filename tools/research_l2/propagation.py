"""通联 L2 卖压传播、伪事件检验和滚动初筛。"""

import argparse
import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.optimize import linear_sum_assignment
from scipy.special import expit
from scipy.stats import rankdata, spearmanr

from .minutes import DAILY, DAYS, OUTPUT, connect


SOURCE = "300750"
PEERS = ("300014", "002074", "300207", "002594")
CONTROLS = (
    "000001", "600036", "601398", "601318", "600519", "000858", "600887", "600900",
    "601857", "601899", "600050", "600276", "600030", "000063", "002415", "600031",
    "601668", "600690", "000333", "601166", "600028", "600019", "601088", "000725",
)
POOL = (SOURCE, *PEERS, *CONTROLS)
HORIZONS = (0, 1, 2, 5)
KEY = ["day", "minute"]


def load_minutes(con, out, with_breadth=False):
    frames, markets = [], []
    for day in DAYS:
        path = str(out / f"minutes-{day}.parquet")
        # 市场代理剔除研究池，前后结点缺报价或报价过旧时保留缺失。
        con.execute("""
            CREATE OR REPLACE TEMP VIEW day_bars AS
            SELECT *, case when minute=prev_minute+1 AND minute*60+60-last_sec<=9
                            AND minute*60-prev_last<=9
                          then 10000*ln(mid/prev_mid) end AS r1
            FROM (
              SELECT *, lag(minute) OVER w AS prev_minute, lag(mid) OVER w AS prev_mid,
                     lag(last_sec) OVER w AS prev_last
              FROM read_parquet($path)
              WINDOW w AS (PARTITION BY symbol,session ORDER BY minute)
            )
        """.replace("$path", "'" + path.replace("'", "''") + "'"))
        stock = con.execute("SELECT * FROM day_bars WHERE symbol IN (SELECT unnest(?))",
                            [list(POOL)]).df()
        if with_breadth:
            # 按同一批股票的起止中间价直接数下跌股。走势的均值和下跌家数分开度量。
            leads = ", ".join(
                f"lead(mid,{h}) OVER w AS mid{h}, lead(minute,{h}) OVER w AS min{h}, "
                f"lead(last_sec,{h}) OVER w AS last{h}" for h in range(1, 6)
            )
            shares = ", ".join(
                f"-10000*avg((mid{h}<mid)::INTEGER) FILTER (WHERE min{h}=minute+{h} "
                f"AND (min{h}+1)*60-last{h}<=9 AND (minute+1)*60-last_sec<=9) AS h{h}"
                for h in range(1, 6)
            )
            breadth = con.execute(f"""
                SELECT minute,session,{shares} FROM (
                    SELECT symbol,minute,session,mid,last_sec,{leads}
                    FROM read_parquet(?) WHERE symbol NOT IN (SELECT unnest(?))
                    WINDOW w AS (PARTITION BY symbol,session ORDER BY minute)
                ) GROUP BY minute,session
            """,[path, list(POOL)]).df()
        market = con.execute("""
            SELECT minute, session, count(r1) AS universe,
                   avg(r1) AS mkt, avg((r1<0)::INT) AS down_share,
                   median(spread) AS market_spread, avg(obi1) AS market_obi,
                   avg(greatest(-5,least(5,ofi1))) FILTER (WHERE ofi1 IS NOT NULL) AS market_ofi
            FROM day_bars WHERE symbol NOT IN (SELECT unnest(?))
            GROUP BY minute,session ORDER BY minute
        """, [list(POOL)]).df()
        if with_breadth:
            market = market.merge(breadth, on=["minute", "session"], validate="one_to_one")
        frames.append(stock.assign(day=day))
        markets.append(market.assign(day=day))
    panel = pd.concat(frames, ignore_index=True).sort_values(["day", "symbol", "minute"])
    market = pd.concat(markets, ignore_index=True).sort_values(KEY)
    return panel, market


def phase(minutes):
    return np.select(
        [minutes < 600, minutes < 690, minutes < 795, minutes < 870],
        ["开盘", "上午中段", "午后开盘", "下午中段"], default="尾盘",
    )


def matching(panel):
    # 只用上一交易日的成交额和波动匹配，同一天的事件和标签都不能参与。
    def finite_max(series):
        return np.log(max(series.max(), 1))
    day_stats = panel.groupby(["day", "symbol"], observed=True).agg(
        log_turnover=("turnover", finite_max), sigma=("r1", "std"),
    )
    by_day = {}
    for previous, day in zip(DAYS, DAYS[1:]):
        stats = day_stats.loc[previous].reindex([*PEERS, *CONTROLS])
        stats["sigma"] = np.log(stats["sigma"].clip(lower=0.1))
        std = stats.std()
        eligible = stats.dropna()
        left = eligible.reindex(PEERS)
        right = eligible.loc[eligible.index.intersection(CONTROLS)]
        if left.isna().any().any() or len(right) < len(left) or (std <= 0).any():
            raise ValueError(f"{day} 不能用前日统计匹配")
        distances = np.square((left.to_numpy()[:, None, :] - right.to_numpy()) / std.to_numpy()).sum(2)
        i, j = linear_sum_assignment(distances)
        by_day[day] = {PEERS[x]: right.index[y] for x, y in zip(i, j)}
    return by_day


def stock_by_time(panel, market):
    panel = panel.reset_index(drop=True)
    prev = panel.groupby(["day", "symbol", "session"])["minute"].shift()
    grouped = panel.groupby(["day", "symbol", "session"])
    for field in ("r1", "ofi1", "obi1"):
        panel[f"prev_{field}"] = grouped[field].shift().where(panel.minute == prev + 1)
    panel["r0_intraminute"] = 10000 * np.log(panel.mid / panel.first_mid)
    panel["usable_mid"] = panel.mid.where((panel.minute * 60 + 60 - panel.last_sec) <= 9)
    peers = panel.loc[panel.symbol.isin(PEERS), [*KEY, "symbol", "r1"]]
    acc = peers.groupby(KEY).r1.agg(["sum", "count"]).rename(
        columns={"sum": "peer_sum", "count": "peer_count"},
    ).reset_index()
    panel = panel.merge(acc, on=KEY, validate="many_to_one")
    in_peer = panel.symbol.isin(PEERS) & panel.r1.notna()
    panel["sector"] = ((panel.peer_sum - panel.r1.where(in_peer, 0))
                       / (panel.peer_count - in_peer)).where(panel.peer_count - in_peer >= 2)
    panel = panel.merge(market, on=[*KEY, "session"], validate="many_to_one")
    return panel.sort_values(["day", "symbol", "minute"])


def source_events(panel):
    src = panel.loc[panel.symbol == SOURCE].copy()
    src["median_abs_ofi"] = src.groupby(["day", "session"])["ofi1"].transform(
        lambda s: s.abs().shift().rolling(60, min_periods=20).median(),
    )
    src["trigger"] = (src.r1 <= -10) & (src.ofi1 < 0) & (src.ofi1.abs() >= 2 * src.median_abs_ofi)
    result = []
    for (day, session), group in src.groupby(["day", "session"]):
        last = -100
        for row in group.loc[group.trigger].itertuples():
            if row.minute >= last + 5:
                result.append({"day": day, "session": int(session), "minute": int(row.minute),
                               "source_return": row.r1, "source_ofi": row.ofi1,
                               "source_threshold": 2 * row.median_abs_ofi})
                last = row.minute
    return src, result


def attach_future(panel, stocks, horizon, shift_column):
    later = stocks[["day", "symbol", "session", "minute", shift_column]].copy()
    later["minute"] -= horizon
    later = later.rename(columns={shift_column: f"{shift_column}_{horizon}"})
    return panel.merge(later, on=["day", "symbol", "session", "minute"],
                       how="left", validate="many_to_one")


def event_study(panel, events, matches):
    index = panel.set_index(["day", "symbol", "session", "minute"])

    def matched(day, symbol, session, minute):
        k = (day, symbol, session, minute)
        return index.loc[k] if k in index.index else None

    rows = []
    for event in events:
        day, session, t = event["day"], event["session"], event["minute"]
        if day not in matches:
            continue
        for kind, offset in (("真实", 0), ("错时", 20), ("反向", 0)):
            current_minute = t + offset
            if kind == "错时" and any(item["day"] == day and abs(item["minute"] - current_minute) <= 5
                                      for item in events):
                continue
            for peer, control in matches[day].items():
                for group, symbol in (("同行", peer), ("匹配对照", control)):
                    row = {**event, "kind": kind, "minute": current_minute, "group": group,
                           "symbol": symbol, "peer": peer}
                    for horizon in HORIZONS:
                        if kind == "反向":
                            start, finish = t - max(horizon, 1) - 1, t - 1
                        else:
                            start, finish = (current_minute - 1, current_minute) if horizon == 0 else (
                                current_minute, current_minute + horizon)
                        old = matched(day, symbol, session, start)
                        new = matched(day, symbol, session, finish)
                        row[f"r{horizon}"] = (10000 * np.log(new.usable_mid / old.usable_mid)
                                               if old is not None and new is not None else np.nan)
                        controls = [matched(day, symbol, session, tick) for tick in range(start + 1, finish + 1)]
                        market_move = sum(q.mkt for q in controls) if all(q is not None for q in controls) else np.nan
                        sector_move = sum(q.sector for q in controls) if all(q is not None for q in controls) else np.nan
                        row[f"excess{horizon}"] = row[f"r{horizon}"] - market_move
                        row[f"sector_excess{horizon}"] = row[f"r{horizon}"] - sector_move
                    rows.append(row)
    return pd.DataFrame(rows)


def daily_inputs(daily):
    data = []
    for day in DAYS[:-1]:
        path = daily / day.replace("-", "") / "l2_daily_features.jsonl"
        raw = path.read_bytes()
        receipt = json.loads(path.with_name("manifest.json").read_text())
        if receipt["status"] != "COMPLETE" or hashlib.sha256(raw).hexdigest() != receipt["aggregateSha256"]:
            raise ValueError(f"{day} 日特征发布状态或摘要不符")
        for line in raw.splitlines():
            record = json.loads(line)
            symbol = record["symbol"].split(".")[0]
            if symbol not in PEERS:
                continue
            row = {"symbol": symbol, "day": DAYS[DAYS.index(day) + 1]}
            row.update({f"daily_{k}": v for k, v in record.items() if isinstance(v, (float, int, bool))})
            data.append(row)
    return pd.DataFrame(data)


def arrays(train, test, fields):
    x = train[fields].to_numpy(dtype=float)
    z = test[fields].to_numpy(dtype=float)
    # 缺失填训练中位数并附缺失标记，裁剪参数及标准化都只看训练集。
    missing = np.isnan(x)
    keep = ~missing.all(axis=0)
    x, z = x[:, keep], z[:, keep]
    low, center, high = np.nanquantile(x, [0.005, 0.5, 0.995], axis=0)
    xmissing, zmissing = np.isnan(x), np.isnan(z)
    x = np.clip(np.where(xmissing, center, x), low, high)
    z = np.clip(np.where(zmissing, center, z), low, high)
    scale = x.std(0)
    variable = scale > 1e-10
    missing_variable = xmissing.any(0) & ~xmissing.all(0)
    def convert(value, mask):
        return np.column_stack((np.ones(len(value)),
                                (value[:, variable] - center[variable]) / scale[variable],
                                mask[:, missing_variable]))
    return convert(x, xmissing), convert(z, zmissing)


def fit_logit(x, label, penalty=0.03):
    w = np.zeros(x.shape[1])
    eye = np.eye(x.shape[1]) * penalty
    eye[0, 0] = 0
    for _ in range(30):
        p = expit(x @ w)
        hess = (x.T * (p * (1 - p))) @ x / len(x) + eye
        delta = np.linalg.solve(hess, x.T @ (p - label) / len(x) + eye @ w)
        w -= delta
        if np.max(np.abs(delta)) < 1e-7:
            break
    return w


def scores(result):
    label = result.label.to_numpy()
    probability = result.prob.to_numpy()
    npos = int(label.sum())
    nneg = len(label) - npos
    by_score = label[np.argsort(-probability, kind="stable")]
    alerted = result.alert.to_numpy()
    positives = int((label & alerted).sum())
    false_positive = int((~label & alerted).sum())
    lead = result.loc[label & alerted, "minutes_to_cross"].dropna()
    return {"n": len(label), "positives": npos, "auc": float(
                (rankdata(probability)[label].sum() - npos*(npos+1)/2) / (npos*nneg)) if npos and nneg else None,
            "ap": float((np.cumsum(by_score)/(np.arange(len(label))+1))[by_score].mean()) if npos else None,
            "brier": float(np.mean((probability-label)**2)),
            "alert_rate": float(alerted.mean()),
            "hit_rate": positives/npos if npos else None,
            "precision": positives/int(alerted.sum()) if alerted.any() else None,
            "false_positive_rate": false_positive/nneg if nneg else None,
            "lead_minutes_median": float(lead.median()) if len(lead) else None,
            "rmse_bp": float(np.sqrt(np.mean((result.prediction-result.y)**2)))}


def rolling(frame, models):
    result = []
    frame = frame.loc[frame.y.notna()].copy()
    for day in DAYS[5:]:
        train = frame.loc[frame.day < day]
        test = frame.loc[frame.day == day]
        threshold = train.y.quantile(.10)
        ytrain, ytest = train.y.to_numpy(), test.y.to_numpy()
        crossing = test[[f"h{h}" for h in range(1, 6)]].to_numpy() <= threshold
        # 只用回看结果计量触及门槛所需分钟。中间缺报价时不用后来的值补。
        complete = test[[f"h{h}" for h in range(1, 6)]].notna().all(axis=1)
        lead = np.where(complete & crossing.any(axis=1), crossing.argmax(axis=1) + 1, np.nan)
        for model, fields in models.items():
            x, z = arrays(train, test, fields)
            w = fit_logit(x, ytrain <= threshold)
            prob, insample = expit(z @ w), expit(x @ w)
            ridge = np.eye(x.shape[1]) * 0.03 * len(x)
            ridge[0, 0] = 0
            coeff = np.linalg.solve(x.T @ x + ridge, x.T @ ytrain)
            keys = ["day", "minute", *(["symbol"] if "symbol" in test else [])]
            result.append(test[keys].assign(
                model=model, label=ytest <= threshold, prob=prob,
                alert=prob >= np.quantile(insample, .9), prediction=z @ coeff,
                label_threshold_bp=threshold, minutes_to_cross=lead, y=ytest,
            ))
    return pd.concat(result, ignore_index=True)


def evaluate(panel, source, market, daily):
    source_fields = ["r1", "ofi1", "ofi5", "obi1", "prev_ofi1", "prev_r1"]
    source_cols = {f: f"src_{f}" for f in source_fields}
    signals = source[[*KEY, *source_fields]].rename(columns=source_cols)
    targets = panel.loc[panel.symbol.isin(PEERS)].copy()
    for h in range(1, 6):
        targets = attach_future(targets, targets, h, "usable_mid")
        targets[f"h{h}"] = 10000 * np.log(targets[f"usable_mid_{h}"] / targets.usable_mid)
    targets["y"] = targets.h5
    targets = targets.merge(signals, on=KEY, validate="many_to_one")
    target_base = ["r1", "prev_r1", "mkt", "sector", "down_share", "spread", "minute"]
    target_l2 = [*target_base, "ofi1", "ofi5", "obi1", "obi5", "prev_ofi1", "prev_obi1"]
    daily_fields = daily.columns[daily.columns.str.startswith("daily_")].tolist()
    targets = targets.merge(daily, on=["day", "symbol"], how="left", validate="many_to_one")
    # 首日没有前一交易日特征，比较所有模型时统一从第二个交易日起训练。
    targets = targets.loc[targets.day != DAYS[0]]
    peer_results = rolling(targets, {
        "自身+市场+行业": target_base, "加自身OFI/OBI": target_l2,
        "加前日日特征": [*target_l2, *daily_fields],
        "加源股": [*target_l2, *daily_fields, *source_cols.values()],
        "仅OFI/OBI基线加源股": [*target_l2, *source_cols.values()],
    })
    market = market.merge(signals, on=KEY, how="left", validate="one_to_one")
    market["prev_mkt"] = market.groupby(["day", "session"]).mkt.shift()
    breadth = market.copy()
    breadth["y"] = breadth.h5
    next_returns = [market.groupby(["day", "session"]).mkt.shift(-i) for i in range(1, 6)]
    for h in range(1, 6):
        market[f"h{h}"] = pd.concat(next_returns[:h], axis=1).sum(axis=1, min_count=h)
    market["y"] = market.h5
    market_base = ["mkt", "prev_mkt", "down_share", "market_spread", "market_obi", "market_ofi", "minute"]
    market_results = rolling(market, {"市场基线": market_base,
                                     "市场加源股": [*market_base, *source_cols.values()]})
    breadth_results = rolling(breadth, {"市场基线": market_base,
                                        "市场加源股": [*market_base, *source_cols.values()]})
    return peer_results, market_results, breadth_results, len(daily_fields)


def network(panel):
    # 每条边的目标是下一分钟。排除当前对象后，用市场和同行代理控制共同冲击。
    symbols = [SOURCE, *PEERS]
    base_cols = ["r1", "ofi1", "obi1", "mkt", "sector"]
    result = []
    for target_symbol in symbols:
        target = panel.loc[panel.symbol == target_symbol, [*KEY, "session", *base_cols,
                                                           "peer_sum", "peer_count"]].copy()
        target["y"] = target.groupby(["day", "session"]).r1.shift(-1)
        target["shift_y"] = target.groupby(["day", "session"]).r1.shift(1)
        for source_symbol in symbols:
            if source_symbol == target_symbol:
                continue
            s = panel.loc[panel.symbol == source_symbol, [*KEY, "ofi1", "r1"]].rename(
                columns={"ofi1": "source_ofi", "r1": "source_return"},
            )
            joined = target.merge(s, on=KEY, validate="one_to_one")
            src = joined.source_return.notna() & (source_symbol in PEERS)
            dest = joined.r1.notna() & (target_symbol in PEERS)
            count = joined.peer_count - src - dest
            joined["sector"] = ((joined.peer_sum-joined.source_return.where(src, 0)
                                 -joined.r1.where(dest, 0))/count).where(count >= 2)
            for day, sample in joined.groupby("day"):
                data = sample.dropna(subset=[*base_cols, "y", "shift_y", "source_ofi", "source_return"])
                if len(data) < 40:
                    continue
                # 同日残差相关用于描述网络，跨日滚动才用于衡量预测增量。
                controls = np.column_stack((np.ones(len(data)), data[base_cols].to_numpy()))
                dependent = data[["y", "shift_y", "source_ofi", "source_return"]].to_numpy()
                residuals = dependent - controls @ np.linalg.lstsq(controls, dependent, rcond=None)[0]
                corr = np.corrcoef(residuals.T)
                common = np.column_stack((np.ones(len(data)), data[["mkt", "sector"]].to_numpy()))
                contemporaneous = data[["r1", "ofi1", "source_return", "source_ofi"]].to_numpy()
                common_residuals = contemporaneous - common @ np.linalg.lstsq(
                    common, contemporaneous, rcond=None,
                )[0]
                same = np.corrcoef(common_residuals.T)
                result.append({"day": day, "source": source_symbol, "target": target_symbol,
                               "n": len(data), "ofi_forward": corr[2, 0], "ofi_reverse": corr[2, 1],
                               "return_forward": corr[3, 0], "return_reverse": corr[3, 1],
                               "return_residual_same": same[0, 2], "ofi_residual_same": same[1, 3]})
    return pd.DataFrame(result)


def describe(panel, market):
    p = panel.copy()
    p["phase"] = phase(p.minute)
    m = market.groupby("day").agg(market_bp=("mkt", "sum"),
                                  down_share=("down_share", "mean"), spread_bp=("market_spread", "median"),
                                  universe=("universe", "median")).reset_index()
    # 市场状态是事后描述。下跌广度和当日均值不传入早些时候的模型。
    m["state"] = np.select([m.market_bp < -75, m.market_bp > 75],
                           ["普跌日", "上涨日"], default="其余交易日")
    stats = p.loc[p.symbol.isin([SOURCE, *PEERS])].groupby("phase").agg(
        n=("mid", "size"), spread_bp=("spread", "median"), top5_depth=("depth5", "median"),
        ofi1_abs=("ofi1", lambda s: s.abs().median()), ofi5_abs=("ofi5", lambda s: s.abs().median()),
    )
    m["snapshot_ofi_corr"] = [
        spearmanr(p.loc[p.day == d, ["r1", "ofi1"]].dropna()).statistic for d in m.day
    ]
    return m, stats


def event_metrics(frame):
    columns = [f"{p}{h}" for p in ("r", "excess", "sector_excess") for h in HORIZONS]
    rows = []
    for key, items in frame.groupby(["day", "kind", "group"]):
        rows.append({"day": key[0], "kind": key[1], "group": key[2], "n": len(items),
                     "r5_n": int(items.r5.notna().sum()), "r5_up_or_flat": int((items.r5 >= 0).sum()),
                     **items[columns].median().to_dict()})
    return pd.DataFrame(rows)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--out", type=Path, default=OUTPUT)
    cli.add_argument("--daily", type=Path, default=DAILY)
    args = cli.parse_args()
    with connect() as con:
        raw, market = load_minutes(con, args.out, with_breadth=True)
    match = matching(raw)
    panel = stock_by_time(raw, market)
    source, events = source_events(panel)
    detail = event_study(panel, events, match)
    peer_results, market_results, breadth_results, num_daily = evaluate(
        panel, source, market, daily_inputs(args.daily),
    )
    state, phase_stats = describe(panel, market)
    for name, frame in (("event_targets", detail), ("event_daily", event_metrics(detail)),
                        ("market_days", state), ("session_minute", phase_stats.reset_index()),
                        ("network", network(panel)), ("stock_oos", peer_results),
                        ("market_oos", market_results), ("breadth_oos", breadth_results)):
        frame.to_csv(args.out / f"{name}.csv", index=False)
    metrics = {"matches": match, "daily_numeric_field_count": num_daily, "events": events}
    for name, frame in (("stock_oos", peer_results), ("market_oos", market_results),
                        ("breadth_oos", breadth_results)):
        metrics[name] = {k: scores(f) for k, f in frame.groupby("model")}
        metrics[name + "_by_day"] = {d: {k: scores(f) for k, f in g.groupby("model")}
                                      for d, g in frame.groupby("day")}
    (args.out / "propagation.json").write_text(json.dumps(metrics, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({k: metrics[k] for k in ("stock_oos", "market_oos", "breadth_oos")},
                     ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
