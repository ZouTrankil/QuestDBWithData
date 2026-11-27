"""通联 L2 逐笔分类、队列回放、盘口恢复和订单流冲击。"""

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.stats import spearmanr

from .minutes import DAYS, OUTPUT, RAW, connect, manifest, parts
from .propagation import PEERS, SOURCE, phase


BATTERY = (SOURCE, *PEERS)
REPLAY_DAY = DAYS[-1]
AUDIT_STOCKS = ("000725", "600519", "688538", "688012", "688981", "605020")
SESSIONS = ((34200_000, 41400_000), (46800_000, 53820_000))
OFFSETS = (0, 30, 150)
HORIZONS = (30, 60, 300, 1200)


def ms(column):
    # 上海时间的日内毫秒。原始文件里的事件时间仍是 UTC。
    return f"((epoch_ms({column})+28800000)%86400000)"


def create_view(con, table, columns, root, day, metadata, symbols):
    source = parts(root, day, metadata, table, symbols)
    paths = "[" + ",".join("'" + p.replace("'", "''") + "'" for p in source) + "]"
    names = ", ".join("'" + s + "'" for s in symbols)
    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW raw_{table} AS
        SELECT {columns}, {ms('event_ts')} AS t, source_row
        FROM read_parquet({paths}) WHERE symbol_raw IN ({names}) AND event_ts IS NOT NULL
        AND {ms('event_ts')} BETWEEN 33300000 AND 54000000
    """)


def load_day(con, root, day, symbols):
    metadata, _ = manifest(root, day)
    create_view(con, "deal", "symbol_raw AS symbol, deal_id, price, channel, buy_id, sell_id,"
                " side, cast(volume AS double) AS qty, biz_index", root, day, metadata, symbols)
    order_columns = ("symbol_raw AS symbol, order_id, order_type, price, channel,"
                     " cast(volume AS double) AS qty, biz_index")
    sh = tuple(s for s in symbols if s.startswith("6"))
    sz = tuple(s for s in symbols if not s.startswith("6"))
    create_view(con, "order", order_columns, root, day, metadata, sh)
    create_view(con, "order_raw", order_columns, root, day, metadata, sz)
    create_view(con, "snapshot", "symbol_raw AS symbol, bid_price_1 AS bid, ask_price_1 AS ask,"
                " bid_volume_1 AS bid_qty, ask_volume_1 AS ask_qty", root, day, metadata, symbols)

    # 深市撤单取 deal；沪市撤单取处理后委托。只用非合成委托锚定真实队列。
    con.execute("""
        CREATE OR REPLACE TEMP TABLE adds AS
        SELECT symbol, order_id, channel, t, source_row, price, qty,
               order_type IN (1,2,3) AS is_buy
        FROM raw_order_raw WHERE order_type IN (1,2,3,11,12,13)
            AND price>0 AND qty>0 AND channel>=0 AND order_id>0
        UNION ALL
        SELECT symbol, order_id, channel, t, source_row, price, qty, order_type=0 AS is_buy
        FROM raw_order WHERE order_type IN (0,10)
            AND price>0 AND qty>0 AND channel>=0 AND order_id>0
    """)
    con.execute("""
        CREATE OR REPLACE TEMP TABLE submissions AS
        SELECT symbol, order_id, channel, is_buy, min(t) AS t, min(price) AS price,
               count(DISTINCT price) AS prices
        FROM adds GROUP BY symbol,order_id,channel,is_buy
    """)
    con.execute("""
        CREATE OR REPLACE TEMP TABLE trades AS
        SELECT d.*, b.t IS NOT NULL AND b.t<=d.t AND b.prices=1 AS buy_link,
                    a.t IS NOT NULL AND a.t<=d.t AND a.prices=1 AS sell_link,
               CASE WHEN side=1 THEN b.t ELSE a.t END AS passive_submit_t
        FROM raw_deal d
        LEFT JOIN submissions b ON d.symbol=b.symbol AND d.channel=b.channel
            AND d.buy_id=b.order_id AND b.is_buy
        LEFT JOIN submissions a ON d.symbol=a.symbol AND d.channel=a.channel
            AND d.sell_id=a.order_id AND NOT a.is_buy
        WHERE side IN (0,1) AND d.price>0 AND d.qty>0
    """)
    con.execute("""
        CREATE OR REPLACE TEMP TABLE cancels AS
        WITH changes AS (
            SELECT symbol, channel, t, source_row,
                   CASE WHEN side=-1 THEN buy_id ELSE sell_id END AS order_id,
                   side=-1 AS is_buy, price, qty
            FROM raw_deal WHERE symbol NOT LIKE '6%' AND side IN (-1,-11)
            UNION ALL
            SELECT symbol,channel,t,source_row,order_id,order_type=-1 AS is_buy,price,qty
            FROM raw_order WHERE order_type IN (-1,-11) AND channel>=0
        )
        SELECT c.*, c.price AS raw_price, s.t AS submit_t, s.price AS submit_price,
               CASE WHEN c.price>0 THEN c.price WHEN s.t<=c.t AND s.prices=1 THEN s.price END AS event_price,
               s.t IS NOT NULL AND s.t<=c.t AND s.prices=1 AS linked
        FROM changes c LEFT JOIN submissions s USING(symbol,order_id,channel,is_buy)
        WHERE c.qty>0
    """)
    snapshots = con.execute("""
        SELECT *, (bid+ask)/2.0 AS mid FROM raw_snapshot
        WHERE bid>0 AND ask>bid AND bid_qty>0 AND ask_qty>0 ORDER BY symbol,t,source_row
    """).df()
    trades = con.execute("""
        SELECT *, qty*price/100.*CASE WHEN side=0 THEN 1 ELSE -1 END AS signed_amount
        FROM trades ORDER BY symbol,t,source_row
    """).df()
    adds = con.execute("SELECT * FROM adds ORDER BY symbol,t,source_row").df()
    cancels = con.execute("SELECT * FROM cancels ORDER BY symbol,t,source_row").df()

    counts = con.execute("""
        SELECT symbol, count(*) AS raw_deals, countif(side=-1 OR side=-11) AS cancel_markers,
               countif(price=0 AND side IN(-1,-11)) AS zero_price_cancels,
               countif(side NOT IN(0,1,-1,-11) OR side IS NULL) AS unknown_side,
               countif(side IN(0,1) AND (price<=0 OR price IS NULL)) AS nonpositive_trade,
               count(*)-count(DISTINCT t) AS trade_time_ties,
               count(DISTINCT biz_index) AS distinct_biz_index
        FROM raw_deal GROUP BY symbol
    """).df()
    order_counts = con.execute("""
        SELECT symbol, countif(prices>1) AS conflicting_price_ids FROM submissions GROUP BY symbol
    """).df()
    return snapshots, trades, adds, cancels, counts.merge(order_counts, on="symbol", how="left")


def asof(qt, targets, future=False, strict=False):
    if future:
        return np.searchsorted(qt, targets, side="left")
    return np.searchsorted(qt, targets, side="left" if strict else "right") - 1


def timed(qt, times, right=False):
    return np.searchsorted(qt, times, side="right" if right else "left")


def sessions(t):
    return np.select(
        [(t >= start) & (t < end) for start, end in SESSIONS], [0, 1], default=-1,
    )


def by_symbol(frame):
    return dict(tuple(frame.groupby("symbol", sort=False)))


def quality(day, q, d, a, c, metadata):
    result = {"day": day, **metadata}
    p = d.loc[sessions(d.t) >= 0]
    qt = q.t.to_numpy()
    continual = q.loc[sessions(q.t) >= 0].copy()
    continual["session"] = sessions(continual.t)
    gaps = continual.groupby("session").t.diff().dropna()
    result.update(
        trades=len(p), buy_links=int(p.buy_link.sum()), sell_links=int(p.sell_link.sum()),
        both_links=int((p.buy_link & p.sell_link).sum()),
        passive_links=int(np.where(p.side == 1, p.buy_link, p.sell_link).sum()),
        cancels=len(c), anchored_cancels=int(c.linked.sum()),
        cancel_price_mismatch=int(((c.raw_price > 0) & c.linked & (c.raw_price != c.submit_price)).sum()),
        q_gap_median_ms=float(gaps.median()), q_gap_p95_ms=float(gaps.quantile(.95)),
        q_gap_max_ms=float(gaps.max()),
        add_round100_share=float((a.qty % 100 == 0).mean()),
        odd_lot_add_share=float((a.qty % 100 != 0).mean()),
        add_small_le_500_share=float((a.qty <= 500).mean()),
    )
    # 方向用严格去掉同毫秒的历史快照复查；中间成交和陈旧快照单列。
    for tolerance in (3000, 6000):
        idx = asof(qt, p.t.to_numpy(), strict=True)
        ok = (idx >= 0) & ((p.t.to_numpy() - qt[idx]) <= tolerance)
        ask, bid = q.ask.to_numpy()[idx], q.bid.to_numpy()[idx]
        direction = np.select([p.price.to_numpy() >= ask, p.price.to_numpy() <= bid],
                              [0, 1], default=-9)
        known = ok & (direction >= 0)
        result[f"direction_known_{tolerance}"] = int(known.sum())
        result[f"direction_agree_{tolerance}"] = int((known & (p.side.to_numpy() == direction)).sum())
        result[f"direction_fresh_{tolerance}"] = int(ok.sum())
    cancel_life = (c.t - c.submit_t).loc[c.linked]
    fill_life = (p.t - p.passive_submit_t).where(
        np.where(p.side == 1, p.buy_link, p.sell_link),
    ).dropna()
    result.update(cancel_age_p50_ms=float(cancel_life.median()),
                  passive_age_p50_ms=float(fill_life.median()))
    return result


def window_stats(day, symbol, q, d, a, c):
    result = []
    quote_time = q.t.to_numpy()
    buy = a.loc[a.is_buy]
    buy_cancel = c.loc[c.is_buy & c.event_price.notna()]
    sell = d.loc[d.side == 1]
    for session_start, session_end in SESSIONS:
        for offset in OFFSETS:
            edges = np.arange(session_start + offset * 1000, session_end + 1, 300_000)
            left, right = edges[:-1], edges[1:]
            ql, qr = asof(quote_time, left, strict=True), asof(quote_time, right, strict=True)
            di = timed(d.t, edges)
            ai = timed(buy.t, edges)
            ci = timed(buy_cancel.t, edges)
            si = timed(sell.t, edges)
            for i, start in enumerate(left):
                end = right[i]
                left_idx, right_idx = ql[i], qr[i]
                if (left_idx < 0 or start-quote_time[left_idx] > 6000 or end-quote_time[right_idx] > 6000
                        or right_idx <= left_idx or quote_time[left_idx] < session_start
                        or di[i] == di[i+1]):
                    continue
                start_q, end_q = q.iloc[left_idx], q.iloc[right_idx]
                origin, terminal = start_q.bid, end_q.bid
                qs = q.iloc[left_idx:right_idx+1]
                if qs.t.diff().max() > 9000:
                    continue
                trades = d.iloc[di[i]:di[i+1]]
                adds = buy.iloc[ai[i]:ai[i+1]]
                canc = buy_cancel.iloc[ci[i]:ci[i+1]]
                sells = sell.iloc[si[i]:si[i+1]]
                at_origin = adds.loc[adds.price == origin, "qty"].sum()
                eat_origin = sells.loc[sells.price == origin, "qty"].sum()
                cancel_origin = canc.loc[canc.event_price == origin, "qty"].sum()
                at_terminal = adds.loc[adds.price == terminal, "qty"].sum()
                signed = trades.signed_amount.sum()
                no_rise = trades.price.iloc[-1] <= trades.price.iloc[0]
                if signed > 0 and no_rise:
                    kind = "主动净买且末价未升"
                elif signed < 0 and terminal == origin and qs.bid.min() >= origin and eat_origin > 0 \
                        and at_origin >= .5 * (eat_origin + cancel_origin):
                    kind = "卖压下原价承接"
                elif signed < 0 and terminal < origin and at_terminal > 0:
                    kind = "卖压下承接价下移"
                elif signed < 0:
                    kind = "其余净卖窗"
                else:
                    kind = "其余窗口"
                row = {"day": day, "symbol": symbol, "offset": offset, "start_ms": int(start),
                       "end_ms": int(end), "phase": str(phase(np.array([start//60000]))[0]),
                       "kind": kind, "signed_cny": signed, "shares": trades.qty.sum(),
                       "gross_cny": trades.signed_amount.abs().sum(), "buy_added_origin": at_origin,
                       "buy_canceled_origin": cancel_origin, "sell_hit_origin": eat_origin,
                       "buy_added_terminal": at_terminal, "start_bid": origin, "end_bid": terminal,
                       "origin_depth_before": start_q.bid_qty,
                       "origin_depth_after": end_q.bid_qty if terminal == origin else np.nan,
                       "last_quote_end_ms": int(end_q.t), "tape_chg_bp": 10000*np.log(
                           trades.price.iloc[-1]/trades.price.iloc[0]),
                       "window_mid_bp": 10000*np.log(end_q.mid/start_q.mid)}
                for h in HORIZONS:
                    target = end+h*1000
                    ix = asof(quote_time, target, future=True)
                    row[f"r{h}"] = (10000*np.log(q.mid.iloc[ix]/end_q.mid)
                                    if ix < len(q) and target <= quote_time[ix] < session_end
                                    and quote_time[ix]-target <= 6000 else np.nan)
                result.append(row)
    return result


def behavior(day, symbol, d, a, c):
    # 竞价撤单按落地时间分组。规则禁撤段的记录用于口径核查。
    def period(t):
        return np.select(
            [t < 33600_000, t < 33900_000, t < 34200_000,
             (t >= 41400_000) & (t < 46800_000), t >= 53820_000],
            ["开盘可撤", "开盘禁撤", "开盘间隔", "午休", "收盘竞价"], default=phase(t//60000),
        )
    stats = []
    for label, data in (("加单", a), ("撤单", c), ("成交", d)):
        for label_period, group in data.groupby(period(data.t)):
            stats.append({"day": day, "symbol": symbol, "phase": label_period, "event": label,
                          "rows": len(group), "shares": group.qty.sum(), "median_qty": group.qty.median()})
    c = c.loc[c.linked].copy()
    c["life"] = c.t-c.submit_t
    d = d.loc[sessions(d.t) != -1].copy()
    gap = d.groupby("side").t.diff()
    p = {"day": day, "symbol": symbol, "cancel_life_p10_ms": c.life.quantile(.1),
         "cancel_life_p50_ms": c.life.median(), "cancel_life_p90_ms": c.life.quantile(.9),
         "cancel_within_100ms_share": (c.life <= 100).mean(),
         "same_side_interval_median_ms": gap.loc[gap > 0].median(),
         "same_ms_same_side_share": (gap == 0).mean()}
    return stats, p


def impact(day, symbol, q, d):
    q = q.loc[sessions(q.t) != -1].copy()
    d = d.loc[sessions(d.t) != -1].copy()
    q["session"] = sessions(q.t)
    d["session"] = sessions(d.t)
    q["minute"] = q.t // 60_000
    d["minute"] = d.t // 60_000
    d["signed_qty"] = np.where(d.side == 0, d.qty, -d.qty)
    closes = q.drop_duplicates(["session", "minute"], keep="last").set_index(["session", "minute"])
    closes = closes.loc[(closes.index.get_level_values("minute")+1)*60_000-closes.t <= 9000]
    f = d.groupby(["session", "minute"]).agg(signed=("signed_qty", "sum"), gross=("qty", "sum"))
    f = f.join(closes[["mid"]]).reset_index()
    f["prior"] = f.groupby("session").mid.shift().where(f.groupby("session").minute.diff() == 1)
    f["r0"] = 10000*np.log(f.mid/f.prior)
    f["day"], f["symbol"] = day, symbol
    for h in (1, 5):
        future = f[["session", "minute", "mid"]].copy().rename(columns={"mid": "future"})
        future["minute"] -= h
        f = f.merge(future, on=["session", "minute"], how="left", validate="one_to_one")
        f[f"r{h}"] = 10000*np.log(f.pop("future")/f.mid)
    return f.drop(columns=["prior", "mid"])


def timeline(day, symbols, minute, data):
    start = minute*60_000
    end = start+60_000
    rows, evidence = [], []
    for symbol in symbols:
        q, d, a, c = (frame[symbol] for frame in data)
        qt = q.t.to_numpy()
        anchor = q.iloc[asof(qt, start, strict=True)]
        if not 0 <= start-anchor.t <= 6000:
            continue
        cap = q.loc[(q.t >= start) & (q.t < end+60_000)].copy()
        if cap.empty:
            continue
        prev = q.t.shift().reindex(cap.index)
        first_move = cap.loc[cap.mid <= anchor.mid-1]
        first_recover = cap.loc[(cap.t > first_move.t.iloc[0]) & (cap.bid == anchor.bid)
                                & (cap.bid_qty >= .9*anchor.bid_qty)] if len(first_move) else cap.iloc[:0]
        originated = c.loc[c.is_buy & (c.event_price == anchor.bid)]
        withdraw = originated.loc[(originated.t >= start) & (originated.t < end)]
        cap_d = d.loc[(d.t >= start-120_000) & (d.t < end)].copy()
        cap_d["sec5"] = (cap_d.t-start)//5000
        sold = -cap_d.signed_amount.clip(upper=0)
        bought = cap_d.signed_amount.clip(lower=0)
        grouped = cap_d.assign(net_sell=sold-bought).groupby("sec5").net_sell.sum().reindex(
            range(-24, 12), fill_value=0.0)
        pre = grouped.loc[grouped.index < 0]
        threshold = max(0, float(pre.quantile(.95)))
        over = grouped.loc[(grouped.index >= 0) & (grouped > threshold)]
        quote_end = cap.loc[cap.t < end].iloc[-1]
        add_origin = a.loc[a.is_buy & (a.price == anchor.bid) & a.t.between(start,end,inclusive="left")]
        sell_origin = cap_d.loc[(cap_d.side == 1) & (cap_d.price == anchor.bid) & (cap_d.t >= start)]
        after = cap.loc[cap.t < end].iloc[-1]
        observed_depth = float(after.bid_qty) if after.bid == anchor.bid else np.nan
        expected_depth = anchor.bid_qty+add_origin.qty.sum()-withdraw.qty.sum()-sell_origin.qty.sum()
        rows.append({
            "day": day, "symbol": symbol, "event_start_ms": start, "anchor_t": int(anchor.t),
            "anchor_bid": int(anchor.bid), "anchor_depth": int(anchor.bid_qty),
            "first_origin_cancel_ms": int(withdraw.t.iloc[0]) if len(withdraw) else None,
            "sell_burst_from_ms": int(start+over.index[0]*5000) if len(over) else None,
            "sell_burst_known_ms": int(start+(over.index[0]+1)*5000) if len(over) else None,
            "pre_sell_threshold_cny": threshold,
            "first_mid_down_lower_ms": int(prev.loc[first_move.index[0]]) if len(first_move) else None,
            "first_mid_down_upper_ms": int(first_move.t.iloc[0]) if len(first_move) else None,
            "first_same_bid_recovery_ms": int(first_recover.t.iloc[0]) if len(first_recover) else None,
            "origin_add_qty": add_origin.qty.sum(), "origin_cancel_qty": withdraw.qty.sum(),
            "origin_sell_qty": sell_origin.qty.sum(), "origin_expected_depth": expected_depth,
            "origin_observed_depth": observed_depth, "mid_return_bp": 10000*np.log(quote_end.mid/anchor.mid),
        })
        for kind, f, fields in (
            ("原价撤单", withdraw, ["event_price", "qty", "order_id", "source_row"]),
            ("原价补单", add_origin, ["price", "qty", "order_id", "source_row"]),
            ("主动卖成交", sell_origin, ["price", "qty", "deal_id", "source_row"]),
            ("快照", cap, ["bid", "ask", "bid_qty", "ask_qty", "mid", "source_row"]),
        ):
            for row in f[["t", *fields]].to_dict("records"):
                evidence.append({"symbol": symbol, "kind": kind, **row})
    return rows, pd.DataFrame(evidence)


def aggregate_windows(windows):
    # 行业残差按同窗剩余电池同行均值计算。非电池股票的行业残差留空。
    keys = ["day", "offset", "start_ms"]
    peer = windows.loc[windows.symbol.isin(BATTERY)].copy()
    for h in HORIZONS:
        metric = f"r{h}"
        grouped = peer.groupby(keys)[metric]
        count = grouped.transform("count")-peer[metric].notna()
        average = (grouped.transform("sum")-peer[metric].fillna(0))/count
        windows.loc[peer.index, f"excess{h}"] = (peer[metric]-average).where(count >= 2)
    return windows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw", type=Path, default=RAW)
    parser.add_argument("--out", type=Path, default=OUTPUT)
    args = parser.parse_args()
    prop = json.loads((args.out / "propagation.json").read_text())
    selected = prop["matches"][REPLAY_DAY]
    minute = next(x["minute"] for x in prop["events"] if x["day"] == REPLAY_DAY
                  and (x["session"] == 0 and x["minute"] <= 683 or x["session"] == 1 and x["minute"] <= 890))
    all_windows, all_audits, all_counts, life, impacts, sync = [], [], [], [], [], []
    with connect(5) as con:
        for day in DAYS:
            symbols = tuple(dict.fromkeys((*BATTERY, *AUDIT_STOCKS,
                                           *(selected.values() if day == REPLAY_DAY else ()))))
            q, d, a, c, counts = load_day(con, args.raw, day, symbols)
            groups = tuple(map(by_symbol, (q, d, a, c)))
            for row in counts.to_dict("records"):
                symbol = row["symbol"]
                if any(symbol not in mapping for mapping in groups):
                    all_audits.append({"day": day, **row, "trades": 0})
                    continue
                quote, deals, adds, cancels = (mapping[symbol] for mapping in groups)
                all_audits.append(quality(day, quote, deals, adds, cancels, row))
                if symbol in (*BATTERY, *AUDIT_STOCKS):
                    all_windows.extend(window_stats(day, symbol, quote, deals, adds, cancels))
                    time_counts, life_slice = behavior(day, symbol, deals, adds, cancels)
                    all_counts.extend(time_counts)
                    life.append(life_slice)
                    impacts.append(impact(day, symbol, quote, deals))
            # 逐秒净成交只用于描述同向同步，错时对照留在同一会话。
            trades = d.loc[d.symbol.isin(BATTERY) & (sessions(d.t) >= 0)].copy()
            trades["sec"] = trades.t//1000
            series = trades.groupby(["sec", "symbol"]).signed_amount.sum().unstack("symbol")
            for start, end in SESSIONS:
                grid = series.reindex(range(start//1000, end//1000)).fillna(0)
                for peer in PEERS:
                    sync.append({"day": day, "peer": peer, "session_start": start,
                                 "corr": spearmanr(grid[SOURCE], grid[peer]).statistic,
                                 "corr_plus60": spearmanr(grid[SOURCE].iloc[:-60], grid[peer].iloc[60:]).statistic})
            if day == REPLAY_DAY:
                result, evidence = timeline(day, (*BATTERY, *selected.values()), minute, groups)
                pd.DataFrame(result).to_csv(args.out / "timeline.csv", index=False)
                evidence.to_csv(args.out / "timeline_evidence.csv", index=False)
            print(day, len(q), len(d), len(a), len(c), flush=True)
    results = {"windows": aggregate_windows(pd.DataFrame(all_windows)),
               "raw_quality": pd.DataFrame(all_audits), "phase_events": pd.DataFrame(all_counts),
               "order_life": pd.DataFrame(life), "signed_flow": pd.concat(impacts), "second_sync": pd.DataFrame(sync)}
    for name, frame in results.items():
        frame.to_csv(args.out / f"{name}.csv", index=False)


if __name__ == "__main__":
    main()
