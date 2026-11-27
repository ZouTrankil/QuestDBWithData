"""分买卖侧估计盘口耗尽、同价恢复和报价迁移。"""

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

from .minutes import OUTPUT, RAW, connect
from .propagation import PEERS, SOURCE
from .replay import asof, load_day, sessions, timed
from .supplement import REPLAY_DATES


def refill(day, quote, trade, add, cancel):
    t = quote.t.to_numpy()
    ms = t+5000
    close = asof(t, ms, future=True)
    available = close < len(t)
    future = np.minimum(close, len(t)-1)
    sess = sessions(t)
    prev = np.maximum(np.arange(len(t))-1, 0)
    use = ((sess >= 0) & (sess == sess[prev]) & (sess == sess[future])
           & (t > t[prev]) & (t-t[prev] <= 6000) & available & (t[future]-ms <= 6000))
    results = []
    for name, direction, subset in (("bid", 1, True), ("ask", -1, False)):
        p = quote[name].to_numpy()
        depth = quote[f"{name}_qty"].to_numpy()
        before, current = depth[prev], depth
        indices = np.flatnonzero(use & (p[prev] == p) & (current*2 <= before))
        added = add.loc[add.is_buy == subset]
        removed = cancel.loc[cancel.is_buy == subset]
        traded = trade.loc[trade.side == int(subset)]
        for ix in indices:
            end = future[ix]
            start_time, finish_time = int(t[ix]), int(t[end])
            target_price = p[ix]
            sums = []
            for data, key in ((added, "price"), (removed, "event_price"), (traded, "price")):
                left, right = timed(data.t, [start_time, finish_time], right=True)
                same = data.iloc[left:right]
                sums.append(same.loc[same[key] == target_price, "qty"].sum())
            is_same = p[end] == p[ix]
            results.append({"day": day, "symbol": quote.symbol.iloc[0], "side": name,
                            "time_ms": start_time, "matched_horizon_ms": finish_time-start_time,
                            "before_depth": before[ix], "after_depth": current[ix],
                            "price_after": p[end], "anchor_price": target_price,
                            "same_touch": is_same, "outward": direction*(p[end]-p[ix]) < 0,
                            "fraction_recovered": ((depth[end]-current[ix])/(before[ix]-current[ix])
                                                   if is_same else np.nan),
                            "same_price_add": sums[0], "same_price_cancel": sums[1],
                            "same_price_trade": sums[2]})
    return results


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--raw", type=Path, default=RAW)
    p.add_argument("--out", type=Path, default=OUTPUT)
    args = p.parse_args()
    result = []
    symbols = (SOURCE, *PEERS, "688538", "688012", "688981")
    with connect(4) as con:
        for day in REPLAY_DATES:
            q, d, a, c, _ = load_day(con, args.raw, day, symbols)
            for symbol in symbols:
                quote, deal, add, cancel = (data.loc[data.symbol == symbol] for data in (q, d, a, c))
                if len(quote) > 2:
                    result.extend(refill(day, quote, deal, add, cancel))
            print(day, len(result), flush=True)
    pd.DataFrame(result).to_csv(args.out / "side_refill.csv", index=False)


if __name__ == "__main__":
    main()
