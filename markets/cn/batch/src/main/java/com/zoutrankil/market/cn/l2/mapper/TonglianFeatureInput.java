package com.zoutrankil.market.cn.l2.mapper;

import com.zoutrankil.batch.l2.archive.DfcfCsvParser;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** 通联 CSV 与 Parquet 共用的特征输入规则，一次累积一个证券日。 */
public final class TonglianFeatureInput {
    private final String symbol;
    private final LocalDate date;
    private final boolean sh;
    private final List<DfcfCsvParser.Deal> deals = new ArrayList<>();
    private final List<DfcfCsvParser.Order> orders = new ArrayList<>();
    private final List<DfcfCsvParser.Quote> quotes = new ArrayList<>();
    private final Set<String> buyIds = new HashSet<>();
    private final Set<String> sellIds = new HashSet<>();
    private String channel;
    private int previousQuoteTime = -1;

    public TonglianFeatureInput(String symbol, LocalDate date) {
        this.symbol = symbol;
        this.date = date;
        sh = symbol.endsWith(".SH");
    }

    // 沿用现有方向约定，按源价格单位转换，保持撤单和成交边界。
    public void deal(int time, String id, String buy, String sell, BigDecimal rawPrice,
                     BigDecimal volume, String side, String sourceChannel) throws IOException {
        if (sourceChannel.equals("-99")) throw new IOException("unanchored channel");
        channel(sourceChannel);
        var kind = switch (side) {
            case "0" -> DfcfCsvParser.DealSide.BUY;
            case "1" -> DfcfCsvParser.DealSide.SELL;
            case "-1" -> DfcfCsvParser.DealSide.BUY_CANCEL;
            case "-11" -> DfcfCsvParser.DealSide.SELL_CANCEL;
            default -> throw new IOException("unknown side " + side);
        };
        if (sh) {
            if (!buy.equals("0") && !buy.equals("-9")) buyIds.add(buy);
            if (!sell.equals("0") && !sell.equals("-9")) sellIds.add(sell);
        }
        boolean trade = side.equals("0") || side.equals("1");
        if (trade && rawPrice.signum() <= 0) throw new IOException("nonpositive trade");
        if ((side.equals("-1") && (rawPrice.signum() > 0 || Long.parseLong(buy) <= 0 || Long.parseLong(sell) > 0))
                || (side.equals("-11") && (rawPrice.signum() > 0 || Long.parseLong(sell) <= 0 || Long.parseLong(buy) > 0)))
            throw new IOException("cancel identity mismatch");
        if (volume.signum() < 0) throw new IOException("negative deal volume");
        deals.add(new DfcfCsvParser.Deal(symbol, date, time, id,
                side.equals("0") ? "B" : side.equals("1") ? "S" : "", buy, sell,
                rawPrice.movePointLeft(2), volume, kind));
    }

    // 沪市选处理后委托，深市选原始委托。合成行须由成交单号锚定。
    public void order(int time, String id, int type, BigDecimal rawPrice, BigDecimal volume,
                      String sourceChannel) throws IOException {
        channel(sourceChannel);
        boolean buy;
        boolean cancel = false;
        String vendorType;
        if (sh) {
            if (type != 0 && type != 10 && type != -1 && type != -11)
                throw new IOException("unknown SH order " + type);
            buy = type == 0 || type == -1;
            cancel = type < 0;
            vendorType = cancel ? "D" : "A";
        } else {
            buy = type < 10;
            vendorType = switch (buy ? type : type - 10) {
                case 1 -> "0";
                case 2 -> "1";
                case 3 -> "U";
                default -> throw new IOException("unknown SZ order " + type);
            };
        }
        if (sourceChannel.equals("-99")
                && (!sh || cancel || channel == null || !(buy ? buyIds : sellIds).contains(id)))
            throw new IOException("synthetic order channel not anchored");
        var kind = cancel
                ? (buy ? DfcfCsvParser.OrderKind.CANCEL_BUY : DfcfCsvParser.OrderKind.CANCEL_SELL)
                : (buy ? DfcfCsvParser.OrderKind.ADD_BUY : DfcfCsvParser.OrderKind.ADD_SELL);
        orders.add(new DfcfCsvParser.Order(symbol, date, time, id, vendorType, buy ? "B" : "S",
                rawPrice.movePointLeft(2), volume, type, kind, !cancel));
    }

    // 快照间隔沿用现有清洗的相邻源时间编码差，之后才按事件时间稳定排序。
    public void quote(int time, BigDecimal price, BigDecimal volume, BigDecimal turnover,
                      BigDecimal totalVolume, BigDecimal totalTurnover, BigDecimal totalBidVolume,
                      BigDecimal totalAskVolume, BigDecimal weightedBid, BigDecimal weightedAsk,
                      List<DfcfCsvParser.BookLevel> levels) {
        int diff = previousQuoteTime < 0 ? 0 : Math.max(0, time - previousQuoteTime);
        previousQuoteTime = time;
        quotes.add(new DfcfCsvParser.Quote(symbol, date, time, diff, price, volume, turnover,
                totalVolume, totalTurnover, totalBidVolume, totalAskVolume, weightedBid, weightedAsk, levels));
    }

    public DfcfCsvParser.ProductionDay finish() {
        return DfcfCsvParser.normalizeProductionDay(symbol, date, deals, orders, quotes);
    }

    private void channel(String value) throws IOException {
        if (value.equals("-99")) return;
        if (channel == null) channel = value;
        else if (!channel.equals(value)) throw new IOException("multiple channels need explicit identity rules");
    }
}
