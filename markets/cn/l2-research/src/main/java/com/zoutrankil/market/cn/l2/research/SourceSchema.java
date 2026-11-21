package com.zoutrankil.market.cn.l2.research;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

final class SourceSchema {
    static final String VERSION = "tonglian-v1";
    static final ZoneId SHANGHAI = ZoneId.of("Asia/Shanghai");
    static final int PRECISION = 38;
    static final int SCALE = 18;

    enum Kind {
        TEXT,
        INT64,
        DECIMAL
    }

    record Column(String english, String chinese, String physical, Kind type) {}

    enum Table {
        DEAL("deal", "逐笔成交.csv", deal()),
        ORDER_RAW("order_raw", "逐笔委托原始.csv", order(false)),
        ORDER("order", "逐笔委托.csv", order(true)),
        SNAPSHOT("snapshot", "行情快照.csv", snapshot());

        final String name;
        final String filename;
        final List<Column> columns;
        final List<String> english;
        final List<String> chinese;

        Table(String name, String filename, List<Column> columns) {
            this.name = name;
            this.filename = filename;
            this.columns = columns;
            this.english = columns.stream().map(Column::english).toList();
            this.chinese = columns.stream().map(Column::chinese).toList();
        }

        static Table named(String name) {
            for (var table : values()) if (table.name.equals(name)) return table;
            throw new IllegalArgumentException("未知表 " + name);
        }
    }

    record Row(Object[] values, Map<Integer, String> blanks, Long eventMs) {
        String symbol() {
            return (String) values[0];
        }
    }

    private static List<Column> deal() {
        var fields = base("DealTime", "时间");
        fields.addAll(
                List.of(
                        number("DealID", "成交编号", "deal_id"),
                        number("BuyID", "叫买序号", "buy_id"),
                        number("SellID", "叫卖序号", "sell_id"),
                        number("Price", "成交价格", "price"),
                        decimal("Volume", "成交数量", "volume"),
                        number("Side", "方向", "side")));
        return orderTail(fields);
    }

    private static List<Column> order(boolean processed) {
        var fields = base("OrderTime", "订单时间");
        fields.addAll(
                List.of(
                        number("OrderID", "交易所委托号", "order_id"),
                        number("DBOrderID", "委托编号", "db_order_id"),
                        number("OrderType", "委托类型", "order_type"),
                        number("Price", "委托价格", "price"),
                        decimal("Volume", "委托数量", "volume")));
        if (processed) fields.add(number("LastPrice", "前成交价格", "last_price"));
        return orderTail(fields);
    }

    private static List<Column> orderTail(ArrayList<Column> fields) {
        fields.add(number("Channel", "行情频道号", "channel"));
        fields.add(number("BizIndex", "流水号", "biz_index"));
        return List.copyOf(fields);
    }

    private static List<Column> snapshot() {
        var fields = base("TickTime", "时间");
        fields.addAll(
                List.of(
                        number("Price", "成交价", "price"),
                        number("Volume", "成交量", "volume"),
                        decimal("Turnover", "成交额", "turnover")));
        levels(fields, "AskPrice", "申卖价", "ask_price_");
        levels(fields, "AskVolume", "申卖量", "ask_volume_");
        levels(fields, "BidPrice", "申买价", "bid_price_");
        levels(fields, "BidVolume", "申买量", "bid_volume_");
        levels(fields, "AskOrder", "委卖笔数", "ask_order_");
        levels(fields, "BidOrder", "委买笔数", "bid_order_");
        fields.addAll(
                List.of(
                        number("TotalBidVolume", "未成交委买总量", "total_bid_volume"),
                        number("TotalAskVolume", "未成交委卖总量", "total_ask_volume"),
                        number("TotalVolume", "成交总量", "total_volume"),
                        decimal("TotalTurnover", "成交总金额", "total_turnover"),
                        number("DealNum", "间隔内成交笔数", "deal_num"),
                        number("TotalDealNum", "累计成交笔数", "total_deal_num"),
                        decimal("WeightAskPrice", "卖方加权平均委卖价", "weight_ask_price"),
                        decimal("WeightBidPrice", "买方加权平均委买价", "weight_bid_price"),
                        number("TickTimeDiff", "快照间隔", "tick_time_diff")));
        return List.copyOf(fields);
    }

    private static ArrayList<Column> base(String time, String chineseTime) {
        return new ArrayList<>(
                List.of(
                        new Column("SecuCode", "交易所代码", "symbol_raw", Kind.TEXT),
                        new Column("TradingDay", "自然日", "source_trading_day", Kind.TEXT),
                        number(
                                time,
                                chineseTime,
                                switch (time) {
                                    case "DealTime" -> "deal_time";
                                    case "OrderTime" -> "order_time";
                                    default -> "tick_time";
                                })));
    }

    private static Column number(String english, String chinese, String physical) {
        return new Column(english, chinese, physical, Kind.INT64);
    }

    private static Column decimal(String english, String chinese, String physical) {
        return new Column(english, chinese, physical, Kind.DECIMAL);
    }

    private static void levels(
            List<Column> fields, String english, String chinese, String physical) {
        for (int level = 1; level <= 10; level++) {
            fields.add(number(english + level, chinese + level, physical + level));
        }
    }

    // 省略的尾列记 null。数值列的显式空串和空白放入稀疏列，按源列序还原。
    static Row parse(
            Table table,
            List<String> cells,
            List<String> header,
            String symbol,
            String day,
            LocalDate date,
            String memberLocation,
            long rowNumber)
            throws IOException {
        var columns = table.columns;
        if (cells.size() > columns.size()) {
            throw new IOException(
                    memberLocation + " 记录 " + rowNumber + " 列 " + (columns.size() + 1) + " 超出表头");
        }
        var values = new Object[columns.size()];
        Map<Integer, String> blanks = Map.of();
        Long eventMs = null;
        for (int i = 0; i < columns.size(); i++) {
            String cell = i < cells.size() ? cells.get(i) : null;
            Kind type = columns.get(i).type();
            try {
                if (i == 0 && !symbol.equals(cell))
                    throw new IllegalArgumentException("预期证券 " + symbol);
                if (i == 1 && !day.equals(cell)) throw new IllegalArgumentException("预期自然日 " + day);
                if (cell == null) continue;
                if (type == Kind.TEXT) {
                    values[i] = cell;
                } else if (cell.isBlank()) {
                    if (blanks.isEmpty()) blanks = new LinkedHashMap<>();
                    blanks.put(i, cell);
                } else {
                    values[i] = type == Kind.INT64 ? Long.valueOf(cell) : exactDecimal(cell);
                    if (i == 2) eventMs = eventMillis(cell, (long) values[i], date);
                }
            } catch (IllegalArgumentException | ArithmeticException | DateTimeException e) {
                String display =
                        cell == null || cell.length() <= 100 ? cell : cell.substring(0, 100) + "…";
                // 正常行无需分配错误位置字符串。
                throw new IOException(
                        memberLocation
                                + " 记录 "
                                + rowNumber
                                + " 列 "
                                + (i + 1)
                                + " "
                                + header.get(i)
                                + " 值 ["
                                + display
                                + "] "
                                + e.getMessage(),
                        e);
            }
        }
        return new Row(values, blanks, eventMs);
    }

    private static BigDecimal exactDecimal(String text) {
        var value = new BigDecimal(text);
        var normalized = value.stripTrailingZeros();
        if (normalized.scale() > SCALE
                || (long) normalized.precision() - normalized.scale() > PRECISION - SCALE) {
            throw new ArithmeticException("超出 DECIMAL(" + PRECISION + "," + SCALE + ") 精度");
        }
        return normalized.setScale(SCALE);
    }

    // 用定长 HHmmssSSS 解码，无需在每行构造补零字符串。
    static long eventMillis(String text, long time, LocalDate date) {
        if (text.length() > 9 || !asciiDigits(text)) {
            throw new IllegalArgumentException("未知 HHmmssSSS 编码");
        }
        var clock =
                LocalTime.of(
                        (int) (time / 10_000_000),
                        (int) (time / 100_000 % 100),
                        (int) (time / 1_000 % 100),
                        (int) (time % 1_000) * 1_000_000);
        return date.atTime(clock).atZone(SHANGHAI).toInstant().toEpochMilli();
    }

    static boolean asciiDigits(String value) {
        if (value.isEmpty()) return false;
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            if (ch < '0' || ch > '9') return false;
        }
        return true;
    }
}
