package com.zoutrankil.batch.l2;

import java.time.LocalDate;
import java.util.List;
import java.util.Objects;

/** 日特征共用的标准输入；价格单位为人民币，日期是 A 股交易日。 */
public record L2FeatureData(
        String symbol, LocalDate date, List<Deal> deals, List<Order> orders, List<Quote> quotes) {
    public L2FeatureData {
        Objects.requireNonNull(symbol);
        Objects.requireNonNull(date);
        deals = List.copyOf(deals);
        orders = List.copyOf(orders);
        quotes = List.copyOf(quotes);
    }

    /**
     * 逐笔成交或撤单记录。
     *
     * @param time 交易日内的毫秒偏移
     * @param price 成交价格，人民币
     * @param volume 成交数量
     * @param side Kuake 方向代码：0 为买，1 为卖，负数为撤单
     * @param dealId 来源成交标识
     * @param buyId 买方订单标识
     * @param sellId 卖方订单标识
     */
    public record Deal(
            long time,
            double price,
            double volume,
            int side,
            String dealId,
            String buyId,
            String sellId) {
        // 按价格乘数量计算金额。
        public double amount() {
            return price * volume;
        }

        // 把主动买卖映射为正负方向，其他类型记为零。
        public int direction() {
            return side == 0 ? 1 : side == 1 ? -1 : 0;
        }

        // 只把主动买和主动卖视为成交。
        public boolean isTrade() {
            return side == 0 || side == 1;
        }
    }

    /**
     * 单条委托记录。
     *
     * @param time 交易日内的毫秒偏移
     * @param price 委托价格，人民币
     * @param volume 委托数量
     * @param type Kuake 委托类型代码
     * @param id 来源订单标识
     * @param nearTouch 是否接近对应方向的一档盘口
     */
    public record Order(
            long time, double price, double volume, int type, String id, boolean nearTouch) {
        // 判断委托类型是否为新增。
        public boolean isAdd() {
            return type >= 0 && type <= 3 || type >= 10 && type <= 13;
        }

        // 判断委托类型是否为撤单。
        public boolean isCancel() {
            return type == -1 || type == -11;
        }

        // 判断委托是否属于买方。
        public boolean isBuy() {
            return type >= 0 && type <= 3 || type == -1;
        }

        // 判断委托是否属于卖方。
        public boolean isSell() {
            return type >= 10 && type <= 13 || type == -11;
        }

        // 按价格乘数量计算金额。
        public double amount() {
            return price * volume;
        }
    }

    /**
     * 盘口快照；价格和数量数组从下标 0 开始，对应一档至十档。
     *
     * @param time 交易日内的毫秒偏移
     * @param rawTime 来源时间编码
     * @param tickTimeDiff 来源的时间差字段
     * @param price 最新价格
     * @param volume 本条快照成交量
     * @param turnover 来源本条成交额
     * @param totalVolume 累计成交量
     * @param totalTurnover 来源累计成交额
     * @param totalBidVolume 买方总委托量
     * @param totalAskVolume 卖方总委托量
     * @param weightedBidPrice 买方加权委托价
     * @param weightedAskPrice 卖方加权委托价
     * @param bidPrice 各档买价
     * @param askPrice 各档卖价
     * @param bidVolume 各档买量
     * @param askVolume 各档卖量
     */
    public record Quote(
            long time,
            int rawTime,
            double tickTimeDiff,
            double price,
            double volume,
            double turnover,
            double totalVolume,
            double totalTurnover,
            double totalBidVolume,
            double totalAskVolume,
            double weightedBidPrice,
            double weightedAskPrice,
            double[] bidPrice,
            double[] askPrice,
            double[] bidVolume,
            double[] askVolume) {
        // 计算买一和卖一的中间价。
        public double mid() {
            return (bidPrice[0] + askPrice[0]) / 2;
        }

        // 合计买一和卖一的数量。
        public double depth1() {
            return bidVolume[0] + askVolume[0];
        }

        // 合计买卖两侧前五档数量。
        public double depth5() {
            double n = 0;
            for (int i = 0; i < 5; i++) n += bidVolume[i] + askVolume[i];
            return n;
        }
    }

    /** 成交宽表行，供基础特征和后续计算复用。 */
    public static final class Wide {
        // 原始成交，以及不晚于成交时间的最近盘口；盘口可能为空。
        public final Deal deal;
        public final Quote quote;
        // 成交在买卖价差中的相对位置，以及同方向成交间隔（毫秒）。
        public final double aggression, interArrivalMs;
        // 是否位于宽表使用的连续区间；该区间包含午休。
        public final boolean continuous;
        // 分别标记算法交易窗口和疑似对倒窗口。
        public boolean algo, wash;

        public Wide(
                Deal deal,
                Quote quote,
                double aggression,
                double interArrivalMs,
                boolean continuous) {
            this.deal = deal;
            this.quote = quote;
            this.aggression = aggression;
            this.interArrivalMs = interArrivalMs;
            this.continuous = continuous;
        }

        // 排除标记为疑似对倒的成交。
        public boolean clean() {
            return !wash;
        }

        // 返回成交所属五分钟窗口的起点，单位为日内毫秒。
        public long window5() {
            return deal.time() / 300_000 * 300_000;
        }

        // 返回成交所属十秒窗口的起点，单位为日内毫秒。
        public long window10() {
            return deal.time() / 10_000 * 10_000;
        }
    }
}
