package com.zoutrankil.batch.l2;

/** Existing CLI entry point for offline native computation. */
public final class L2DailyFeatureCli {
    private L2DailyFeatureCli() {}

    // 解析单日请求并交给单次计算服务。
    public static void main(String[] args) throws Exception {
        new L2DailyFeatureSingleService().execute(L2DailyFeatureSingleRequest.parse(args));
    }
}
