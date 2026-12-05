package com.zoutrankil.market.btc.app;

import com.zoutrankil.data.marketdata.VerifiedMarketDataStore;
import com.zoutrankil.market.btc.archive.cli.BinanceArchiveCommands;
import com.zoutrankil.runtime.ProjectConfiguration;

import java.net.URI;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.ZoneOffset;

/** BTC 的有限历史入口，与美股只共享通用请求预算和验收端口。 */
public final class CryptoDataMain {
    public static void main(String[] args) throws Exception {
        if (BinanceArchiveCommands.execute(args)) return;
        boolean retryArchiveGaps = args.length == 6 && args[5].equals("--retry-archive-gaps");
        boolean bounded =
                (args.length == 5 || retryArchiveGaps)
                        && args[1].equals("--from")
                        && args[3].equals("--through");
        if (!((args.length == 3 && args[1].equals("--through")) || bounded)
                || !args[0].equals("collect"))
            throw new IllegalArgumentException(
                    "命令：collect [--from YYYY-MM-DD] --through YYYY-MM-DD [--retry-archive-gaps] 或 probe-binance");
        var env = ProjectConfiguration.load("btc-data");
        var through = LocalDate.parse(args[bounded ? 4 : 2]);
        if (!through.isBefore(LocalDate.now(ZoneOffset.UTC)))
            throw new IllegalArgumentException("只采集已完成的 UTC 日期");
        var root = Path.of(env.getRequiredProperty("app.crypto-data.root"));
        var store =
                new VerifiedMarketDataStore(
                        URI.create(env.getRequiredProperty("app.questdb.http-url")),
                        env.getProperty("app.questdb.http-authorization", ""),
                        env.getProperty("app.questdb.username", "admin"),
                        env.getProperty("app.questdb.password", ""),
                        root);
        var collector = new CryptoHistoryCollector(env, root, store);
        if (bounded) {
            collector.runBounded(LocalDate.parse(args[2]), through, retryArchiveGaps);
        } else {
            collector.run(through);
        }
    }
}
