package com.zoutrankil.market.btc.app;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.zoutrankil.data.marketdata.AtomicMarketStatus;
import com.zoutrankil.data.marketdata.FrozenHttpSource;
import com.zoutrankil.data.marketdata.PersistentMarketApiBudget;
import com.zoutrankil.data.marketdata.VerifiedMarketDataStore;
import com.zoutrankil.market.btc.marketdata.CryptoMarketDataset;
import com.zoutrankil.market.btc.marketdata.CryptoPriceMapper;
import com.zoutrankil.market.btc.marketdata.CryptoTradingClosure;

import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.core.env.Environment;

import java.net.URI;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.YearMonth;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;

/** Binance 校验归档和 Bybit 月窗口逐个落库；每项仅在小时、日线全部回读后推进。 */
final class CryptoHistoryCollector {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final Environment env;
    private final Path root;
    private final VerifiedMarketDataStore store;
    private final List<CryptoTradingClosure> closures;

    private record Task(
            String id,
            String source,
            String symbol,
            String instrument,
            LocalDate from,
            LocalDate through,
            String phase,
            String raw,
            String sha,
            String observed,
            String proof) {}

    CryptoHistoryCollector(Environment env, Path root, VerifiedMarketDataStore store) {
        this.env = env;
        this.root = root.toAbsolutePath().normalize();
        this.store = store;
        closures =
                Binder.get(env)
                        .bind(
                                "app.crypto-data.venue-closures",
                                Bindable.listOf(CryptoTradingClosure.class))
                        .orElse(List.of());
    }

    void run(LocalDate through) throws Exception {
        var from = LocalDate.parse(env.getRequiredProperty("app.crypto-data.history-start"));
        if (!from.equals(from.withDayOfMonth(1)))
            throw new IllegalArgumentException("BTC 历史从整月第一天开始");
        run(from, through, false, false);
    }

    void runBounded(LocalDate from, LocalDate through, boolean retryArchiveGaps) throws Exception {
        run(from, through, true, retryArchiveGaps);
    }

    private void run(LocalDate from, LocalDate through, boolean bounded, boolean retryArchiveGaps)
            throws Exception {
        if (through.isBefore(from)) throw new IllegalArgumentException("BTC 日期窗口倒置");
        Files.createDirectories(root);
        try (var channel =
                        FileChannel.open(
                                root.resolve("collector.lock"),
                                StandardOpenOption.CREATE,
                                StandardOpenOption.WRITE);
                var lock = channel.tryLock()) {
            if (lock == null) throw new IllegalStateException("已有 BTC 采集器持有队列");
            var policy =
                    new PersistentMarketApiBudget.Policy(
                            env.getProperty(
                                    "app.crypto-data.requests-per-hour", Integer.class, 2000),
                            env.getProperty(
                                    "app.crypto-data.requests-per-day", Integer.class, 20000),
                            10000,
                            env.getProperty(
                                    "app.crypto-data.bytes-per-31-days", Long.class, 5368709120L),
                            env.getProperty(
                                    "app.crypto-data.request-spacing-ms", Long.class, 400L));
            try (var budget =
                            new PersistentMarketApiBudget(
                                    root.resolve("api-budget.sqlite3"),
                                    Map.of("binance", policy, "bybit", policy));
                    var source =
                            new FrozenHttpSource(
                                    root,
                                    budget,
                                    env.getProperty("app.crypto-data.proxy-url", ""));
                    var db =
                            DriverManager.getConnection(
                                    "jdbc:sqlite:" + root.resolve("queue.sqlite3"))) {
                try (var s = db.createStatement()) {
                    s.execute("PRAGMA journal_mode=WAL");
                    s.execute("PRAGMA synchronous=FULL");
                    s.execute("PRAGMA busy_timeout=5000");
                    s.execute(
                            "CREATE TABLE IF NOT EXISTS crypto_tasks(id TEXT PRIMARY KEY,source TEXT,symbol TEXT,instrument TEXT,from_date TEXT,through_date TEXT,phase TEXT,raw TEXT,sha TEXT,observed TEXT,proof TEXT,updated_at TEXT)");
                }
                boolean failuresColumn = false;
                try (var s = db.createStatement();
                        var r = s.executeQuery("PRAGMA table_info(crypto_tasks)")) {
                    while (r.next())
                        if (r.getString("name").equals("source_failures")) failuresColumn = true;
                }
                if (!failuresColumn)
                    try (var s = db.createStatement()) {
                        s.execute(
                                "ALTER TABLE crypto_tasks ADD COLUMN source_failures INT NOT NULL DEFAULT 0");
                    }
                if (!tasks(db, "phase='PUBLISHING'").isEmpty())
                    throw new IllegalStateException("BTC 原发布未核对，禁止自动重发");
                planBounded(db, from, through, YearMonth.now(ZoneOffset.UTC));
                Files.deleteIfExists(root.resolve("stop.request"));
                var retried = new HashSet<String>();
                while (true) {
                    if (Files.exists(root.resolve("stop.request"))) {
                        status(db, budget, "STOPPED", null);
                        return;
                    }
                    var work = tasks(db, "phase IN ('PLANNED','FETCHED')");
                    if (bounded) {
                        // 显式补数只处理整个区间都在请求内的任务。
                        work =
                                work.stream()
                                        .filter(
                                                task ->
                                                        !task.from().isBefore(from)
                                                                && !task.through().isAfter(through))
                                        .toList();
                    }
                    if (retryArchiveGaps && work.isEmpty())
                        work =
                                tasks(db, "phase='FAILED_SOURCE' AND source='BINANCE_DAY'").stream()
                                        .filter(
                                                task ->
                                                        task.from().equals(task.through())
                                                                && !task.from().isBefore(from)
                                                                && !task.through().isAfter(through)
                                                                && task.proof() != null
                                                                && task.proof()
                                                                        .startsWith(
                                                                                "SourceStatusException: 来源 HTTP 404：")
                                                                && !retried.contains(task.id()))
                                        .toList();
                    if (work.isEmpty()) {
                        status(
                                db,
                                budget,
                                tasks(db, "phase!='VERIFIED'").isEmpty()
                                        ? "COMPLETE"
                                        : "COMPLETE_WITH_GAPS",
                                null);
                        return;
                    }
                    var task = work.getFirst();
                    status(db, budget, "WORKING", task.id());
                    FrozenHttpSource.Response response;
                    String proof;
                    if (task.phase().equals("FAILED_SOURCE")) {
                        retried.add(task.id());
                        // 官方日归档未发布时，保留旧失败证据并冻结两份独立的 REST 原件。
                        try {
                            var hourly =
                                    get(
                                            source,
                                            "binance",
                                            BinanceFrozenRestDay.request(
                                                    task.symbol(),
                                                    task.instrument(),
                                                    task.from(),
                                                    "1h"),
                                            task.symbol(),
                                            2 * 1024 * 1024,
                                            budget,
                                            db);
                            var daily =
                                    get(
                                            source,
                                            "binance",
                                            BinanceFrozenRestDay.request(
                                                    task.symbol(),
                                                    task.instrument(),
                                                    task.from(),
                                                    "1d"),
                                            task.symbol(),
                                            2 * 1024 * 1024,
                                            budget,
                                            db);
                            response = hourly;
                            proof =
                                    JSON.writeValueAsString(
                                            Map.of(
                                                    "sourceFormat", BinanceFrozenRestDay.FORMAT,
                                                    "sourceUrl", hourly.sourceUrl(),
                                                    "requestedFrom", task.from().toString(),
                                                    "requestedThrough", task.through().toString(),
                                                    "archiveFailure", task.proof(),
                                                    "nativeDaily",
                                                            Map.of(
                                                                    "raw",
                                                                    daily.path().toString(),
                                                                    "sha256",
                                                                    daily.sha256(),
                                                                    "observedAt",
                                                                    daily.observedAt().toString(),
                                                                    "sourceUrl",
                                                                    daily.sourceUrl())));
                            BinanceFrozenRestDay.read(
                                    root,
                                    Files.readAllBytes(hourly.path()),
                                    hourly.sha256(),
                                    hourly.observedAt(),
                                    task.symbol(),
                                    task.instrument(),
                                    task.from(),
                                    task.through(),
                                    proof);
                        } catch (Exception unavailable) {
                            Path errors = root.resolve("source-errors");
                            Files.createDirectories(errors);
                            Files.write(
                                    errors.resolve(UUID.randomUUID() + ".json"),
                                    JSON.writeValueAsBytes(
                                            Map.of(
                                                    "taskId",
                                                    task.id(),
                                                    "archiveFailure",
                                                    task.proof(),
                                                    "restFailure",
                                                    unavailable.toString())),
                                    StandardOpenOption.CREATE_NEW);
                            status(db, budget, "REST_SOURCE_GAP", task.id());
                            continue;
                        }
                        update(db, task, "FETCHED", response, proof);
                    } else if (task.phase().equals("FETCHED")) {
                        response =
                                new FrozenHttpSource.Response(
                                        Path.of(task.raw()),
                                        task.sha(),
                                        Instant.parse(task.observed()),
                                        "retained",
                                        0);
                        proof = task.proof();
                    } else {
                        try {
                            if (task.source().startsWith("BINANCE")) {
                                String url = binanceUrl(task);
                                var checksum =
                                        get(
                                                source,
                                                "binance",
                                                URI.create(url + ".CHECKSUM"),
                                                task.symbol(),
                                                1024,
                                                budget,
                                                db);
                                String expected =
                                        Files.readString(checksum.path()).trim().split("\\s+")[0];
                                if (!expected.matches("[a-f0-9]{64}"))
                                    throw new IllegalArgumentException("Binance 校验和非法");
                                response =
                                        get(
                                                source,
                                                "binance",
                                                URI.create(url),
                                                task.symbol(),
                                                2 * 1024 * 1024,
                                                budget,
                                                db);
                                if (!expected.equals(response.sha256()))
                                    throw new IllegalStateException("Binance 归档与官方 CHECKSUM 不符");
                                proof =
                                        JSON.writeValueAsString(
                                                Map.of(
                                                        "sourceUrl",
                                                        url,
                                                        "checksumPath",
                                                        checksum.path().toString(),
                                                        "checksumSha256",
                                                        checksum.sha256(),
                                                        "officialArchiveSha256",
                                                        expected));
                            } else {
                                long
                                        start =
                                                task.from()
                                                        .atStartOfDay(ZoneOffset.UTC)
                                                        .toInstant()
                                                        .toEpochMilli(),
                                        end =
                                                task.through()
                                                                .plusDays(1)
                                                                .atStartOfDay(ZoneOffset.UTC)
                                                                .toInstant()
                                                                .toEpochMilli()
                                                        - 1;
                                String url =
                                        "https://api.bybit.com/v5/market/kline?category="
                                                + (task.instrument().equals("SPOT")
                                                        ? "spot"
                                                        : "linear")
                                                + "&symbol="
                                                + task.symbol()
                                                + "&interval=60&limit=1000&start="
                                                + start
                                                + "&end="
                                                + end;
                                response =
                                        get(
                                                source,
                                                "bybit",
                                                URI.create(url),
                                                task.symbol(),
                                                2 * 1024 * 1024,
                                                budget,
                                                db);
                                proof =
                                        JSON.writeValueAsString(
                                                Map.of(
                                                        "sourceUrl",
                                                        url,
                                                        "requestedFrom",
                                                        task.from().toString(),
                                                        "requestedThrough",
                                                        task.through().toString()));
                            }
                        } catch (Exception failure) {
                            update(
                                    db,
                                    task,
                                    "FAILED_SOURCE",
                                    null,
                                    failure.getClass().getSimpleName()
                                            + ": "
                                            + failure.getMessage());
                            status(db, budget, "SOURCE_GAP", task.id());
                            continue;
                        }
                        update(db, task, "FETCHED", response, proof);
                    }
                    if (task.source().equals("BYBIT_MONTH")) {
                        var body = JSON.readTree(Files.readAllBytes(response.path()));
                        int code = body.path("retCode").asInt(-1);
                        if (code != 0) {
                            int failures;
                            try (var q =
                                    db.prepareStatement(
                                            "UPDATE crypto_tasks SET source_failures=source_failures+1 WHERE id=?")) {
                                q.setString(1, task.id());
                                q.executeUpdate();
                            }
                            try (var q =
                                    db.prepareStatement(
                                            "SELECT source_failures FROM crypto_tasks WHERE id=?")) {
                                q.setString(1, task.id());
                                try (var r = q.executeQuery()) {
                                    r.next();
                                    failures = r.getInt(1);
                                }
                            }
                            boolean retry = retryableBybit(code) && failures < 3;
                            var next =
                                    Instant.now()
                                            .plusSeconds(code == 10006 || code == 10018 ? 60 : 10);
                            String requestId =
                                    response.path()
                                            .getFileName()
                                            .toString()
                                            .replaceFirst("\\.response$", "");
                            if (retry)
                                budget.complete(
                                        requestId,
                                        code == 10006 || code == 10018 ? 429 : 503,
                                        (int) Files.size(response.path()),
                                        next);
                            var error =
                                    Map.of(
                                            "httpStatus",
                                            200,
                                            "providerCode",
                                            code,
                                            "attempt",
                                            failures,
                                            "retry",
                                            retry,
                                            "nextAllowed",
                                            next.toString(),
                                            "rawPath",
                                            response.path().toString(),
                                            "sourceSha256",
                                            response.sha256());
                            Path errors = root.resolve("source-errors");
                            Files.createDirectories(errors);
                            Files.write(
                                    errors.resolve(UUID.randomUUID() + ".json"),
                                    JSON.writeValueAsBytes(error),
                                    StandardOpenOption.CREATE_NEW);
                            update(
                                    db,
                                    task,
                                    retry ? "PLANNED" : "FAILED_SOURCE",
                                    response,
                                    JSON.writeValueAsString(error));
                            status(db, budget, retry ? "SOURCE_RETRY" : "SOURCE_GAP", task.id());
                            continue;
                        }
                    }
                    try {
                        byte[] bytes = Files.readAllBytes(response.path());
                        if (!VerifiedMarketDataStore.sha(bytes).equals(response.sha256()))
                            throw new IllegalStateException("BTC 冻结响应摘要变化");
                        // 显式 REST 单日证明须另验原生日线；原归档仍沿官方 CHECKSUM 解析。
                        var rows =
                                task.source().startsWith("BINANCE")
                                        ? BinanceFrozenRestDay.supports(proof)
                                                ? BinanceFrozenRestDay.read(
                                                        root,
                                                        bytes,
                                                        response.sha256(),
                                                        response.observedAt(),
                                                        task.symbol(),
                                                        task.instrument(),
                                                        task.from(),
                                                        task.through(),
                                                        proof)
                                                : CryptoPriceMapper.binance(
                                                        bytes,
                                                        task.symbol(),
                                                        !task.instrument().equals("SPOT"),
                                                        response.sha256(),
                                                        response.observedAt(),
                                                        task.from(),
                                                        task.through(),
                                                        60,
                                                        closures)
                                        : bybit(bytes, task, response);
                        var missing =
                                CryptoPriceMapper.missingHours(rows, task.from(), task.through());
                        var gap =
                                missing.isEmpty()
                                        ? null
                                        : prepareClosureMonth(
                                                task, rows, response, missing, source, budget, db);
                        var all = new ArrayList<>(rows);
                        if (gap == null) all.addAll(CryptoPriceMapper.daily(rows));
                        update(db, task, "PUBLISHING", response, proof);
                        var result =
                                store.publish(
                                        CryptoMarketDataset.BARS,
                                        all,
                                        response.path(),
                                        response.sha256(),
                                        Map.of(
                                                "task",
                                                task.id(),
                                                "sourceProof",
                                                JSON.readTree(proof),
                                                "dailyConstruction",
                                                gap == null
                                                        ? "每个 UTC 日必须有连续 24 根真实小时线；OHLC 和成交量由这些小时线合成"
                                                        : "本次仅发布实际小时记录；经核对的原生日线及官方停市缺口分别发布"));
                        var results = new ArrayList<Object>();
                        results.add(result);
                        if (gap != null) {
                            results.add(
                                    store.publish(
                                            CryptoMarketDataset.BARS,
                                            gap.daily(),
                                            gap.source().path(),
                                            gap.source().sha256(),
                                            Map.of(
                                                    "task",
                                                    task.id(),
                                                    "dailyConstruction",
                                                    "官方原生日线，已与实际小时成交及停市窗口核对",
                                                    "closureProof",
                                                    gap.proof().toString())));
                            results.add(
                                    store.publish(
                                            CryptoMarketDataset.GAPS,
                                            gap.gaps(),
                                            gap.proof(),
                                            VerifiedMarketDataStore.sha(
                                                    Files.readAllBytes(gap.proof())),
                                            Map.of(
                                                    "task",
                                                    task.id(),
                                                    "scope",
                                                    "原归档和 REST 均无记录的官方停市小时；没有生成价格 K 线")));
                        }
                        update(
                                db,
                                task,
                                "VERIFIED",
                                response,
                                JSON.writeValueAsString(
                                        Map.of(
                                                "results",
                                                results,
                                                "sourceProof",
                                                JSON.readTree(proof),
                                                "hourlyRows",
                                                rows.size(),
                                                "dailyRows",
                                                gap == null
                                                        ? all.size() - rows.size()
                                                        : gap.daily().size(),
                                                "closureGapRows",
                                                missing.size())));
                        status(db, budget, "VERIFIED_TASK", task.id());
                    } catch (Exception failed) {
                        status(db, budget, "PUBLICATION_REQUIRES_RECONCILIATION", task.id());
                        throw failed;
                    }
                }
            }
        }
    }

    static boolean retryableBybit(int code) {
        return Set.of(10000, 10006, 10016, 10018).contains(code);
    }

    private record ClosureMonth(
            FrozenHttpSource.Response source,
            List<Map<String, Object>> daily,
            List<Map<String, Object>> gaps,
            Path proof) {}

    private ClosureMonth prepareClosureMonth(
            Task task,
            List<Map<String, Object>> hourly,
            FrozenHttpSource.Response source,
            List<Instant> missing,
            FrozenHttpSource http,
            PersistentMarketApiBudget budget,
            Connection db)
            throws Exception {
        if (!task.source().startsWith("BINANCE"))
            throw new IllegalArgumentException("没有实现此场所的停市核对，禁止补造 K 线");
        Path folder = root.resolve("gap-preparations");
        Files.createDirectories(folder);
        Path proofFile = folder.resolve(task.id() + ".json");
        JsonNode proof;
        if (Files.isRegularFile(proofFile)) proof = JSON.readTree(Files.readAllBytes(proofFile));
        else {
            String dailyUrl = binanceUrl(task).replace("/1h/", "/1d/").replace("-1h-", "-1d-");
            var checksum =
                    get(
                            http,
                            "binance",
                            URI.create(dailyUrl + ".CHECKSUM"),
                            task.symbol(),
                            1024,
                            budget,
                            db);
            String expected = Files.readString(checksum.path()).trim().split("\\s+")[0];
            var daily =
                    get(
                            http,
                            "binance",
                            URI.create(dailyUrl),
                            task.symbol(),
                            2 * 1024 * 1024,
                            budget,
                            db);
            if (!expected.equals(daily.sha256()))
                throw new IllegalArgumentException("停市月份原生日线的官方摘要不符");
            var events = new ArrayList<Map<String, Object>>();
            for (var hour : missing) {
                var closure =
                        closures.stream()
                                .filter(c -> c.containsHour("BINANCE", task.instrument(), hour))
                                .findFirst()
                                .orElseThrow(() -> new IllegalArgumentException("缺口不在已核对官方窗口中"));
                Path evidence =
                        root.resolve(
                                "venue-closure-evidence/"
                                        + VerifiedMarketDataStore.sha(
                                                closure.evidenceUrl()
                                                        .getBytes(StandardCharsets.UTF_8))
                                        + ".json");
                byte[] evidenceBytes = Files.readAllBytes(evidence);
                var fact = JSON.readTree(evidenceBytes);
                if (!fact.path("sourceUrl").asText().equals(closure.evidenceUrl())
                        || !fact.path("exchange").asText().equals(closure.exchange())
                        || !fact.path("instrument").asText().equals(closure.instrument())
                        || !Instant.parse(fact.path("from").asText()).equals(closure.from())
                        || !Instant.parse(fact.path("until").asText()).equals(closure.until()))
                    throw new IllegalArgumentException("停市配置和已核对官方事实不符");
                String url =
                        "https://data-api.binance.vision/api/v3/klines?symbol="
                                + task.symbol()
                                + "&interval=1h&startTime="
                                + hour.toEpochMilli()
                                + "&endTime="
                                + (hour.plusSeconds(3600).toEpochMilli() - 1)
                                + "&limit=2";
                var empty =
                        get(http, "binance", URI.create(url), task.symbol(), 64 * 1024, budget, db);
                var body = JSON.readTree(Files.readAllBytes(empty.path()));
                if (!body.isArray() || !body.isEmpty())
                    throw new IllegalArgumentException("归档缺口在 REST 中存在数据，应先恢复真实来源");
                events.add(
                        Map.of(
                                "hour",
                                hour.toString(),
                                "closureFrom",
                                closure.from().toString(),
                                "closureUntil",
                                closure.until().toString(),
                                "officialUrl",
                                closure.evidenceUrl(),
                                "officialEvidencePath",
                                evidence.toString(),
                                "officialEvidenceSha256",
                                VerifiedMarketDataStore.sha(evidenceBytes),
                                "restEmpty",
                                reference(empty)));
            }
            var nativeRows =
                    CryptoPriceMapper.binance(
                            Files.readAllBytes(daily.path()),
                            task.symbol(),
                            !task.instrument().equals("SPOT"),
                            daily.sha256(),
                            daily.observedAt(),
                            task.from(),
                            task.through(),
                            1440,
                            List.of());
            CryptoPriceMapper.reconcileNativeDaily(hourly, nativeRows);
            Files.write(
                    proofFile,
                    JSON.writeValueAsBytes(
                            Map.of(
                                    "task",
                                    task.id(),
                                    "hourArchive",
                                    reference(source),
                                    "nativeDaily",
                                    reference(daily),
                                    "nativeDailyChecksum",
                                    reference(checksum),
                                    "missingHours",
                                    events,
                                    "observedAt",
                                    Instant.now().truncatedTo(ChronoUnit.MICROS).toString(),
                                    "nativeDailyReconciled",
                                    true)),
                    StandardOpenOption.CREATE_NEW);
            proof = JSON.readTree(Files.readAllBytes(proofFile));
        }
        var original = restore(proof.path("hourArchive"));
        if (!original.sha256().equals(source.sha256())
                || !proof.path("task").asText().equals(task.id()))
            throw new IllegalStateException("停市核对文件不属于当前冻结来源");
        var daily = restore(proof.path("nativeDaily"));
        var checksum = restore(proof.path("nativeDailyChecksum"));
        String dailyUrl = binanceUrl(task).replace("/1h/", "/1d/").replace("-1h-", "-1d-");
        if (!daily.sourceUrl().equals(dailyUrl)
                || !checksum.sourceUrl().equals(dailyUrl + ".CHECKSUM")
                || !Files.readString(checksum.path())
                        .trim()
                        .split("\\s+")[0]
                        .equals(daily.sha256())) throw new IllegalStateException("原生日线地址或官方摘要变化");
        var nativeRows =
                CryptoPriceMapper.binance(
                        Files.readAllBytes(daily.path()),
                        task.symbol(),
                        !task.instrument().equals("SPOT"),
                        daily.sha256(),
                        daily.observedAt(),
                        task.from(),
                        task.through(),
                        1440,
                        List.of());
        CryptoPriceMapper.reconcileNativeDaily(hourly, nativeRows);
        var gaps = new ArrayList<Map<String, Object>>();
        var recorded = new HashSet<Instant>();
        String proofSha = VerifiedMarketDataStore.sha(Files.readAllBytes(proofFile));
        for (var event : proof.path("missingHours")) {
            var hour = Instant.parse(event.path("hour").asText());
            if (!recorded.add(hour)
                    || !missing.contains(hour)
                    || closures.stream()
                            .noneMatch(c -> c.containsHour("BINANCE", task.instrument(), hour)))
                throw new IllegalStateException("停市缺口核对范围变化");
            Path evidence = Path.of(event.path("officialEvidencePath").asText());
            if (!VerifiedMarketDataStore.sha(Files.readAllBytes(evidence))
                    .equals(event.path("officialEvidenceSha256").asText()))
                throw new IllegalStateException("官方事实摘录变化");
            var empty = restore(event.path("restEmpty"));
            var body = JSON.readTree(Files.readAllBytes(empty.path()));
            if (!body.isArray() || !body.isEmpty())
                throw new IllegalStateException("原 REST 空记录证据变化");
            var r = new LinkedHashMap<String, Object>();
            r.put("ts", hour.toString());
            r.put("gap_until", hour.plusSeconds(3600).toString());
            r.put("exchange", "BINANCE");
            r.put("symbol", task.symbol());
            r.put("instrument", task.instrument());
            r.put("interval_minutes", 60);
            r.put("reason", "OFFICIAL_VENUE_CLOSURE");
            r.put("closure_from", event.path("closureFrom").asText());
            r.put("closure_until", event.path("closureUntil").asText());
            r.put("official_url", event.path("officialUrl").asText());
            r.put("official_evidence_sha256", event.path("officialEvidenceSha256").asText());
            r.put("hour_archive_sha256", source.sha256());
            r.put("native_daily_sha256", daily.sha256());
            r.put("rest_empty_sha256", empty.sha256());
            r.put("source_sha256", proofSha);
            r.put("observed_at", proof.path("observedAt").asText());
            gaps.add(r);
        }
        if (recorded.size() != missing.size()) throw new IllegalStateException("停市证据没有覆盖全部缺口");
        return new ClosureMonth(daily, nativeRows, gaps, proofFile);
    }

    private static Map<String, Object> reference(FrozenHttpSource.Response source) {
        return Map.of(
                "rawPath",
                source.path().toString(),
                "sha256",
                source.sha256(),
                "observedAt",
                source.observedAt().toString(),
                "sourceUrl",
                source.sourceUrl(),
                "bytes",
                source.bytes());
    }

    private static FrozenHttpSource.Response restore(JsonNode source) throws Exception {
        Path path = Path.of(source.path("rawPath").asText());
        String sha = source.path("sha256").asText();
        if (!VerifiedMarketDataStore.sha(Files.readAllBytes(path)).equals(sha))
            throw new IllegalStateException("停市核对依赖来源变化");
        return new FrozenHttpSource.Response(
                path,
                sha,
                Instant.parse(source.path("observedAt").asText()),
                source.path("sourceUrl").asText(),
                source.path("bytes").asInt());
    }

    private FrozenHttpSource.Response get(
            FrozenHttpSource source,
            String provider,
            URI uri,
            String symbol,
            int max,
            PersistentMarketApiBudget budget,
            Connection db)
            throws Exception {
        while (true) {
            try {
                return source.get(provider, "public", symbol, uri, Map.of(), max);
            } catch (PersistentMarketApiBudget.Exhausted wait) {
                while (Instant.now().isBefore(wait.nextAllowed)) {
                    status(db, budget, "WAITING_QUOTA", wait.nextAllowed.toString());
                    if (Files.exists(root.resolve("stop.request")))
                        throw new InterruptedException("已收到停止请求");
                    Thread.sleep(
                            Math.max(
                                    1,
                                    Math.min(
                                            10000,
                                            Duration.between(Instant.now(), wait.nextAllowed)
                                                    .toMillis())));
                }
            } catch (FrozenHttpSource.SourceStatusException failure) {
                if (failure.status != 429) throw failure;
            }
        }
    }

    private static List<Map<String, Object>> bybit(
            byte[] bytes, Task task, FrozenHttpSource.Response source) throws Exception {
        var document = JSON.readTree(bytes);
        if (document.path("retCode").asInt(-1) != 0
                || !document.path("result").path("symbol").asText().equals(task.symbol()))
            throw new IllegalArgumentException("Bybit 未返回所请求币对的成功响应");
        String category = task.instrument().equals("SPOT") ? "spot" : "linear";
        if (!document.path("result").path("category").asText().equals(category))
            throw new IllegalArgumentException("Bybit 产品类别不符");
        var output = new ArrayList<Map<String, Object>>();
        var list = document.path("result").path("list");
        if (!list.isArray() || list.size() >= 1000)
            throw new IllegalArgumentException("Bybit 来源为空或达到截断边界");
        for (var c : list) {
            if (c.size() != 7) throw new IllegalArgumentException("Bybit 字段数量不符");
            var values = new ArrayList<String>();
            for (int i = 1; i < 7; i++) values.add(c.get(i).asText());
            output.add(
                    CryptoPriceMapper.row(
                            Instant.ofEpochMilli(Long.parseLong(c.get(0).asText())),
                            "BYBIT",
                            task.symbol(),
                            task.instrument(),
                            60,
                            values,
                            source.sha256(),
                            source.observedAt()));
        }
        CryptoPriceMapper.requireContinuous(output, task.from(), task.through(), 60);
        return output;
    }

    private static String binanceUrl(Task task) {
        String interval = task.source().equals("BINANCE_MONTH") ? "monthly" : "daily",
                path = task.instrument().equals("SPOT") ? "spot" : "futures/um";
        String period =
                interval.equals("monthly")
                        ? YearMonth.from(task.from()).toString()
                        : task.from().toString();
        return "https://data.binance.vision/data/"
                + path
                + "/"
                + interval
                + "/klines/"
                + task.symbol()
                + "/1h/"
                + task.symbol()
                + "-1h-"
                + period
                + ".zip";
    }

    static void plan(Connection db, LocalDate from, LocalDate through) throws Exception {
        plan(db, from, through, YearMonth.now(ZoneOffset.UTC));
    }

    /** 原任务区间保留身份与状态；扩窗只规划未登记日期，不把已抓日归档换成整月重抓。 */
    static void plan(Connection db, LocalDate from, LocalDate through, YearMonth current)
            throws Exception {
        if (!from.equals(from.withDayOfMonth(1)) || through.isBefore(from))
            throw new IllegalArgumentException("BTC 历史从整月第一天开始");
        planBounded(db, from, through, current);
    }

    static void planBounded(Connection db, LocalDate from, LocalDate through, YearMonth current)
            throws Exception {
        if (through.isBefore(from)) throw new IllegalArgumentException("BTC 日期窗口倒置");
        var existing = tasks(db, "1=1");
        for (var task : existing)
            if (!Set.of("BINANCE_MONTH", "BINANCE_DAY", "BYBIT_MONTH").contains(task.source())
                    || task.through().isBefore(task.from()))
                throw new IllegalStateException("BTC 原来源任务类别或日期区间非法");
        for (var month = YearMonth.from(through);
                !month.isBefore(YearMonth.from(from));
                month = month.minusMonths(1))
            for (String symbol : List.of("BTCUSDT", "ETHUSDT"))
                for (String instrument : List.of("SPOT", "USDT_PERPETUAL")) {
                    // 显式窗口可以从月中起步。首月只登记指定日期，保护原任务范围。
                    var start = month.equals(YearMonth.from(from)) ? from : month.atDay(1);
                    var end = month.atEndOfMonth();
                    if (end.isAfter(through)) end = through;
                    for (var window : unplanned(existing, "BYBIT", symbol, instrument, start, end))
                        insert(
                                db,
                                "BYBIT_MONTH",
                                symbol,
                                instrument,
                                window.from(),
                                window.through());
                    for (var window :
                            unplanned(existing, "BINANCE", symbol, instrument, start, end)) {
                        if (month.isBefore(current)
                                && window.from().equals(month.atDay(1))
                                && window.through().equals(month.atEndOfMonth()))
                            insert(
                                    db,
                                    "BINANCE_MONTH",
                                    symbol,
                                    instrument,
                                    window.from(),
                                    window.through());
                        else
                            for (var day = window.from();
                                    !day.isAfter(window.through());
                                    day = day.plusDays(1))
                                insert(db, "BINANCE_DAY", symbol, instrument, day, day);
                    }
                }
    }

    private record Window(LocalDate from, LocalDate through) {}

    /** 按每个实际日期取区间并集的补集；失败、待发及未决任务也占原范围，不能另开任务绕过。 */
    private static List<Window> unplanned(
            List<Task> existing,
            String provider,
            String symbol,
            String instrument,
            LocalDate from,
            LocalDate through) {
        var covered = new HashSet<LocalDate>();
        for (var task : existing) {
            if (!task.source().startsWith(provider)
                    || !task.symbol().equals(symbol)
                    || !task.instrument().equals(instrument)) continue;
            var first = task.from().isBefore(from) ? from : task.from();
            var last = task.through().isAfter(through) ? through : task.through();
            for (var day = first; !day.isAfter(last); day = day.plusDays(1)) covered.add(day);
        }
        var windows = new ArrayList<Window>();
        LocalDate first = null;
        for (var day = from; !day.isAfter(through); day = day.plusDays(1)) {
            if (!covered.contains(day)) {
                if (first == null) first = day;
            } else if (first != null) {
                windows.add(new Window(first, day.minusDays(1)));
                first = null;
            }
        }
        if (first != null) windows.add(new Window(first, through));
        return List.copyOf(windows);
    }

    private static void insert(
            Connection db,
            String source,
            String symbol,
            String instrument,
            LocalDate from,
            LocalDate through)
            throws Exception {
        String id =
                VerifiedMarketDataStore.sha(
                        ("v1|"
                                        + source
                                        + "|"
                                        + symbol
                                        + "|"
                                        + instrument
                                        + "|"
                                        + from
                                        + "|"
                                        + through)
                                .getBytes(StandardCharsets.UTF_8));
        try (var q =
                db.prepareStatement(
                        "INSERT OR IGNORE INTO crypto_tasks(id,source,symbol,instrument,from_date,through_date,phase,updated_at) VALUES(?,?,?,?,?,?,'PLANNED',?)")) {
            q.setString(1, id);
            q.setString(2, source);
            q.setString(3, symbol);
            q.setString(4, instrument);
            q.setString(5, from.toString());
            q.setString(6, through.toString());
            q.setString(7, Instant.now().toString());
            q.executeUpdate();
        }
    }

    private static List<Task> tasks(Connection db, String predicate) throws Exception {
        var tasks = new ArrayList<Task>();
        try (var s = db.createStatement();
                var r =
                        s.executeQuery(
                                "SELECT id,source,symbol,instrument,from_date,through_date,phase,raw,sha,observed,proof FROM crypto_tasks WHERE "
                                        + predicate
                                        + " ORDER BY rowid")) {
            while (r.next())
                tasks.add(
                        new Task(
                                r.getString(1),
                                r.getString(2),
                                r.getString(3),
                                r.getString(4),
                                LocalDate.parse(r.getString(5)),
                                LocalDate.parse(r.getString(6)),
                                r.getString(7),
                                r.getString(8),
                                r.getString(9),
                                r.getString(10),
                                r.getString(11)));
        }
        return tasks;
    }

    private static void update(
            Connection db,
            Task task,
            String phase,
            FrozenHttpSource.Response response,
            String proof)
            throws Exception {
        try (var q =
                db.prepareStatement(
                        "UPDATE crypto_tasks SET phase=?,raw=coalesce(?,raw),sha=coalesce(?,sha),observed=coalesce(?,observed),proof=?,updated_at=? WHERE id=?")) {
            q.setString(1, phase);
            q.setString(2, response == null ? null : response.path().toString());
            q.setString(3, response == null ? null : response.sha256());
            q.setString(4, response == null ? null : response.observedAt().toString());
            q.setString(5, proof);
            q.setString(6, Instant.now().toString());
            q.setString(7, task.id());
            if (q.executeUpdate() != 1) throw new IllegalStateException("BTC 任务缺失");
        }
    }

    private void status(
            Connection db, PersistentMarketApiBudget budget, String phase, String detail)
            throws Exception {
        var counts = new TreeMap<String, Long>();
        try (var s = db.createStatement();
                var r = s.executeQuery("SELECT phase,count() FROM crypto_tasks GROUP BY phase")) {
            while (r.next()) counts.put(r.getString(1), r.getLong(2));
        }
        var card = new LinkedHashMap<String, Object>();
        card.put("phase", phase);
        card.put("detail", detail);
        card.put("pid", ProcessHandle.current().pid());
        card.put("heartbeatAt", Instant.now().toString());
        card.put("tasks", counts);
        card.put("apiBudget", budget.usage());
        if (!AtomicMarketStatus.write(root.resolve("status.json"), JSON.writeValueAsBytes(card)))
            System.err.println("状态页暂被读取占用；正式结果以 SQLite 为准");
        System.out.println(JSON.writeValueAsString(card));
    }
}
