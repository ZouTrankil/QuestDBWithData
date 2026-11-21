package com.zoutrankil.market.cn.l2.research;

import com.fasterxml.jackson.databind.SerializationFeature;

import java.io.IOException;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

public final class L2ResearchMain {
    private static final List<String> SETTINGS =
            List.of(
                    "row-group-mib",
                    "part-mib",
                    "temp-mib",
                    "archive-memory-mib",
                    "codec",
                    "workers",
                    "read-ahead-mib",
                    "range-packed-mib");

    private L2ResearchMain() {}

    public static void main(String[] args) {
        try {
            run(args);
        } catch (Exception e) {
            System.err.println(e.getMessage());
            System.exit(1);
        }
    }

    static void run(String[] args) throws IOException {
        if (args.length == 0 || List.of("--help", "help").contains(args[0])) {
            System.out.println(
                    """
                    inspect --input DIR --from YYYY-MM-DD --to YYYY-MM-DD [--headers N|all] [--symbols 六位代码,...]
                    convert --input DIR --output DIR --from YYYY-MM-DD --to YYYY-MM-DD [--symbols 六位代码,...]
                            [--row-group-mib N] [--part-mib N] [--temp-mib N] [--archive-memory-mib N] [--codec ZSTD|GZIP]
                            [--workers N] [--read-ahead-mib N] [--range-packed-mib N]
                    verify --output DIR --scope full|sample-摘要 --from YYYY-MM-DD --to YYYY-MM-DD [--input DIR] [--workers N]
                    query-single --output DIR --scope 范围 --from YYYY-MM-DD --to YYYY-MM-DD --symbols 六位代码 [--table snapshot]
                    query-window --output DIR --scope 范围 --date YYYY-MM-DD --symbols 六位代码,... --session morning|afternoon
                                 --start HH:mm --end HH:mm --step-ms N --max-lag-ms N
                    两个查询均可设置 --max-rows N。
                    """);
            return;
        }

        var options = parse(args);
        switch (args[0]) {
            case "inspect" -> inspect(options);
            case "convert" -> convert(options);
            case "verify" -> verify(options);
            case "query-single" -> single(options);
            case "query-window" -> window(options);
            default -> throw new IllegalArgumentException("未知命令 " + args[0] + "，可用 --help");
        }
    }

    private static void inspect(Map<String, String> options) throws IOException {
        only(options, "input", "from", "to", "symbols", "headers", "archive-memory-mib");
        var input = Path.of(required(options, "input")).toRealPath();
        var dates = dates(options);
        var archives = SourceArchive.discover(input, dates.getFirst(), dates.getLast());
        var selected = symbols(options);
        var settings = Settings.load(options);
        String requested = options.getOrDefault("headers", "1");
        int headers = requested.equals("all") ? Integer.MAX_VALUE : Integer.parseInt(requested);
        if (headers < 1) throw new IllegalArgumentException("--headers 至少为 1");
        long csv = 0;
        long checked = 0;
        boolean anomalies = false;
        for (var archive : archives.values()) {
            try {
                var result = ArchiveInspection.inspect(archive, settings, headers, selected);
                print(result);
                csv += result.csvMembers();
                checked += result.checkedHeaders();
                anomalies |= !result.anomalies().isEmpty() || !result.missing().isEmpty();
            } catch (IOException e) {
                print(Map.of("archive", archive.path().toString(), "error", e.getMessage()));
                anomalies = true;
            }
        }
        print(
                Map.of(
                        "archives",
                        archives.size(),
                        "csvMembers",
                        csv,
                        "checkedHeaders",
                        checked,
                        "hasAnomalies",
                        anomalies));
        if (anomalies) throw new IOException("盘点发现异常，详见归档报告");
    }

    private static void convert(Map<String, String> options) throws IOException {
        var allowed = new TreeSet<>(SETTINGS);
        allowed.addAll(List.of("input", "output", "from", "to", "symbols"));
        only(options, allowed.toArray(String[]::new));
        var input = Path.of(required(options, "input")).toRealPath();
        var dates = dates(options);
        var archives = SourceArchive.discover(input, dates.getFirst(), dates.getLast());
        var settings = Settings.load(options);
        var output = ArchiveConversion.outputDirectory(input, Path.of(required(options, "output")));
        ArchiveConversion.convert(
                archives, output, symbols(options), settings, L2ResearchMain::print);
    }

    private static void verify(Map<String, String> options) throws IOException {
        only(options, "output", "scope", "from", "to", "input", "workers");
        var dates = dates(options);
        String scope = required(options, "scope");
        var settings = Settings.load(options);
        var root = Publication.scopeDirectory(output(options), scope);
        var published = ResearchQueries.publishedDays(root, dates.getFirst(), dates.getLast());
        var source =
                options.containsKey("input")
                        ? SourceArchive.discover(
                                Path.of(required(options, "input")).toRealPath(),
                                dates.getFirst(),
                                dates.getLast())
                        : null;
        if (source != null) {
            var actual = new TreeSet<LocalDate>();
            for (var day : published) actual.add(LocalDate.parse(day.getFileName().toString()));
            var missing = new TreeSet<>(source.keySet());
            missing.removeAll(actual);
            actual.removeAll(source.keySet());
            if (!missing.isEmpty() || !actual.isEmpty())
                throw new IOException("日期范围与源包不同，缺 " + missing + " 多 " + actual);
        }
        for (var day : published) {
            LocalDate date = LocalDate.parse(day.getFileName().toString());
            long started = System.nanoTime();
            var manifest = Publication.read(day, scope, date);
            if (source != null) Verification.verifySource(day, source.get(date), manifest);
            Verification.verify(day, manifest, settings.workers());
            print(
                    Map.of(
                            "verified",
                            date.toString(),
                            "scope",
                            scope,
                            "coverage",
                            manifest.coverage(),
                            "parts",
                            manifest.parts().size(),
                            "rows",
                            manifest.cost().rows(),
                            "rowGroups",
                            manifest.cost().rowGroups(),
                            "unknownTimes",
                            manifest.members().stream()
                                    .mapToLong(Publication.Member::unknownTimes)
                                    .sum(),
                            "archiveSha256",
                            manifest.archive().sha256(),
                            "seconds",
                            ArchiveConversion.seconds(started),
                            "sourceChecked",
                            source != null));
        }
    }

    private static void single(Map<String, String> options) throws IOException {
        only(options, "output", "scope", "from", "to", "symbols", "table", "max-rows");
        var dates = dates(options);
        var symbols = symbols(options);
        if (symbols.size() != 1) throw new IllegalArgumentException("query-single 需要一个六位证券代码");
        query(
                ResearchQueries.single(
                        output(options),
                        required(options, "scope"),
                        dates.getFirst(),
                        dates.getLast(),
                        SourceSchema.Table.named(options.getOrDefault("table", "snapshot")),
                        symbols.iterator().next(),
                        limit(options)));
    }

    private static void window(Map<String, String> options) throws IOException {
        only(
                options,
                "output",
                "scope",
                "date",
                "symbols",
                "session",
                "start",
                "end",
                "step-ms",
                "max-lag-ms",
                "max-rows");
        var symbols = symbols(options);
        if (symbols.isEmpty()) throw new IllegalArgumentException("query-window 需要证券代码清单");
        query(
                ResearchQueries.window(
                        output(options),
                        required(options, "scope"),
                        LocalDate.parse(required(options, "date")),
                        symbols,
                        required(options, "session"),
                        LocalTime.parse(required(options, "start")),
                        LocalTime.parse(required(options, "end")),
                        Long.parseLong(required(options, "step-ms")),
                        Long.parseLong(required(options, "max-lag-ms")),
                        limit(options)));
    }

    private static Path output(Map<String, String> options) throws IOException {
        return Path.of(required(options, "output")).toRealPath();
    }

    private static int limit(Map<String, String> options) {
        int result = Integer.parseInt(options.getOrDefault("max-rows", "500000"));
        if (result <= 0) throw new IllegalArgumentException("--max-rows 必须大于 0");
        return result;
    }

    private static void query(ResearchQueries.Result result) throws IOException {
        for (var row : result.rows()) print(Map.of("kind", "row", "data", row));
        for (var grid : result.aligned()) print(Map.of("kind", "asof", "data", grid));
        System.err.println(json(result.metrics()));
    }

    private static List<LocalDate> dates(Map<String, String> options) {
        var from = LocalDate.parse(required(options, "from"));
        var to = LocalDate.parse(required(options, "to"));
        if (to.isBefore(from)) throw new IllegalArgumentException("--to 早于 --from");
        return List.of(from, to);
    }

    private static Set<String> symbols(Map<String, String> options) {
        if (!options.containsKey("symbols")) return Set.of();
        var set = new TreeSet<String>();
        for (String symbol : options.get("symbols").split(",", -1)) {
            if (!SourceArchive.isSymbol(symbol))
                throw new IllegalArgumentException("证券代码须为六位数字 " + symbol);
            if (!set.add(symbol)) throw new IllegalArgumentException("重复证券代码 " + symbol);
        }
        return set;
    }

    private static Map<String, String> parse(String[] args) {
        var options = new HashMap<String, String>();
        for (int i = 1; i < args.length; i += 2) {
            String key = args[i];
            if (!key.startsWith("--") || i + 1 >= args.length || args[i + 1].startsWith("--")) {
                throw new IllegalArgumentException("需要 --参数 值，位置 " + key);
            }
            if (options.putIfAbsent(key.substring(2), args[i + 1]) != null) {
                throw new IllegalArgumentException("重复参数 " + key);
            }
        }
        return options;
    }

    private static void only(Map<String, String> options, String... keys) {
        var unknown = new TreeSet<>(options.keySet());
        unknown.removeAll(Arrays.asList(keys));
        if (!unknown.isEmpty()) throw new IllegalArgumentException("未知参数 " + unknown);
    }

    private static String required(Map<String, String> options, String key) {
        var value = options.get(key);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("需要 --" + key);
        return value;
    }

    private static String json(Object value) throws IOException {
        return Publication.JSON
                .writer()
                .without(SerializationFeature.INDENT_OUTPUT)
                .writeValueAsString(value);
    }

    private static void print(Object value) throws IOException {
        System.out.println(json(value));
    }
}
