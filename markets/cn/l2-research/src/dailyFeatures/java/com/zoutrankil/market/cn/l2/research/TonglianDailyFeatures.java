package com.zoutrankil.market.cn.l2.research;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.zoutrankil.batch.l2.L2ComputationFingerprint;
import com.zoutrankil.batch.l2.L2DailyFeaturePipeline;
import com.zoutrankil.data.domain.l2.L2DailyFeatureField;
import com.zoutrankil.market.cn.l2.mapper.TonglianFeatureInput;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Executors;

import static com.zoutrankil.market.cn.l2.research.SourceSchema.Table.DEAL;
import static com.zoutrankil.market.cn.l2.research.SourceSchema.Table.ORDER;
import static com.zoutrankil.market.cn.l2.research.SourceSchema.Table.ORDER_RAW;
import static com.zoutrankil.market.cn.l2.research.SourceSchema.Table.SNAPSHOT;

/** 使用已发布的通联 Parquet 日包，计算原 110 列日特征。 */
public final class TonglianDailyFeatures {
    private static final String PARSER_VERSION = "tonglian_parquet_v1";
    private static final String RESULT = "l2_daily_features.jsonl";
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Set<String> FIELDS = new HashSet<>(
            Arrays.stream(L2DailyFeatureField.values()).map(L2DailyFeatureField::fieldName).toList());

    private TonglianDailyFeatures() {}

    record Symbol(String code, String exchange, Map<SourceSchema.Table, Long> rows) {
        String canonical() { return code + "." + exchange; }
        SourceSchema.Table order() { return exchange.equals("SH") ? ORDER : ORDER_RAW; }
        long cost() { return rows.get(DEAL) + rows.get(order()) + rows.get(SNAPSHOT) * 3; }
    }

    record Feature(String symbol, String json, List<String> errors) {}

    record PartStamp(Path path, BasicFileAttributes attributes) {}

    public static void main(String[] args) throws Exception {
        if (args.length < 5) throw new IllegalArgumentException(
                "输入根目录 输出根目录 worker数 日期,日期,... full或sample-摘要 [证券,证券,...]");
        Path input = Publication.scopeDirectory(Path.of(args[0]).toRealPath(), args[4]).toRealPath();
        Path output = Files.createDirectories(Path.of(args[1])).toRealPath();
        if (output.startsWith(input) || input.startsWith(output))
            throw new IllegalArgumentException("输入和输出目录不能嵌套");
        int workers = Integer.parseInt(args[2]);
        if (workers < 1 || workers > 32) throw new IllegalArgumentException("worker 必须为 1 到 32");
        var dates = Arrays.stream(args[3].split(",")).map(LocalDate::parse).distinct().sorted().toList();
        var selection = args.length == 6 ? Set.of(args[5].split(",")) : Set.<String>of();
        if (dates.isEmpty() || args.length > 6 || !selection.isEmpty() && dates.size() != 1)
            throw new IllegalArgumentException("诊断证券只能指定一个日期");
        String fingerprint = fingerprint();
        boolean complete = true;
        try (var lock = FileChannel.open(output.resolve(".features.lock"),
                     StandardOpenOption.CREATE, StandardOpenOption.WRITE);
             var held = lock.tryLock()) {
            if (held == null) throw new IOException("输出目录已有运行");
            for (var date : dates)
                complete &= runDay(input.resolve(date.toString()), output, args[4], date, workers, selection, fingerprint);
        }
        if (!complete) throw new IOException("至少一天存在拒收证券，详见逐日清单及 errors.jsonl");
    }

    private static boolean runDay(Path source, Path output, String scope, LocalDate date,
                                  int workers, Set<String> selection, String fingerprint) throws Exception {
        long start = System.nanoTime();
        var manifest = Publication.read(source, scope, date);
        var symbols = symbols(manifest);
        var selected = symbols.stream().filter(s -> selection.isEmpty() || selection.contains(s.code())).toList();
        if (selected.isEmpty() || !selection.isEmpty() && selected.size() != selection.size())
            throw new IOException("诊断证券未全部出现在来源清单");
        String day = SourceCsv.basicDay(date);
        Path destination = output.resolve(day);
        String manifestHash = Files.readString(source.resolve(Publication.CHECKSUM)).strip();
        if (Files.exists(destination)) {
            var receipt = JSON.readTree(destination.resolve("manifest.json").toFile());
            if (!manifestHash.equals(receipt.path("sourceManifestSha256").asText())
                    || !PARSER_VERSION.equals(receipt.path("parserVersion").asText())
                    || !L2DailyFeaturePipeline.FEATURE_VERSION.equals(receipt.path("featureVersion").asText())
                    || !fingerprint.equals(receipt.path("computeFingerprint").asText())
                    || !receipt.path("status").asText().equals("COMPLETE")
                    || !receipt.path("aggregateSha256").asText().equals(Digests.file(destination.resolve(RESULT))))
                throw new IOException("已有输出与当前来源冲突 " + destination);
            verifyResults(destination.resolve(RESULT), day,
                    selected.stream().map(Symbol::canonical).collect(java.util.stream.Collectors.toSet()));
            System.out.println("REUSED " + date);
            return true;
        }

        // 从已回读验收的冻结分片核对 SHA，随后记录身份，提交前复查。
        var stamps = checkParts(source, manifest, selected, selection.isEmpty());
        double checkSeconds = seconds(start);
        long computeStart = System.nanoTime();
        var results = new TreeMap<String, Feature>();
        var work = selection.isEmpty() ? ranges(selected, workers) : selected.stream().map(List::of).toList();
        try (var pool = Executors.newFixedThreadPool(workers)) {
            var jobs = work.stream().map(range -> pool.submit(() ->
                    compute(source, date, manifest.parts(), range))).toList();
            try {
                for (var job : jobs) {
                    for (var feature : job.get())
                        if (results.put(feature.symbol(), feature) != null)
                            throw new IOException("重复计算证券 " + feature.symbol());
                }
            } catch (Exception | Error failure) {
                jobs.forEach(job -> job.cancel(true));
                throw failure;
            }
        }
        double computeSeconds = seconds(computeStart);
        if (results.size() != selected.size()) throw new IOException("证券结果范围不全");

        Path stage = Files.createTempDirectory(output, ".stage-" + day + "-");
        try {
            var successful = new HashSet<String>();
            var rejected = new ArrayList<String>();
            try (var writer = Files.newBufferedWriter(stage.resolve(RESULT));
                 var errors = Files.newBufferedWriter(stage.resolve("errors.jsonl"))) {
                for (var feature : results.values()) {
                    if (feature.errors().isEmpty()) {
                        successful.add(feature.symbol());
                        writer.write(feature.json());
                        writer.newLine();
                    } else {
                        rejected.add(feature.symbol());
                        errors.write(JSON.writeValueAsString(Map.of(
                                "symbol", feature.symbol(), "errors", feature.errors())));
                        errors.newLine();
                    }
                }
            }
            verifyResults(stage.resolve(RESULT), day, successful);
            checkStable(source, manifestHash, stamps);
            Map<String, Object> receipt = new TreeMap<>();
            receipt.put("status", rejected.isEmpty() ? "COMPLETE" : "PARTIAL");
            receipt.put("date", day);
            receipt.put("sourceScope", scope);
            receipt.put("sourceManifestSha256", manifestHash);
            receipt.put("featureVersion", L2DailyFeaturePipeline.FEATURE_VERSION);
            receipt.put("parserVersion", PARSER_VERSION);
            receipt.put("computeFingerprint", fingerprint);
            receipt.put("selectedSymbols", selection.stream().sorted().toList());
            receipt.put("aggregateSha256", Digests.file(stage.resolve(RESULT)));
            receipt.put("errorsSha256", Digests.file(stage.resolve("errors.jsonl")));
            receipt.put("selected", selected.size());
            receipt.put("success", successful.size());
            receipt.put("failed", rejected.size());
            receipt.put("rejected", rejected);
            receipt.put("workers", workers);
            receipt.put("maxHeapBytes", Runtime.getRuntime().maxMemory());
            receipt.put("verifiedSourceBytes", stamps.stream().mapToLong(s -> s.attributes().size()).sum());
            receipt.put("sourceVerificationSeconds", checkSeconds);
            receipt.put("readAndComputeSeconds", computeSeconds);
            receipt.put("elapsedSeconds", seconds(start));
            JSON.writerWithDefaultPrettyPrinter().writeValue(stage.resolve("manifest.json").toFile(), receipt);
            // 清单与结果一起发布。部分日保留失败证据，不能当成完整日。
            Files.move(stage, destination, StandardCopyOption.ATOMIC_MOVE);
            System.out.println(JSON.writeValueAsString(receipt));
            return rejected.isEmpty();
        } finally {
            if (Files.exists(stage)) {
                for (String name : List.of(RESULT, "errors.jsonl", "manifest.json"))
                    Files.deleteIfExists(stage.resolve(name));
                Files.delete(stage);
            }
        }
    }

    private static List<Symbol> symbols(Publication.Manifest manifest) throws IOException {
        var members = new TreeMap<String, Map<SourceSchema.Table, Long>>();
        for (var member : manifest.members()) {
            var table = SourceSchema.Table.named(member.table());
            var rows = members.computeIfAbsent(member.symbol(), ignored -> new EnumMap<>(SourceSchema.Table.class));
            if (member.rows() < 0 || rows.putIfAbsent(table, member.rows()) != null)
                throw new IOException("重复或无效的证券成员 " + member.id());
        }
        if (members.size() != manifest.coverage().symbols()
                || manifest.members().size() != manifest.coverage().members()
                || !Publication.mappings().equals(manifest.tables()))
            throw new IOException("源表契约或证券范围不符");
        var result = new ArrayList<Symbol>();
        for (var entry : members.entrySet()) {
            String code = entry.getKey();
            if (!code.matches("(00|30|60|68)[0-9]{4}")
                    || entry.getValue().size() != SourceSchema.Table.values().length)
                throw new IOException("未覆盖的证券代码或缺源表 " + code);
            // 这十日源包仅有深主板、创业板、沪主板及科创板。范围外代码须单独确认。
            result.add(new Symbol(code, code.startsWith("6") ? "SH" : "SZ", entry.getValue()));
        }
        return result;
    }

    // 按源行数估计负载，每个连续区间只选一个市场的委托表。
    private static List<List<Symbol>> ranges(List<Symbol> symbols, int workers) {
        long target = Math.max(1, symbols.stream().mapToLong(Symbol::cost).sum() / (workers * 2));
        var ranges = new ArrayList<List<Symbol>>();
        for (int first = 0; first < symbols.size(); ) {
            int end = first + 1;
            long cost = symbols.get(first).cost();
            while (end < symbols.size() && cost < target
                    && symbols.get(end).exchange().equals(symbols.get(first).exchange()))
                cost += symbols.get(end++).cost();
            ranges.add(symbols.subList(first, end));
            first = end;
        }
        return ranges;
    }

    private static List<Feature> compute(Path root, LocalDate date, List<Publication.Part> parts,
                                         List<Symbol> symbols) throws IOException {
        String first = symbols.getFirst().code(), last = symbols.getLast().code();
        var orderTable = symbols.getFirst().order();
        var results = new ArrayList<Feature>();
        try (var deals = new TonglianFeatureParquet(root, date, DEAL, parts, first, last);
             var orders = new TonglianFeatureParquet(root, date, orderTable, parts, first, last);
             var quotes = new TonglianFeatureParquet(root, date, SNAPSHOT, parts, first, last)) {
            for (Symbol s : symbols) {
                var errors = new ArrayList<String>();
                var input = new TonglianFeatureInput(s.canonical(), date);
                deals.read(s.code(), s.rows().get(DEAL), r -> TonglianFeatureParquet.deal(input, r), errors::add);
                orders.read(s.code(), s.rows().get(orderTable), r -> TonglianFeatureParquet.order(input, r), errors::add);
                quotes.read(s.code(), s.rows().get(SNAPSHOT), r -> TonglianFeatureParquet.quote(input, r), errors::add);
                String json = null;
                if (errors.isEmpty()) {
                    var feature = L2DailyFeaturePipeline.compute(input.finish(), PARSER_VERSION);
                    json = JSON.writeValueAsString(L2DailyFeaturePipeline.output(feature));
                }
                results.add(new Feature(s.canonical(), json, errors));
            }
            deals.requireEnd();
            orders.requireEnd();
            quotes.requireEnd();
        }
        System.out.printf("range %s %s..%s count=%d rejected=%d%n", date, first, last,
                results.size(), results.stream().filter(f -> !f.errors().isEmpty()).count());
        return results;
    }

    private static List<PartStamp> checkParts(Path source, Publication.Manifest manifest,
                                              List<Symbol> symbols, boolean full) throws IOException {
        var stamps = new ArrayList<PartStamp>();
        var sequences = new HashMap<String, Integer>();
        for (var part : manifest.parts()) {
            var table = SourceSchema.Table.named(part.table());
            int index = sequences.merge(table.name, 1, Integer::sum);
            if (!Publication.partPath(table, LocalDate.parse(manifest.date()), index).equals(part.path()))
                throw new IOException("分片路径或顺序不符 " + part.path());
            if (!full && symbols.stream().noneMatch(s -> (table == DEAL || table == SNAPSHOT || table == s.order())
                    && part.range().includes(s.code()))) continue;
            Path path = Publication.regular(source, part.path());
            var stamp = attributes(path);
            if (stamp.size() != part.bytes() || !Digests.file(path).equals(part.sha256()))
                throw new IOException("源分片内容与清单不符 " + part.path());
            stamps.add(new PartStamp(path, stamp));
        }
        return stamps;
    }

    private static void checkStable(Path source, String manifestHash, List<PartStamp> stamps)
            throws IOException {
        if (!manifestHash.equals(Digests.file(source.resolve(Publication.MANIFEST)))
                || !manifestHash.equals(Files.readString(source.resolve(Publication.CHECKSUM)).strip()))
            throw new IOException("源清单已变化 " + source);
        for (var stamp : stamps) {
            var before = stamp.attributes();
            var after = attributes(stamp.path());
            if (before.size() != after.size() || !before.lastModifiedTime().equals(after.lastModifiedTime())
                    || !java.util.Objects.equals(before.fileKey(), after.fileKey()))
                throw new IOException("源分片已变化 " + stamp.path());
        }
    }

    private static BasicFileAttributes attributes(Path path) throws IOException {
        return Files.readAttributes(path, BasicFileAttributes.class);
    }

    private static void verifyResults(Path path, String date, Set<String> expected) throws IOException {
        var remaining = new HashSet<>(expected);
        try (var reader = Files.newBufferedReader(path)) {
            for (String line; (line = reader.readLine()) != null; ) {
                var row = JSON.readTree(line);
                if (!remaining.remove(row.path("symbol").asText()) || !date.equals(row.path("ts").asText())
                        || row.size() != FIELDS.size() || !FIELDS.stream().allMatch(row::has)
                        || !PARSER_VERSION.equals(row.path("parser_version").asText())
                        || !L2DailyFeaturePipeline.FEATURE_VERSION.equals(row.path("feature_version").asText()))
                    throw new IOException("日特征回读字段或业务键不符 " + path);
            }
        }
        if (!remaining.isEmpty()) throw new IOException("日特征回读缺证券 " + path);
    }

    // 本地结果只复用同一计算、同一读取代码版本生成的回执。
    private static String fingerprint() throws IOException {
        var digest = Digests.sha256();
        digest.update(L2ComputationFingerprint.computeFingerprint()
                .getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        for (var type : List.of(TonglianDailyFeatures.class, TonglianFeatureParquet.class,
                ParquetData.class, SourceSchema.class)) {
            try (var bytes = type.getResourceAsStream(type.getSimpleName() + ".class")) {
                if (bytes == null) throw new IOException("缺少计算类字节 " + type.getName());
                digest.update(bytes.readAllBytes());
            }
        }
        return Digests.hex(digest.digest());
    }

    private static double seconds(long start) {
        return (System.nanoTime() - start) / 1_000_000_000.0;
    }
}
