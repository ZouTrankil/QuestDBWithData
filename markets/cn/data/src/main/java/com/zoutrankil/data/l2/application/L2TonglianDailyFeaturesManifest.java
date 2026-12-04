package com.zoutrankil.data.l2.application;

import static com.zoutrankil.data.l2.application.L2NativeDailyFeaturesJsonlSource.hashFile;
import static com.zoutrankil.data.l2.application.L2NativeDailyFeaturesJsonlSource.isSha256;
import static com.zoutrankil.data.l2.application.L2NativeDailyFeaturesJsonlSource.requireRegularFileInside;
import static com.zoutrankil.data.l2.application.L2NativeDailyFeaturesJsonlSource.requiredText;
import static com.zoutrankil.data.l2.application.L2NativeDailyFeaturesJsonlSource.sha256;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/** 把已发布的通联日特征绑定到当天完整的 Parquet 来源清单。 */
final class L2TonglianDailyFeaturesManifest {
    static final String READER_VERSION = "java-tonglian-parquet-jsonl-v1";
    private static final long MAX_SOURCE_MANIFEST_BYTES = 64L * 1024 * 1024;
    private static final Set<String> SOURCE_TABLES = Set.of("snapshot", "deal", "order", "order_raw");
    private static final ObjectMapper JSON = new ObjectMapper();

    record Coverage(Set<String> symbols, Map<Path, String> files) {}

    private L2TonglianDailyFeaturesManifest() {}

    static Coverage inspect(Path parquetRoot, Path featureDay, LocalDate day, JsonNode receipt)
            throws Exception {
        String sourceHash = requiredText(receipt, "sourceManifestSha256");
        int expectedCount = requiredInt(receipt, "success");
        if (!day.format(DateTimeFormatter.BASIC_ISO_DATE).equals(requiredText(receipt, "date"))
                || !"COMPLETE".equals(requiredText(receipt, "status"))
                || !"full".equals(requiredText(receipt, "sourceScope"))
                || !"tonglian_parquet_v1".equals(requiredText(receipt, "parserVersion"))
                || !"v1.3".equals(requiredText(receipt, "featureVersion"))
                || !isSha256(requiredText(receipt, "computeFingerprint"))
                || !isSha256(sourceHash)
                || !emptyArray(receipt.path("selectedSymbols"))
                || !emptyArray(receipt.path("rejected"))
                || requiredInt(receipt, "failed") != 0
                || requiredInt(receipt, "selected") != expectedCount
                || expectedCount < 1 || expectedCount > FormalL2DailyFeaturesIngestion.MAX_DAY_ROWS)
            throw new IOException("通联日特征清单必须覆盖完整日期且没有拒收 " + day);

        Path errors = featureDay.resolve("errors.jsonl");
        requireRegularFileInside(featureDay.toRealPath(), errors);
        String errorHash = requiredText(receipt, "errorsSha256");
        if (Files.size(errors) != 0 || !errorHash.equals(hashFile(errors)))
            throw new IOException("通联拒收文件与完整日清单不符 " + day);

        Path root = parquetRoot.toRealPath();
        Path sourceDay = root.resolve("schema=tonglian-v1/scope=full").resolve(day.toString());
        Path sourceManifest = sourceDay.resolve("manifest.json");
        Path checksum = sourceDay.resolve("manifest.sha256");
        requireRegularFileInside(root, sourceManifest);
        requireRegularFileInside(root, checksum);
        if (Files.size(sourceManifest) > MAX_SOURCE_MANIFEST_BYTES || Files.size(checksum) > 128)
            throw new IOException("通联来源清单超出大小限制 " + day);
        byte[] bytes = Files.readAllBytes(sourceManifest);
        byte[] checksumBytes = Files.readAllBytes(checksum);
        if (!sourceHash.equals(sha256(bytes))
                || !sourceHash.equals(new String(checksumBytes, StandardCharsets.US_ASCII).strip()))
            throw new IOException("通联来源清单摘要与日特征清单不符 " + day);
        var source = JSON.readTree(bytes);
        var coverage = source.path("coverage");
        if (!day.toString().equals(requiredText(source, "date"))
                || !"tonglian-v1".equals(requiredText(source, "schemaVersion"))
                || !"full".equals(requiredText(source, "scope"))
                || !"ARCHIVE_DAY".equals(requiredText(coverage, "kind"))
                || !emptyArray(coverage.path("requestedSymbols"))
                || requiredInt(coverage, "symbols") != expectedCount
                || receipt.path("verifiedSourceBytes").asLong(-1) <= 0
                || receipt.path("verifiedSourceBytes").asLong(-1)
                        != source.path("cost").path("parquetBytes").asLong(-1))
            throw new IOException("通联来源覆盖或分片核验记录不符 " + day);

        var symbols = sourceSymbols(source.path("members"), coverage, expectedCount, day);
        return new Coverage(symbols, Map.of(sourceManifest, sourceHash,
                checksum, sha256(checksumBytes), errors, errorHash));
    }

    private static Set<String> sourceSymbols(
            JsonNode members, JsonNode coverage, int count, LocalDate day) throws IOException {
        int expectedMembers = count * SOURCE_TABLES.size();
        if (!members.isArray() || members.size() != expectedMembers
                || requiredInt(coverage, "members") != expectedMembers
                || requiredInt(coverage, "archiveCsvMembers") != expectedMembers)
            throw new IOException("通联来源成员数量不符 " + day);
        var tablesBySymbol = new HashMap<String, Set<String>>();
        for (var member : members) {
            String code = requiredText(member, "symbol");
            String table = requiredText(member, "table");
            // 证券归属沿用计算入口的四类代码前缀。每只证券须有四份来源。
            if (!code.matches("(00|30|60|68)[0-9]{4}") || !SOURCE_TABLES.contains(table)
                    || !tablesBySymbol.computeIfAbsent(code, ignored -> new HashSet<>()).add(table))
                throw new IOException("通联来源成员无效或重复 " + code + " " + table);
        }
        if (tablesBySymbol.size() != count)
            throw new IOException("通联来源证券范围不符 " + day);
        var symbols = new HashSet<String>();
        for (String code : tablesBySymbol.keySet())
            symbols.add(code + (code.startsWith("6") ? ".SH" : ".SZ"));
        return Set.copyOf(symbols);
    }

    private static int requiredInt(JsonNode node, String key) throws IOException {
        JsonNode value = node.path(key);
        if (!value.isIntegralNumber() || !value.canConvertToInt())
            throw new IOException("通联来源清单缺少整数 " + key);
        return value.intValue();
    }

    private static boolean emptyArray(JsonNode value) {
        return value.isArray() && value.isEmpty();
    }
}
