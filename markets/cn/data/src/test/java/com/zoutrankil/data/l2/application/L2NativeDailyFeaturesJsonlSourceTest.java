package com.zoutrankil.data.l2.application;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.LocalDate;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class L2NativeDailyFeaturesJsonlSourceTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final LocalDate DAY = LocalDate.of(2026, 9, 24);
    @TempDir Path root;

    @Test
    void rowVersionsMustMatchManifestEvenWhenHashesMatch() throws Exception {
        String row;
        try (var in = getClass().getResourceAsStream("/l2-native-row.json")) {
            row = new String(in.readAllBytes(), StandardCharsets.UTF_8).strip();
        }
        writeDay(row, "dfcf_csv_v1.2", "v1.3");
        assertEquals(1, L2NativeDailyFeaturesJsonlSource.inspect(root, DAY).sourceRows());
        writeDay(row, "another_source_v1", "v1.3");
        assertThrows(IOException.class, () -> L2NativeDailyFeaturesJsonlSource.inspect(root, DAY));
        writeDay(row, "dfcf_csv_v1.2", "v2");
        assertThrows(IOException.class, () -> L2NativeDailyFeaturesJsonlSource.inspect(root, DAY));
    }

    @Test
    void rejectsOutOfRangeGmmRatiosEvenWhenHashesMatch() throws Exception {
        String row;
        try (var in = getClass().getResourceAsStream("/l2-native-row.json")) {
            row = new String(in.readAllBytes(), StandardCharsets.UTF_8).strip();
        }
        var value = (com.fasterxml.jackson.databind.node.ObjectNode) JSON.readTree(row);
        value.put("gmm_main_force_ratio", 10.000280805906515);
        value.put("gmm_hft_ratio", -9.000280805906515);
        writeDay(JSON.writeValueAsString(value), "dfcf_csv_v1.2", "v1.3");
        IOException error = assertThrows(IOException.class, () -> L2NativeDailyFeaturesJsonlSource.inspect(root, DAY));
        assertTrue(error.getMessage().contains("gmm_main_force_ratio"));
    }

    @Test
    void tonglianBindsEveryFeatureKeyToThePublishedParquetManifest() throws Exception {
        var sourceDay = Files.createDirectories(root.resolve("schema=tonglian-v1/scope=full/" + DAY));
        var members = List.of("snapshot", "deal", "order", "order_raw").stream()
                .map(table -> Map.of("symbol", "300001", "table", table))
                .toList();
        byte[] source = JSON.writeValueAsBytes(Map.of(
                "date", DAY.toString(), "schemaVersion", "tonglian-v1", "scope", "full",
                "coverage", Map.of("kind", "ARCHIVE_DAY", "requestedSymbols", List.of(),
                        "symbols", 1, "members", 4, "archiveCsvMembers", 4),
                "cost", Map.of("parquetBytes", 10), "members", members));
        String hash = L2NativeDailyFeaturesJsonlSource.sha256(source);
        Path rawManifest = sourceDay.resolve("manifest.json");
        Files.write(rawManifest, source);
        Files.writeString(sourceDay.resolve("manifest.sha256"), hash + "\n");

        var featureDay = Files.createDirectories(root.resolve("20260924"));
        var aggregate = featureDay.resolve("l2_daily_features.jsonl");
        var receipt = featureDay.resolve("manifest.json");
        var errors = Files.createFile(featureDay.resolve("errors.jsonl"));
        ObjectNode row;
        try (var in = getClass().getResourceAsStream("/l2-native-row.json")) {
            row = (ObjectNode) JSON.readTree(in);
        }
        row.put("symbol", "300001.SZ");
        row.put("parser_version", "tonglian_parquet_v1");
        row.put("feature_version", "v1.3");
        Files.writeString(aggregate, JSON.writeValueAsString(row) + "\n");
        var manifest = JSON.createObjectNode()
                .put("date", "20260924").put("status", "COMPLETE").put("sourceScope", "full")
                .put("parserVersion", "tonglian_parquet_v1").put("featureVersion", "v1.3")
                .put("computeFingerprint", hash).put("sourceManifestSha256", hash)
                .put("success", 1).put("selected", 1).put("failed", 0).put("verifiedSourceBytes", 10)
                .put("errorsSha256", L2NativeDailyFeaturesJsonlSource.hashFile(errors))
                .put("aggregateSha256", L2NativeDailyFeaturesJsonlSource.hashFile(aggregate));
        manifest.putArray("selectedSymbols");
        manifest.putArray("rejected");
        Files.write(receipt, JSON.writeValueAsBytes(manifest));

        var inspected = L2NativeDailyFeaturesJsonlSource.inspect(root, DAY, root);
        assertEquals("300001.SZ", inspected.rows().getFirst().symbol());
        assertEquals("java-tonglian-parquet-jsonl-v1", inspected.readerVersion());

        row.put("symbol", "300002.SZ");
        Files.writeString(aggregate, JSON.writeValueAsString(row) + "\n");
        manifest.put("aggregateSha256", L2NativeDailyFeaturesJsonlSource.hashFile(aggregate));
        Files.write(receipt, JSON.writeValueAsBytes(manifest));
        assertThrows(IOException.class, () -> L2NativeDailyFeaturesJsonlSource.inspect(root, DAY, root));

        Files.writeString(rawManifest, "{}");
        IOException error = assertThrows(
                IOException.class, () -> L2NativeDailyFeaturesJsonlSource.inspect(root, DAY, root));
        assertTrue(error.getMessage().contains("摘要"));
    }

    private void writeDay(String row, String parserVersion, String featureVersion) throws Exception {
        Path day = root.resolve("20260924");
        Files.createDirectories(day);
        String line = row + "\n";
        String hash = HexFormat.of().formatHex(
                MessageDigest.getInstance("SHA-256").digest(line.getBytes(StandardCharsets.UTF_8)));
        Files.writeString(day.resolve("l2_daily_features.jsonl"), line, StandardCharsets.UTF_8);
        var manifest = Map.of(
                "date", "20260924", "status", "COMPLETE", "published", true,
                "parserVersion", parserVersion, "featureVersion", featureVersion,
                "aggregateSha256", hash, "discoveredCanonicalSymbols", 1,
                "counts", Map.of("success", 1, "empty", 0, "failed", 0),
                "selection", Map.of("requestedNotPresent", java.util.List.of()),
                "symbols", java.util.List.of(Map.of("symbol", "159915.SZ", "status", "SUCCESS", "resultSha256", hash)));
        Files.writeString(day.resolve("manifest.json"), JSON.writeValueAsString(manifest), StandardCharsets.UTF_8);
    }
}
