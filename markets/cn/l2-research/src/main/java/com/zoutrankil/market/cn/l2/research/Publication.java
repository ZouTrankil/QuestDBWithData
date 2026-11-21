package com.zoutrankil.market.cn.l2.research;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

final class Publication {
    static final ObjectMapper JSON = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
    static final String MANIFEST = "manifest.json";
    static final String CHECKSUM = "manifest.sha256";

    record Member(
            String id,
            String path,
            String directory,
            String symbol,
            String table,
            SourceCsv.Header header,
            long csvBytes,
            long rows,
            long unknownTimes,
            String sourceSha256,
            String valueSha256) {}

    record Part(
            String path,
            String table,
            long bytes,
            String sha256,
            long rows,
            int rowGroups,
            ParquetData.Range range) {}

    record Mapping(List<SourceSchema.Column> sourceColumns, String parquetSchema) {}

    record Coverage(
            String kind,
            List<String> requestedSymbols,
            int symbols,
            int members,
            int archiveCsvMembers) {}

    record Archive(String name, long bytes, String sha256, long archiveCsvBytes) {}

    record Cost(
            String date,
            String scope,
            long archive7zBytes,
            long selectedCsvBytes,
            long archiveCsvBytes,
            long parquetBytes,
            long rows,
            int parts,
            int rowGroups,
            long tempCsvPeakBytes,
            double totalSeconds,
            double convertSeconds,
            double verifySeconds,
            double tempExtractSeconds,
            double pipelineSeconds,
            Double parquetOverCsv,
            Double csvMiBPerSecond,
            String javaVersion,
            long jvmMaxHeapBytes,
            List<String> jvmArguments) {}

    record Manifest(
            String schemaVersion,
            String scope,
            String date,
            Archive archive,
            Coverage coverage,
            Settings settings,
            Map<String, Mapping> tables,
            List<Member> members,
            List<Part> parts,
            Cost cost) {}

    static String scope(Set<String> symbols) {
        if (symbols.isEmpty()) return "full";
        byte[] sorted =
                String.join(",", new TreeSet<>(symbols)).getBytes(StandardCharsets.US_ASCII);
        return "sample-" + Digests.hex(Digests.sha256().digest(sorted));
    }

    static Path scopeDirectory(Path output, String scope) throws IOException {
        if (!scope.equals("full") && !scope.matches("sample-[0-9a-f]{64}")) {
            throw new IllegalArgumentException("无效范围 " + scope);
        }
        return output.resolve("schema=" + SourceSchema.VERSION).resolve("scope=" + scope);
    }

    static String partPath(SourceSchema.Table table, LocalDate date, int sequence) {
        return "table="
                + table.name
                + "/trade_date="
                + date
                + "/part-%06d.parquet".formatted(sequence);
    }

    static void write(Path directory, Manifest manifest) throws IOException {
        Path path = directory.resolve(MANIFEST);
        JSON.writeValue(path.toFile(), manifest);
        Files.writeString(directory.resolve(CHECKSUM), Digests.file(path) + "\n");
    }

    static Manifest read(Path directory, String scope, LocalDate date) throws IOException {
        Path path = regular(directory, MANIFEST);
        String expected = Files.readString(regular(directory, CHECKSUM)).strip();
        if (!Digests.file(path).equals(expected)) throw new IOException("清单摘要不同 " + path);
        var manifest = JSON.readValue(path.toFile(), Manifest.class);
        if (!SourceSchema.VERSION.equals(manifest.schemaVersion())
                || !scope.equals(manifest.scope())
                || !date.toString().equals(manifest.date()))
            throw new IOException("清单版本/范围/日期不符 " + path);
        var requested = new TreeSet<>(manifest.coverage().requestedSymbols());
        if (!scope.equals(scope(requested))
                || requested.size() != manifest.coverage().requestedSymbols().size()
                || !manifest.coverage()
                        .kind()
                        .equals(scope.equals("full") ? "ARCHIVE_DAY" : "SYMBOL_SAMPLE")) {
            throw new IOException("清单证券范围不符 " + path);
        }
        return manifest;
    }

    static Path regular(Path directory, String name) throws IOException {
        Path path = directory.resolve(name).normalize();
        if (!path.startsWith(directory)
                || !Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)
                || !path.toRealPath().equals(path)) throw new IOException("缺少或不安全的发布文件 " + path);
        return path;
    }

    static Map<String, Mapping> mappings() {
        var mappings = new LinkedHashMap<String, Mapping>();
        Arrays.stream(SourceSchema.Table.values())
                .forEach(
                        table ->
                                mappings.put(
                                        table.name,
                                        new Mapping(
                                                table.columns,
                                                ParquetData.schema(table).toString())));
        return mappings;
    }
}
