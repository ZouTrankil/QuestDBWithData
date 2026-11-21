package com.zoutrankil.market.cn.l2.research;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.commons.compress.archivers.sevenz.SevenZArchiveEntry;
import org.apache.commons.compress.archivers.sevenz.SevenZMethod;
import org.apache.commons.compress.archivers.sevenz.SevenZOutputFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;

class L2ResearchTest {
    private static final LocalDate DATE = LocalDate.of(2026, 11, 19);
    private static final String CODE = "000726";
    private static final String SECOND = "600191";
    private static final Set<String> BOTH = Set.of(CODE, SECOND);
    private static final BigDecimal EXACT = new BigDecimal("100.001234567890123456");

    @TempDir Path temp;

    @Test
    void readsRealCsvRecordBoundariesAndRetainsBlankAndMissing() throws Exception {
        var table = SourceSchema.Table.DEAL;
        var input =
                "﻿\""
                        + table.english.getFirst()
                        + "\","
                        + String.join(",", table.english.subList(1, 11))
                        + "\r\n000726,20261119,100000001,9007199254740993,830,0,0,\" \r\n\t\",-1,\r\n";
        try (var reader = csv(input.getBytes(StandardCharsets.UTF_8), table)) {
            assertTrue(reader.header().bom());
            var row = reader.next(CODE, DATE, "20261119");
            assertEquals(1L, reader.number());
            assertEquals(CODE, row.symbol());
            assertEquals(9007199254740993L, row.values()[3]);
            assertEquals(0L, row.values()[6]);
            assertEquals(Map.of(7, " \r\n\t", 9, ""), row.blanks());
            assertNull(row.values()[10]);
            assertEquals(Instant.parse("2026-11-19T02:00:00.001Z").toEpochMilli(), row.eventMs());
            assertNull(reader.next(CODE, DATE, "20261119"));
        }
        String text = String.join(",", table.chinese) + "\n000726,20261119,,1,0,0,0,　,-1,-99,-9\n";
        try (var reader = csv(text.getBytes(Charset.forName("GB18030")), table)) {
            var row = reader.next(CODE, DATE, "20261119");
            assertEquals("GB18030", reader.header().encoding());
            assertNull(row.eventMs());
            assertEquals("　", row.blanks().get(7));
            assertEquals(-99L, row.values()[9]);
            assertEquals(-9L, row.values()[10]);
        }
    }

    @Test
    void locatesBadColumnsAndInvalidTimeDateSymbolOrPrecision() throws Exception {
        var table = SourceSchema.Table.DEAL;
        String prefix = String.join(",", table.english) + "\n";
        var invalid =
                Map.of(
                        "000725,20261119,100000001,1,1,1,1,1,1,1,1", "列 1 SecuCode",
                        "000726,20261120,100000001,1,1,1,1,1,1,1,1", "列 2 TradingDay",
                        "000726,20261119,96000000,1,1,1,1,1,1,1,1", "列 3 DealTime",
                        "000726,20261119,-9,1,1,1,1,1,1,1,1", "列 3 DealTime",
                        "000726,20261119,100000000,9223372036854775808,1,1,1,1,1,1,1", "列 4 DealID",
                        "000726,20261119,100000000,1,1,1,1,0.0000000000000000001,1,1,1",
                                "列 8 Volume");
        for (var entry : invalid.entrySet()) {
            try (var reader =
                    csv((prefix + entry.getKey()).getBytes(StandardCharsets.UTF_8), table)) {
                assertTrue(
                        assertThrows(IOException.class, () -> reader.next(CODE, DATE, "20261119"))
                                .getMessage()
                                .contains("记录 1 " + entry.getValue()));
            }
        }
        byte[] bad =
                (prefix + "000726,20261119,100000000,1,1,1,1,?,-1,-99,-9")
                        .getBytes(StandardCharsets.UTF_8);
        for (int i = 0; i < bad.length; i++) if (bad[i] == '?') bad[i] = (byte) 0xff;
        try (var reader = csv(bad, table)) {
            assertTrue(
                    assertThrows(IOException.class, () -> reader.next(CODE, DATE, "20261119"))
                            .getMessage()
                            .contains("记录 1 列 8 Volume 无法按 UTF-8 解码"));
        }
        var drift = prefix.replace("DealID", "DerivID").getBytes(StandardCharsets.UTF_8);
        assertTrue(
                assertThrows(IOException.class, () -> csv(drift, table))
                        .getMessage()
                        .contains("记录 0 列 4"));
        byte[] undecodable =
                ("\uFEFF" + prefix.replace("DealID", "?")).getBytes(StandardCharsets.UTF_8);
        for (int i = 0; i < undecodable.length; i++)
            if (undecodable[i] == '?') undecodable[i] = (byte) 0xff;
        assertTrue(
                assertThrows(IOException.class, () -> csv(undecodable, table))
                        .getMessage()
                        .contains("记录 0 列 4 表头无法按 UTF-8 解码"));
    }

    @Test
    void verifiesFourTablesAndQueriesAcrossDatesAndParts() throws Exception {
        var in = Files.createDirectory(temp.resolve("in"));
        // 逆序成员迫使试转走一次物化路径，输出仍按裸证券代码排列。
        archive(in, DATE, false, true);
        archive(in, DATE.plusDays(1), false, false);
        var manifest =
                convert(
                        in,
                        BOTH,
                        DATE.plusDays(1),
                        new Settings(1024, 4_096, 1024 * 1024, 256 * 1024, "ZSTD"));
        assertEquals(8, manifest.members().size());
        assertEquals(
                1, manifest.members().stream().mapToLong(Publication.Member::unknownTimes).sum());
        assertTrue(manifest.cost().tempCsvPeakBytes() > 0);
        assertEquals(4, manifest.tables().size());
        var root = root(BOTH).resolve(DATE.toString());
        assertEquals(manifest.parts(), Verification.verify(root, manifest));
        var deals = rows(root, manifest, SourceSchema.Table.DEAL, CODE);
        var cancel = deals.getFirst();
        assertEquals(
                Arrays.asList(831L, 830L, 0L, 0L, new BigDecimal("100.000000000000000000"), -1L),
                Arrays.asList(cancel.row().values()).subList(3, 9));
        assertEquals(
                Arrays.asList(cancel.row().values()), Arrays.asList(deals.get(1).row().values()));
        assertEquals(List.of(1L, 2L, 3L, 4L), deals.stream().map(Stored::number).toList());
        assertEquals(cancel.row().eventMs(), deals.get(1).row().eventMs());
        assertEquals(EXACT, deals.get(2).row().values()[7]);
        assertEquals(Map.of(2, "", 7, " ", 9, ""), deals.get(3).row().blanks());
        assertNull(deals.get(3).row().values()[10]);
        var orders = rows(root, manifest, SourceSchema.Table.ORDER, CODE);
        var rawOrders = rows(root, manifest, SourceSchema.Table.ORDER_RAW, CODE);
        assertEquals(830L, orders.getFirst().row().values()[3]);
        assertEquals(-1L, orders.getFirst().row().values()[5]);
        assertEquals(0L, orders.getFirst().row().values()[6]);
        assertEquals(-99L, orders.getFirst().row().values()[8]);
        assertEquals(2L, rawOrders.getFirst().row().values()[5]);
        assertEquals(10, rawOrders.getFirst().row().values().length);

        var single =
                ResearchQueries.single(
                        output(),
                        Publication.scope(BOTH),
                        DATE,
                        DATE.plusDays(1),
                        SourceSchema.Table.SNAPSHOT,
                        CODE,
                        10_000);
        assertEquals(644, single.rows().size());
        assertEquals(2, single.metrics().dates().size());
        assertTrue(single.metrics().candidateFiles() > 1);
        assertTrue(single.metrics().excludedRowGroups() > 0);
        assertTrue(single.metrics().parquetBytesRead() > 0);
        assertTrue(single.rows().getFirst().eventTs().startsWith("2026-11-19T"));
        var window =
                ResearchQueries.window(
                        output(),
                        Publication.scope(BOTH),
                        DATE,
                        BOTH,
                        "morning",
                        LocalTime.of(10, 0),
                        LocalTime.of(10, 1),
                        30_000,
                        3_000,
                        10_000);
        assertEquals(644, window.rows().size());
        assertEquals(4, window.aligned().size());
        assertEquals(2, window.metrics().gridNulls());
        assertEquals(2, window.aligned().getFirst().recent().sourceRow());
        assertEquals(0L, window.aligned().getFirst().lagMs());
        assertTrue(window.metrics().candidateFiles() > 1);
    }

    @Test
    void leavesInterruptedStagesInvisibleAndRejectsChangedInputsAndDamagedParts() throws Exception {
        var in = Files.createDirectory(temp.resolve("in"));
        Path source = archive(in, DATE, false, false);
        Path scope = Files.createDirectories(root(Set.of()));
        Path orphan = Files.createDirectory(scope.resolve(".stage-" + DATE + "-interrupted"));
        Files.writeString(orphan.resolve("part.parquet"), "partial");
        assertThrows(IOException.class, () -> ResearchQueries.publishedDays(scope, DATE, DATE));
        try {
            Thread.currentThread().interrupt();
            assertThrows(
                    IOException.class, () -> convert(in, Set.of(), DATE, Settings.load(Map.of())));
        } finally {
            Thread.interrupted();
        }
        assertFalse(Files.exists(scope.resolve(DATE.toString())));
        var first = convert(in, Set.of(), DATE, Settings.load(Map.of()));
        var repeated = new ArrayList<Object>();
        ArchiveConversion.convert(
                SourceArchive.discover(in, DATE, DATE),
                output(),
                Set.of(),
                Settings.load(Map.of("row-group-mib", "1")),
                repeated::add);
        assertTrue(repeated.getFirst().toString().contains("REUSED"));
        assertEquals(16 * Settings.MIB, first.settings().rowGroupBytes());
        assertEquals("ZSTD", first.settings().codec());
        var before = Digests.file(scope.resolve(DATE.toString()).resolve(Publication.MANIFEST));
        Files.delete(source);
        archive(in, DATE, false, true);
        assertTrue(
                assertThrows(
                                IOException.class,
                                () -> convert(in, Set.of(), DATE, Settings.load(Map.of())))
                        .getMessage()
                        .contains("已发布归档身份冲突"));
        assertEquals(
                before, Digests.file(scope.resolve(DATE.toString()).resolve(Publication.MANIFEST)));
        Path day = scope.resolve(DATE.toString());
        Path broken = day.resolve(first.parts().getFirst().path());
        byte[] bytes = Files.readAllBytes(broken);
        bytes[bytes.length / 2] ^= 1;
        Files.write(broken, bytes);
        assertTrue(
                assertThrows(IOException.class, () -> Verification.verify(day, first))
                        .getMessage()
                        .contains("分片摘要"));
        assertTrue(Files.exists(orphan));
    }

    @Test
    void reportsMissingTablesAndRejectsUnsafeAndDuplicateMembers() throws Exception {
        var in = Files.createDirectory(temp.resolve("in"));
        Path source = archive(in, DATE, true, false);
        var item = SourceArchive.discover(in, DATE, DATE).get(DATE);
        var report = ArchiveInspection.inspect(item, Settings.load(Map.of()), 2, BOTH);
        assertEquals(
                List.of(new SourceArchive.Gap(SECOND, List.of("order_raw"))), report.missing());
        assertTrue(
                assertThrows(
                                IOException.class,
                                () -> convert(in, BOTH, DATE, Settings.load(Map.of())))
                        .getMessage()
                        .contains("600191, tables=[order_raw]"));
        assertFalse(Files.exists(root(BOTH).resolve(DATE.toString())));
        Files.delete(source);
        try (var seven = new SevenZOutputFile(source.toFile())) {
            entry(seven, "one/000726/逐笔成交.csv", "ignored");
            entry(seven, "two/000726/逐笔成交.csv", "ignored");
            entry(seven, "../000726/逐笔委托.csv", "ignored");
        }
        report = ArchiveInspection.inspect(item, Settings.load(Map.of()), 1, Set.of());
        assertTrue(report.anomalies().stream().anyMatch(value -> value.contains("不安全")));
        assertTrue(report.anomalies().stream().anyMatch(value -> value.contains("重复")));
    }

    @Test
    void estimatesRemainingBytesAndPipelineFromFirstCompleteDay() throws Exception {
        var in = Files.createDirectory(temp.resolve("in"));
        archive(in, DATE, false, false);
        LocalDate second = DATE.plusDays(1);
        archive(in, second, false, false);
        Files.createDirectories(output());
        var reports = new ArrayList<Object>();
        ArchiveConversion.convert(
                SourceArchive.discover(in, DATE, second),
                output(),
                Set.of(),
                Settings.load(Map.of()),
                reports::add);
        assertEquals(3, reports.size());
        var estimate = (Map<?, ?>) reports.get(1);
        assertEquals(DATE.toString(), estimate.get("baselineDate"));
        assertEquals(1, estimate.get("remainingDates"));
        var manifest = Publication.read(root(Set.of()).resolve(second.toString()), "full", second);
        assertEquals(manifest.cost().selectedCsvBytes(), estimate.get("remainingCsvBytes"));
        assertTrue((long) estimate.get("additionalParquetBytes") > 0);
        assertTrue((double) estimate.get("remainingPipelineSeconds") > 0);
    }

    @Test
    void parallelRangesMatchSerialDigestsAndVerifyAgainstOriginalArchive() throws Exception {
        var in = Files.createDirectory(temp.resolve("parallel-in"));
        archive(in, DATE, false, false);
        var inputs = SourceArchive.discover(in, DATE, DATE);
        var serial =
                convert(in, Set.of(), DATE, new Settings(1024, 4096, 1 << 20, 256 << 10, "ZSTD"));
        var target = Files.createDirectory(temp.resolve("parallel-output"));
        var jobs = new ArrayList<Object>();
        var settings = new Settings(1024, 4096, 1 << 20, 256 << 10, "ZSTD", 2, 1 << 20, 1);
        ArchiveConversion.convert(inputs, target, Set.of(), settings, jobs::add);
        var day = Publication.scopeDirectory(target, "full").resolve(DATE.toString());
        var result = Publication.read(day, "full", DATE);
        assertEquals(
                2,
                ((Map<?, ?>) ((Map<?, ?>) jobs.getFirst()).get("performance")).get("workersUsed"));
        assertEquals(serial.members(), result.members());
        assertEquals(serial.cost().rows(), result.cost().rows());
        assertEquals(result.parts(), Verification.verify(day, result, 2));
        Verification.verifySource(day, inputs.get(DATE), result);
        Files.writeString(day.resolve("extra.parquet"), "undeclared");
        assertTrue(
                assertThrows(
                                IOException.class,
                                () -> Verification.verifySource(day, inputs.get(DATE), result))
                        .getMessage()
                        .contains("与发布清单不同"));
    }

    private static SourceCsv csv(byte[] input, SourceSchema.Table table) throws IOException {
        return new SourceCsv(
                new ByteArrayInputStream(input), table, "fixture.7z :: 000726/" + table.filename);
    }

    private static Path archive(Path directory, LocalDate date, boolean missing, boolean reverse)
            throws IOException {
        String day = SourceCsv.basicDay(date);
        Path archive = directory.resolve(day + ".7z");
        try (var seven = new SevenZOutputFile(archive.toFile())) {
            seven.setContentCompression(SevenZMethod.LZMA2);
            for (String symbol : reverse ? List.of(SECOND, CODE) : List.of(CODE, SECOND)) {
                for (var table : SourceSchema.Table.values()) {
                    if (missing && symbol.equals(SECOND) && table == SourceSchema.Table.ORDER_RAW)
                        continue;
                    String root = date.equals(DATE) ? "sinle_csv" : day;
                    entry(
                            seven,
                            root + "/" + symbol + "/" + table.filename,
                            fixture(table, symbol, day));
                }
            }
        }
        return archive;
    }

    private static void entry(SevenZOutputFile archive, String path, String text)
            throws IOException {
        var entry = new SevenZArchiveEntry();
        entry.setName(path);
        archive.putArchiveEntry(entry);
        archive.write(text.getBytes(StandardCharsets.UTF_8));
        archive.closeArchiveEntry();
    }

    private static String fixture(SourceSchema.Table table, String symbol, String day) {
        var text = new StringBuilder(String.join(",", table.chinese)).append('\n');
        String prefix = symbol + "," + day + ",";
        switch (table) {
            case DEAL -> {
                text.append(prefix).append("100000000,831,830,0,0,100,-1,2012,-9\n");
                text.append(prefix).append("100000000,831,830,0,0,100,-1,2012,-9\n");
                text.append(prefix)
                        .append("100000000,9007199254740993,-9,0,1200,")
                        .append(EXACT)
                        .append(",0,-99,-9\n");
                if (symbol.equals(CODE)) text.append(prefix).append(",3,0,0,0, ,1,\n");
            }
            case ORDER -> text.append(prefix).append("100000000,830,-9,-1,0,100,-99,2012,-9\n");
            case ORDER_RAW -> text.append(prefix).append("100000000,830,-9,2,1199,100,2012,-9\n");
            case SNAPSHOT -> {
                for (int i = 0; i < 322; i++) {
                    long time = 100_000_000L + Math.max(0, i - 1);
                    text.append(prefix)
                            .append(time)
                            .append(',')
                            .append(1100 + i)
                            .append(',')
                            .append(i);
                    text.append(",0".repeat(table.columns.size() - 5)).append('\n');
                }
            }
        }
        return text.toString();
    }

    private record Stored(long number, SourceSchema.Row row) {}

    private static List<Stored> rows(
            Path root, Publication.Manifest manifest, SourceSchema.Table table, String symbol)
            throws IOException {
        var result = new ArrayList<Stored>();
        for (var part : manifest.parts()) {
            if (!table.name.equals(part.table())) continue;
            try (var reader = ParquetData.open(root.resolve(part.path()))) {
                for (var pages = reader.readNextRowGroup();
                        pages != null;
                        pages = reader.readNextRowGroup()) {
                    ParquetData.readGroup(
                            pages,
                            ParquetData.schema(table),
                            ParquetData.schema(table),
                            group -> {
                                var row = ParquetData.decode(group, table);
                                if (row.symbol().equals(symbol))
                                    result.add(new Stored(group.getLong(ParquetData.ROW, 0), row));
                            });
                }
            }
        }
        return result;
    }

    private Publication.Manifest convert(
            Path input, Set<String> symbols, LocalDate end, Settings settings) throws IOException {
        Files.createDirectories(output());
        ArchiveConversion.convert(
                SourceArchive.discover(input, DATE, end),
                output(),
                symbols,
                settings,
                ignored -> {});
        return Publication.read(
                root(symbols).resolve(DATE.toString()), Publication.scope(symbols), DATE);
    }

    private Path output() {
        return temp.resolve("published");
    }

    private Path root(Set<String> symbols) throws IOException {
        return Publication.scopeDirectory(output(), Publication.scope(symbols));
    }
}
