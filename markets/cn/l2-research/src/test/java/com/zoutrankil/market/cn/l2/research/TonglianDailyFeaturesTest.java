package com.zoutrankil.market.cn.l2.research;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.zoutrankil.batch.l2.L2DailyFeaturePipeline;
import com.zoutrankil.batch.l2.archive.NewSourceCsvParser;

import org.apache.commons.compress.archivers.sevenz.SevenZArchiveEntry;
import org.apache.commons.compress.archivers.sevenz.SevenZOutputFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.List;
import java.util.Set;

class TonglianDailyFeaturesTest {
    @TempDir Path temp;

    @Test
    void parquetAndCsvHaveIdenticalDailyFieldsExceptParserVersion() throws Exception {
        var date = LocalDate.of(2026, 11, 20);
        var day = SourceCsv.basicDay(date);
        var packageRoot = Files.createDirectory(temp.resolve("packages"));
        var csv = Files.createDirectory(temp.resolve("csv"));
        try (var archive = new SevenZOutputFile(packageRoot.resolve(day + ".7z").toFile())) {
            for (String code : List.of("000001", "600000")) {
                var symbol = Files.createDirectory(csv.resolve(code));
                for (var table : SourceSchema.Table.values()) {
                    String contents = fixture(code, day, table);
                    Files.writeString(symbol.resolve(table.filename), contents);
                    var entry = new SevenZArchiveEntry();
                    entry.setName(day + "/" + code + "/" + table.filename);
                    archive.putArchiveEntry(entry);
                    archive.write(contents.getBytes(StandardCharsets.UTF_8));
                    archive.closeArchiveEntry();
                }
            }
        }
        var research = Files.createDirectory(temp.resolve("research"));
        ArchiveConversion.convert(
                SourceArchive.discover(packageRoot, date, date),
                research,
                Set.of(),
                new Settings(1024, 4096, 1 << 20, 256 << 10, "ZSTD"),
                ignored -> {});
        var result = temp.resolve("features");
        TonglianDailyFeatures.main(
                new String[] {
                    research.toString(), result.toString(), "2", date.toString(), "full"
                });
        var output = Files.readAllLines(result.resolve(day).resolve("l2_daily_features.jsonl"));
        assertEquals(2, output.size());
        for (int i = 0; i < output.size(); i++) {
            var actual = Publication.JSON.readTree(output.get(i));
            String code = i == 0 ? "000001" : "600000";
            String exchange = i == 0 ? "SZ" : "SH";
            var input = NewSourceCsvParser.load(csv, code, exchange, day);
            var expected =
                    L2DailyFeaturePipeline.output(
                            L2DailyFeaturePipeline.compute(input, "tonglian_parquet_v1"));
            assertEquals(110, actual.size());
            assertEquals(
                    Publication.JSON.readTree(Publication.JSON.writeValueAsString(expected)),
                    actual);
        }
    }

    private static String fixture(String code, String day, SourceSchema.Table table) {
        var text = new StringBuilder(String.join(",", table.english)).append('\n');
        String prefix = code + "," + day + ",";
        boolean sh = code.startsWith("6");
        switch (table) {
            case DEAL -> {
                text.append(prefix).append("93000001,9007199254740993,1,2,1001,20.25,0,5,1\n");
                text.append(prefix).append("93000001,4,1,2,1000,10,1,5,2\n");
                if (!sh) text.append(prefix).append("93000002,5,1,0,0,5,-1,5,3\n");
            }
            case ORDER -> text.append(prefix).append("92959000,1,1,0,1000,100,1001,5,1\n");
            case ORDER_RAW -> text.append(prefix).append("92959000,1,1,1,1000,100,5,1\n");
            case SNAPSHOT -> {
                for (int i = 0; i < 180; i++) {
                    text.append(prefix).append(92_959_000 + i).append(",1001,10,10.125");
                    text.append(",1002".repeat(10)).append(",100".repeat(10));
                    text.append(",1000".repeat(10)).append(",200".repeat(10));
                    text.append(",0".repeat(20))
                            .append(",2000,1000,100,100.5,1,1,1001.5,1000.5,1\n");
                }
            }
        }
        return text.toString();
    }
}
