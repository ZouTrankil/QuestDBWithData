package com.zoutrankil.market.cn.l2.research;

import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.io.DelegatingSeekableInputStream;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.SeekableInputStream;
import org.apache.parquet.schema.MessageType;

import java.io.FilterInputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

final class ResearchQueries {
    private static final Set<String> COMMON =
            Set.of(
                    "symbol_raw",
                    "source_trading_day",
                    "event_ts",
                    "source_member_id",
                    "source_row",
                    "price",
                    "volume");
    private static final Comparator<Observation> ORDER =
            Comparator.comparing(
                            Observation::eventEpochMillis,
                            Comparator.nullsLast(Comparator.naturalOrder()))
                    .thenComparing(Observation::sourceMemberId)
                    .thenComparingLong(Observation::sourceRow);

    record Observation(
            String tradeDate,
            String symbolRaw,
            Long sourceTime,
            Long eventEpochMillis,
            String eventTs,
            String sourceMemberId,
            long sourceRow,
            Long price,
            Object volume) {}

    record Aligned(String symbolRaw, String gridTs, Long lagMs, Observation recent) {}

    record Metrics(
            List<String> dates,
            String scope,
            String table,
            List<String> projection,
            int files,
            int candidateFiles,
            int rowGroups,
            int candidateRowGroups,
            int excludedRowGroups,
            long listedFileBytes,
            long projectedChunkBytesEstimate,
            long parquetBytesRead,
            double elapsedSeconds,
            int resultRows,
            int gridRows,
            int gridNulls) {}

    record Result(List<Observation> rows, List<Aligned> aligned, Metrics metrics) {}

    static Result single(
            Path root,
            String scope,
            LocalDate from,
            LocalDate to,
            SourceSchema.Table table,
            String symbol,
            int limit)
            throws IOException {
        long started = System.nanoTime();
        var scan = new Scan(root, scope, table);
        var rows = scan.read(from, to, Set.of(symbol), null, null, limit);
        rows.sort(ORDER);
        return new Result(rows, List.of(), scan.metrics(started, rows.size(), List.of()));
    }

    static Result window(
            Path root,
            String scope,
            LocalDate date,
            Set<String> symbols,
            String session,
            LocalTime from,
            LocalTime to,
            long stepMillis,
            long maxLag,
            int limit)
            throws IOException {
        long started = System.nanoTime();
        LocalTime sessionStart;
        LocalTime sessionEnd;
        switch (session) {
            case "morning" -> {
                sessionStart = LocalTime.of(9, 30);
                sessionEnd = LocalTime.of(11, 30, 0, 1_000_000);
            }
            case "afternoon" -> {
                sessionStart = LocalTime.of(13, 0);
                sessionEnd = LocalTime.of(15, 0, 0, 1_000_000);
            }
            default -> throw new IllegalArgumentException("session 可选 morning 或 afternoon");
        }
        if (from.isBefore(sessionStart)
                || to.isAfter(sessionEnd)
                || !from.isBefore(to)
                || from.getNano() % 1_000_000 != 0
                || to.getNano() % 1_000_000 != 0) {
            throw new IllegalArgumentException("查询窗口须是同一会话内毫秒精度的左闭右开区间");
        }
        long start = millis(date, from);
        long end = millis(date, to);
        if (stepMillis < 1
                || maxLag < 0
                || maxLag > 86_400_000
                || ((end - start - 1) / stepMillis + 1) * symbols.size() > limit) {
            throw new IllegalArgumentException("网格点数或时间参数超出范围");
        }
        var scan = new Scan(root, scope, SourceSchema.Table.SNAPSHOT);
        var scanned =
                scan.read(
                        date,
                        date,
                        symbols,
                        Math.max(millis(date, sessionStart), start - maxLag),
                        end,
                        limit);
        scanned.sort(ORDER);
        var window = scanned.stream().filter(row -> row.eventEpochMillis() >= start).toList();
        var perSymbol = new HashMap<String, List<Observation>>();
        for (var row : scanned)
            perSymbol.computeIfAbsent(row.symbolRaw(), ignored -> new ArrayList<>()).add(row);

        // 每个证券在当日快照表只有一个成员。同毫秒取该成员内最后一行，永不跨证券比较行号。
        var aligned = new ArrayList<Aligned>();
        var indices = new HashMap<String, Integer>();
        var orderedSymbols = new TreeSet<>(symbols);
        for (long grid = start; grid < end; ) {
            for (String symbol : orderedSymbols) {
                List<Observation> history = perSymbol.getOrDefault(symbol, List.of());
                int index = indices.getOrDefault(symbol, 0);
                while (index < history.size() && history.get(index).eventEpochMillis() <= grid)
                    index++;
                indices.put(symbol, index);
                Observation latest = index == 0 ? null : history.get(index - 1);
                Long lag = latest == null ? null : grid - latest.eventEpochMillis();
                if (lag != null && lag > maxLag) {
                    latest = null;
                    lag = null;
                }
                aligned.add(new Aligned(symbol, instant(grid), lag, latest));
            }
            if (stepMillis >= end - grid) break;
            grid += stepMillis;
        }
        return new Result(window, aligned, scan.metrics(started, window.size(), aligned));
    }

    private static long millis(LocalDate date, LocalTime local) {
        return date.atTime(local).atZone(SourceSchema.SHANGHAI).toInstant().toEpochMilli();
    }

    private static String instant(Long millis) {
        return millis == null ? null : Instant.ofEpochMilli(millis).toString();
    }

    private static final class Scan {
        private final Path scopeRoot;
        private final String scope;
        private final SourceSchema.Table table;
        private final MessageType projection;
        private final List<String> fields;
        private final String rawTime;
        private final List<String> dates = new ArrayList<>();
        private int files;
        private int candidateFiles;
        private int rowGroups;
        private int candidateGroups;
        private long listedBytes;
        private long projectedBytes;
        private long inputBytes;

        Scan(Path output, String scope, SourceSchema.Table table) throws IOException {
            scopeRoot = Publication.scopeDirectory(output, scope);
            this.scope = scope;
            this.table = table;
            rawTime = table.columns.get(2).physical();
            var columns =
                    ParquetData.schema(table).getFields().stream()
                            .filter(
                                    field ->
                                            field.getName().equals(rawTime)
                                                    || COMMON.contains(field.getName()))
                            .toList();
            projection = new MessageType("research_projection", columns);
            fields = columns.stream().map(field -> field.getName()).toList();
        }

        ArrayList<Observation> read(
                LocalDate from, LocalDate to, Set<String> symbols, Long start, Long end, int limit)
                throws IOException {
            var rows = new ArrayList<Observation>();
            for (Path partition : publishedDays(scopeRoot, from, to)) {
                var date = LocalDate.parse(partition.getFileName().toString());
                dates.add(date.toString());
                var manifest = Publication.read(partition, scope, date);
                int sequence = 0;
                for (var part : manifest.parts()) {
                    if (!table.name.equals(part.table())) continue;
                    if (!Publication.partPath(table, date, ++sequence).equals(part.path())) {
                        throw new IOException("分片路径或顺序不符 " + part.path());
                    }
                    Path path = Publication.regular(partition, part.path());
                    if (Files.size(path) != part.bytes())
                        throw new IOException("分片大小与清单不同 " + path);
                    files++;
                    listedBytes += part.bytes();
                    readPart(path, date, part, symbols, start, end, limit, rows);
                }
            }
            return rows;
        }

        private void readPart(
                Path path,
                LocalDate date,
                Publication.Part part,
                Set<String> symbols,
                Long start,
                Long end,
                int limit,
                ArrayList<Observation> rows)
                throws IOException {
            var counting = new CountingInput(path);
            String sourceDay = SourceCsv.basicDay(date);
            try (var reader = ParquetFileReader.open(counting, ParquetData.options())) {
                ParquetData.verifyHeader(reader, table, date);
                var footer = reader.getRowGroups();
                if (footer.size() != part.rowGroups()) throw new IOException("清单行组数不符 " + path);
                reader.setRequestedSchema(projection);
                var ranges = new ParquetData.Ranges();
                boolean candidateFile = false;
                long rowCount = 0;
                for (int i = 0; i < footer.size(); i++) {
                    var block = footer.get(i);
                    var range = ParquetData.footerRange(block);
                    ranges.add(range);
                    rowCount += block.getRowCount();
                    rowGroups++;
                    if (symbols.stream().noneMatch(range::includes)
                            || (start != null && !range.intersects(start, end))) continue;
                    candidateFile = true;
                    candidateGroups++;
                    projectedBytes +=
                            block.getColumns().stream()
                                    .filter(
                                            column ->
                                                    fields.contains(column.getPath().toDotString()))
                                    .mapToLong(column -> column.getTotalSize())
                                    .sum();
                    var pages = reader.readRowGroup(i);
                    if (pages == null) throw new IOException("缺少候选行组 " + i + " " + path);
                    ParquetData.readGroup(
                            pages,
                            projection,
                            ParquetData.schema(table),
                            group -> {
                                String symbol = group.getString(ParquetData.SYMBOL, 0);
                                Long time = ParquetData.optionalLong(group, ParquetData.TIME);
                                if (!symbols.contains(symbol)
                                        || (start != null
                                                && (time == null || time < start || time >= end)))
                                    return;
                                if (rows.size() >= limit)
                                    throw new IOException("结果超过 --max-rows " + limit);
                                if (!sourceDay.equals(group.getString("source_trading_day", 0))) {
                                    throw new IOException("源自然日与清单日期不同 " + path);
                                }
                                Object volume =
                                        table == SourceSchema.Table.SNAPSHOT
                                                ? ParquetData.optionalLong(group, "volume")
                                                : group.getFieldRepetitionCount("volume") == 0
                                                        ? null
                                                        : new BigDecimal(
                                                                new BigInteger(
                                                                        group.getBinary("volume", 0)
                                                                                .getBytes()),
                                                                SourceSchema.SCALE);
                                rows.add(
                                        new Observation(
                                                date.toString(),
                                                symbol,
                                                ParquetData.optionalLong(group, rawTime),
                                                time,
                                                instant(time),
                                                group.getString(ParquetData.ID, 0),
                                                group.getLong(ParquetData.ROW, 0),
                                                ParquetData.optionalLong(group, "price"),
                                                volume));
                            });
                }
                if (candidateFile) candidateFiles++;
                if (rowCount != part.rows() || !ranges.build().equals(part.range())) {
                    throw new IOException("清单分片统计与 footer 不符 " + path);
                }
            }
            inputBytes += counting.bytes;
        }

        Metrics metrics(long started, int rows, List<Aligned> aligned) {
            return new Metrics(
                    List.copyOf(dates),
                    scope,
                    table.name,
                    fields,
                    files,
                    candidateFiles,
                    rowGroups,
                    candidateGroups,
                    rowGroups - candidateGroups,
                    listedBytes,
                    projectedBytes,
                    inputBytes,
                    ArchiveConversion.seconds(started),
                    rows,
                    aligned.size(),
                    (int) aligned.stream().filter(row -> row.recent() == null).count());
        }
    }

    static List<Path> publishedDays(Path root, LocalDate from, LocalDate to) throws IOException {
        if (!Files.isDirectory(root)) throw new IOException("找不到发布范围 " + root);
        try (var paths = Files.list(root)) {
            var result =
                    paths.filter(
                                    path ->
                                            path.getFileName()
                                                    .toString()
                                                    .matches("[0-9]{4}-[0-9]{2}-[0-9]{2}"))
                            .filter(
                                    path -> {
                                        LocalDate date =
                                                LocalDate.parse(path.getFileName().toString());
                                        return !date.isBefore(from) && !date.isAfter(to);
                                    })
                            .sorted()
                            .toList();
            if (result.isEmpty()) throw new IOException("日期范围内没有已发布结果 " + from + " 至 " + to);
            return result;
        }
    }

    // 统计 Parquet 库从文件流取得的字节。包含 footer、投影和重读，受系统缓存影响。
    private static final class CountingInput implements InputFile {
        private final LocalInputFile file;
        long bytes;

        CountingInput(Path path) {
            file = new LocalInputFile(path);
        }

        @Override
        public long getLength() throws IOException {
            return file.getLength();
        }

        @Override
        public SeekableInputStream newStream() throws IOException {
            var original = file.newStream();
            var counted =
                    new FilterInputStream(original) {
                        @Override
                        public int read() throws IOException {
                            int value = in.read();
                            if (value != -1) bytes++;
                            return value;
                        }

                        @Override
                        public int read(byte[] buffer, int offset, int length) throws IOException {
                            int size = in.read(buffer, offset, length);
                            if (size > 0) bytes += size;
                            return size;
                        }
                    };
            return new DelegatingSeekableInputStream(counted) {
                @Override
                public long getPos() throws IOException {
                    return original.getPos();
                }

                @Override
                public void seek(long position) throws IOException {
                    original.seek(position);
                }
            };
        }
    }
}
