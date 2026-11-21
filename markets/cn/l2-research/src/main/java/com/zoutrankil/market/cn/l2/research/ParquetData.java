package com.zoutrankil.market.cn.l2.research;

import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

final class ParquetData {
    static final String ID = "source_member_id";
    static final String ROW = "source_row";
    static final String TIME = "event_ts";
    static final String SYMBOL = "symbol_raw";
    static final String BLANKS = "source_blanks";
    private static final EnumMap<SourceSchema.Table, MessageType> SCHEMAS =
            new EnumMap<>(SourceSchema.Table.class);

    static {
        for (var table : SourceSchema.Table.values()) {
            var fields = new StringBuilder();
            for (int i = 0; i < table.columns.size(); i++) {
                var column = table.columns.get(i);
                fields.append(i < 2 ? "required " : "optional ");
                fields.append(column.type() == SourceSchema.Kind.INT64 ? "int64 " : "binary ")
                        .append(column.physical());
                switch (column.type()) {
                    case TEXT -> fields.append(" (STRING)");
                    case DECIMAL ->
                            fields.append(" (DECIMAL(")
                                    .append(SourceSchema.PRECISION)
                                    .append(',')
                                    .append(SourceSchema.SCALE)
                                    .append("))");
                    case INT64 -> {}
                }
                fields.append(";\n");
            }
            fields.append(
                    """
                    required binary source_member_id (STRING);
                    required int64 source_row;
                    optional int64 event_ts (TIMESTAMP(MILLIS,true));
                    optional group source_blanks (MAP) {
                        repeated group key_value {
                            required int32 key;
                            required binary value (STRING);
                        }
                    }
                    """);
            SCHEMAS.put(
                    table,
                    MessageTypeParser.parseMessageType(
                            "message tonglian_" + table.name + " {\n" + fields + "}"));
        }
    }

    static MessageType schema(SourceSchema.Table table) {
        return SCHEMAS.get(table);
    }

    // 同一天每张表同时只开一个 writer。分片随证券序连续滚动，大证券可以跨分片。
    static final class Writers implements AutoCloseable {
        private final Path root;
        private final LocalDate date;
        private final Settings settings;
        private final EnumMap<SourceSchema.Table, TableWriter> writers =
                new EnumMap<>(SourceSchema.Table.class);
        private final EnumMap<SourceSchema.Table, List<Path>> paths =
                new EnumMap<>(SourceSchema.Table.class);

        Writers(Path root, LocalDate date, Settings settings) {
            this.root = root;
            this.date = date;
            this.settings = settings;
        }

        void write(SourceArchive.Member member, long number, SourceSchema.Row row)
                throws IOException {
            var writer = writers.computeIfAbsent(member.table(), TableWriter::new);
            writer.write(member.id(), number, row);
        }

        List<Path> paths(SourceSchema.Table table) {
            return paths.getOrDefault(table, List.of());
        }

        @Override
        public void close() throws IOException {
            IOException failure = null;
            for (var writer : writers.values()) {
                try {
                    writer.closePart();
                } catch (IOException e) {
                    if (failure == null) failure = e;
                    else failure.addSuppressed(e);
                }
            }
            if (failure != null) throw failure;
        }

        private final class TableWriter {
            private final SourceSchema.Table table;
            private final SimpleGroupFactory groups;
            private ParquetWriter<Group> writer;
            private int sequence;

            TableWriter(SourceSchema.Table table) {
                this.table = table;
                groups = new SimpleGroupFactory(schema(table));
            }

            void write(String memberId, long number, SourceSchema.Row row) throws IOException {
                if (writer != null && writer.getDataSize() >= settings.partBytes()) closePart();
                if (writer == null) openPart();
                Group group = groups.newGroup();
                for (int i = 0; i < row.values().length; i++) {
                    switch (row.values()[i]) {
                        case null -> {}
                        case Long integer -> group.add(i, integer);
                        case String text -> group.add(i, text);
                        case BigDecimal decimal ->
                                group.add(
                                        i,
                                        Binary.fromConstantByteArray(
                                                decimal.unscaledValue().toByteArray()));
                        default -> throw new IOException("不支持的 Parquet 字段类型");
                    }
                }
                group.append(ID, memberId).append(ROW, number);
                if (row.eventMs() != null) group.append(TIME, row.eventMs());
                if (!row.blanks().isEmpty()) {
                    Group blanks = group.addGroup(BLANKS);
                    row.blanks()
                            .forEach(
                                    (key, value) ->
                                            blanks.addGroup("key_value")
                                                    .append("key", key)
                                                    .append("value", value));
                }
                writer.write(group);
            }

            void openPart() throws IOException {
                Path path = root.resolve(Publication.partPath(table, date, ++sequence));
                Files.createDirectories(path.getParent());
                writer =
                        ExampleParquetWriter.builder(new LocalOutputFile(path))
                                .withConf(new Configuration(false))
                                .withType(schema(table))
                                .withCompressionCodec(settings.compression())
                                .withRowGroupSize(settings.rowGroupBytes())
                                .withPageSize(64 * 1024)
                                .withDictionaryPageSize(64 * 1024)
                                .withStatisticsEnabled(false)
                                .withStatisticsEnabled(SYMBOL, true)
                                .withStatisticsEnabled(TIME, true)
                                .withPageWriteChecksumEnabled(true)
                                .withExtraMetaData(metadata(table, date))
                                .build();
                paths.computeIfAbsent(table, ignored -> new ArrayList<>()).add(path);
            }

            void closePart() throws IOException {
                if (writer != null) {
                    var current = writer;
                    writer = null;
                    current.close();
                }
            }
        }
    }

    static Map<String, String> metadata(SourceSchema.Table table, LocalDate date) {
        return Map.of(
                "source.schema.version",
                SourceSchema.VERSION,
                "source.table",
                table.name,
                "source.date",
                date.toString(),
                "event_ts.semantics",
                "source local clock, Asia/Shanghai");
    }

    static ParquetFileReader open(Path path) throws IOException {
        return ParquetFileReader.open(new LocalInputFile(path), options());
    }

    static ParquetReadOptions options() {
        return ParquetReadOptions.builder().withPageChecksumVerification(true).build();
    }

    static void verifyHeader(ParquetFileReader reader, SourceSchema.Table table, LocalDate date)
            throws IOException {
        var file = reader.getFileMetaData();
        if (!file.getSchema().equals(schema(table))
                || !file.getKeyValueMetaData()
                        .entrySet()
                        .containsAll(metadata(table, date).entrySet())) {
            throw new IOException("Parquet schema 或来源元数据不符 " + reader.getFile());
        }
    }

    static SourceSchema.Row decode(Group group, SourceSchema.Table table) throws IOException {
        var values = new Object[table.columns.size()];
        for (int i = 0; i < values.length; i++) {
            if (group.getFieldRepetitionCount(i) == 0) continue;
            values[i] =
                    switch (table.columns.get(i).type()) {
                        case INT64 -> group.getLong(i, 0);
                        case TEXT -> group.getString(i, 0);
                        case DECIMAL ->
                                new BigDecimal(
                                        new BigInteger(group.getBinary(i, 0).getBytes()),
                                        SourceSchema.SCALE);
                    };
        }
        Map<Integer, String> blanks = Map.of();
        if (group.getFieldRepetitionCount(BLANKS) > 0) {
            Group entries = group.getGroup(BLANKS, 0);
            blanks = new LinkedHashMap<>();
            for (int i = 0; i < entries.getFieldRepetitionCount("key_value"); i++) {
                Group entry = entries.getGroup("key_value", i);
                int key = entry.getInteger("key", 0);
                String text = entry.getString("value", 0);
                if (key < 2
                        || key >= values.length
                        || values[key] != null
                        || !text.isBlank()
                        || blanks.putIfAbsent(key, text) != null)
                    throw new IOException("非法的数值空白映射");
            }
            if (blanks.isEmpty()) throw new IOException("空的 source_blanks 组");
        }
        return new SourceSchema.Row(values, blanks, optionalLong(group, TIME));
    }

    static Long optionalLong(Group group, String name) {
        return group.getFieldRepetitionCount(name) == 0 ? null : group.getLong(name, 0);
    }

    @FunctionalInterface
    interface RowConsumer {
        void accept(Group group) throws IOException;
    }

    static void readGroup(
            PageReadStore pages, MessageType projection, MessageType schema, RowConsumer accept)
            throws IOException {
        try (pages) {
            var columns = new ColumnIOFactory().getColumnIO(projection, schema, true);
            var rows = columns.getRecordReader(pages, new GroupRecordConverter(projection));
            for (long i = 0; i < pages.getRowCount(); i++) {
                if (Thread.currentThread().isInterrupted()) throw new IOException("回读已中断");
                accept.accept(rows.read());
            }
        }
    }

    record Range(
            String minSymbol,
            String maxSymbol,
            Long minEventMs,
            Long maxEventMs,
            long unknownTimes) {
        boolean includes(String symbol) {
            return minSymbol.compareTo(symbol) <= 0 && maxSymbol.compareTo(symbol) >= 0;
        }

        boolean intersects(long from, long to) {
            return minEventMs != null && maxEventMs >= from && minEventMs < to;
        }
    }

    static final class Ranges {
        private String minSymbol;
        private String maxSymbol;
        private Long minTime;
        private Long maxTime;
        private long nulls;

        void add(String symbol, Long eventMs) {
            add(symbol, symbol, eventMs, eventMs, eventMs == null ? 1 : 0);
        }

        void add(Range range) {
            add(
                    range.minSymbol,
                    range.maxSymbol,
                    range.minEventMs,
                    range.maxEventMs,
                    range.unknownTimes);
        }

        private void add(String first, String last, Long earliest, Long latest, long missing) {
            if (minSymbol == null || minSymbol.compareTo(first) > 0) minSymbol = first;
            if (maxSymbol == null || maxSymbol.compareTo(last) < 0) maxSymbol = last;
            if (earliest != null && (minTime == null || earliest < minTime)) minTime = earliest;
            if (latest != null && (maxTime == null || latest > maxTime)) maxTime = latest;
            nulls += missing;
        }

        Range build() {
            return new Range(minSymbol, maxSymbol, minTime, maxTime, nulls);
        }
    }

    static Range footerRange(BlockMetaData block) throws IOException {
        var symbols = statColumn(block, SYMBOL).getStatistics();
        var times = statColumn(block, TIME).getStatistics();
        if (!symbols.hasNonNullValue()
                || !symbols.isNumNullsSet()
                || symbols.getNumNulls() != 0
                || !times.isNumNullsSet()
                || times.getNumNulls() < 0
                || times.getNumNulls() > block.getRowCount()
                || (times.hasNonNullValue() == (times.getNumNulls() == block.getRowCount()))) {
            throw new IOException("行组缺少有效的 symbol_raw/event_ts min/max 或 null 统计");
        }
        String min = ((Binary) symbols.genericGetMin()).toStringUsingUTF8();
        String max = ((Binary) symbols.genericGetMax()).toStringUsingUTF8();
        Long minTime = times.hasNonNullValue() ? (Long) times.genericGetMin() : null;
        Long maxTime = times.hasNonNullValue() ? (Long) times.genericGetMax() : null;
        if (!SourceArchive.isSymbol(min)
                || !SourceArchive.isSymbol(max)
                || min.compareTo(max) > 0
                || (minTime != null && minTime > Objects.requireNonNull(maxTime))) {
            throw new IOException("行组 min/max 范围无效");
        }
        return new Range(min, max, minTime, maxTime, times.getNumNulls());
    }

    private static ColumnChunkMetaData statColumn(BlockMetaData block, String name)
            throws IOException {
        for (var column : block.getColumns()) {
            if (column.getPath().toDotString().equals(name)) return column;
        }
        throw new IOException("Parquet 行组缺少 " + name);
    }
}
