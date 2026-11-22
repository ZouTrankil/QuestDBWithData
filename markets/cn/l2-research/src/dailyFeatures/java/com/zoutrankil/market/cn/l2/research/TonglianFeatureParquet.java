package com.zoutrankil.market.cn.l2.research;

import com.zoutrankil.batch.l2.archive.DfcfCsvParser;
import com.zoutrankil.market.cn.l2.mapper.TonglianFeatureInput;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.io.RecordReader;
import org.apache.parquet.schema.MessageType;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/** 一个 worker 顺序读三个投影流，每次只组装一只证券。 */
final class TonglianFeatureParquet implements AutoCloseable {
    private final SourceSchema.Table table;
    private final LocalDate date;
    private final String day;
    private final String first;
    private final String last;
    private final List<Publication.Part> parts;
    private final Path root;
    private final MessageType projection;
    private int partIndex;
    private int blockIndex;
    private ParquetFileReader reader;
    private PageReadStore pages;
    private RecordReader<Group> rows;
    private long remaining;
    private Group pending;
    private String symbol;

    TonglianFeatureParquet(Path root, LocalDate date, SourceSchema.Table table,
                           List<Publication.Part> parts, String first, String last) {
        this.root = root;
        this.table = table;
        this.date = date;
        day = SourceCsv.basicDay(date);
        this.first = first;
        this.last = last;
        this.parts = parts.stream().filter(p -> p.table().equals(table.name)
                && overlaps(p.range())).toList();
        var schema = ParquetData.schema(table);
        projection = new MessageType(schema.getName(), schema.getFields().stream()
                .filter(t -> needed(t.getName())).toList());
    }

    // 编号、源时钟和单位保留原语义。与特征无关的列块不进解码器。
    private boolean needed(String name) {
        return switch (name) {
            case "db_order_id", "last_price", "biz_index", "deal_num", "total_deal_num",
                    "tick_time_diff", "event_ts", "source_blanks", "source_member_id" -> false;
            default -> !name.startsWith("ask_order_") && !name.startsWith("bid_order_");
        };
    }

    private boolean overlaps(ParquetData.Range range) {
        return range.minSymbol().compareTo(last) <= 0 && range.maxSymbol().compareTo(first) >= 0;
    }

    // 行组统计仅用于裁剪。读取后仍检查证券、日期、顺序和清单行数。
    private void advance() throws IOException {
        for (;;) {
            if (Thread.currentThread().isInterrupted()) throw new IOException("读取已取消");
            if (remaining > 0) {
                remaining--;
                var row = rows.read();
                var code = row.getString(0, 0);
                if (code.compareTo(first) < 0) continue;
                if (code.compareTo(last) > 0) break;
                if (symbol != null && code.compareTo(symbol) < 0)
                    throw new IOException("证券顺序倒退 " + table.name + " " + code);
                pending = row;
                symbol = code;
                return;
            }
            if (pages != null) {
                pages.close();
                pages = null;
                rows = null;
            }
            if (reader == null || blockIndex >= reader.getRowGroups().size()) {
                if (reader != null) reader.close();
                reader = null;
                if (partIndex >= parts.size()) break;
                var part = parts.get(partIndex++);
                reader = ParquetData.open(root.resolve(part.path()));
                ParquetData.verifyHeader(reader, table, date);
                if (reader.getRecordCount() != part.rows() || reader.getRowGroups().size() != part.rowGroups())
                    throw new IOException("分片 footer 与清单不一致 " + part.path());
                reader.setRequestedSchema(projection);
                blockIndex = 0;
            }
            var block = reader.getRowGroups().get(blockIndex++);
            if (!overlaps(ParquetData.footerRange(block))) {
                reader.skipNextRowGroup();
                continue;
            }
            pages = reader.readNextRowGroup();
            remaining = pages.getRowCount();
            var columns = new ColumnIOFactory().getColumnIO(projection, ParquetData.schema(table), true);
            rows = columns.getRecordReader(pages, new GroupRecordConverter(projection));
        }
        pending = null;
    }

    @FunctionalInterface
    interface RowAction {
        void accept(Group row) throws IOException;
    }

    void read(String code, long expected, RowAction action, Consumer<String> rejection) throws IOException {
        // 解析失败仍消费并核对该成员的全部源行，避免污染后续证券边界。
        long count = 0;
        boolean rejected = false;
        if (pending == null && partIndex == 0) advance();
        while (pending != null && symbol.equals(code)) {
            count++;
            if (pending.getLong("source_row", 0) != count || !day.equals(pending.getString(1, 0)))
                throw new IOException("源行号或自然日不符 " + table.name + " " + code + " " + count);
            if (!rejected) {
                try {
                    action.accept(pending);
                } catch (IOException | IllegalArgumentException | ArithmeticException error) {
                    rejected = true;
                    rejection.accept(table.name + " 第 " + count + " 行 " + error.getMessage());
                }
            }
            advance();
        }
        if (count != expected)
            throw new IOException("成员行数不符 " + table.name + " " + code + " " + count + "/" + expected
                    + "，下一个证券 " + (pending == null ? "-" : symbol));
    }

    void requireEnd() throws IOException {
        if (pending != null) throw new IOException("分片中有未消费的证券 " + table.name + " " + symbol);
    }

    static void deal(TonglianFeatureInput target, Group row) throws IOException {
        target.deal(time(row, "deal_time"), id(row, "deal_id"), id(row, "buy_id"), id(row, "sell_id"),
                BigDecimal.valueOf(number(row, "price")), decimal(row, "volume"), id(row, "side"),
                id(row, "channel"));
    }

    static void order(TonglianFeatureInput target, Group row) throws IOException {
        target.order(time(row, "order_time"), id(row, "order_id"),
                Math.toIntExact(number(row, "order_type")), BigDecimal.valueOf(number(row, "price")),
                decimal(row, "volume"), id(row, "channel"));
    }

    static void quote(TonglianFeatureInput target, Group row) throws IOException {
        var levels = new ArrayList<DfcfCsvParser.BookLevel>(10);
        for (int level = 0; level < 10; level++) {
            var names = LEVELS[level];
            levels.add(new DfcfCsvParser.BookLevel(price(row, names[0]), integer(row, names[1]),
                    price(row, names[2]), integer(row, names[3])));
        }
        target.quote(time(row, "tick_time"), price(row, "price"), integer(row, "volume"),
                decimal(row, "turnover"), integer(row, "total_volume"), decimal(row, "total_turnover"),
                integer(row, "total_bid_volume"), integer(row, "total_ask_volume"),
                decimal(row, "weight_bid_price").movePointLeft(2),
                decimal(row, "weight_ask_price").movePointLeft(2), levels);
    }

    private static final String[][] LEVELS = new String[10][4];
    static {
        for (int i = 0; i < 10; i++)
            LEVELS[i] = new String[] {"bid_price_" + (i + 1), "bid_volume_" + (i + 1),
                    "ask_price_" + (i + 1), "ask_volume_" + (i + 1)};
    }

    private static int time(Group row, String field) throws IOException {
        return Math.toIntExact(number(row, field));
    }

    private static String id(Group row, String field) throws IOException {
        return Long.toString(number(row, field));
    }

    private static BigDecimal price(Group row, String field) throws IOException {
        return BigDecimal.valueOf(number(row, field), 2);
    }

    private static BigDecimal integer(Group row, String field) throws IOException {
        return BigDecimal.valueOf(number(row, field));
    }

    private static long number(Group row, String field) throws IOException {
        requireField(row, field);
        return row.getLong(field, 0);
    }

    private static BigDecimal decimal(Group row, String field) throws IOException {
        requireField(row, field);
        return new BigDecimal(new BigInteger(row.getBinary(field, 0).getBytes()), SourceSchema.SCALE);
    }

    private static void requireField(Group row, String field) throws IOException {
        if (row.getFieldRepetitionCount(field) != 1) throw new IOException("缺少特征必填列 " + field);
    }

    @Override
    public void close() throws IOException {
        try {
            if (pages != null) pages.close();
        } finally {
            if (reader != null) reader.close();
        }
    }
}
