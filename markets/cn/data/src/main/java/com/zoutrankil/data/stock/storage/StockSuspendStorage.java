package com.zoutrankil.data.stock.storage;

import com.zoutrankil.data.domain.DatasetDefinition;
import com.zoutrankil.data.domain.stock.market.StockSuspend;
import com.zoutrankil.data.domain.stock.market.StockSuspendDataset;
import com.zoutrankil.data.domain.stock.market.StockSuspendKey;
import com.zoutrankil.data.domain.temporal.TemporalValues;
import com.zoutrankil.data.repository.QuestDbWriteChecks;
import com.zoutrankil.data.repository.StaticTargetIdentity;
import com.zoutrankil.data.stock.domain.StockSuspendState;
import com.zoutrankil.data.stock.domain.StockSuspendState.Identity;
import com.zoutrankil.data.stock.domain.StockSuspendState.Snapshot;
import com.zoutrankil.data.stock.port.StockSuspendTables.Table;
import com.zoutrankil.market.cn.model.CnTradeDateLayout;

import org.springframework.jdbc.core.JdbcTemplate;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.security.MessageDigest;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDate;
import java.util.Collection;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

/** Bounded full-table snapshot used only by D011's scoped, journaled replacement. */
public final class StockSuspendStorage implements Table {
    public static final int MAX_ROWS = 200_000;
    public static final int MAX_BYTES = 32 * 1024 * 1024;
    private final CnTradeDateLayout layout;
    private final JdbcTemplate jdbc;
    private final String table;

    public StockSuspendStorage(JdbcTemplate source, String table) {
        this(source, table, CnTradeDateLayout.LEGACY_V1);
    }

    public StockSuspendStorage(JdbcTemplate source, String table, CnTradeDateLayout layout) {
        this.layout = Objects.requireNonNull(layout);
        DatasetDefinition.identifier(table);
        this.table = table;
        this.jdbc = new JdbcTemplate(Objects.requireNonNull(source).getDataSource());
        // A newly materialized historical stage needs a finite cold-reader allowance.
        this.jdbc.setQueryTimeout(120);
        this.jdbc.setMaxRows(MAX_ROWS + 1);
    }

    public Identity preflight() {
        QuestDbWriteChecks.preflight(jdbc, table, StockSuspendDataset.definition(table, layout));
        var values =
                jdbc.queryForList(
                        "SELECT id,directoryName FROM tables() WHERE table_name=?", table);
        if (values.size() != 1
                || !(values.getFirst().get("id") instanceof Number id)
                || !(values.getFirst().get("directoryName") instanceof String directory))
            throw new IllegalStateException("Exact physical stk_suspend target identity required");
        return new Identity(id.longValue(), directory);
    }

    private long writerTxn() {
        var values = jdbc.queryForList("SELECT writerTxn FROM wal_tables() WHERE name=?", table);
        if (values.size() != 1 || !(values.getFirst().get("writerTxn") instanceof Number txn))
            throw new IllegalStateException("stk_suspend WAL transaction identity unavailable");
        return txn.longValue();
    }

    public Snapshot snapshot() throws Exception {
        Identity before = preflight();
        long txn = writerTxn();
        // 整表快照按原逻辑键在 Java 排序，避免数据库为有限回读先做全表排序。
        String dateColumn = layout.physicalDateColumn("stk_suspend");
        var rows =
                jdbc.query(
                        "SELECT \"ts_code\",\"is_suspended\",cast(\""
                                + dateColumn
                                + "\" AS long) AS timestamp_micros FROM \""
                                + table
                                + "\" LIMIT "
                                + (MAX_ROWS + 1),
                        (rs, rowNum) -> physical(rs, rowNum));
        if (rows.size() > MAX_ROWS)
            throw new IllegalStateException("stk_suspend full snapshot exceeds 200,000 rows");
        var sorted = sortedUnique(rows);
        byte[] canonical = encodeSorted(sorted);
        if (canonical.length > MAX_BYTES)
            throw new IllegalStateException("stk_suspend snapshot exceeds 32 MiB");
        Identity after = preflight();
        if (!before.equals(after) || txn != writerTxn())
            throw new IllegalStateException("stk_suspend changed while snapshot was read");
        return new Snapshot(
                before,
                sorted,
                HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(canonical)),
                canonical.length);
    }

    public static List<StockSuspend> outside(
            List<StockSuspend> rows, LocalDate fromInclusive, LocalDate toExclusive) {
        return StockSuspendState.outside(rows, fromInclusive, toExclusive);
    }

    public static List<StockSuspend> sortedUnique(Collection<StockSuspend> rows) {
        return StockSuspendState.sortedUnique(rows);
    }

    public static byte[] canonical(List<StockSuspend> rows) throws Exception {
        return encodeSorted(sortedUnique(rows));
    }

    private static byte[] encodeSorted(List<StockSuspend> rows) throws Exception {
        var digestInput = new ByteArrayOutputStream();
        try (var data = new DataOutputStream(digestInput)) {
            for (var row : rows) {
                byte[] value = StockSuspendWritePort.CODEC.canonicalBytes(row);
                data.writeInt(value.length);
                data.write(value);
                if (digestInput.size() > MAX_BYTES)
                    throw new IllegalStateException("stk_suspend snapshot exceeds 32 MiB");
            }
        }
        return digestInput.toByteArray();
    }

    private static StockSuspend physical(ResultSet rs, int rowNum) throws SQLException {
        Object raw = rs.getObject("timestamp_micros"), value = rs.getObject("is_suspended");
        if (!(raw instanceof Number micros) || !(value instanceof Number flag))
            throw new SQLException("Physical stk_suspend timestamp and LONG value required");
        try {
            LocalDate date =
                    TemporalValues.CalendarTimestamp.fromStorageEpoch(
                                    micros.longValue(), TemporalValues.EpochUnit.MICROS)
                            .date();
            return new StockSuspend(
                    new StockSuspendKey(rs.getString("ts_code"), date), flag.longValue());
        } catch (RuntimeException invalid) {
            throw new SQLException("Invalid physical stk_suspend row", invalid);
        }
    }

    public static String physicalTargetId(JdbcTemplate jdbc, String table, Identity identity) {
        return StaticTargetIdentity.identify(jdbc, table, identity.id(), identity.directory());
    }
}
