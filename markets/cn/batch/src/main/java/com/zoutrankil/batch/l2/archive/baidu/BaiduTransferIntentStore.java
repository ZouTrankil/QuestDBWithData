package com.zoutrankil.batch.l2.archive.baidu;

import org.springframework.jdbc.core.JdbcTemplate;

import java.util.Objects;
import java.util.Optional;

/** Durable intent and unknown-outcome fence for non-transactional Baidu share transfers. */
public final class BaiduTransferIntentStore {
    // INTENT 已登记；UNKNOWN 表示远端结果未决；VERIFIED 表示已核对。
    public enum State {
        INTENT,
        UNKNOWN,
        VERIFIED
    }

    // 日期对应唯一目标和来源身份，重试不能静默换文件。
    public record Intent(
            String date, String remotePath, long sourceFsId, long sourceSizeBytes, State state) {}

    private final JdbcTemplate jdbc;

    public BaiduTransferIntentStore(JdbcTemplate jdbc) {
        this.jdbc = Objects.requireNonNull(jdbc);
    }

    // 登记日期、目标和来源身份；已有意图不允许换输入。
    public Intent reserve(String date, String remotePath, long fsId, long size) {
        jdbc.update(
                "INSERT INTO baidu_transfer_intent(logical_date,remote_path,source_fs_id,source_size_bytes,state) VALUES(?,?,?,?, 'INTENT') ON CONFLICT(logical_date) DO NOTHING",
                date,
                remotePath,
                fsId,
                size);
        Intent existing = get(date).orElseThrow();
        if (!existing.remotePath().equals(remotePath)
                || existing.sourceFsId() != fsId
                || existing.sourceSizeBytes() != size)
            throw new IllegalStateException(
                    "Baidu transfer input changed; explicit archive revision and reconciliation required");
        return existing;
    }

    // 远端调用前将意图置为 UNKNOWN，防止中断后自动重发。
    public void unknown(String date) {
        int n =
                jdbc.update(
                        "UPDATE baidu_transfer_intent SET state='UNKNOWN',updated_at=current_timestamp WHERE logical_date=? AND state='INTENT'",
                        date);
        if (n != 1) throw new IllegalStateException("Baidu transfer intent is not sendable");
    }

    // 确认远端结果后标记 VERIFIED，并允许重复确认。
    public void verified(String date) {
        int n =
                jdbc.update(
                        "UPDATE baidu_transfer_intent SET state='VERIFIED',updated_at=current_timestamp WHERE logical_date=? AND state IN ('INTENT','UNKNOWN')",
                        date);
        if (n != 1 && get(date).filter(i -> i.state() == State.VERIFIED).isEmpty())
            throw new IllegalStateException("Baidu transfer intent is not verifiable");
    }

    // 读取指定日期的原转存意图。
    public Optional<Intent> get(String date) {
        return jdbc
                .query(
                        "SELECT logical_date,remote_path,source_fs_id,source_size_bytes,state FROM baidu_transfer_intent WHERE logical_date=?",
                        (rs, n) ->
                                new Intent(
                                        rs.getString(1),
                                        rs.getString(2),
                                        rs.getLong(3),
                                        rs.getLong(4),
                                        State.valueOf(rs.getString(5))),
                        date)
                .stream()
                .findFirst();
    }
}
