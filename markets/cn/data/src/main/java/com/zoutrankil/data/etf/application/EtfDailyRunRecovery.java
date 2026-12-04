package com.zoutrankil.data.etf.application;

import com.zoutrankil.data.domain.fund.EtfDaily;
import com.zoutrankil.data.domain.fund.EtfDailyKey;
import com.zoutrankil.data.etf.port.EtfDailyTarget;
import com.zoutrankil.data.etf.port.EtfTarget;

import java.nio.file.Path;
import java.util.Map;

/** 正式 ETF 日线的单切片恢复入口。 */
public final class EtfDailyRunRecovery {
    private EtfDailyRunRecovery() {}

    public static Map<String, Object> reconcile(
            Path ledgerPath, String runId, Path writerLog, EtfTarget<EtfDaily, EtfDailyKey> target)
            throws Exception {
        return EtfRunRecovery.reconcile(
                ledgerPath,
                runId,
                writerLog,
                target,
                new EtfRunRecovery.Contract<>(
                        "etf_daily",
                        "etf-daily",
                        (job, version) -> EtfDailySyncJobOwner.definition(version),
                        EtfDailyTarget::writerForFrozenVersion,
                        EtfDailySource::reopen,
                        port -> 0L,
                        EtfDailySource.API_ROW_CAP,
                        false));
    }
}
