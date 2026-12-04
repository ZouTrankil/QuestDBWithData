package com.zoutrankil.data.cli;

import com.zoutrankil.data.domain.temporal.MarketId;
import com.zoutrankil.data.domain.temporal.MarketTime;
import com.zoutrankil.data.l2.application.FormalL2DailyFeaturesIngestion;
import com.zoutrankil.market.cn.time.CnMarketTime;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnNotWebApplication;
import org.springframework.stereotype.Component;

import java.nio.file.Path;
import java.time.LocalDate;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Explicit single-date entrypoints for the native formal L2 owner. */
@Component
@ConditionalOnNotWebApplication
public final class FormalL2DailyCommands implements CliCommandFamily {
    private final MarketTime marketTime;
    private final FormalL2DailyFeaturesIngestion ingestion;

    public FormalL2DailyCommands(FormalL2DailyFeaturesIngestion ingestion) {
        this(ingestion, CnMarketTime.system());
    }

    @Autowired
    public FormalL2DailyCommands(FormalL2DailyFeaturesIngestion ingestion, MarketTime marketTime) {
        this.ingestion = ingestion;
        this.marketTime = Objects.requireNonNull(marketTime).requireMarket(MarketId.CN);
    }

    @Override
    public Set<String> commands() {
        return Set.of(
                "validate-formal-l2-day",
                "ingest-formal-l2-day",
                "ingest-formal-l2-jsonl-day",
                "reconcile-formal-l2-jsonl-day");
    }

    @Override
    public void execute(String command, Map<String, String> options) throws Exception {
        if (command.equals("reconcile-formal-l2-jsonl-day")) {
            Path tonglianRoot = optionalTonglianRoot(options, Set.of("--date", "--source-root", "--run-id"));
            LocalDate day = LocalDate.parse(options.get("--date"));
            var reconciliation =
                    ingestion.reconcileNativeJsonlInDoubt(
                            day,
                            Path.of(options.get("--source-root")),
                            tonglianRoot,
                            options.get("--run-id"),
                            () -> Thread.currentThread().isInterrupted());
            CliOutput.printJson(
                    Map.of(
                            "operation",
                            command,
                            "readOnly",
                            true,
                            "reconciliation",
                            reconciliation),
                    CliOutput.Profile.JOB_DEFINITION,
                    true);
            return;
        }
        if (command.equals("ingest-formal-l2-jsonl-day")) {
            Path tonglianRoot = optionalTonglianRoot(options, Set.of("--date", "--source-root"));
            LocalDate day = LocalDate.parse(options.get("--date"));
            if (day.isAfter(marketTime.today()))
                throw new IllegalArgumentException("Current or historical L2 date required");
            var evidence =
                    ingestion.ingestNativeJsonlAndValidate(
                            day,
                            Path.of(options.get("--source-root")),
                            tonglianRoot,
                            () -> Thread.currentThread().isInterrupted());
            CliOutput.printJson(
                    Map.of(
                            "operation",
                            command,
                            "readOnly",
                            false,
                            "evidence",
                            evidence,
                            "coverageScope",
                            tonglianRoot == null
                                    ? "COMPLETE native parser manifest universe"
                                    : "COMPLETE Tonglian Parquet manifest universe",
                            "factorReady",
                            false),
                    CliOutput.Profile.JOB_DEFINITION,
                    true);
            return;
        }
        if (!commands().contains(command) || !options.keySet().equals(Set.of("--date")))
            throw new IllegalArgumentException("Expected --date YYYY-MM-DD");
        LocalDate day = LocalDate.parse(options.get("--date"));
        if (day.isAfter(marketTime.today()))
            throw new IllegalArgumentException("Current or historical L2 date required");
        boolean write = command.equals("ingest-formal-l2-day");
        var evidence =
                write
                        ? ingestion.ingestAndValidate(
                                day, () -> Thread.currentThread().isInterrupted())
                        : ingestion.validate(day, () -> Thread.currentThread().isInterrupted());
        CliOutput.printJson(
                Map.of(
                        "operation",
                        command,
                        "readOnly",
                        !write,
                        "evidence",
                        evidence,
                        "coverageScope",
                        "selected certified manifest universe",
                        "factorReady",
                        false),
                CliOutput.Profile.JOB_DEFINITION,
                true);
    }

    private static Path optionalTonglianRoot(Map<String, String> options, Set<String> required) {
        String root = options.get("--tonglian-parquet-root");
        var keys = new HashSet<>(options.keySet());
        keys.remove("--tonglian-parquet-root");
        if (!keys.equals(required) || root != null && root.isBlank())
            throw new IllegalArgumentException(
                    "Expected " + required + " with optional --tonglian-parquet-root PATH");
        return root == null ? null : Path.of(root);
    }
}
