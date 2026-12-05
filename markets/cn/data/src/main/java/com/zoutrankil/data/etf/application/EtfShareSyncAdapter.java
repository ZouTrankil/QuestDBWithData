package com.zoutrankil.data.etf.application;

import com.zoutrankil.data.domain.JobDefinitionJson;
import com.zoutrankil.data.domain.SyncJobDefinition.FrozenRequest;
import com.zoutrankil.data.domain.SyncJobDefinition.Mode;
import com.zoutrankil.data.domain.fund.EtfShare;
import com.zoutrankil.data.domain.fund.EtfShareDataset;
import com.zoutrankil.data.domain.fund.EtfShareKey;
import com.zoutrankil.data.etf.port.EtfShareWriteSession;
import com.zoutrankil.data.etf.port.EtfWriteSession;
import com.zoutrankil.data.service.SyncJobRunner;
import com.zoutrankil.data.service.VerifiedBatchExecutor;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.function.BooleanSupplier;

/** 按冻结交易日和作业范围采集份额，保存逐日回执。 */
public final class EtfShareSyncAdapter implements SyncJobRunner.Adapter<EtfShare, EtfShareKey> {
    private final EtfShareSource source;
    private final EtfShareTradingDates tradingDates;
    private final EtfWriteSession<EtfShare, EtfShareKey> port;
    private final Path evidenceRoot;

    public EtfShareSyncAdapter(
            EtfShareSource source,
            EtfShareTradingDates tradingDates,
            EtfWriteSession<EtfShare, EtfShareKey> port,
            Path evidenceRoot) {
        this.source = Objects.requireNonNull(source);
        this.tradingDates = Objects.requireNonNull(tradingDates);
        this.port = Objects.requireNonNull(port);
        this.evidenceRoot = evidenceRoot.toAbsolutePath().normalize();
    }

    public static String encodeTradeDates(List<LocalDate> dates) {
        if (dates == null
                || dates.size() > EtfShareSyncJobOwner.MAX_WINDOW_DAYS
                || dates.stream().distinct().count() != dates.size()
                || !dates.equals(dates.stream().sorted().toList()))
            throw new IllegalArgumentException("Unique ascending bounded etf_share dates required");
        String encoded =
                dates.isEmpty()
                        ? "NONE"
                        : String.join(
                                ",",
                                dates.stream()
                                        .map(date -> date.format(DateTimeFormatter.BASIC_ISO_DATE))
                                        .toList());
        if (encoded.length() > 4000)
            throw new IllegalArgumentException(
                    "etf_share frozen date list exceeds 4000 characters");
        return encoded;
    }

    public static List<LocalDate> decodeTradeDates(FrozenRequest request) {
        Object value = request.parameters().get("trade_dates");
        if (!(value instanceof String encoded))
            throw new IllegalArgumentException("Frozen etf_share calendar text required");
        if (encoded.equals("NONE")) return List.of();
        if (encoded.isBlank())
            throw new IllegalArgumentException("Empty etf_share date marker is invalid");
        List<LocalDate> dates =
                Arrays.stream(encoded.split(",", -1))
                        .map(
                                date -> {
                                    if (!date.matches("[0-9]{8}"))
                                        throw new IllegalArgumentException(
                                                "BASIC_ISO_DATE required");
                                    return LocalDate.parse(date, DateTimeFormatter.BASIC_ISO_DATE);
                                })
                        .toList();
        if (dates.size() > EtfShareSyncJobOwner.MAX_WINDOW_DAYS
                || dates.stream().distinct().count() != dates.size()
                || !dates.equals(dates.stream().sorted().toList())
                || dates.stream()
                        .anyMatch(
                                date ->
                                        date.isBefore(request.from())
                                                || date.isAfter(request.to())))
            throw new IllegalArgumentException(
                    "Frozen etf_share dates are duplicate, unordered or outside the window");
        return dates;
    }

    @Override
    public void preflight(FrozenRequest request) {
        // 在日历、来源和物理访问前核对原作业定义及会话布局。
        int portVersion =
                port instanceof EtfShareWriteSession.Versioned selected
                        ? selected.datasetVersion()
                        : 1;
        if (request == null
                || !request.definition()
                        .equals(
                                EtfShareSyncJobOwner.definition(
                                        request.definition().jobId(),
                                        request.definition().version()))
                || !request.definition().datasetId().equals(EtfShareDataset.DEFINITION.datasetId())
                || request.definition().datasetVersion() != portVersion
                || !request.definition().supportedModes().contains(request.mode())
                || request.from() == null
                || request.to() == null
                || request.to().isAfter(request.logicalDate()))
            throw new IllegalArgumentException("Frozen bounded etf_share request required");
        var params = request.parameters();
        Set<String> allowed =
                Set.of(
                        "targetId",
                        "trade_dates",
                        "checkpointAnchor",
                        "checkpointBefore",
                        "targetMinBefore",
                        "targetMaxBefore",
                        "observedAt");
        if (!params.keySet().containsAll(Set.of("targetId", "trade_dates", "observedAt"))
                || !allowed.containsAll(params.keySet()))
            throw new IllegalArgumentException("Unexpected or missing etf_share frozen parameters");
        Object target = params.get("targetId");
        if (!(target instanceof String id) || !id.matches("static-v2-[0-9a-f]{64}"))
            throw new IllegalArgumentException("Frozen etf_share target identity required");
        if (!(params.get("observedAt") instanceof String observedText))
            throw new IllegalArgumentException("Frozen etf_share observation timestamp required");
        try {
            EtfShareDataset.requireObservation(Instant.parse(observedText));
        } catch (RuntimeException invalid) {
            throw new IllegalArgumentException(
                    "Frozen etf_share observation must be ISO UTC with microsecond precision",
                    invalid);
        }
        Object anchor = params.get("checkpointAnchor");
        if (request.mode() == Mode.INCREMENTAL) {
            if (!(anchor instanceof LocalDate date)
                    || date.isAfter(request.to())
                    || request.from().isBefore(date))
                throw new IllegalArgumentException(
                        "INCREMENTAL etf_share requires its bootstrap anchor");
        } else if (anchor != null || params.get("checkpointBefore") != null) {
            throw new IllegalArgumentException(
                    "Only INCREMENTAL etf_share may carry checkpoint metadata");
        }
        for (String field : List.of("checkpointBefore", "targetMinBefore", "targetMaxBefore")) {
            Object date = params.get(field);
            if (date != null && !(date instanceof LocalDate))
                throw new IllegalArgumentException("Invalid frozen date: " + field);
        }
        List<LocalDate> frozenDates = decodeTradeDates(request);
        if (!frozenDates.equals(tradingDates.read(request.from(), request.to())))
            throw new IllegalStateException("SSE calendar changed after etf_share planning");
        port.preflight();
    }

    @Override
    public SyncJobRunner.SourceCompletion fetch(
            FrozenRequest request,
            SyncJobRunner.PageConsumer<EtfShare> consumer,
            BooleanSupplier cancelled)
            throws Exception {
        var dates = decodeTradeDates(request);
        var evidence = new ArrayList<String>();
        int rows = 0;
        boolean exchangeOnly =
                request.definition().equals(EtfShareSyncJobOwner.EXCHANGE_DEFINITION);
        for (var date : dates) {
            if (cancelled.getAsBoolean() || Thread.currentThread().isInterrupted())
                throw new CancellationException("etf_share date slice cancelled");
            Instant observedAt = Instant.parse((String) request.parameters().get("observedAt"));
            var page =
                    exchangeOnly
                            ? source.fetch(date, observedAt, cancelled, true)
                            : source.fetch(date, observedAt, cancelled);
            consumer.accept(page);
            rows = Math.addExact(rows, page.rows().size());
            evidence.add(page.responseEvidence());
        }
        Files.createDirectories(evidenceRoot);
        Path completion = evidenceRoot.resolve("complete-" + UUID.randomUUID() + ".json");
        JobDefinitionJson.canonicalMapper()
                .writeValue(
                        completion.toFile(),
                        Map.of(
                                "endpoint",
                                "fund_share",
                                "from",
                                request.from(),
                                "to",
                                request.to(),
                                "mode",
                                request.mode(),
                                "tradeDates",
                                dates,
                                "slices",
                                dates.size(),
                                "sourceRows",
                                rows,
                                "sourceEvidence",
                                evidence,
                                "complete",
                                true));
        if (Files.size(completion) > EtfShareSource.MAX_EVIDENCE_BYTES)
            throw new IllegalArgumentException(
                    "etf_share completion evidence exceeds 32 MiB budget");
        return new SyncJobRunner.SourceCompletion(dates.size(), rows, true, completion.toString());
    }

    @Override
    public VerifiedBatchExecutor.Codec<EtfShare, EtfShareKey> codec() {
        return port.codec();
    }

    @Override
    public VerifiedBatchExecutor.Port<EtfShare, EtfShareKey> port() {
        return port;
    }
}
