package com.zoutrankil.data.etf.application;

import com.fasterxml.jackson.databind.JsonNode;
import com.zoutrankil.data.domain.JobDefinitionJson;
import com.zoutrankil.data.domain.SyncJobDefinition;
import com.zoutrankil.data.domain.SyncRunState;
import com.zoutrankil.data.etf.port.EtfTarget;
import com.zoutrankil.data.etf.port.EtfWriteSession;
import com.zoutrankil.data.repository.FileEvidenceStore;
import com.zoutrankil.data.repository.SyncRunLedger;
import com.zoutrankil.data.service.DatasetIntervalLock;
import com.zoutrankil.data.service.SyncJobRunner;
import com.zoutrankil.data.service.VerifiedBatchExecutor;

import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.function.ToLongFunction;
import java.util.regex.Pattern;

/** 从原回执恢复一个未决交易日。只补实库确认缺失的冻结业务键。 */
final class EtfRunRecovery {
    private EtfRunRecovery() {}

    interface FrozenSource<R> {
        SyncJobRunner.Page<R> reopen(Path path, String digest, LocalDate date) throws Exception;
    }

    interface Writer<R, K> {
        EtfWriteSession<R, K> open(EtfTarget<R, K> target, String identity, int version);
    }

    record Contract<R, K>(
            String table,
            String runPrefix,
            BiFunction<String, Integer, SyncJobDefinition> definition,
            Writer<R, K> writer,
            FrozenSource<R> source,
            ToLongFunction<EtfWriteSession<R, K>> settledVersion,
            int sourceRowCap,
            boolean verifyEarlierDates) {}

    static <R, K> Map<String, Object> reconcile(
            Path ledgerPath,
            String runId,
            Path writerLog,
            EtfTarget<R, K> target,
            Contract<R, K> contract)
            throws Exception {
        if (!runId.matches(contract.runPrefix() + "-[0-9a-f-]{36}")
                || !target.tableName().equals(contract.table()))
            throw new IllegalArgumentException("Formal " + contract.table() + " run required");
        var json = JobDefinitionJson.mapper();
        byte[] logBytes =
                FileEvidenceStore.readBounded(
                        writerLog,
                        4 * 1024 * 1024,
                        () -> new IllegalArgumentException("Writer log too large"));
        String log = new String(logBytes, StandardCharsets.UTF_8);
        var pids =
                Pattern.compile(
                                "Starting QuestDataApplication using Java[^\\r\\n]* with PID ([0-9]+)")
                        .matcher(log);
        if (!pids.find()) throw new IllegalArgumentException("Original writer PID missing");
        long pid = Long.parseLong(pids.group(1));
        boolean matchingRun =
                log.contains(contract.table() + " sync incomplete: IN_DOUBT; run=" + runId)
                        || contract.verifyEarlierDates()
                                && log.contains(
                                        contract.runPrefix()
                                                + " resume incomplete: IN_DOUBT; run="
                                                + runId);
        if (pids.find()
                || !matchingRun
                || !Pattern.compile(
                                contract.verifyEarlierDates()
                                        ? "\"status\":\"FAILED\",\"exitCode\":[1-9][0-9]*"
                                                + "|finished with non-zero exit value [1-9][0-9]*"
                                        : "finished with non-zero exit value [1-9][0-9]*")
                        .matcher(log)
                        .find())
            throw new IllegalArgumentException("Exactly one matching terminated writer required");
        stopped(pid);
        var ledger = SyncRunLedger.openExisting(ledgerPath);
        var run = Objects.requireNonNull(ledger.getRun(runId));
        var frozen = json.readTree(run.frozenJson());
        var definition = contract.definition().apply(run.jobId(), run.jobVersion());
        if (!definition.jobId().equals(run.jobId())
                || definition.version() != run.jobVersion()
                || !definition.equals(
                        json.treeToValue(frozen.path("definition"), SyncJobDefinition.class))
                || !run.targetId().equals(target.targetId())
                || !run.targetId().equals(frozen.path("parameters").path("targetId").asText()))
            throw new IllegalStateException("Frozen definition or physical target differs");
        var from = LocalDate.parse(frozen.path("from").asText());
        var to = LocalDate.parse(frozen.path("to").asText());
        var locks = new DatasetIntervalLock(ledgerPath);
        var scope = new DatasetIntervalLock.Scope(contract.table(), from, to);
        var lease = locks.findOwned(runId, scope);
        if (lease == null || !lease.inDoubt())
            throw new IllegalStateException("Retained uncertain interval required");
        Path root =
                ledgerPath
                        .toAbsolutePath()
                        .getParent()
                        .resolve("sync-evidence")
                        .resolve(runId)
                        .toRealPath();
        Path recovery = root.resolve(contract.runPrefix() + "-recovery");
        Files.createDirectories(recovery);
        if (Files.isSymbolicLink(recovery) || !recovery.toRealPath().startsWith(root))
            throw new IllegalStateException("Invalid recovery path");
        try (var channel =
                        FileChannel.open(
                                recovery.resolve("operation.lock"),
                                StandardOpenOption.CREATE,
                                StandardOpenOption.WRITE);
                var operation = channel.tryLock()) {
            if (operation == null) throw new IllegalStateException("Recovery already active");
            int entryLimit =
                    contract.verifyEarlierDates() ? definition.budget().maxSlices() + 3 : 4;
            var entries = ledger.entries(runId, null, entryLimit);
            if (entries.size() < 3
                    || entries.size() >= entryLimit
                    || entries.stream().filter(e -> e.kind() != SyncRunLedger.Kind.SLICE).count()
                            != 2
                    || entries.stream()
                            .anyMatch(
                                    e ->
                                            e.kind() == SyncRunLedger.Kind.SLICE
                                                    ? e.state() != SyncRunState.IN_DOUBT
                                                            && e.state() != SyncRunState.VERIFIED
                                                    : e.state() != SyncRunState.IN_DOUBT
                                                            && e.state() != SyncRunState.PARTIAL))
                throw new IllegalStateException("One uncertain attempt and date slice required");
            var slice = uncertainSlice(ledger, entries, contract.verifyEarlierDates());
            var attempt =
                    entries.stream()
                            .filter(e -> e.kind() == SyncRunLedger.Kind.ATTEMPT)
                            .findFirst()
                            .orElseThrow();
            if (!runId.equals(attempt.parentId())
                    || !attempt.id().equals(slice.parentId())
                    || entries.stream()
                                    .filter(
                                            e ->
                                                    e.kind() == SyncRunLedger.Kind.RUN
                                                            && runId.equals(e.id()))
                                    .count()
                            != 1) throw new IllegalStateException("Unexpected ledger ancestry");
            var events = ledger.events(slice.id(), -1, 100);
            var fetched = events.stream().filter(e -> e.state() == SyncRunState.FETCHED).toList();
            var submissions =
                    events.stream().filter(e -> e.state() == SyncRunState.SUBMITTED).toList();
            var uncertain =
                    events.stream().filter(e -> e.state() == SyncRunState.IN_DOUBT).toList();
            if (events.size() == 100
                    || fetched.size() != 1
                    || uncertain.size() != 1
                    || submissions.size() != 1)
                throw new IllegalStateException("Unique durable submission required");
            var fetch = json.readTree(fetched.getFirst().payloadJson());
            if (contract.verifyEarlierDates()
                    && !fetch.equals(json.readTree(submissions.getFirst().payloadJson())))
                throw new IllegalStateException("Submission differs from the frozen source");
            var date =
                    LocalDate.parse(
                            fetch.path("cursor").asText(), DateTimeFormatter.BASIC_ISO_DATE);
            if (date.isBefore(from) || date.isAfter(to))
                throw new IllegalStateException("Source date outside frozen interval");
            Path source = Path.of(fetch.path("responseEvidence").asText()).toRealPath();
            if (!source.startsWith(root.resolve("source")))
                throw new IllegalStateException("Foreign source receipt");
            String sha = fetch.path("sourceFingerprint").asText();
            var page = contract.source().reopen(source, sha, date);
            if (page.rows().isEmpty()
                    || page.rows().size() >= contract.sourceRowCap()
                    || fetch.path("returnedRows").asInt(-1) != page.rows().size())
                throw new IllegalStateException("Invalid source size");
            var result = json.readTree(uncertain.getFirst().payloadJson()).path("writeResult");
            var receipts = result.path("receipts");
            var port = contract.writer().open(target, run.targetId(), definition.datasetVersion());
            var codec = port.codec();
            if (!"IN_DOUBT".equals(result.path("status").asText())
                    || !receipts.isArray()
                    || receipts.isEmpty()
                    || receipts.size() > 20)
                throw new IllegalStateException("Bounded uncertain receipts required");
            int submitted = 0, verified = 0, index = 0;
            for (var receipt : receipts) {
                int n = receipt.path("submittedRows").asInt(-1),
                        v = receipt.path("verifiedRows").asInt(-1);
                if (receipt.path("batch").asInt(-1) != ++index
                        || n < 1
                        || n > 250
                        || submitted + n > page.rows().size()
                        || v != 0 && v != n
                        || index < receipts.size() && v != n
                        || contract.verifyEarlierDates()
                                && !Set.of("ACKNOWLEDGED", "ACKNOWLEDGED_UNVERIFIED")
                                        .contains(receipt.path("delivery").asText()))
                    throw new IllegalStateException("Invalid submitted prefix");
                var hash = MessageDigest.getInstance("SHA-256");
                int bytes = 0;
                for (var row : page.rows().subList(submitted, submitted + n)) {
                    byte[] canonical = codec.canonicalBytes(row);
                    hash.update(ByteBuffer.allocate(4).putInt(canonical.length).array());
                    hash.update(canonical);
                    bytes = Math.addExact(bytes, codec.estimatedTransportBytes(row, canonical));
                }
                if (!HexFormat.of().formatHex(hash.digest()).equals(receipt.path("digest").asText())
                        || bytes != receipt.path("bytes").asInt(-1))
                    throw new IllegalStateException(
                            "Original submitted values differ from frozen source");
                submitted += n;
                verified += v;
            }
            if (submitted != result.path("submittedRows").asInt(-1)
                    || verified != result.path("verifiedRows").asInt(-1))
                throw new IllegalStateException("Receipt totals differ");
            long originalVersion = contract.settledVersion().applyAsLong(port);
            if (contract.verifyEarlierDates())
                verifyEarlierDates(
                        contract, ledger, entries, attempt, slice, frozen, root, date, port);
            var prefix = page.rows().subList(0, submitted);
            readback(prefix, port);
            stopped(pid);
            contract.source().reopen(source, sha, date);
            if (!run.targetId().equals(target.targetId()))
                throw new IllegalStateException("Target changed");
            try (var prior = Files.newDirectoryStream(recovery, "*.intent.json")) {
                for (var file : prior) {
                    var intent =
                            json.readTree(
                                    FileEvidenceStore.readBounded(
                                            file,
                                            1024 * 1024,
                                            () ->
                                                    new IllegalStateException(
                                                            "Oversized recovery intent")));
                    if (!runId.equals(intent.path("runId").asText()))
                        throw new IllegalStateException("Foreign recovery intent");
                    stopped(intent.path("pid").asLong(-1));
                }
            }
            var expected = new LinkedHashMap<K, R>();
            for (var row : page.rows()) expected.put(codec.key(row), row);
            var found = new HashSet<K>();
            for (var row : port.readDate(date))
                if (!found.add(codec.key(row))
                        || !expected.containsKey(codec.key(row))
                        || !codec.equivalent(expected.get(codec.key(row)), row))
                    throw new IllegalStateException(
                            "Date contains unexpected, duplicate or different values");
            var missing =
                    page.rows().stream().filter(row -> !found.contains(codec.key(row))).toList();
            if (originalVersion != contract.settledVersion().applyAsLong(port))
                throw new IllegalStateException("Target changed while checking original rows");
            if (slice.state() == SyncRunState.VERIFIED && !missing.isEmpty())
                throw new IllegalStateException("Previously recovered date changed");
            String operationId = UUID.randomUUID().toString();
            FileEvidenceStore.writeNewDurable(
                    recovery.resolve(operationId + ".intent.json"),
                    json.writeValueAsBytes(
                            Map.of(
                                    "runId",
                                    runId,
                                    "pid",
                                    ProcessHandle.current().pid(),
                                    "targetId",
                                    run.targetId(),
                                    "sourceSha256",
                                    sha,
                                    "missingKeys",
                                    missing.stream().map(codec::key).toList(),
                                    "writerLogSha256",
                                    FileEvidenceStore.sha256(logBytes))));
            if (!missing.isEmpty()) {
                long started = System.nanoTime();
                var guarded =
                        new VerifiedBatchExecutor.Port<R, K>() {
                            public void preflight() throws Exception {
                                stopped(pid);
                                if (System.nanoTime() - started >= Duration.ofMinutes(10).toNanos())
                                    throw new IllegalStateException("Recovery deadline reached");
                                var current = ledger.get(slice.id());
                                var owned = locks.findOwned(runId, scope);
                                if (current.revision() != slice.revision()
                                        || current.state() != SyncRunState.IN_DOUBT
                                        || owned == null
                                        || !owned.inDoubt())
                                    throw new IllegalStateException(
                                            "Recovery submission authority changed");
                                contract.source().reopen(source, sha, date);
                                port.preflight();
                            }

                            public void send(List<R> rows) throws Exception {
                                preflight();
                                port.send(rows);
                            }

                            public List<R> readback(List<K> keys) throws Exception {
                                return port.readback(keys);
                            }

                            public boolean walSettled() throws Exception {
                                return port.walSettled();
                            }

                            public boolean uncertainSenderStopped() throws Exception {
                                return port.uncertainSenderStopped();
                            }
                        };
                port.submissionRecorded(
                        new VerifiedBatchExecutor.Submission(
                                ledgerPath,
                                runId,
                                slice.id(),
                                events.stream()
                                        .filter(e -> e.state() == SyncRunState.SUBMITTED)
                                        .findFirst()
                                        .orElseThrow()
                                        .revision(),
                                sha));
                var written =
                        new VerifiedBatchExecutor<>(
                                        new VerifiedBatchExecutor.Policy(
                                                250,
                                                1024 * 1024,
                                                20,
                                                Duration.ofMinutes(3),
                                                Duration.ofMillis(100)),
                                        codec,
                                        guarded)
                                .execute(missing.iterator());
                FileEvidenceStore.writeNewDurable(
                        recovery.resolve(operationId + ".write.json"),
                        json.writeValueAsBytes(written));
                if (written.status() != VerifiedBatchExecutor.Status.VERIFIED)
                    throw new IllegalStateException(
                            "Recovery write uncertain; retain interval lock");
            }
            long verifiedVersion = contract.settledVersion().applyAsLong(port);
            readback(page.rows(), port);
            if (contract.verifyEarlierDates())
                verifyEarlierDates(
                        contract, ledger, entries, attempt, slice, frozen, root, date, port);
            stopped(pid);
            contract.source().reopen(source, sha, date);
            if (!run.targetId().equals(target.targetId())
                    || verifiedVersion != contract.settledVersion().applyAsLong(port))
                throw new IllegalStateException("Target changed");
            Path proof = recovery.resolve(operationId + ".verified-date.json");
            int complete = page.rows().size();
            var report = new LinkedHashMap<String, Object>();
            report.put("runId", runId);
            report.put("targetId", run.targetId());
            report.put("sourceSha256", sha);
            report.put("sourceRows", complete);
            report.put("submittedRows", complete);
            report.put("originalSubmittedRows", submitted);
            report.put("writtenRows", missing.size());
            report.put("writerPid", pid);
            report.put("writerLogSha256", FileEvidenceStore.sha256(logBytes));
            report.put("receipts", receipts);
            report.put("sourceComplete", false);
            report.put("dateCheckpointReusable", true);
            report.put("proof", proof.toString());
            report.put("allSubmittedSlicesVerified", true);
            if (contract.verifyEarlierDates()) {
                report.put("originalWalVersion", originalVersion);
                report.put("verifiedWalVersion", verifiedVersion);
            }
            report.put(
                    "verification",
                    Map.of(
                            "passed",
                            true,
                            "writerStopped",
                            true,
                            "expectedRows",
                            complete,
                            "matchedRows",
                            complete,
                            "actualRows",
                            complete,
                            "missingKeys",
                            0,
                            "duplicateKeys",
                            0,
                            "mismatchedRows",
                            0,
                            "sourceFingerprint",
                            sha,
                            "readbackEvidence",
                            proof.toString()));
            FileEvidenceStore.writeNewDurable(proof, json.writeValueAsBytes(report));
            // 整日值及 WAL 已核验。未采集的日期继续留给原请求续跑。
            var ordered = new ArrayList<>(entries);
            ordered.sort(
                    Comparator.comparingInt(
                            e ->
                                    e.kind() == SyncRunLedger.Kind.SLICE
                                            ? 0
                                            : e.kind() == SyncRunLedger.Kind.ATTEMPT ? 1 : 2));
            for (var entry : ordered)
                if (entry.state() == SyncRunState.IN_DOUBT) {
                    stopped(pid);
                    ledger.transition(
                            entry.id(),
                            entry.revision(),
                            entry.kind() == SyncRunLedger.Kind.SLICE
                                    ? SyncRunState.VERIFIED
                                    : SyncRunState.PARTIAL,
                            json.writeValueAsString(report));
                }
            readback(page.rows(), port);
            stopped(pid);
            contract.source().reopen(source, sha, date);
            if (!run.targetId().equals(target.targetId())
                    || verifiedVersion != contract.settledVersion().applyAsLong(port))
                throw new IllegalStateException("Target changed; lock retained");
            locks.releaseAfterReconciliation(lease, true, true);
            return Map.of(
                    "runId",
                    runId,
                    "state",
                    "PARTIAL",
                    "verifiedRows",
                    complete,
                    "writtenRows",
                    missing.size(),
                    "lockReleased",
                    true,
                    "proof",
                    proof.toString());
        }
    }

    private static SyncRunLedger.Entry uncertainSlice(
            SyncRunLedger ledger, List<SyncRunLedger.Entry> entries, boolean hasEarlierDates)
            throws Exception {
        var matches = new ArrayList<SyncRunLedger.Entry>();
        for (var entry : entries) {
            if (entry.kind() == SyncRunLedger.Kind.SLICE
                    && (!hasEarlierDates
                            || ledger.events(entry.id(), -1, 100).stream()
                                    .anyMatch(event -> event.state() == SyncRunState.IN_DOUBT)))
                matches.add(entry);
        }
        if (matches.size() != 1)
            throw new IllegalStateException("Exactly one uncertain date required");
        return matches.getFirst();
    }

    private static <R, K> void verifyEarlierDates(
            Contract<R, K> contract,
            SyncRunLedger ledger,
            List<SyncRunLedger.Entry> entries,
            SyncRunLedger.Entry attempt,
            SyncRunLedger.Entry uncertain,
            JsonNode frozen,
            Path root,
            LocalDate uncertainDate,
            EtfWriteSession<R, K> port)
            throws Exception {
        // 只恢复已验证日期之后的一个未决切片。缺日期或存在后续提交都保留原锁。
        var planned = List.of(frozen.path("parameters").path("trade_dates").asText().split(","));
        int boundary = planned.indexOf(uncertainDate.format(DateTimeFormatter.BASIC_ISO_DATE));
        if (boundary < 0)
            throw new IllegalStateException("Uncertain date is absent from frozen plan");
        var expectedDates = planned.subList(0, boundary);
        var seen = new HashSet<String>();
        var json = JobDefinitionJson.mapper();
        var codec = port.codec();
        for (var entry : entries) {
            if (entry.kind() != SyncRunLedger.Kind.SLICE || entry.id().equals(uncertain.id()))
                continue;
            var events = ledger.events(entry.id(), -1, 100);
            var submissions =
                    events.stream().filter(e -> e.state() == SyncRunState.SUBMITTED).toList();
            var fetched = events.stream().filter(e -> e.state() == SyncRunState.FETCHED).toList();
            if (entry.state() != SyncRunState.VERIFIED
                    || !attempt.id().equals(entry.parentId())
                    || events.size() == 100
                    || submissions.size() > 1
                    || fetched.size() != 1)
                throw new IllegalStateException("Earlier date lacks a unique verified submission");
            var request = json.readTree(fetched.getFirst().payloadJson());
            var verification = json.readTree(entry.payloadJson());
            String day = request.path("cursor").asText();
            String digest = request.path("sourceFingerprint").asText();
            if (!seen.add(day)
                    || !expectedDates.contains(day)
                    || !verification.path("verification").path("passed").asBoolean()
                    || !digest.equals(
                            verification.path("verification").path("sourceFingerprint").asText()))
                throw new IllegalStateException("Earlier date differs from its frozen submission");
            if (submissions.isEmpty()) {
                // 续跑复用的切片没有再提交。核对原切片凭证，再读回该日全部值。
                var reused = verification.path("reusedCheckpoint").path("checkpoint");
                String originalId = reused.path("sliceId").asText();
                var original = originalId.isEmpty() ? null : ledger.get(originalId);
                var originalRun = original == null ? null : ledger.getRun(original.runId());
                if (originalRun == null
                        || original.runId().equals(entry.runId())
                        || !original.runId().equals(reused.path("runId").asText())
                        || original.kind() != SyncRunLedger.Kind.SLICE
                        || original.state() != SyncRunState.VERIFIED
                        || !originalRun
                                .targetId()
                                .equals(frozen.path("parameters").path("targetId").asText())
                        || !digest.equals(reused.path("sourceFingerprint").asText())
                        || !digest.equals(
                                json.readTree(original.payloadJson())
                                        .path("verification")
                                        .path("sourceFingerprint")
                                        .asText()))
                    throw new IllegalStateException("Earlier reused checkpoint differs");
            } else if (!request.equals(json.readTree(submissions.getFirst().payloadJson()))) {
                throw new IllegalStateException("Earlier date differs from its frozen submission");
            }
            var date = LocalDate.parse(day, DateTimeFormatter.BASIC_ISO_DATE);
            Path source = Path.of(request.path("responseEvidence").asText()).toRealPath();
            if (!source.startsWith(root.resolve("source")))
                throw new IllegalStateException("Foreign earlier source receipt");
            var page = contract.source().reopen(source, digest, date);
            var expected = new LinkedHashMap<K, R>();
            for (var row : page.rows())
                if (expected.put(codec.key(row), row) != null)
                    throw new IllegalStateException("Duplicate earlier source key");
            if (expected.size() != request.path("returnedRows").asInt(-1))
                throw new IllegalStateException("Earlier source row count differs");
            for (var row : port.readDate(date)) {
                var reference = expected.remove(codec.key(row));
                if (reference == null || !codec.equivalent(reference, row))
                    throw new IllegalStateException("Earlier date contains unexpected values");
            }
            if (!expected.isEmpty())
                throw new IllegalStateException("Earlier date lost verified keys");
        }
        if (!seen.equals(Set.copyOf(expectedDates)))
            throw new IllegalStateException("Earlier records do not cover the frozen date prefix");
    }

    private static <R, K> void readback(List<R> rows, EtfWriteSession<R, K> port) throws Exception {
        var codec = port.codec();
        port.preflight();
        if (!port.walSettled()) throw new IllegalStateException("Unsettled WAL");
        for (int start = 0; start < rows.size(); start += 250) {
            var expected = new LinkedHashMap<K, R>();
            for (var row : rows.subList(start, Math.min(start + 250, rows.size())))
                if (expected.put(codec.key(row), row) != null)
                    throw new IllegalStateException("Duplicate source key");
            var actual = port.readback(List.copyOf(expected.keySet()));
            var seen = new HashSet<K>();
            for (var row : actual)
                if (!seen.add(codec.key(row))
                        || !expected.containsKey(codec.key(row))
                        || !codec.equivalent(expected.get(codec.key(row)), row))
                    throw new IllegalStateException("Submitted key values differ or duplicate");
            if (!seen.equals(expected.keySet()))
                throw new IllegalStateException("Submitted rows missing");
        }
        port.preflight();
        if (!port.walSettled()) throw new IllegalStateException("WAL changed");
    }

    private static void stopped(long pid) {
        if (pid < 1 || ProcessHandle.of(pid).map(ProcessHandle::isAlive).orElse(false))
            throw new IllegalStateException("Original writer still present");
    }
}
