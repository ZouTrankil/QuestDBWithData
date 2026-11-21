package com.zoutrankil.market.cn.l2.research;

import java.io.IOException;
import java.io.InputStream;
import java.lang.management.ManagementFactory;
import java.nio.channels.FileChannel;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

final class ArchiveConversion {
    record Result(Publication.Manifest manifest, boolean reused) {}

    @FunctionalInterface
    interface Reporter {
        void accept(Object result) throws IOException;
    }

    static Path outputDirectory(Path input, Path output) throws IOException {
        Path candidate = output.toAbsolutePath().normalize();
        Path existing = candidate;
        while (!Files.exists(existing, LinkOption.NOFOLLOW_LINKS)) existing = existing.getParent();
        Path resolved = existing.toRealPath().resolve(existing.relativize(candidate));
        if (resolved.startsWith(input) || input.startsWith(resolved)) {
            throw new IOException("输入目录与研究输出目录必须独立 " + input + " " + resolved);
        }
        return Files.createDirectories(resolved).toRealPath();
    }

    // 同一输出目录只有一个转换进程。日期串行处理，失败时已验证日期仍可独立消费。
    static void convert(
            NavigableMap<LocalDate, SourceArchive.Input> inputs,
            Path output,
            Set<String> symbols,
            Settings settings,
            Reporter reporter)
            throws IOException {
        String scope = Publication.scope(symbols);
        Path scopeDir = Files.createDirectories(Publication.scopeDirectory(output, scope));
        if (!scopeDir.toRealPath().equals(scopeDir))
            throw new IOException("范围目录不能经过符号链接 " + scopeDir);
        try (var channel =
                        FileChannel.open(
                                output.resolve(".convert.lock"),
                                StandardOpenOption.CREATE,
                                StandardOpenOption.WRITE,
                                LinkOption.NOFOLLOW_LINKS);
                var lock = channel.tryLock()) {
            if (lock == null) throw new IOException("输出目录已有转换正在运行 " + output);
            boolean estimated = false;
            for (var item : inputs.values()) {
                Result result;
                Map<String, Object> performance;
                try (var progress =
                        new DayProgress(item.date(), settings.workers(), settings.workers() > 1)) {
                    result = convertDay(item, scopeDir, scope, symbols, settings, progress);
                    performance = progress.summary();
                }
                reporter.accept(
                        Map.of(
                                "publication",
                                result.reused() ? "REUSED" : "PUBLISHED",
                                "scope",
                                scope,
                                "coverage",
                                result.manifest().coverage(),
                                "cost",
                                result.manifest().cost(),
                                "performance",
                                performance));
                if (symbols.isEmpty() && !estimated) {
                    estimated = true;
                    var remaining =
                            inputs.values().stream()
                                    .filter(next -> next.date().isAfter(item.date()))
                                    .filter(
                                            next ->
                                                    !Files.exists(
                                                            scopeDir.resolve(
                                                                    next.date().toString())))
                                    .toList();
                    if (!remaining.isEmpty())
                        estimate(result.manifest().cost(), remaining, settings, reporter);
                }
            }
        } catch (OverlappingFileLockException e) {
            throw new IOException("输出目录已有转换正在运行 " + output, e);
        }
    }

    private static void estimate(
            Publication.Cost baseline,
            List<SourceArchive.Input> remaining,
            Settings settings,
            Reporter reporter)
            throws IOException {
        long bytes = 0;
        for (var next : remaining) {
            try (var archive = new SourceArchive(next, settings)) {
                var catalog = archive.catalog();
                if (!catalog.anomalies().isEmpty() || !catalog.gaps(Set.of()).isEmpty()) {
                    reporter.accept(Map.of("estimateUnavailable", "归档目录有异常 " + next.path()));
                    return;
                }
                bytes = Math.addExact(bytes, csvBytes(catalog.members()));
            } catch (IOException e) {
                reporter.accept(Map.of("estimateUnavailable", e.getMessage()));
                return;
            }
        }
        if (baseline.csvMiBPerSecond() == null || baseline.parquetOverCsv() == null) return;
        reporter.accept(
                Map.of(
                        "estimate",
                        "首个已核验完整日实测外推",
                        "baselineDate",
                        baseline.date(),
                        "remainingDates",
                        remaining.size(),
                        "remainingCsvBytes",
                        bytes,
                        "additionalParquetBytes",
                        Math.round(bytes * baseline.parquetOverCsv()),
                        "remainingPipelineSeconds",
                        bytes / (Settings.MIB * baseline.csvMiBPerSecond())));
    }

    private static Result convertDay(
            SourceArchive.Input input,
            Path scopeDir,
            String scope,
            Set<String> symbols,
            Settings settings,
            DayProgress progress)
            throws IOException {
        long started = System.nanoTime();
        Path target = scopeDir.resolve(input.date().toString());
        var stamp = SourceArchive.stamp(input.path());
        progress.phase("hash_source_before");
        String hash = Digests.file(input.path());
        unchanged(input.path(), stamp);
        if (Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
            var previous = Publication.read(target, scope, input.date());
            if (!hash.equals(previous.archive().sha256())
                    || stamp.size() != previous.archive().bytes()
                    || !input.path().getFileName().toString().equals(previous.archive().name())) {
                throw new IOException(
                        "已发布归档身份冲突 "
                                + target
                                + " 原 "
                                + previous.archive()
                                + " 当前 "
                                + input.path().getFileName()
                                + " bytes="
                                + stamp.size()
                                + " sha256="
                                + hash);
            }
            progress.phase("verify_reused");
            Verification.verify(target, previous);
            unchanged(input.path(), stamp);
            return new Result(previous, true);
        }

        Path stage = Files.createTempDirectory(scopeDir, ".stage-" + input.date() + "-");
        try {
            var members = new ArrayList<Publication.Member>();
            var paths = new EnumMap<SourceSchema.Table, List<Path>>(SourceSchema.Table.class);
            Publication.Coverage coverage;
            long archiveBytes;
            long tempPeak;
            double tempSeconds;
            long pipelineStart;
            List<ParallelConversion.Output> converted = List.of();
            try (var archive = new SourceArchive(input, settings)) {
                var catalog = archive.catalog();
                if (!catalog.anomalies().isEmpty())
                    throw new IOException("归档成员异常 " + catalog.anomalies());
                var gaps = catalog.gaps(symbols);
                if (!gaps.isEmpty()) throw new IOException("缺少来源证券/表 " + gaps);
                var selected =
                        catalog.members().stream()
                                .filter(
                                        member ->
                                                symbols.isEmpty()
                                                        || symbols.contains(member.symbol()))
                                .toList();
                archiveBytes = csvBytes(catalog.members());
                coverage =
                        new Publication.Coverage(
                                symbols.isEmpty() ? "ARCHIVE_DAY" : "SYMBOL_SAMPLE",
                                List.copyOf(new TreeSet<>(symbols)),
                                symbols.isEmpty() ? catalog.symbols().size() : symbols.size(),
                                selected.size(),
                                catalog.members().size());
                progress.sourceBytes = csvBytes(selected);
                progress.sourceMembers = selected.size();
                pipelineStart = System.nanoTime();
                var blocks =
                        settings.workers() > 1
                                ? archive.independentBlocks(selected, stamp.size(), settings)
                                : List.<ArchiveBlocks.Block>of();
                var ranges =
                        blocks.isEmpty()
                                ? List.<ParallelConversion.Range>of()
                                : ParallelConversion.ranges(blocks, settings);
                if (!ranges.isEmpty()) {
                    converted = ParallelConversion.write(stage, input, settings, ranges, progress);
                    converted.forEach(range -> members.addAll(range.members()));
                    tempPeak = 0;
                    tempSeconds = 0;
                } else {
                    progress.phase("convert_serial");
                    var materialized =
                            SourceArchive.ordered(selected)
                                    ? Map.<SourceArchive.Member, Path>of()
                                    : materialize(stage, selected, archive, settings.tempBytes());
                    tempPeak = materialized.isEmpty() ? 0 : csvBytes(selected);
                    tempSeconds = materialized.isEmpty() ? 0 : seconds(pipelineStart);
                    List<SourceArchive.Member> ordered =
                            materialized.isEmpty()
                                    ? selected
                                    : selected.stream()
                                            .sorted(
                                                    Comparator.comparing(
                                                                    SourceArchive.Member::symbol)
                                                            .thenComparing(
                                                                    SourceArchive.Member::table))
                                            .toList();
                    try (var writers = new ParquetData.Writers(stage, input.date(), settings)) {
                        for (var member : ordered) {
                            try (var stream =
                                    materialized.isEmpty()
                                            ? archive.open(member)
                                            : Files.newInputStream(materialized.get(member))) {
                                members.add(
                                        convertMember(
                                                input.date(),
                                                archive.location(member),
                                                stream,
                                                member,
                                                writers));
                                progress.member(members.getLast());
                            } catch (IOException | RuntimeException e) {
                                throw new IOException(
                                        archive.location(member) + " 转存失败 " + e.getMessage(), e);
                            }
                        }
                        for (var table : SourceSchema.Table.values())
                            paths.put(table, List.copyOf(writers.paths(table)));
                    }
                    if (!materialized.isEmpty()) erase(stage.resolve(".csv"));
                }
            }
            double conversionSeconds = seconds(pipelineStart) - tempSeconds;
            long verifyStarted = System.nanoTime();
            progress.phase(converted.isEmpty() ? "verify_serial" : "verify_parallel");
            var parts =
                    converted.isEmpty()
                            ? Verification.audit(
                                    stage, input.date(), settings, members, paths, Map.of())
                            : ParallelConversion.verify(
                                    stage, input.date(), settings, converted, progress);
            double verifySeconds = seconds(verifyStarted);
            double pipelineSeconds = seconds(pipelineStart);

            // 确认核验期间归档字节仍相同，然后把日期目录连同清单一次性发布。
            progress.phase("hash_source_after");
            unchanged(input.path(), stamp);
            if (!hash.equals(Digests.file(input.path())))
                throw new IOException("归档摘要在转换中发生变化 " + input.path());
            unchanged(input.path(), stamp);
            checkInterrupted();
            progress.phase("publish");
            var archive =
                    new Publication.Archive(
                            input.path().getFileName().toString(),
                            stamp.size(),
                            hash,
                            archiveBytes);
            long csv = members.stream().mapToLong(Publication.Member::csvBytes).sum();
            long parquet = parts.stream().mapToLong(Publication.Part::bytes).sum();
            var cost =
                    new Publication.Cost(
                            input.date().toString(),
                            scope,
                            stamp.size(),
                            csv,
                            archiveBytes,
                            parquet,
                            members.stream().mapToLong(Publication.Member::rows).sum(),
                            parts.size(),
                            parts.stream().mapToInt(Publication.Part::rowGroups).sum(),
                            tempPeak,
                            seconds(started),
                            conversionSeconds,
                            verifySeconds,
                            tempSeconds,
                            pipelineSeconds,
                            csv == 0 ? null : (double) parquet / csv,
                            pipelineSeconds == 0 ? null : csv / (Settings.MIB * pipelineSeconds),
                            Runtime.version().toString(),
                            Runtime.getRuntime().maxMemory(),
                            ManagementFactory.getRuntimeMXBean().getInputArguments());
            var manifest =
                    new Publication.Manifest(
                            SourceSchema.VERSION,
                            scope,
                            input.date().toString(),
                            archive,
                            coverage,
                            settings,
                            Publication.mappings(),
                            members,
                            parts,
                            cost);
            Publication.write(stage, manifest);
            checkInterrupted();
            if (Files.exists(target, LinkOption.NOFOLLOW_LINKS))
                throw new IOException("发布目标已存在 " + target);
            Files.move(stage, target, StandardCopyOption.ATOMIC_MOVE);
            return new Result(manifest, false);
        } catch (IOException | RuntimeException e) {
            try {
                erase(stage);
            } catch (IOException cleanup) {
                e.addSuppressed(cleanup);
            }
            throw new IOException(input.path() + " " + e.getMessage(), e);
        }
    }

    static Publication.Member convertMember(
            LocalDate date,
            String location,
            InputStream stream,
            SourceArchive.Member member,
            ParquetData.Writers writers)
            throws IOException {
        try (var csv = new SourceCsv(stream, member.table(), location)) {
            var hash = new Digests.Values(member.table());
            long unknown = 0;
            String day = SourceCsv.basicDay(date);
            for (var row = csv.next(member.symbol(), date, day);
                    row != null;
                    row = csv.next(member.symbol(), date, day)) {
                checkInterrupted();
                if (row.eventMs() == null) unknown++;
                hash.row(csv.number(), row);
                try {
                    writers.write(member, csv.number(), row);
                } catch (IOException | RuntimeException e) {
                    throw new IOException(csv.location() + " Parquet 写入失败 " + e.getMessage(), e);
                }
            }
            if (csv.rawBytes() != member.bytes()) {
                throw new IOException(
                        csv.location()
                                + " 解压字节数 "
                                + csv.rawBytes()
                                + " 与归档目录 "
                                + member.bytes()
                                + " 不符");
            }
            return new Publication.Member(
                    member.id(),
                    member.path(),
                    member.directory(),
                    member.symbol(),
                    member.table().name,
                    csv.header(),
                    member.bytes(),
                    csv.number(),
                    unknown,
                    csv.rawSha256(),
                    hash.finish());
        }
    }

    // 只有包内证券顺序不满足布局要求时才展开。按 7z 顺序读一次，临时文件名与成员路径无关。
    private static Map<SourceArchive.Member, Path> materialize(
            Path stage, List<SourceArchive.Member> members, SourceArchive archive, long maximum)
            throws IOException {
        long bytes = csvBytes(members);
        Path directory = Files.createDirectory(stage.resolve(".csv"));
        if (bytes > maximum || bytes > Files.getFileStore(directory).getUsableSpace()) {
            throw new IOException("所选日期临时展开需要 " + bytes + " 字节，超过临时预算或可用空间");
        }
        var paths = new HashMap<SourceArchive.Member, Path>();
        for (var member : members) {
            checkInterrupted();
            Path file = directory.resolve(Integer.toString(paths.size()));
            try (var stream = archive.open(member)) {
                if (Files.copy(stream, file) != member.bytes()) throw new IOException("解压字节数与目录不同");
            } catch (IOException e) {
                throw new IOException(archive.location(member) + " " + e.getMessage(), e);
            }
            paths.put(member, file);
        }
        return paths;
    }

    private static long csvBytes(List<SourceArchive.Member> members) {
        return members.stream().mapToLong(SourceArchive.Member::bytes).reduce(0L, Math::addExact);
    }

    static void unchanged(Path input, BasicFileAttributes before) throws IOException {
        var now = SourceArchive.stamp(input);
        if (!now.isRegularFile()
                || now.size() != before.size()
                || !now.lastModifiedTime().equals(before.lastModifiedTime())
                || !Objects.equals(now.fileKey(), before.fileKey()))
            throw new IOException("归档在运行中发生变化 " + input);
    }

    static void erase(Path directory) throws IOException {
        try (var paths = Files.walk(directory)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) Files.delete(path);
        }
    }

    static double seconds(long started) {
        return (System.nanoTime() - started) / 1_000_000_000.0;
    }

    static void checkInterrupted() throws IOException {
        if (Thread.currentThread().isInterrupted()) throw new IOException("运行已中断");
    }
}
