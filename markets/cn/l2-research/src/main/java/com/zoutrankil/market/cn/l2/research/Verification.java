package com.zoutrankil.market.cn.l2.research;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;

final class Verification {
    private static final class MemberCheck {
        final Publication.Member member;
        final Digests.Values hash;
        long rows;
        long unknownTimes;

        MemberCheck(Publication.Member member) {
            this.member = member;
            hash = new Digests.Values(SourceSchema.Table.named(member.table()));
        }
    }

    static List<Publication.Part> verify(Path root, Publication.Manifest manifest)
            throws IOException {
        return verify(root, manifest, 1);
    }

    static List<Publication.Part> verify(Path root, Publication.Manifest manifest, int workers)
            throws IOException {
        if (!Publication.mappings().equals(manifest.tables()))
            throw new IOException("来源列映射不符 " + root);
        LocalDate date = LocalDate.parse(manifest.date());
        var paths = new EnumMap<SourceSchema.Table, List<Path>>(SourceSchema.Table.class);
        var expected = new HashMap<String, Publication.Part>();
        for (var part : manifest.parts()) {
            var table = SourceSchema.Table.named(part.table());
            var tablePaths = paths.computeIfAbsent(table, ignored -> new ArrayList<>());
            if (!Publication.partPath(table, date, tablePaths.size() + 1).equals(part.path())
                    || expected.putIfAbsent(part.path(), part) != null) {
                throw new IOException("分片路径或顺序不符 " + part.path());
            }
            tablePaths.add(Publication.regular(root, part.path()));
        }
        var symbols = new HashSet<String>();
        manifest.members().forEach(member -> symbols.add(member.symbol()));
        var coverage = manifest.coverage();
        var archive = manifest.archive();
        var cost = manifest.cost();
        if (coverage.members() != manifest.members().size()
                || coverage.symbols() != symbols.size()
                || (long) coverage.members()
                        != (long) coverage.symbols() * SourceSchema.Table.values().length
                || coverage.archiveCsvMembers() < coverage.members()
                || (!coverage.requestedSymbols().isEmpty()
                        && !symbols.equals(new HashSet<>(coverage.requestedSymbols())))
                || (coverage.kind().equals("ARCHIVE_DAY")
                        && coverage.archiveCsvMembers() != coverage.members())
                || !archive.name().matches(SourceCsv.basicDay(date) + "\\.7[zZ]")
                || !isDigest(archive.sha256())
                || archive.bytes() < 1
                || !manifest.date().equals(cost.date())
                || !manifest.scope().equals(cost.scope())
                || cost.archive7zBytes() != archive.bytes()
                || cost.archiveCsvBytes() != archive.archiveCsvBytes()
                || cost.selectedCsvBytes()
                        != manifest.members().stream().mapToLong(Publication.Member::csvBytes).sum()
                || cost.rows()
                        != manifest.members().stream().mapToLong(Publication.Member::rows).sum()
                || cost.parts() != manifest.parts().size()
                || cost.parquetBytes()
                        != manifest.parts().stream().mapToLong(Publication.Part::bytes).sum()
                || cost.rowGroups()
                        != manifest.parts().stream().mapToInt(Publication.Part::rowGroups).sum()) {
            throw new IOException("成员覆盖范围或成本汇总不符 " + root);
        }
        if (workers <= 1)
            return audit(root, date, manifest.settings(), manifest.members(), paths, expected);
        return auditPublishedRanges(root, date, manifest, paths, expected, workers);
    }

    private record AuditRange(
            SourceSchema.Table table, List<Path> paths, List<Publication.Member> members) {}

    // 同一证券跨分片时，把相邻文件放进一个任务，确保成员行号和摘要仍按顺序核验。
    private static List<Publication.Part> auditPublishedRanges(
            Path root,
            LocalDate date,
            Publication.Manifest manifest,
            Map<SourceSchema.Table, List<Path>> paths,
            Map<String, Publication.Part> expected,
            int workers)
            throws IOException {
        var ranges = new ArrayList<AuditRange>();
        for (var table : SourceSchema.Table.values()) {
            var members =
                    manifest.members().stream()
                            .filter(member -> member.table().equals(table.name))
                            .sorted(java.util.Comparator.comparing(Publication.Member::symbol))
                            .toList();
            var files = paths.getOrDefault(table, List.of());
            var parts =
                    manifest.parts().stream()
                            .filter(part -> part.table().equals(table.name))
                            .toList();
            if (files.isEmpty()) {
                ranges.add(new AuditRange(table, List.of(), members));
                continue;
            }
            int firstFile = 0;
            int firstMember = 0;
            for (int i = 1; i <= parts.size(); i++) {
                String nextSymbol = i == parts.size() ? null : parts.get(i).range().minSymbol();
                if (nextSymbol != null
                        && parts.get(i - 1).range().maxSymbol().compareTo(nextSymbol) >= 0)
                    continue;
                int endMember = firstMember;
                while (endMember < members.size()
                        && (nextSymbol == null
                                || members.get(endMember).symbol().compareTo(nextSymbol) < 0))
                    endMember++;
                ranges.add(
                        new AuditRange(
                                table,
                                files.subList(firstFile, i),
                                members.subList(firstMember, endMember)));
                firstFile = i;
                firstMember = endMember;
            }
        }
        var result = new ArrayList<Publication.Part>();
        try (var pool = Executors.newFixedThreadPool(workers)) {
            var jobs = new ArrayList<Future<List<Publication.Part>>>();
            try {
                for (var range : ranges)
                    jobs.add(
                            pool.submit(
                                    () ->
                                            audit(
                                                    root,
                                                    date,
                                                    manifest.settings(),
                                                    range.members(),
                                                    Map.of(range.table(), range.paths()),
                                                    expected)));
                for (var job : jobs) result.addAll(ParallelConversion.await(job));
            } catch (IOException | RuntimeException | Error failure) {
                pool.shutdownNow();
                throw failure;
            }
        }
        return result;
    }

    // 最终验收同时核对真实包目录、整包 SHA 和目录里实际存在的 Parquet 文件。
    static void verifySource(Path root, SourceArchive.Input input, Publication.Manifest manifest)
            throws IOException {
        var stamp = SourceArchive.stamp(input.path());
        var identity = manifest.archive();
        if (stamp.size() != identity.bytes()
                || !input.path().getFileName().toString().equals(identity.name()))
            throw new IOException("发布清单与原包身份不符 " + input.path());
        var selected = Set.copyOf(manifest.coverage().requestedSymbols());
        try (var archive = new SourceArchive(input, manifest.settings())) {
            var catalog = archive.catalog();
            if (!catalog.anomalies().isEmpty()
                    || !catalog.gaps(selected).isEmpty()
                    || catalog.members().size() != manifest.coverage().archiveCsvMembers()
                    || catalog.members().stream().mapToLong(SourceArchive.Member::bytes).sum()
                            != identity.archiveCsvBytes())
                throw new IOException("原包目录或四表覆盖不符 " + input.path());
            var actual = new HashMap<String, SourceArchive.Member>();
            for (var member : catalog.members()) {
                if (selected.isEmpty() || selected.contains(member.symbol()))
                    actual.put(member.id(), member);
            }
            for (var member : manifest.members()) {
                var source = actual.remove(member.id());
                if (source == null
                        || !source.path().equals(member.path())
                        || !source.directory().equals(member.directory())
                        || source.bytes() != member.csvBytes())
                    throw new IOException("原包成员重复或不符 " + member.id());
            }
            if (!actual.isEmpty()) throw new IOException("发布中缺少原包成员 " + actual.keySet());
        }
        if (!identity.sha256().equals(Digests.file(input.path())))
            throw new IOException("原包 SHA-256 已变化 " + input.path());
        ArchiveConversion.unchanged(input.path(), stamp);
        var declared =
                manifest.parts().stream()
                        .map(part -> root.resolve(part.path()))
                        .collect(Collectors.toSet());
        try (var files = Files.walk(root)) {
            var actual =
                    files.filter(file -> file.getFileName().toString().endsWith(".parquet"))
                            .collect(Collectors.toSet());
            if (!declared.equals(actual)) throw new IOException("实际 Parquet 文件与发布清单不同 " + root);
        }
    }

    // 按已知成员重算完整字段摘要。每个成员的行号必须从 1 连续递增，即使跨分片。
    static List<Publication.Part> audit(
            Path root,
            LocalDate date,
            Settings settings,
            List<Publication.Member> sources,
            Map<SourceSchema.Table, List<Path>> paths,
            Map<String, Publication.Part> expected)
            throws IOException {
        var members = new HashMap<String, MemberCheck>();
        String day = SourceCsv.basicDay(date);
        for (var member : sources) {
            var table = SourceSchema.Table.named(member.table());
            var header = member.header();
            if (!SourceArchive.isSymbol(member.symbol())
                    || !member.id().equals(day + "/" + member.symbol() + "/" + member.table())
                    || !SourceArchive.validLineage(
                            member.path(), member.directory(), day, member.symbol(), table.filename)
                    || !(table.chinese.equals(header.columns())
                            || table.english.equals(header.columns()))
                    || !List.of("UTF-8", "GB18030").contains(header.encoding())
                    || (header.bom() && !header.encoding().equals("UTF-8"))
                    || member.csvBytes() <= 0
                    || member.rows() < 0
                    || member.unknownTimes() < 0
                    || member.unknownTimes() > member.rows()
                    || !isDigest(member.sourceSha256())
                    || !isDigest(member.valueSha256())
                    || members.putIfAbsent(member.id(), new MemberCheck(member)) != null) {
                throw new IOException("成员清单有冲突 " + member.path());
            }
        }

        var parts = new ArrayList<Publication.Part>();
        for (var table : SourceSchema.Table.values()) {
            var ordered = new String[] {""};
            for (Path path : paths.getOrDefault(table, List.of())) {
                String relative = root.relativize(path).toString().replace('\\', '/');
                long bytes = Files.size(path);
                String hash = Digests.file(path);
                var recorded = expected.get(relative);
                if (recorded != null
                        && (!recorded.sha256().equals(hash) || recorded.bytes() != bytes)) {
                    throw new IOException(
                            "分片摘要或文件大小不同 " + path + " 预期 " + recorded.sha256() + " 实际 " + hash);
                }
                long rows = 0;
                var partRange = new ParquetData.Ranges();
                int groups;
                try (var reader = ParquetData.open(path)) {
                    ParquetData.verifyHeader(reader, table, date);
                    var footer = reader.getRowGroups();
                    groups = footer.size();
                    if (groups == 0) throw new IOException("空分片");
                    for (var block : footer) {
                        if (block.getColumns().stream()
                                .anyMatch(column -> column.getCodec() != settings.compression())) {
                            throw new IOException("分片编码与清单不符");
                        }
                        var stats = ParquetData.footerRange(block);
                        var observed = new ParquetData.Ranges();
                        var schema = ParquetData.schema(table);
                        var pages = reader.readNextRowGroup();
                        if (pages == null || pages.getRowCount() != block.getRowCount())
                            throw new IOException("行组行数不符");
                        ParquetData.readGroup(
                                pages,
                                schema,
                                schema,
                                group -> {
                                    String id = group.getString(ParquetData.ID, 0);
                                    long number = group.getLong(ParquetData.ROW, 0);
                                    var check = members.get(id);
                                    if (check == null
                                            || !check.member.table().equals(table.name)
                                            || number != ++check.rows
                                            || number > check.member.rows()) {
                                        throw new IOException(
                                                "成员或行号缺失、重复或超界 " + id + " 行 " + number);
                                    }
                                    var row = ParquetData.decode(group, table);
                                    if (!check.member.symbol().equals(row.symbol())
                                            || !day.equals(row.values()[1])
                                            || ordered[0].compareTo(row.symbol()) > 0) {
                                        throw new IOException(
                                                "证券、日期或布局顺序不符 " + id + " 行 " + number);
                                    }
                                    ordered[0] = row.symbol();
                                    var rawTime = (Long) row.values()[2];
                                    Long calculated =
                                            rawTime == null
                                                    ? null
                                                    : SourceSchema.eventMillis(
                                                            rawTime.toString(), rawTime, date);
                                    if (!Objects.equals(calculated, row.eventMs())) {
                                        throw new IOException(
                                                "event_ts 与源时间不符 " + id + " 行 " + number);
                                    }
                                    if (row.eventMs() == null) check.unknownTimes++;
                                    check.hash.row(number, row);
                                    observed.add(row.symbol(), row.eventMs());
                                });
                        if (!stats.equals(observed.build()))
                            throw new IOException("行组 min/max 与实际值不符");
                        partRange.add(stats);
                        rows += block.getRowCount();
                    }
                } catch (IOException | RuntimeException e) {
                    throw new IOException("回读失败 " + path + " " + e.getMessage(), e);
                }
                var actual =
                        new Publication.Part(
                                relative, table.name, bytes, hash, rows, groups, partRange.build());
                if (recorded != null && !recorded.equals(actual))
                    throw new IOException("分片统计不同 " + path);
                parts.add(actual);
            }
        }
        for (var check : members.values()) {
            String hash = check.hash.finish();
            if (check.rows != check.member.rows()
                    || check.unknownTimes != check.member.unknownTimes()
                    || !hash.equals(check.member.valueSha256())) {
                throw new IOException(
                        "成员完整值摘要或记录数不同 "
                                + check.member.path()
                                + " 行数 "
                                + check.rows
                                + "/"
                                + check.member.rows()
                                + " 摘要 "
                                + hash
                                + "/"
                                + check.member.valueSha256());
            }
        }
        return parts;
    }

    private static boolean isDigest(String digest) {
        return digest != null && digest.matches("[a-f0-9]{64}");
    }
}
