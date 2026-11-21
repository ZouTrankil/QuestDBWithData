package com.zoutrankil.market.cn.l2.research;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

final class ArchiveInspection {
    record HeaderCount(String table, SourceCsv.Header header, int checked) {}

    record Result(
            String date,
            String archive,
            long archiveBytes,
            long csvBytes,
            int symbols,
            int csvMembers,
            Map<String, Integer> memberCounts,
            List<HeaderCount> headers,
            int checkedHeaders,
            List<SourceArchive.Gap> missing,
            List<String> anomalies) {}

    static Result inspect(
            SourceArchive.Input input, Settings settings, int headersPerTable, Set<String> symbols)
            throws IOException {
        try (var archive = new SourceArchive(input, settings)) {
            var catalog = archive.catalog();
            var anomalies = new ArrayList<>(catalog.anomalies());
            var checked = new LinkedHashMap<String, Integer>();
            var counts = new LinkedHashMap<String, Integer>();
            var headers = new LinkedHashMap<HeaderCount, Integer>();
            for (var table : SourceSchema.Table.values()) counts.put(table.name, 0);
            long bytes = 0;
            for (var member : catalog.members()) {
                counts.merge(member.table().name, 1, Integer::sum);
                bytes += member.bytes();
                if (!symbols.isEmpty() && !symbols.contains(member.symbol())) continue;
                if (checked.getOrDefault(member.table().name, 0) >= headersPerTable) continue;
                checked.merge(member.table().name, 1, Integer::sum);
                try (var stream = archive.open(member);
                        var csv = new SourceCsv(stream, member.table(), archive.location(member))) {
                    headers.merge(
                            new HeaderCount(member.table().name, csv.header(), 0), 1, Integer::sum);
                } catch (IOException e) {
                    anomalies.add(archive.location(member) + " " + e.getMessage());
                }
            }
            return new Result(
                    input.date().toString(),
                    input.path().getFileName().toString(),
                    SourceArchive.stamp(input.path()).size(),
                    bytes,
                    catalog.symbols().size(),
                    catalog.members().size(),
                    counts,
                    headers.entrySet().stream()
                            .map(
                                    entry ->
                                            new HeaderCount(
                                                    entry.getKey().table(),
                                                    entry.getKey().header(),
                                                    entry.getValue()))
                            .toList(),
                    checked.values().stream().mapToInt(Integer::intValue).sum(),
                    catalog.gaps(symbols),
                    anomalies);
        }
    }
}
