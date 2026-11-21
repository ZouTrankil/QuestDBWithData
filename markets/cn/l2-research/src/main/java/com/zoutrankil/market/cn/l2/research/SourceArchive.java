package com.zoutrankil.market.cn.l2.research;

import org.apache.commons.compress.archivers.sevenz.SevenZArchiveEntry;
import org.apache.commons.compress.archivers.sevenz.SevenZFile;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

final class SourceArchive implements AutoCloseable {
    record Input(LocalDate date, Path path) {}

    record Member(
            SevenZArchiveEntry entry,
            String path,
            String directory,
            String symbol,
            SourceSchema.Table table,
            String id,
            long bytes) {}

    record Gap(String symbol, List<String> tables) {}

    record Catalog(List<Member> members, Set<String> symbols, List<String> anomalies) {
        List<Gap> gaps(Set<String> requested) {
            var selected = requested.isEmpty() ? symbols : requested;
            var present = new TreeMap<String, EnumSet<SourceSchema.Table>>();
            for (var member : members) {
                present.computeIfAbsent(
                                member.symbol(),
                                ignored -> EnumSet.noneOf(SourceSchema.Table.class))
                        .add(member.table());
            }
            var gaps = new ArrayList<Gap>();
            for (String symbol : new TreeSet<>(selected)) {
                var missing = EnumSet.allOf(SourceSchema.Table.class);
                if (present.containsKey(symbol)) missing.removeAll(present.get(symbol));
                if (!missing.isEmpty())
                    gaps.add(new Gap(symbol, missing.stream().map(table -> table.name).toList()));
            }
            return gaps;
        }
    }

    private final SevenZFile archive;
    private final Input input;

    SourceArchive(Input input, Settings settings) throws IOException {
        this.input = input;
        try {
            archive =
                    SevenZFile.builder()
                            .setFile(input.path().toFile())
                            .setMaxMemoryLimitKiB(settings.archiveMemoryKiB())
                            .get();
        } catch (IOException e) {
            throw new IOException(input.path() + " 无法打开 7z", e);
        }
    }

    static NavigableMap<LocalDate, Input> discover(Path directory, LocalDate from, LocalDate to)
            throws IOException {
        var inputs = new TreeMap<LocalDate, Input>();
        String first = SourceCsv.basicDay(from);
        String last = SourceCsv.basicDay(to);
        try (var paths = Files.list(directory)) {
            for (Path path : paths.sorted().toList()) {
                String name = path.getFileName().toString();
                if (!name.matches("[0-9]{8}\\.7[zZ]")) continue;
                String day = name.substring(0, 8);
                if (day.compareTo(first) < 0 || day.compareTo(last) > 0) continue;
                var date = LocalDate.parse(day, DateTimeFormatter.BASIC_ISO_DATE);
                if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS))
                    throw new IOException("归档不是普通文件 " + path);
                if (inputs.putIfAbsent(date, new Input(date, path)) != null) {
                    throw new IOException(
                            "一日有多个归档 " + date + " " + inputs.get(date).path() + " " + path);
                }
            }
        }
        if (inputs.isEmpty()) throw new IOException("所选日期范围内没有 YYYYMMDD.7z 日包 " + directory);
        return inputs;
    }

    // 先用 7z 目录盘点所有路径。只接受供应商四表路径，重复的物理或逻辑成员都报告。
    Catalog catalog() {
        var members = new ArrayList<Member>();
        var names = new HashSet<String>();
        var ids = new HashSet<String>();
        var symbols = new TreeSet<String>();
        var anomalous = new ArrayList<String>();
        String day = SourceCsv.basicDay(input.date());
        for (var entry : archive.getEntries()) {
            String original = entry.getName();
            String name = original == null ? "" : original.replace('\\', '/');
            if (entry.isDirectory() && name.endsWith("/"))
                name = name.substring(0, name.length() - 1);
            String[] components = name.split("/", -1);
            if (!safe(components) || entry.isAntiItem()) {
                anomalous.add("不安全的成员 " + original);
                continue;
            }
            if (!names.add(name)) {
                anomalous.add("重复的成员路径 " + original);
                continue;
            }
            if (entry.isDirectory()) {
                if (components.length <= 2 && isSymbol(components[components.length - 1])) {
                    symbols.add(components[components.length - 1]);
                }
                continue;
            }
            String filename = components[components.length - 1];
            if (!filename.toLowerCase(Locale.ROOT).endsWith(".csv")) continue;
            if (components.length < 2
                    || components.length > 3
                    || !isSymbol(components[components.length - 2])
                    || (components.length == 3 && dateRootConflict(components[0], day))) {
                anomalous.add("CSV 路径与日包不符 " + original);
                continue;
            }
            String symbol = components[components.length - 2];
            symbols.add(symbol);
            SourceSchema.Table table = null;
            for (var candidate : SourceSchema.Table.values())
                if (candidate.filename.equals(filename)) table = candidate;
            if (table == null) {
                anomalous.add("未知 CSV 成员 " + original);
                continue;
            }
            String id = day + "/" + symbol + "/" + table.name;
            if (!ids.add(id)) {
                anomalous.add("重复的证券/表成员 " + original + " " + id);
                continue;
            }
            members.add(
                    new Member(
                            entry,
                            original,
                            name.substring(0, name.lastIndexOf('/')),
                            symbol,
                            table,
                            id,
                            entry.getSize()));
        }
        if (members.isEmpty()) anomalous.add("没有通联四表成员");
        return new Catalog(List.copyOf(members), Set.copyOf(symbols), List.copyOf(anomalous));
    }

    private static boolean dateRootConflict(String prefix, String day) {
        return prefix.length() == 8 && SourceSchema.asciiDigits(prefix) && !day.equals(prefix);
    }

    static boolean isSymbol(String text) {
        return text.length() == 6 && SourceSchema.asciiDigits(text);
    }

    private static boolean safe(String[] components) {
        for (String part : components) {
            if (part.isEmpty()
                    || part.equals(".")
                    || part.equals("..")
                    || part.indexOf(':') >= 0
                    || part.chars().anyMatch(Character::isISOControl)) return false;
        }
        return true;
    }

    static boolean validLineage(
            String path, String directory, String day, String symbol, String filename) {
        String canonical = path.replace('\\', '/');
        String[] components = canonical.split("/", -1);
        return safe(components)
                && (components.length == 2 || components.length == 3)
                && components[components.length - 2].equals(symbol)
                && components[components.length - 1].equals(filename)
                && canonical.substring(0, canonical.lastIndexOf('/')).equals(directory)
                && (components.length == 2 || !dateRootConflict(components[0], day));
    }

    static boolean ordered(List<Member> members) {
        var last = new EnumMap<SourceSchema.Table, String>(SourceSchema.Table.class);
        for (var member : members) {
            String previous = last.put(member.table(), member.symbol());
            if (previous != null && previous.compareTo(member.symbol()) > 0) return false;
        }
        return true;
    }

    List<ArchiveBlocks.Block> independentBlocks(
            List<Member> selected, long bytes, Settings settings) {
        return ArchiveBlocks.independent(archive, selected, bytes, settings);
    }

    String location(Member member) {
        return input.path() + " :: " + member.path();
    }

    // 调用方始终按目录原顺序打开 7z 成员，solid 块向前读。
    InputStream open(Member member) throws IOException {
        try {
            return archive.getInputStream(member.entry());
        } catch (IOException e) {
            throw new IOException(location(member) + " 无法解压", e);
        }
    }

    static BasicFileAttributes stamp(Path path) throws IOException {
        return Files.readAttributes(path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
    }

    @Override
    public void close() throws IOException {
        archive.close();
    }
}
