package com.zoutrankil.market.cn.l2.research;

import org.apache.commons.io.input.BoundedInputStream;
import org.tukaani.xz.BasicArrayCache;
import org.tukaani.xz.LZMA2Options;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.LocalDate;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.zip.CRC32;
import java.util.zip.CheckedInputStream;

final class ParallelConversion {
    record Range(int index, List<ArchiveBlocks.Block> blocks, long start, int bytes) {}

    record Output(
            int index,
            Path directory,
            List<Publication.Member> members,
            Map<SourceSchema.Table, List<Path>> paths) {}

    private record Finished(Output output, byte[] buffer) {}

    private ParallelConversion() {}

    // 按压缩字节分组，证券只归一个任务。大证券也保持成员顺序和完整摘要。
    static List<Range> ranges(List<ArchiveBlocks.Block> blocks, Settings settings) {
        var result = new ArrayList<Range>();
        int first = 0;
        for (int i = 1; i <= blocks.size(); i++) {
            if (i < blocks.size()
                    && blocks.get(i - 1).member().symbol().equals(blocks.get(i).member().symbol()))
                continue;
            long start = blocks.get(first).offset();
            long current = blocks.get(i - 1).end() - start;
            if (current > settings.readAheadBytes() || current > Integer.MAX_VALUE)
                return List.of();
            if (i < blocks.size()) {
                int next = i;
                String symbol = blocks.get(i).member().symbol();
                while (next < blocks.size() && blocks.get(next).member().symbol().equals(symbol))
                    next++;
                if (blocks.get(next - 1).end() - start <= settings.rangePackedBytes()) continue;
            }
            result.add(new Range(result.size(), blocks.subList(first, i), start, (int) current));
            first = i;
        }
        return result;
    }

    // 唯一读盘方按物理偏移前进。每个在途任务持有一个可复用的压缩缓冲区。
    static List<Output> write(
            Path stage,
            SourceArchive.Input input,
            Settings settings,
            List<Range> ranges,
            DayProgress progress)
            throws IOException {
        int maximum = ranges.stream().mapToInt(Range::bytes).max().orElseThrow();
        int slots =
                (int)
                        Math.min(
                                Math.min(settings.workers(), ranges.size()),
                                settings.readAheadBytes() / maximum);
        progress.activeWorkers = slots;
        progress.phase("convert_parallel");
        var buffers = new ArrayDeque<byte[]>();
        for (int i = 0; i < slots; i++) buffers.add(new byte[maximum]);
        var outputs = new Output[ranges.size()];
        try (var reader =
                        FileChannel.open(
                                input.path(), StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS);
                var workers = Executors.newFixedThreadPool(slots)) {
            var pending = new ExecutorCompletionService<Finished>(workers);
            try {
                for (var range : ranges) {
                    if (buffers.isEmpty()) collect(pending, outputs, buffers);
                    byte[] data = buffers.removeFirst();
                    var window = ByteBuffer.wrap(data, 0, range.bytes());
                    reader.position(range.start());
                    while (window.hasRemaining()) {
                        ArchiveConversion.checkInterrupted();
                        if (reader.read(window) < 0)
                            throw new IOException("压缩分组读取提前结束 " + input.path());
                    }
                    progress.packed.add(range.bytes());
                    pending.submit(
                            () ->
                                    new Finished(
                                            writeRange(
                                                    stage, input, settings, range, data, progress),
                                            data));
                }
                while (buffers.size() < slots) collect(pending, outputs, buffers);
            } catch (IOException | RuntimeException | Error failure) {
                workers.shutdownNow();
                throw failure;
            }
        }
        return List.of(outputs);
    }

    private static void collect(
            ExecutorCompletionService<Finished> pending,
            Output[] outputs,
            ArrayDeque<byte[]> buffers)
            throws IOException {
        try {
            var result = await(pending.take());
            buffers.addLast(result.buffer());
            outputs[result.output().index()] = result.output();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("等待转存分组时中断", e);
        }
    }

    private static Output writeRange(
            Path stage,
            SourceArchive.Input input,
            Settings settings,
            Range range,
            byte[] data,
            DayProgress progress)
            throws IOException {
        Path directory = stage.resolve(".range-" + range.index());
        var members = new ArrayList<Publication.Member>();
        var paths = new EnumMap<SourceSchema.Table, List<Path>>(SourceSchema.Table.class);
        try (var writers = new ParquetData.Writers(directory, input.date(), settings)) {
            var lzma = new LZMA2Options();
            for (var block : range.blocks()) {
                ArchiveConversion.checkInterrupted();
                var member = block.member();
                String location = input.path() + " :: " + member.path();
                int start = (int) (block.offset() - range.start());
                try {
                    if (block.packedCrc() != null) {
                        var crc = new CRC32();
                        crc.update(data, start, block.length());
                        if (crc.getValue() != block.packedCrc())
                            throw new IOException("7z 压缩块 CRC32 不符");
                    }
                    var encoded = new ByteArrayInputStream(data, start, block.length());
                    lzma.setDictSize(block.dictionary());
                    var crc = new CRC32();
                    try (var decoded = lzma.getInputStream(encoded, BasicArrayCache.getInstance());
                            var checked =
                                    new CheckedInputStream(
                                            BoundedInputStream.builder()
                                                    .setInputStream(decoded)
                                                    .setMaxCount(member.bytes())
                                                    .setPropagateClose(false)
                                                    .get(),
                                            crc)) {
                        var result =
                                ArchiveConversion.convertMember(
                                        input.date(), location, checked, member, writers);
                        if (decoded.read() != -1
                                || crc.getValue() != block.decodedCrc()
                                || encoded.available() != 0) {
                            throw new IOException("7z 成员 CRC32 或压缩块边界不符");
                        }
                        members.add(result);
                        progress.member(result);
                    }
                } catch (IOException | RuntimeException failure) {
                    throw new IOException(location + " " + failure.getMessage(), failure);
                }
            }
            for (var table : SourceSchema.Table.values())
                paths.put(table, List.copyOf(writers.paths(table)));
        }
        progress.ranges.incrementAndGet();
        return new Output(range.index(), directory, members, paths);
    }

    // 写入结束后统一编号，再按各任务原有的证券区间完整回读。不跨区间合并成员摘要。
    static List<Publication.Part> verify(
            Path stage,
            LocalDate date,
            Settings settings,
            List<Output> outputs,
            DayProgress progress)
            throws IOException {
        var sequenced = new ArrayList<Output>();
        var sequence = new EnumMap<SourceSchema.Table, Integer>(SourceSchema.Table.class);
        for (var output : outputs) {
            var paths = new EnumMap<SourceSchema.Table, List<Path>>(SourceSchema.Table.class);
            for (var table : SourceSchema.Table.values()) {
                var numbered = new ArrayList<Path>();
                for (var path : output.paths().get(table)) {
                    Path target =
                            stage.resolve(
                                    Publication.partPath(
                                            table, date, sequence.merge(table, 1, Integer::sum)));
                    Files.createDirectories(target.getParent());
                    numbered.add(Files.move(path, target));
                }
                paths.put(table, numbered);
            }
            if (Files.exists(output.directory())) ArchiveConversion.erase(output.directory());
            sequenced.add(new Output(output.index(), output.directory(), output.members(), paths));
        }

        var all = new ArrayList<Publication.Part>();
        try (var workers =
                Executors.newFixedThreadPool(Math.min(progress.activeWorkers, sequenced.size()))) {
            var pending = new ArrayList<Future<List<Publication.Part>>>();
            try {
                for (var group : sequenced) {
                    pending.add(
                            workers.submit(
                                    () -> verifyRange(stage, date, settings, group, progress)));
                }
                for (var future : pending) all.addAll(await(future));
            } catch (IOException | RuntimeException | Error failure) {
                workers.shutdownNow();
                throw failure;
            }
        }
        // 全局文件编号在并行前已固定。按原表顺序写清单以兼容旧读端。
        var parts = new ArrayList<Publication.Part>();
        for (var table : SourceSchema.Table.values()) {
            for (var part : all) if (part.table().equals(table.name)) parts.add(part);
        }
        return parts;
    }

    private static List<Publication.Part> verifyRange(
            Path stage, LocalDate date, Settings settings, Output group, DayProgress progress)
            throws IOException {
        var parts =
                Verification.audit(stage, date, settings, group.members(), group.paths(), Map.of());
        progress.verifiedRows.add(parts.stream().mapToLong(Publication.Part::rows).sum());
        return parts;
    }

    static <T> T await(Future<T> future) throws IOException {
        try {
            return future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("等待任务时中断", e);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof IOException failure) throw failure;
            throw new IOException("并行任务失败", e.getCause());
        }
    }
}
