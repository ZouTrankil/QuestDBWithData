package com.zoutrankil.market.cn.l2.research;

import org.apache.commons.compress.archivers.sevenz.SevenZArchiveEntry;
import org.apache.commons.compress.archivers.sevenz.SevenZFile;
import org.tukaani.xz.LZMA2InputStream;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.IdentityHashMap;
import java.util.List;

final class ArchiveBlocks {
    record Block(
            SourceArchive.Member member,
            long offset,
            int length,
            int dictionary,
            Long packedCrc,
            long decodedCrc) {
        long end() {
            return offset + length;
        }
    }

    private ArchiveBlocks() {}

    // 固定版本的 SevenZFile 不公开物理块目录。只读取已经过库校验的元数据。
    // 元数据形态或库版本变化时回到原读取路径，绝不猜偏移或拆 solid 块。
    static List<Block> independent(
            SevenZFile reader,
            List<SourceArchive.Member> selected,
            long archiveSize,
            Settings settings) {
        if (!"1.28.0".equals(SevenZFile.class.getPackage().getImplementationVersion()))
            return List.of();
        try {
            Object archive = get(reader, "archive");
            var layout = get(archive, "streamMap");
            var files = (SevenZArchiveEntry[]) get(archive, "files");
            var folders = (Object[]) get(archive, "folders");
            var fileFolders = (int[]) get(layout, "fileFolderIndex");
            var firstPacked = (int[]) get(layout, "folderFirstPackStreamIndex");
            var packedOffsets = (long[]) get(layout, "packStreamOffsets");
            var lengths = (long[]) get(archive, "packSizes");
            var packedDefined = (BitSet) get(archive, "packCrcsDefined");
            var packedCrcs = (long[]) get(archive, "packCrcs");
            long packedStart = Math.addExact(32, (long) get(archive, "packPos"));
            var identities = new IdentityHashMap<SevenZArchiveEntry, Integer>();
            for (int i = 0; i < files.length; i++) identities.put(files[i], i);

            var blocks = new ArrayList<Block>(selected.size());
            long previousEnd = -1;
            String previousSymbol = "";
            for (var member : selected) {
                var entry = member.entry();
                int folderIndex = fileFolders[identities.get(entry)];
                if (folderIndex < 0
                        || !entry.hasStream()
                        || previousSymbol.compareTo(member.symbol()) > 0) return List.of();

                Object folder = folders[folderIndex];
                boolean folderHasCrc = (boolean) get(folder, "hasCrc");
                long folderCrc = (long) get(folder, "crc");
                var inputs = (long[]) get(folder, "packedStreams");
                var unpackSizes = (long[]) get(folder, "unpackSizes");
                var coders = (Object[]) get(folder, "coders");
                if ((int) get(folder, "numUnpackSubStreams") != 1
                        || inputs.length != 1
                        || inputs[0] != 0
                        || unpackSizes.length != 1
                        || unpackSizes[0] != member.bytes()
                        || coders.length != 1
                        || (!entry.getHasCrc() && !folderHasCrc)
                        || (entry.getHasCrc() && folderHasCrc && folderCrc != entry.getCrcValue()))
                    return List.of();
                var coder = coders[0];
                var method = (byte[]) get(coder, "decompressionMethodId");
                var properties = (byte[]) get(coder, "properties");
                if (method.length != 1
                        || method[0] != 0x21
                        || properties == null
                        || properties.length != 1
                        || (long) get(coder, "numInStreams") != 1
                        || (long) get(coder, "numOutStreams") != 1) return List.of();
                int property = properties[0] & 0xff;
                if (property > 36) return List.of();
                int dictionary = (2 | (property & 1)) << ((property >>> 1) + 11);
                if (LZMA2InputStream.getMemoryUsage(dictionary) > settings.archiveMemoryKiB())
                    return List.of();

                int pack = firstPacked[folderIndex];
                long offset = Math.addExact(packedStart, packedOffsets[pack]);
                int length = Math.toIntExact(lengths[pack]);
                long end = Math.addExact(offset, length);
                // 只并行推送连续的已选块，避免稀疏样本触发无关的读盘。
                if (length <= 0
                        || offset < 32
                        || end > archiveSize
                        || (previousEnd >= 0 && previousEnd != offset)) return List.of();
                Long packedCrc =
                        packedDefined != null && packedDefined.get(pack) ? packedCrcs[pack] : null;
                long decodedCrc = entry.getHasCrc() ? entry.getCrcValue() : folderCrc;
                blocks.add(new Block(member, offset, length, dictionary, packedCrc, decodedCrc));
                previousEnd = end;
                previousSymbol = member.symbol();
            }
            return List.copyOf(blocks);
        } catch (ReflectiveOperationException | RuntimeException unsupported) {
            return List.of();
        }
    }

    private static Object get(Object object, String name) throws ReflectiveOperationException {
        var field = object.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(object);
    }
}
