package com.zoutrankil.market.cn.l2.research;

import org.apache.parquet.hadoop.metadata.CompressionCodecName;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;

record Settings(
        long rowGroupBytes,
        long partBytes,
        long tempBytes,
        int archiveMemoryKiB,
        String codec,
        int workers,
        long readAheadBytes,
        long rangePackedBytes) {
    static final long MIB = 1024L * 1024;
    static final String FILE = "l2-research.properties";

    Settings(
            long rowGroupBytes,
            long partBytes,
            long tempBytes,
            int archiveMemoryKiB,
            String codec) {
        this(rowGroupBytes, partBytes, tempBytes, archiveMemoryKiB, codec, 1, 768 * MIB, 64 * MIB);
    }

    static Settings load(Map<String, String> overrides) throws IOException {
        var properties = new Properties();
        String config = System.getProperty("l2.research.config");
        try (var stream =
                config == null
                        ? Settings.class.getResourceAsStream("/" + FILE)
                        : Files.newInputStream(Path.of(config))) {
            if (stream == null) throw new IOException("缺少 " + FILE);
            properties.load(stream);
        }
        long group = number(overrides, properties, "row-group-mib", 256) * MIB;
        long part = number(overrides, properties, "part-mib", 8192) * MIB;
        if (part < group) throw new IllegalArgumentException("--part-mib 必须至少为行组大小");
        long temp = number(overrides, properties, "temp-mib", 4_194_304) * MIB;
        int memory = number(overrides, properties, "archive-memory-mib", 4096) * 1024;
        String codec = overrides.getOrDefault("codec", properties.getProperty("codec"));
        if (!"ZSTD".equals(codec) && !"GZIP".equals(codec)) {
            throw new IllegalArgumentException("codec 可选 ZSTD 或 GZIP");
        }
        int workers = number(overrides, properties, "workers", 32);
        long ahead = number(overrides, properties, "read-ahead-mib", 4096) * MIB;
        long range = number(overrides, properties, "range-packed-mib", 512) * MIB;
        if (range > ahead) throw new IllegalArgumentException("压缩分组目标大于预读预算");
        return new Settings(group, part, temp, memory, codec, workers, ahead, range);
    }

    private static int number(
            Map<String, String> overrides, Properties properties, String key, int maximum) {
        int value = Integer.parseInt(overrides.getOrDefault(key, properties.getProperty(key)));
        if (value < 1 || value > maximum)
            throw new IllegalArgumentException(key + " 超出范围 [1," + maximum + "]");
        return value;
    }

    CompressionCodecName compression() {
        return CompressionCodecName.valueOf(codec);
    }
}
