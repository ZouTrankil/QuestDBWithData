package com.zoutrankil.batch.l2;

import java.nio.file.Path;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

/**
 * 批处理的固定输入范围和资源限制。
 *
 * @param sourceRoot 来源根目录
 * @param dates 要处理的唯一交易日
 * @param outputRoot 输出根目录，不能与来源目录嵌套
 * @param workers 并发证券数，范围为 1～32
 * @param maxBytesPerFile 单个来源文件的字节上限
 * @param resume 是否核对并复用已有检查点
 * @param symbolsFile 可选的证券名单文件路径
 */
public record L2DailyFeatureBatchRequest(
        Path sourceRoot,
        List<LocalDate> dates,
        Path outputRoot,
        int workers,
        long maxBytesPerFile,
        boolean resume,
        String symbolsFile) {
    public L2DailyFeatureBatchRequest {
        sourceRoot = Objects.requireNonNull(sourceRoot).toAbsolutePath().normalize();
        outputRoot = Objects.requireNonNull(outputRoot).toAbsolutePath().normalize();
        dates = List.copyOf(dates);
        if (workers < 1 || workers > 32)
            throw new IllegalArgumentException("workers must be between 1 and 32");
        if (maxBytesPerFile < 1)
            throw new IllegalArgumentException("max-bytes-per-file must be positive");
        if (dates.isEmpty() || new HashSet<>(dates).size() != dates.size())
            throw new IllegalArgumentException("Explicit unique dates required");
        dates = new TreeSet<>(dates).stream().toList();
    }

    // 解析批处理参数，固定日期、并发数和文件大小上限。
    public static L2DailyFeatureBatchRequest parse(String[] args) throws Exception {
        var options = options(args);
        Path sourceRoot = Path.of(required(options, "--source-root")).toAbsolutePath().normalize();
        Path outputRoot = Path.of(required(options, "--output-root")).toAbsolutePath().normalize();
        int workers = Integer.parseInt(options.getOrDefault("--workers", "1"));
        long maxBytes = Long.parseLong(options.getOrDefault("--max-bytes-per-file", "536870912"));
        String resumeText = options.getOrDefault("--resume", "false");
        if (workers < 1 || workers > 32)
            throw new IllegalArgumentException("workers must be between 1 and 32");
        if (maxBytes < 1) throw new IllegalArgumentException("max-bytes-per-file must be positive");
        if (!Set.of("true", "false").contains(resumeText))
            throw new IllegalArgumentException("resume must be true or false");
        var dates = new TreeSet<LocalDate>();
        for (String text : required(options, "--dates").split(",", -1)) {
            LocalDate date = date(text.strip());
            if (!dates.add(date)) throw new IllegalArgumentException("Duplicate date: " + text);
        }
        String symbolsFile = options.get("--symbols-file");
        return new L2DailyFeatureBatchRequest(
                sourceRoot,
                List.copyOf(dates),
                outputRoot,
                workers,
                maxBytes,
                Boolean.parseBoolean(resumeText),
                symbolsFile);
    }

    // 读取成对的选项与值，并拒绝重复或未知选项。
    private static Map<String, String> options(String[] args) {
        var options = new HashMap<String, String>();
        for (int i = 0; i < args.length; i += 2) {
            if (i + 1 >= args.length || !args[i].startsWith("--"))
                throw new IllegalArgumentException("Expected --option value pairs");
            if (options.put(args[i], args[i + 1]) != null)
                throw new IllegalArgumentException("Duplicate option: " + args[i]);
        }
        if (!Set.of(
                        "--source-root",
                        "--dates",
                        "--output-root",
                        "--workers",
                        "--max-bytes-per-file",
                        "--resume",
                        "--symbols-file")
                .containsAll(options.keySet()))
            throw new IllegalArgumentException("Unknown batch option");
        return options;
    }

    // 读取必填选项，缺失时直接报错。
    private static String required(Map<String, String> options, String name) {
        String value = options.get(name);
        if (value == null || value.isBlank())
            throw new IllegalArgumentException("Required option: " + name);
        return value;
    }

    // 接受 YYYYMMDD 或 ISO 日期并转为业务日期。
    private static LocalDate date(String text) {
        return LocalDate.parse(
                text.length() == 8
                        ? text.substring(0, 4)
                                + "-"
                                + text.substring(4, 6)
                                + "-"
                                + text.substring(6, 8)
                        : text);
    }
}
