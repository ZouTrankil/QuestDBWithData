package com.zoutrankil.batch.l2;

import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.WRITE;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.UUID;

final class L2FeatureFiles {
    private static final ObjectMapper JSON = new ObjectMapper();

    private L2FeatureFiles() {}

    // 把对象序列化后原子写入目标文件。
    static void atomicJson(Path target, Object value) throws IOException {
        atomicText(target, JSON.writerWithDefaultPrettyPrinter().writeValueAsString(value) + "\n");
    }

    // 把文本写入临时文件，再原子替换目标。
    static void atomicText(Path target, String text) throws IOException {
        Path temp = temporary(target);
        try {
            try (FileChannel channel = FileChannel.open(temp, CREATE_NEW, WRITE)) {
                ByteBuffer bytes = ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
                while (bytes.hasRemaining()) channel.write(bytes);
                channel.force(true);
            }
            replaceAtomically(temp, target);
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    @FunctionalInterface
    interface AtomicMove {
        void move(Path source, Path target) throws IOException;
    }

    // 先完成临时产物，再以原子移动发布。
    static void replaceAtomically(Path source, Path target) throws IOException {
        replaceAtomically(
                source,
                target,
                (from, to) ->
                        Files.move(
                                from,
                                to,
                                StandardCopyOption.ATOMIC_MOVE,
                                StandardCopyOption.REPLACE_EXISTING));
    }

    // 先完成临时产物，再以原子移动发布。
    static void replaceAtomically(Path source, Path target, AtomicMove move) throws IOException {
        // Windows 短暂共享锁会拒绝替换；只在临时文件仍存在时有限重试。
        for (int attempt = 0; ; attempt++) {
            try {
                move.move(source, target);
                return;
            } catch (AccessDeniedException denied) {
                if (attempt >= 4 || !Files.isRegularFile(source, LinkOption.NOFOLLOW_LINKS))
                    throw denied;
                try {
                    Thread.sleep(50L << attempt);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted while replacing feature file", interrupted);
                }
            }
        }
    }

    // 在目标旁创建临时路径，保证发布处于同一文件系统。
    static Path temporary(Path target) {
        return target.resolveSibling(target.getFileName() + ".tmp-" + UUID.randomUUID());
    }

    // 将文件内容刷到存储，减少崩溃时丢失已发布内容的风险。
    static void force(Path path) throws IOException {
        try (var channel = FileChannel.open(path, WRITE)) {
            channel.force(true);
        }
    }

    // 按文件内容计算 SHA-256。
    static String sha256(Path file) throws IOException {
        var digest = digest();
        try (InputStream input = Files.newInputStream(file)) {
            transferDigest(input, digest);
        }
        return hex(digest);
    }

    // 流式读取内容并更新摘要，避免把整个文件载入内存。
    static void transferDigest(InputStream input, MessageDigest digest) throws IOException {
        byte[] bytes = new byte[65536];
        for (int count; (count = input.read(bytes)) != -1; ) digest.update(bytes, 0, count);
    }

    // 创建 SHA-256 摘要器。
    static MessageDigest digest() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }

    // 按 UTF-8 将文本加入摘要。
    static void update(MessageDigest digest, String text) {
        digest.update(text.getBytes(StandardCharsets.UTF_8));
    }

    // 把摘要结果编码为十六进制。
    static String hex(MessageDigest digest) {
        return HexFormat.of().formatHex(digest.digest());
    }
}
