package com.zoutrankil.market.cn.l2.research;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

final class Digests {
    private Digests() {}

    static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new AssertionError(e);
        }
    }

    static String hex(byte[] bytes) {
        return HexFormat.of().formatHex(bytes);
    }

    static String file(Path path) throws IOException {
        var hash = sha256();
        try (var input = Files.newInputStream(path)) {
            byte[] buffer = new byte[1024 * 1024];
            for (int length; (length = input.read(buffer)) != -1; ) {
                if (Thread.currentThread().isInterrupted()) throw new IOException("运行已中断 " + path);
                hash.update(buffer, 0, length);
            }
        }
        return hex(hash.digest());
    }

    static final class Values {
        private final MessageDigest hash = sha256();
        private final byte[] buffer = new byte[1024];
        private int position;

        Values(SourceSchema.Table table) {
            string(SourceSchema.VERSION);
            string(table.name);
        }

        // 固定大端编码。类型标记和长度把 null、空串、空白、数字及行列边界分开。
        void row(long number, SourceSchema.Row row) {
            integer(number);
            integer(row.values().length);
            for (int i = 0; i < row.values().length; i++) {
                Object value = row.values()[i];
                String blank = row.blanks().get(i);
                if (blank != null) {
                    tag(4);
                    string(blank);
                } else {
                    value(value);
                }
            }
            value(row.eventMs());
        }

        private void value(Object value) {
            switch (value) {
                case null -> tag(0);
                case String text -> {
                    tag(1);
                    string(text);
                }
                case Long number -> {
                    tag(2);
                    integer(number);
                }
                case BigDecimal decimal -> {
                    tag(3);
                    bytes(decimal.unscaledValue().toByteArray());
                }
                default -> throw new IllegalArgumentException("未知摘要值类型 " + value.getClass());
            }
        }

        private void integer(long value) {
            if (position > buffer.length - Long.BYTES) flush();
            for (int i = position + Long.BYTES - 1; i >= position; i--) {
                buffer[i] = (byte) value;
                value >>>= 8;
            }
            position += Long.BYTES;
        }

        private void tag(int value) {
            if (position == buffer.length) flush();
            buffer[position++] = (byte) value;
        }

        private void string(String value) {
            bytes(value.getBytes(StandardCharsets.UTF_8));
        }

        private void bytes(byte[] value) {
            integer(value.length);
            if (position > buffer.length - value.length) flush();
            if (value.length > buffer.length) {
                hash.update(value);
                return;
            }
            System.arraycopy(value, 0, buffer, position, value.length);
            position += value.length;
        }

        // 批量送入摘要，固定大端编码、字段边界和原摘要口径都保持一致。
        private void flush() {
            if (position == 0) return;
            hash.update(buffer, 0, position);
            position = 0;
        }

        String finish() {
            flush();
            return hex(hash.digest());
        }
    }
}
