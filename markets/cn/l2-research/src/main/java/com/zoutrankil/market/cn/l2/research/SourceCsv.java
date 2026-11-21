package com.zoutrankil.market.cn.l2.research;

import com.zoutrankil.market.cn.l2.csv.CsvRecords;

import org.apache.commons.io.input.BoundedInputStream;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.PushbackInputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

final class SourceCsv implements AutoCloseable {
    private static final Charset GB18030 = Charset.forName("GB18030");
    private static final byte[] UTF8_BOM = {(byte) 0xef, (byte) 0xbb, (byte) 0xbf};

    record Header(String encoding, boolean bom, List<String> columns) {}

    private record HeaderAttempt(Charset charset, List<String> columns, boolean decoded) {}

    private final CsvRecords.BufferedPushbackReader reader;
    private final MessageDigest raw = Digests.sha256();
    private final BoundedInputStream counted;
    private final String memberLocation;
    private final SourceSchema.Table table;
    private final Header header;
    private final Charset charset;
    private long number;

    SourceCsv(InputStream input, SourceSchema.Table table, String memberLocation)
            throws IOException {
        this.table = table;
        this.memberLocation = memberLocation;
        counted = BoundedInputStream.builder().setInputStream(new BufferedInputStream(input)).get();
        var stream = new PushbackInputStream(new DigestInputStream(counted, raw), 3);
        // 先用单字节映射读 CSV 边界。两种来源编码的多字节序列都不会包含逗号、引号或换行。
        try {
            byte[] prefix = stream.readNBytes(3);
            boolean bom = Arrays.equals(prefix, UTF8_BOM);
            if (!bom) stream.unread(prefix);
            reader =
                    new CsvRecords.BufferedPushbackReader(
                            new InputStreamReader(stream, StandardCharsets.ISO_8859_1));
            var bytes = rawRecord();
            if (bytes == null) throw new IOException(location() + " 无表头");
            var utf8 = tryHeader(bytes, StandardCharsets.UTF_8);
            var gb = bom || matches(utf8) ? null : tryHeader(bytes, GB18030);
            var matched = matches(utf8) ? utf8 : gb;
            if (!matches(matched)) {
                // 用匹配到的表头前缀选诊断位置，避免错误编码把后续坏列报成第 1 列。
                var closest =
                        gb != null && headerMismatch(gb.columns()) > headerMismatch(utf8.columns())
                                ? gb
                                : utf8;
                String issue =
                        closest.decoded()
                                ? " 表头漂移，实际表头 " + closest.columns()
                                : " 表头无法按 " + closest.charset().name() + " 解码";
                throw new IOException(
                        location() + " 列 " + (headerMismatch(closest.columns()) + 1) + issue);
            }
            charset = matched.charset();
            header = new Header(charset.name(), bom, List.copyOf(matched.columns()));
        } catch (IOException | RuntimeException e) {
            stream.close();
            throw e;
        }
    }

    private int headerMismatch(List<String> actual) {
        return Math.max(firstMismatch(actual, table.chinese), firstMismatch(actual, table.english));
    }

    private static int firstMismatch(List<String> actual, List<String> expected) {
        int i = 0;
        while (i < actual.size() && i < expected.size() && actual.get(i).equals(expected.get(i)))
            i++;
        return i;
    }

    private boolean matches(HeaderAttempt actual) {
        return actual != null
                && actual.decoded()
                && (table.english.equals(actual.columns())
                        || table.chinese.equals(actual.columns()));
    }

    private static HeaderAttempt tryHeader(List<String> values, Charset charset) {
        var result = new ArrayList<String>(values.size());
        try {
            for (String value : values) result.add(decode(value, charset));
            return new HeaderAttempt(charset, result, true);
        } catch (CharacterCodingException e) {
            return new HeaderAttempt(charset, result, false);
        }
    }

    private static String decode(String bytes, Charset charset) throws CharacterCodingException {
        for (int i = 0; i < bytes.length(); i++) {
            if (bytes.charAt(i) > 127) {
                return charset.newDecoder()
                        .decode(ByteBuffer.wrap(bytes.getBytes(StandardCharsets.ISO_8859_1)))
                        .toString();
            }
        }
        return bytes;
    }

    private List<String> rawRecord() throws IOException {
        try {
            return CsvRecords.readRecord(reader);
        } catch (IOException e) {
            throw new IOException(location() + " " + e.getMessage(), e);
        }
    }

    SourceSchema.Row next(String symbol, LocalDate date, String basicDay) throws IOException {
        number++;
        var cells = rawRecord();
        if (cells == null) {
            number--;
            return null;
        }
        for (int i = 0; i < cells.size(); i++) {
            try {
                cells.set(i, decode(cells.get(i), charset));
            } catch (CharacterCodingException e) {
                throw new IOException(
                        location()
                                + " 列 "
                                + (i + 1)
                                + " "
                                + (i < header.columns().size() ? header.columns().get(i) : "")
                                + " 无法按 "
                                + charset.name()
                                + " 解码",
                        e);
            }
        }
        return SourceSchema.parse(
                table, cells, header.columns(), symbol, basicDay, date, memberLocation, number);
    }

    static String basicDay(LocalDate date) {
        return date.format(DateTimeFormatter.BASIC_ISO_DATE);
    }

    Header header() {
        return header;
    }

    long number() {
        return number;
    }

    String location() {
        return memberLocation + " 记录 " + number;
    }

    long rawBytes() {
        return counted.getCount();
    }

    String rawSha256() {
        return Digests.hex(raw.digest());
    }

    @Override
    public void close() throws IOException {
        reader.close();
    }
}
