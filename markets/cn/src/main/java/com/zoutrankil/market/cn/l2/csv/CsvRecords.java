package com.zoutrankil.market.cn.l2.csv;

import java.io.IOException;
import java.io.PushbackReader;
import java.io.Reader;
import java.util.ArrayList;
import java.util.List;

/** 按逻辑记录读取 CSV，保留引号内换行、空白和尾部空列。 */
public final class CsvRecords {
    private static final int MAX_COLUMNS = 256, MAX_RECORD_CHARS = 2_000_000;

    private CsvRecords() {}

    // 读取一条 CSV 记录，处理引号、换行和字段长度限制。
    public static List<String> readRecord(PushbackReader in) throws IOException {
        var row = new ArrayList<String>();
        var field = new StringBuilder();
        boolean quoted = false, closedQuote = false, any = false;
        int recordChars = 0;
        while (true) {
            int value = in.read();
            if (value < 0) {
                if (quoted)
                    throw new IOException(
                            "Unterminated quoted CSV field, column " + (row.size() + 1));
                if (!any && row.isEmpty() && field.isEmpty()) return null;
                addField(row, field);
                return row;
            }
            any = true;
            char c = (char) value;
            if (++recordChars > MAX_RECORD_CHARS)
                throw new IOException(
                        "CSV record exceeds character bound, column " + (row.size() + 1));
            if (quoted) {
                if (c == '"') {
                    int next = in.read();
                    if (next == '"') field.append('"');
                    else {
                        quoted = false;
                        closedQuote = true;
                        if (next >= 0) in.unread(next);
                    }
                } else field.append(c);
                continue;
            }
            if (closedQuote) {
                if (c == ',') {
                    addField(row, field);
                    field.setLength(0);
                    closedQuote = false;
                    continue;
                }
                if (c == '\r' || c == '\n') {
                    consumeLf(in, c);
                    addField(row, field);
                    return row;
                }
                throw new IOException(
                        "Unexpected character after closing quote in CSV, column "
                                + (row.size() + 1));
            }
            if (c == '"') {
                if (field.length() != 0)
                    throw new IOException(
                            "Quote inside unquoted CSV field, column " + (row.size() + 1));
                quoted = true;
            } else if (c == ',') {
                addField(row, field);
                field.setLength(0);
            } else if (c == '\r' || c == '\n') {
                consumeLf(in, c);
                addField(row, field);
                return row;
            } else field.append(c);
        }
    }

    // CSV 状态机只回退一个字符。批量取字符，避免逐字符跨多层同步 Reader。
    public static final class BufferedPushbackReader extends PushbackReader {
        private final Reader source;
        private final char[] buffer = new char[64 * 1024];
        private int position, limit, pushed = -1;
        private boolean closed;

        public BufferedPushbackReader(Reader source) {
            super(source, 1);
            this.source = source;
        }

        @Override
        public int read() throws IOException {
            if (closed) throw new IOException("Stream closed");
            if (pushed >= 0) {
                int result = pushed;
                pushed = -1;
                return result;
            }
            if (limit < 0) return -1;
            if (position == limit) {
                do {
                    limit = source.read(buffer, 0, buffer.length);
                } while (limit == 0);
                position = 0;
                if (limit < 0) return -1;
            }
            return buffer[position++];
        }

        // 把一个字符放回读取器，供下一次解析。
        @Override
        public void unread(int value) throws IOException {
            if (closed) throw new IOException("Stream closed");
            if (pushed >= 0) throw new IOException("Pushback buffer overflow");
            pushed = value & 0xffff;
        }

        @Override
        public void close() throws IOException {
            if (!closed) {
                closed = true;
                super.close();
            }
        }
    }

    // 检查字段长度后加入当前记录。
    private static void addField(List<String> row, StringBuilder field) throws IOException {
        if (row.size() >= MAX_COLUMNS)
            throw new IOException("CSV exceeds column-count bound, column " + (row.size() + 1));
        row.add(field.toString());
    }

    // 处理 CRLF 行尾，保留非 LF 的后续字符。
    private static void consumeLf(PushbackReader in, char c) throws IOException {
        if (c == '\r') {
            int next = in.read();
            if (next >= 0 && next != '\n') in.unread(next);
        }
    }
}
