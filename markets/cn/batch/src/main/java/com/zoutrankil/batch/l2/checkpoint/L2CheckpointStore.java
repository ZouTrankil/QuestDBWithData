package com.zoutrankil.batch.l2;

import com.fasterxml.jackson.databind.JsonNode;

import java.io.IOException;
import java.nio.file.Path;

/** 输出目录锁、日志、结果和检查点的文件操作端口。 */
interface L2CheckpointStore {
    interface RootLock extends AutoCloseable {
        @Override
        void close() throws IOException;
    }

    interface TextLog extends AutoCloseable {
        void write(String text) throws IOException;

        void newLine() throws IOException;

        void flush() throws IOException;

        @Override
        void close() throws IOException;
    }

    @FunctionalInterface
    interface Aggregate {
        void write(TextLog writer) throws IOException;
    }

    // 创建输出目录，并为一次运行独占输出根目录。
    void createDirectory(Path directory) throws IOException;

    RootLock lock(Path root) throws IOException;

    // 打开进度或错误日志，append 用于补记失败。
    TextLog log(Path file) throws IOException;

    void append(Path file, String text) throws IOException;

    // JSON 和文本结果通过实现方的发布协议写入。
    void json(Path file, Object value) throws IOException;

    void text(Path file, String value) throws IOException;

    // 读取检查点或验证已有单证券结果。
    JsonNode checkpoint(Path file) throws IOException;

    boolean readableResult(Path file) throws IOException;

    boolean exists(Path file);

    // 内容摘要用于复用和汇总前的完整性检查。
    String hash(Path file) throws IOException;

    JsonNode readJson(Path file) throws IOException;

    String readText(Path file) throws IOException;

    void delete(Path file) throws IOException;

    // 由回调写入汇总内容，成功发布后返回摘要。
    String aggregate(Path destination, Aggregate action) throws IOException;
}
