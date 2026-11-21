package com.zoutrankil.batch.l2;

import com.zoutrankil.batch.l2.L2BatchState.Job;
import com.zoutrankil.batch.l2.L2BatchState.SourceFingerprint;
import com.zoutrankil.batch.l2.archive.DfcfCsvParser;

import java.io.IOException;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.List;

/** 日特征来源端口：发现证券、固定输入身份并解析单日数据。 */
interface L2DailyFeatureSource {
    // 来源语义变化时升级版本，避免复用旧结果。
    default String parserVersion() {
        return L2DailyFeaturePipeline.PARSER_VERSION;
    }

    // 返回待处理证券；不符合来源目录规则的条目记入 ignored。
    List<Job> discover(Path source, List<String> ignored) throws IOException;

    // 计算可复查的输入身份，maxBytes 是单个文件的字节上限。
    SourceFingerprint fingerprint(Path source, long maxBytes) throws IOException;

    // 将指定证券和业务日期的来源转换为生产日记录。
    DfcfCsvParser.ProductionDay parse(Path source, String symbol, LocalDate date, long maxBytes)
            throws IOException;
}
