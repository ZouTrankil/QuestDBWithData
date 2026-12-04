package com.zoutrankil.data.etf.application;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.DoubleNode;
import com.fasterxml.jackson.databind.node.TextNode;
import com.zoutrankil.data.domain.SyncJobDefinition;
import com.zoutrankil.data.domain.SyncJobDefinition.Mode;
import com.zoutrankil.data.domain.SyncRequestIdentity;
import com.zoutrankil.data.etf.mapper.EtfShareMapper;
import com.zoutrankil.data.etf.port.EtfShareWriteSession;
import com.zoutrankil.data.service.PageExecutor;
import com.zoutrankil.data.service.SyncJobRunner;
import com.zoutrankil.data.service.TusharePageService;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;

class EtfShareVersionedAdapterTest {
    private static final LocalDate DAY = LocalDate.of(2026, 9, 28);
    private static final String TARGET = "static-v2-" + "a".repeat(64);
    @TempDir Path temp;

    @Test
    void newLayoutKeepsTheOriginalV3JobAndFreezesADistinctV4Identity() {
        assertSame(EtfShareSyncJobOwner.DEFINITION, EtfShareSyncJobOwner.forLayout(1));
        assertEquals(
                List.of(EtfShareSyncJobOwner.DEFINITION),
                new EtfShareSyncJobOwner().syncJobDefinitions());
        assertEquals(2, EtfShareSyncJobOwner.forLayout(2).datasetVersion());
        assertEquals(3, EtfShareSyncJobOwner.forLayout(1).version());
        assertEquals(4, EtfShareSyncJobOwner.forLayout(2).version());
        assertNotEquals(
                SyncRequestIdentity.fingerprint(request(1), TARGET),
                SyncRequestIdentity.fingerprint(request(2), TARGET));
        assertThrows(IllegalArgumentException.class, () -> EtfShareSyncJobOwner.definition(1));
    }

    @Test
    void matchingVersionUsesTheOriginalCalendarAndPreflightWithoutFetchingSource() {
        for (int version : List.of(1, 2)) {
            var source = mock(EtfShareSource.class);
            var calendar = mock(EtfShareTradingDates.class);
            when(calendar.read(DAY, DAY)).thenReturn(List.of(DAY));
            var port = mock(EtfShareWriteSession.Versioned.class);
            when(port.datasetVersion()).thenReturn(version);
            new EtfShareSyncAdapter(source, calendar, port, temp).preflight(request(version));
            verify(port).preflight();
            verifyNoInteractions(source);
        }
    }

    @Test
    void versionMismatchFailsBeforeCalendarSourceOrPhysicalPreflight() {
        var source = mock(EtfShareSource.class);
        var calendar = mock(EtfShareTradingDates.class);
        var legacyPort = mock(EtfShareWriteSession.class);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new EtfShareSyncAdapter(source, calendar, legacyPort, temp)
                                .preflight(request(2)));
        verifyNoInteractions(source, calendar, legacyPort);
        var newPort = mock(EtfShareWriteSession.Versioned.class);
        when(newPort.datasetVersion()).thenReturn(2);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new EtfShareSyncAdapter(source, calendar, newPort, temp)
                                .preflight(request(1)));
        verify(newPort, never()).preflight();
        verifyNoInteractions(source, calendar);
    }

    @Test
    void exchangeJobSelectsOnlyTheExchangeSourceScope() throws Exception {
        var original = request(1);
        var exchange =
                EtfShareSyncJobOwner.EXCHANGE_DEFINITION.freeze(
                        Mode.BACKFILL, original.parameters(), DAY, DAY, DAY);
        var source = mock(EtfShareSource.class);
        var calendar = mock(EtfShareTradingDates.class);
        var port = mock(EtfShareWriteSession.class);
        var observedAt = Instant.parse("2026-09-28T12:34:56.123456Z");
        when(source.fetch(eq(DAY), eq(observedAt), any(), eq(true)))
                .thenReturn(new SyncJobRunner.Page<>(List.of(), "fixture", "fixture", "20260928"));
        var adapter = new EtfShareSyncAdapter(source, calendar, port, temp);
        adapter.fetch(exchange, page -> {}, () -> false);
        verify(source).fetch(eq(DAY), eq(observedAt), any(), eq(true));
        verify(source, never()).fetch(eq(DAY), eq(observedAt), any());
    }

    @Test
    void reopeningSharesUsesTheOriginalCrossMarketBatchOrder() throws Exception {
        var pages = mock(TusharePageService.class);
        when(pages.fetcher(eq(EtfShareSource.CONTRACT), any()))
                .thenReturn(
                        params -> {
                            var rows =
                                    switch (params.get("market").toString()) {
                                        case "SH" -> List.of(share("510300.SH", "SH"));
                                        case "SZ" -> List.of(share("159915.SZ", "SZ"));
                                        default -> List.<Map<String, JsonNode>>of();
                                    };
                            return new PageExecutor.Page(rows, null, false, null);
                        });
        var source = new EtfShareSource(pages, new EtfShareMapper(), temp);
        var sent = source.fetch(DAY, Instant.parse("2026-09-28T12:34:56.123456Z"), () -> false);
        var reopened =
                EtfShareSource.reopen(
                        Path.of(sent.responseEvidence()), sent.sourceFingerprint(), DAY);
        assertEquals(sent.rows(), reopened.rows());
        assertEquals("159915.SZ", reopened.rows().getFirst().tsCode());
    }

    private static Map<String, JsonNode> share(String code, String market) {
        return Map.of(
                "ts_code",
                TextNode.valueOf(code),
                "trade_date",
                TextNode.valueOf("20260928"),
                "fd_share",
                DoubleNode.valueOf(1200),
                "fund_type",
                TextNode.valueOf("ETF"),
                "market",
                TextNode.valueOf(market));
    }

    private static SyncJobDefinition.FrozenRequest request(int version) {
        return EtfShareSyncJobOwner.forLayout(version)
                .freeze(
                        Mode.BACKFILL,
                        Map.of(
                                "observedAt",
                                "2026-09-28T12:34:56.123456Z",
                                "targetId",
                                TARGET,
                                "trade_dates",
                                EtfShareSyncAdapter.encodeTradeDates(List.of(DAY))),
                        DAY,
                        DAY,
                        DAY);
    }
}
