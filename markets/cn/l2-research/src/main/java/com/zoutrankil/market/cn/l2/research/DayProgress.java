package com.zoutrankil.market.cn.l2.research;

import java.lang.management.ManagementFactory;
import java.time.LocalDate;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

final class DayProgress implements AutoCloseable {
    private final LocalDate date;
    private final int workers;
    private final Thread monitor;
    private final long start = System.nanoTime();
    private final int cores = Runtime.getRuntime().availableProcessors();
    private final com.sun.management.OperatingSystemMXBean cpu =
            ManagementFactory.getPlatformMXBean(com.sun.management.OperatingSystemMXBean.class);
    private final Map<String, Object> phases = new LinkedHashMap<>();
    private long phaseStart = start;
    private long baseCpu = cpuTime();
    private String phase = "start";
    volatile long sourceBytes;
    volatile int sourceMembers;
    volatile int activeWorkers = 1;
    final LongAdder packed = new LongAdder();
    final LongAdder decoded = new LongAdder();
    final LongAdder rows = new LongAdder();
    final LongAdder verifiedRows = new LongAdder();
    final AtomicInteger members = new AtomicInteger();
    final AtomicInteger ranges = new AtomicInteger();

    DayProgress(LocalDate date, int workers, boolean enabled) {
        this.date = date;
        this.workers = workers;
        monitor = enabled ? Thread.ofVirtual().name("l2-progress").start(this::monitor) : null;
    }

    synchronized void phase(String name) {
        phases.put(phase, phaseMetrics());
        phase = name;
        phaseStart = System.nanoTime();
        baseCpu = cpuTime();
        if (monitor != null) emit();
    }

    void member(Publication.Member member) {
        decoded.add(member.csvBytes());
        rows.add(member.rows());
        members.incrementAndGet();
    }

    synchronized Map<String, Object> summary() {
        var snapshot = new LinkedHashMap<>(phases);
        snapshot.put(phase, phaseMetrics());
        return Map.of(
                "workersRequested",
                workers,
                "workersUsed",
                activeWorkers,
                "packedReadBytes",
                packed.sum(),
                "rangesWritten",
                ranges.get(),
                "phases",
                snapshot);
    }

    private void monitor() {
        try {
            while (!Thread.currentThread().isInterrupted()) {
                Thread.sleep(30_000);
                emit();
            }
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
    }

    private synchronized void emit() {
        var data = new LinkedHashMap<String, Object>();
        data.put("event", "progress");
        data.put("date", date.toString());
        data.put("phase", phase);
        data.put("daySeconds", seconds(start));
        data.putAll(phaseMetrics());
        data.put("workers", activeWorkers);
        data.put("sourceMembers", sourceMembers);
        data.put("membersEncoded", members.get());
        data.put("sourceCsvBytes", sourceBytes);
        data.put("csvBytesEncoded", decoded.sum());
        data.put("packedBytesRead", packed.sum());
        data.put("rowsEncoded", rows.sum());
        data.put("rowsVerified", verifiedRows.sum());
        data.put("rangesWritten", ranges.get());
        data.put(
                "jvmUsedHeapMiB",
                (Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory())
                        / Settings.MIB);
        try {
            System.err.println(
                    Publication.JSON
                            .writer()
                            .without(
                                    com.fasterxml.jackson.databind.SerializationFeature
                                            .INDENT_OUTPUT)
                            .writeValueAsString(data));
        } catch (com.fasterxml.jackson.core.JsonProcessingException failure) {
            System.err.println("无法写进度 " + failure.getMessage());
        }
    }

    private Map<String, Object> phaseMetrics() {
        double wall = seconds(phaseStart);
        long used = cpuTime() - baseCpu;
        double cpuPercent = wall == 0 ? 0 : used * 100.0 / (1_000_000_000 * wall * cores);
        return Map.of("phaseSeconds", wall, "cpuPercent", cpuPercent);
    }

    private long cpuTime() {
        return cpu == null ? 0 : Math.max(0, cpu.getProcessCpuTime());
    }

    private static double seconds(long start) {
        return (System.nanoTime() - start) / 1_000_000_000.0;
    }

    @Override
    public void close() {
        if (monitor != null) monitor.interrupt();
    }
}
