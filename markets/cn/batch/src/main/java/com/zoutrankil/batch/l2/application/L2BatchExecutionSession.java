package com.zoutrankil.batch.l2;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

final class L2BatchExecutionSession {
    // 工作线程和发布权限只属于当前日期的执行会话。
    final ExecutorService pool;
    final L2PublicationGate publication = new L2PublicationGate();
    // 保存首次中断，清理后再向调用方传播并恢复线程中断标志。
    private InterruptedException interrupted;

    L2BatchExecutionSession(int workers) {
        pool = Executors.newFixedThreadPool(workers);
    }

    // 保存首次中断，后续中断作为附加异常保留。
    void interrupted(InterruptedException failure) {
        if (interrupted == null) interrupted = failure;
        else if (interrupted != failure) interrupted.addSuppressed(failure);
    }

    // 先关闭发布权限，再取消线程并限时等待退出。
    void stop() {
        publication.close();
        pool.shutdownNow();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (true) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) return;
            try {
                pool.awaitTermination(remaining, TimeUnit.NANOSECONDS);
                return;
            } catch (InterruptedException failure) {
                interrupted(failure);
            }
        }
    }

    // 返回执行期间记录的中断。
    InterruptedException interruption() {
        return interrupted;
    }

    // 执行结束时向调用方传播保存的中断。
    void propagateInterrupted() throws InterruptedException {
        if (interrupted != null) throw interrupted;
    }

    // 同时发生中断和普通异常时，保留两者的原因。
    Exception combine(Exception failure) {
        if (interrupted == null || failure == interrupted) return failure;
        interrupted.addSuppressed(failure);
        return interrupted;
    }

    // 发生 Error 时把之前的中断附到原错误上。
    void attachInterrupted(Error failure) {
        if (interrupted != null) failure.addSuppressed(interrupted);
    }

    // 清理结束后恢复当前线程的中断标志。
    void restoreInterrupted() {
        if (interrupted != null) Thread.currentThread().interrupt();
    }
}
