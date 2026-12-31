package io.tapstate.runtime.srs;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Benchmark only: the durable batch reads SrsRingReader.readDurable sends and the records they return, for this JVM.
 * One cumulative SRS_READ_DURABLE line goes to stdout every 5 s while the totals change, so the last line holds the
 * totals of the JVM's run.
 */
final class SrsReadDurable {

    private static long batches;
    private static long records;
    private static long printedBatches;

    static {
        ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(task -> {
            Thread thread = new Thread(task, "srs-read-durable");
            thread.setDaemon(true);
            return thread;
        });
        timer.scheduleAtFixedRate(SrsReadDurable::print, 5, 5, TimeUnit.SECONDS);
    }

    private SrsReadDurable() {
    }

    static synchronized void read(int returned) {
        batches++;
        records += returned;
    }

    private static void print() {
        String line;
        synchronized (SrsReadDurable.class) {
            if (batches == printedBatches) return;
            printedBatches = batches;
            line = "SRS_READ_DURABLE atMs=" + System.currentTimeMillis() + " batches=" + batches + " records=" + records;
        }
        System.out.println(line);
    }
}
