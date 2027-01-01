package io.tapstate.runtime.srs;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Benchmark only: forces the overwrite a run read can meet between its head check and its ring read. At most once
 * every {@link #EVERY_MILLIS} in this JVM, a reader about to read a run of the hot ring from {@code start} waits,
 * after its head check, until appends have moved the ring's head past {@code start}, or at most
 * {@link #WAIT_MILLIS}. The ring read that follows then starts below the head, so the ring loads the overwritten
 * records from its store on the partition thread. The reader waits on its own thread; appends do not wait for it.
 *
 * <p>Each attempt prints one SRS_FORCED_OVERWRITE line to stdout: the ring, the run's start, the head after the wait,
 * overwritten = head - start (the records the ring read must load, 0 when the wait timed out), and the wait.
 */
final class SrsForcedOverwrite {

    static final long EVERY_MILLIS = 5_000;
    static final long WAIT_MILLIS = 10_000;
    private static final long POLL_MILLIS = 2;
    private static final AtomicLong LAST = new AtomicLong();

    private SrsForcedOverwrite() {
    }

    static void beforeRunRead(SrsRingbuffer ring, long start) {
        long now = System.currentTimeMillis();
        long last = LAST.get();
        if (now - last < EVERY_MILLIS || !LAST.compareAndSet(last, now)) return;
        long head = ring.headSequence();
        try {
            while (head <= start && System.currentTimeMillis() - now < WAIT_MILLIS) {
                Thread.sleep(POLL_MILLIS);
                head = ring.headSequence();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        System.out.println("SRS_FORCED_OVERWRITE atMs=" + System.currentTimeMillis() + " ring=" + ring.name()
                + " start=" + start + " head=" + head + " overwritten=" + Math.max(0L, head - start)
                + " waitedMs=" + (System.currentTimeMillis() - now));
    }
}
