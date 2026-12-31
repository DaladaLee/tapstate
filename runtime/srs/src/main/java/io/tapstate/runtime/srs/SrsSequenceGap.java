package io.tapstate.runtime.srs;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Benchmark only: how far each ring's reader is behind its writer, sampled once a second. The writer reports the
 * sequence of its last append once the append returns, the reader the next sequence it will read when a read begins
 * and after each fill; every second, each ring with both prints one SRS_SEQUENCE_GAP line to stdout with
 * gap = tail - next + 1, the changes appended but not yet read. The reader can pass a tail its writer has not reported
 * yet, so a gap can briefly be negative. Reading two map entries keeps a sample O(1), and the sampler never calls the
 * ring, so it adds no operation on its partition thread.
 */
final class SrsSequenceGap {

    private static final Map<String, Long> TAILS = new ConcurrentHashMap<>();
    private static final Map<String, Long> NEXT = new ConcurrentHashMap<>();

    static {
        ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(task -> {
            Thread thread = new Thread(task, "srs-sequence-gap");
            thread.setDaemon(true);
            return thread;
        });
        timer.scheduleAtFixedRate(SrsSequenceGap::sample, 1, 1, TimeUnit.SECONDS);
    }

    private SrsSequenceGap() {
    }

    static void appended(String ring, long lastSequence) {
        if (ring != null) TAILS.put(ring, lastSequence);
    }

    static void reading(String ring, long nextSequence) {
        if (ring != null) NEXT.put(ring, nextSequence);
    }

    private static void sample() {
        long at = System.currentTimeMillis();
        NEXT.forEach((ring, next) -> {
            Long tail = TAILS.get(ring);
            if (tail != null) {
                System.out.println("SRS_SEQUENCE_GAP atMs=" + at + " ring=" + ring + " tail=" + tail + " next=" + next
                        + " gap=" + (tail - next + 1));
            }
        });
    }
}
