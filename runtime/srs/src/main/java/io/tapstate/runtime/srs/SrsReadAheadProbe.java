package io.tapstate.runtime.srs;

import io.tapstate.core.lifecycle.HistogramBounds;
import io.tapstate.core.lifecycle.HistogramCounter;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Benchmark only: what keeping the ring stores' read-ahead batches valid costs, for this JVM. Every 5 s while the
 * totals change, one cumulative SRS_READ_AHEAD_PROBE line goes to stdout, then one SRS_APPEND_BY_READ line per class
 * of append seen so far, so the last lines hold the totals of the JVM's run.
 *
 * <p>SRS_READ_AHEAD_PROBE: the reads a kept batch answered, the store round trips those reads sent and how many sent
 * any, the time spent on them (the batch lookup and the log's active check), the writes checked against a kept batch
 * and the time those checks took, and the row payload all rings' kept batches hold now and at most so far.
 *
 * <p>SRS_APPEND_BY_READ: the batch appends of one class, as a histogram over the product's append duration bounds. An
 * append's class says whether it dropped its ring's kept batch, and which read backs its ring's store ran since its
 * previous append: none, batch reads ahead, records read on their own, or both.
 */
final class SrsReadAheadProbe {

    private static final LongAdder HITS = new LongAdder();
    private static final LongAdder HIT_ROUND_TRIPS = new LongAdder();
    private static final LongAdder HITS_WITH_ROUND_TRIPS = new LongAdder();
    private static final LongAdder HIT_NANOS = new LongAdder();
    private static final LongAdder WRITE_CHECKS = new LongAdder();
    private static final LongAdder WRITE_CHECK_NANOS = new LongAdder();
    private static final AtomicLong HELD_BYTES = new AtomicLong();
    private static final AtomicLong PEAK_HELD_BYTES = new AtomicLong();
    private static final AtomicLong PEAK_AT_MS = new AtomicLong();
    private static final Map<String, HistogramCounter> APPENDS = new ConcurrentSkipListMap<>();
    private static final LongAdder EVENTS = new LongAdder();
    private static long printedEvents;

    static {
        ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(task -> {
            Thread thread = new Thread(task, "srs-read-ahead-probe");
            thread.setDaemon(true);
            return thread;
        });
        timer.scheduleAtFixedRate(SrsReadAheadProbe::print, 5, 5, TimeUnit.SECONDS);
    }

    private SrsReadAheadProbe() {
    }

    /** One read a kept batch answered, which sent {@code roundTrips} store round trips and took {@code nanos}. */
    static void hit(long roundTrips, long nanos) {
        HITS.increment();
        HIT_ROUND_TRIPS.add(roundTrips);
        if (roundTrips > 0) HITS_WITH_ROUND_TRIPS.increment();
        HIT_NANOS.add(nanos);
        EVENTS.increment();
    }

    /** One write checked against its ring's kept batch in {@code nanos}. */
    static void writeChecked(long nanos) {
        WRITE_CHECKS.increment();
        WRITE_CHECK_NANOS.add(nanos);
        EVENTS.increment();
    }

    /** A ring's kept batch changed its held row payload by {@code delta} bytes. */
    static void held(long delta) {
        long now = HELD_BYTES.addAndGet(delta);
        if (now > PEAK_HELD_BYTES.get() && PEAK_HELD_BYTES.accumulateAndGet(now, Math::max) == now) {
            PEAK_AT_MS.set(System.currentTimeMillis());
        }
        EVENTS.increment();
    }

    /** One batch append that took {@code nanos}, of the class its drop and the read backs before it give. */
    static void appended(boolean dropped, boolean readAhead, boolean readExact, long nanos) {
        String since = readAhead ? readExact ? "both" : "readAhead" : readExact ? "exact" : "none";
        APPENDS.computeIfAbsent("dropped=" + dropped + " since=" + since,
                        ignored -> new HistogramCounter(HistogramBounds.SRS_APPEND_DURATION))
                .observe(nanos / 1_000_000_000.0, nanos);
        EVENTS.increment();
    }

    private static synchronized void print() {
        long events = EVENTS.sum();
        if (events == printedEvents) return;
        printedEvents = events;
        long at = System.currentTimeMillis();
        System.out.println("SRS_READ_AHEAD_PROBE atMs=" + at + " hits=" + HITS.sum()
                + " hitRoundTrips=" + HIT_ROUND_TRIPS.sum() + " hitsWithRoundTrips=" + HITS_WITH_ROUND_TRIPS.sum()
                + " hitNanos=" + HIT_NANOS.sum() + " writeChecks=" + WRITE_CHECKS.sum()
                + " writeCheckNanos=" + WRITE_CHECK_NANOS.sum() + " heldBytes=" + HELD_BYTES.get()
                + " peakHeldBytes=" + PEAK_HELD_BYTES.get() + " peakAtMs=" + PEAK_AT_MS.get());
        List<Double> bounds = HistogramBounds.SRS_APPEND_DURATION.bounds();
        APPENDS.forEach((key, histogram) -> {
            long[] buckets = histogram.read();
            StringBuilder line = new StringBuilder("SRS_APPEND_BY_READ atMs=").append(at).append(' ').append(key)
                    .append(" count=").append(histogram.count()).append(" sumNanos=").append(histogram.sum())
                    .append(" p50Le=").append(upper(buckets, bounds, 0.50))
                    .append(" p95Le=").append(upper(buckets, bounds, 0.95))
                    .append(" p99Le=").append(upper(buckets, bounds, 0.99)).append(" buckets=");
            for (int i = 0; i < buckets.length; i++) {
                line.append(i == 0 ? "" : ",").append(buckets[i]);
            }
            System.out.println(line);
        });
    }

    /** The upper bound, in seconds, of the bucket holding quantile {@code q}; "inf" for the overflow bucket. */
    static String upper(long[] buckets, List<Double> bounds, double q) {
        long total = 0;
        for (long count : buckets) total += count;
        long rank = (long) Math.ceil(q * total);
        long seen = 0;
        for (int i = 0; i < buckets.length; i++) {
            seen += buckets[i];
            if (seen >= rank && seen > 0) return i < bounds.size() ? String.valueOf(bounds.get(i)) : "inf";
        }
        return "none";
    }
}
