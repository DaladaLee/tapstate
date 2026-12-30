package io.tapstate.runtime.srs;

import com.hazelcast.ringbuffer.RingbufferStore;
import io.tapstate.spi.capture.SourcePosition;
import io.tapstate.spi.store.SrsLogRecord;
import io.tapstate.spi.store.SrsLogStore;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The hook the change ring calls to write a change down, bound to one ring. It carries no logic of its
 * own beyond naming the ring and converting between the ring's item and the log's record: the store
 * behind it decides how a change is persisted, and the ring decides when.
 *
 * <p><strong>The ring calls this before it admits the change</strong>, on both of its write paths, and a
 * throw here keeps the change out. That ordering is what lets "in the ring" mean "already written down"
 * with no reconciliation pass of our own -- and it is the ring's own guarantee, not one this class
 * arranges.
 *
 * <p>A rebuilt ring numbers on from {@link #getLargestSequence()} instead of reusing retired sequences.
 * Consumer readers replay retained records below the hot ring head in bounded durable batches, keeping
 * their original capture epoch. Each consumer's confirmed table cursor, rather than the shared capture
 * checkpoint or an unconfirmed read cursor, determines where its recovery begins.
 *
 * <p>The position crosses as its opaque token. The item holds it as a source position; the log holds the
 * token alone, because a record outlives the process that wrote it and only the connector that issued
 * the offset can interpret it.
 *
 * <p><strong>Typed over {@code Object}, and it has to be.</strong> The ring's batch path builds its own
 * array and hands it over as the store's element type, but the array it built is not of that type -- so a
 * store declared over the item type has the compiler insert a cast that fails on every batch write, while
 * the single-item path works. Measured against Hazelcast 5.7.0: a batch of three items reaches a
 * {@code RingbufferStore<SrsItem>} as an array whose runtime component type is not {@code SrsItem}, and
 * the call dies inside the ring rather than here. Declaring the element type as {@code Object} and
 * casting each item is what makes the batch path usable at all, and the batch path is the whole point:
 * the cost of writing a change down is per call, not per byte.
 */
final class SrsLogRingbufferStore implements RingbufferStore<Object> {

    /** Benchmark only: every DUPLICATE_EVERY-th batch meets a duplicate of its last event. */
    private static final long DUPLICATE_EVERY = 100;
    private static final AtomicLong BATCHES = new AtomicLong();
    private static final int NORMAL = 0, PREWRITE = 1, DUPLICATE = 2;

    private final SrsLogStore log;
    private final String ring;

    SrsLogRingbufferStore(SrsLogStore log, String ring) {
        this.log = Objects.requireNonNull(log, "log");
        this.ring = Objects.requireNonNull(ring, "ring");
    }

    @Override
    public void store(long sequence, Object data) {
        log.store(ring, sequence, toRecord((SrsItem) data));
    }

    @Override
    public void storeAll(long firstItemSequence, Object[] items) {
        List<SrsLogRecord> records = new ArrayList<>(items.length);
        for (Object item : items) {
            records.add(toRecord((SrsItem) item));
        }
        boolean duplicate = BATCHES.incrementAndGet() % DUPLICATE_EVERY == 0 && records.size() > 1;
        if (duplicate) {
            long prewrite = System.nanoTime();
            log.store(ring, firstItemSequence + records.size() - 1, records.getLast());
            AppendTimes.add(PREWRITE, System.nanoTime() - prewrite);
        }
        long start = System.nanoTime();
        log.storeAll(ring, firstItemSequence, records);
        AppendTimes.add(duplicate ? DUPLICATE : NORMAL, System.nanoTime() - start);
    }

    /**
     * Benchmark only: the latency of every storeAll append (normal, the forced duplicate's prewrite, and the batch
     * that meets the duplicate), kept in memory for this JVM and printed to stdout as one cumulative line every 5 s
     * while it changes, so the last line of the server log holds the aggregates of the whole replay.
     */
    private static final class AppendTimes {
        private static final String[] NAMES = {"normal", "prewrite", "duplicate"};
        private static final long[][] NANOS = new long[NAMES.length][1024];
        private static final int[] COUNTS = new int[NAMES.length];
        private static final long JVM_START_MS = System.currentTimeMillis();
        private static long printed;

        static {
            ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(task -> {
                Thread thread = new Thread(task, "srs-append-times");
                thread.setDaemon(true);
                return thread;
            });
            timer.scheduleAtFixedRate(AppendTimes::print, 5, 5, TimeUnit.SECONDS);
        }

        static synchronized void add(int kind, long nanos) {
            if (COUNTS[kind] == NANOS[kind].length) NANOS[kind] = Arrays.copyOf(NANOS[kind], COUNTS[kind] * 2);
            NANOS[kind][COUNTS[kind]++] = nanos;
        }

        private static void print() {
            long[][] copies = new long[NAMES.length][];
            synchronized (AppendTimes.class) {
                long total = 0;
                for (int count : COUNTS) total += count;
                if (total == printed) return;
                printed = total;
                for (int kind = 0; kind < NAMES.length; kind++) copies[kind] = Arrays.copyOf(NANOS[kind], COUNTS[kind]);
            }
            StringBuilder line = new StringBuilder("SRS_APPEND_TIMES jvmStartMs=").append(JVM_START_MS)
                    .append(" atMs=").append(System.currentTimeMillis());
            for (int kind = 0; kind < NAMES.length; kind++) {
                long[] values = copies[kind];
                Arrays.sort(values);
                long sum = 0;
                for (long value : values) sum += value;
                line.append(" | ").append(NAMES[kind]).append(" n=").append(values.length)
                        .append(" sumMs=").append(ms(sum)).append(" p50Ms=").append(ms(rank(values, 0.50)))
                        .append(" p95Ms=").append(ms(rank(values, 0.95))).append(" p99Ms=").append(ms(rank(values, 0.99)))
                        .append(" maxMs=").append(ms(values.length == 0 ? 0 : values[values.length - 1]));
            }
            System.out.println(line);
        }

        /** Nearest-rank percentile of sorted values. */
        private static long rank(long[] sorted, double quantile) {
            if (sorted.length == 0) return 0;
            return sorted[Math.max(0, (int) Math.ceil(quantile * sorted.length) - 1)];
        }

        private static String ms(long nanos) {
            return String.format(Locale.ROOT, "%.3f", nanos / 1e6);
        }
    }

    @Override
    public Object load(long sequence) {
        return log.load(ring, sequence).map(SrsLogRingbufferStore::toItem).orElse(null);
    }

    @Override
    public long getLargestSequence() {
        return log.ringInitializationBounds(ring).largestSequence();
    }

    private static SrsLogRecord toRecord(SrsItem item) {
        SourcePosition position = item.srcPos();
        return new SrsLogRecord(
                position == null ? null : position.token(),
                item.op(),
                item.ts(),
                item.before(),
                item.after(),
                item.schemaVer(),
                item.captureFence(), item.epoch(), item.rowDelta());
    }

    private static SrsItem toItem(SrsLogRecord record) {
        return new SrsItem(
                record.srcToken() == null ? null : new SourcePosition(record.srcToken()),
                record.op(),
                record.ts(),
                record.before(),
                record.after(),
                record.schemaVer(),
                record.captureFence(), record.epoch(), record.rowDelta());
    }
}
