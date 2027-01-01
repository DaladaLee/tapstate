package io.tapstate.runtime.srs;

import com.hazelcast.ringbuffer.RingbufferStore;
import io.tapstate.core.event.Op;
import io.tapstate.core.lifecycle.SrsReadAheadInvalidation;
import io.tapstate.core.lifecycle.SrsReadAheadReading;
import io.tapstate.core.lifecycle.SrsStoreReading;
import io.tapstate.spi.capture.SourcePosition;
import io.tapstate.spi.store.SrsLogBatch;
import io.tapstate.spi.store.SrsLogBounds;
import io.tapstate.spi.store.SrsLogRecord;
import io.tapstate.spi.store.SrsLogStore;
import io.tapstate.spi.store.StoreRoundTrips;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What the partition thread waits on the store behind a change ring: every read back and every batch append
 * goes through the store the factory binds, and these pin that each is counted into its own ring's counts with
 * what it cost, and that a call the log refuses is not.
 */
@DisplayName("the change ring's store counts what it costs the partition thread")
class SrsStoreCostTest {

    private static final String ORDERS = "srs.mc-1.orders";
    private static final String ITEMS = "srs.mc-1.items";
    private static final long WORK_NANOS = 2_000_000L;

    @Test
    @DisplayName("a read back is counted once with its round trips and its time, and a refused one not at all")
    void aReadBackIsCountedWithWhatItCost() {
        Log log = new Log();
        SrsLogRingbufferStoreFactory factory = new SrsLogRingbufferStoreFactory(log);
        RingbufferStore<Object> store = factory.newRingbufferStore(ORDERS, new Properties());

        assertThat(store.load(7L)).isNotNull();
        log.refuse = true;
        assertThatThrownBy(() -> store.load(8L)).isInstanceOf(IllegalStateException.class);

        SrsStoreReading reading = factory.stats().reading(ORDERS);
        assertThat(reading.loads()).isOne();
        assertThat(reading.loadRoundTrips().sum()).isEqualTo(3.0);
        // Three trips fall in the bucket bounded by four.
        assertThat(reading.loadRoundTrips().bucketCounts()).containsExactly(0L, 0L, 1L, 0L, 0L, 0L, 0L, 0L, 0L, 0L,
                0L, 0L, 0L);
        assertThat(reading.loadNanos()).isGreaterThanOrEqualTo(WORK_NANOS);
        assertThat(reading.appendDuration().count()).isZero();
    }

    @Test
    @DisplayName("a batch append is one observation of how long the log took, and a refused one is none")
    void aBatchAppendIsOneObservation() {
        Log log = new Log();
        SrsLogRingbufferStoreFactory factory = new SrsLogRingbufferStoreFactory(log);
        RingbufferStore<Object> store = factory.newRingbufferStore(ORDERS, new Properties());

        store.storeAll(0L, new Object[] {item(1L), item(2L), item(3L)});
        log.refuse = true;
        assertThatThrownBy(() -> store.storeAll(3L, new Object[] {item(4L)}))
                .isInstanceOf(IllegalStateException.class);

        SrsStoreReading reading = factory.stats().reading(ORDERS);
        assertThat(reading.appendDuration().count()).isOne();
        assertThat(reading.appendDuration().sum()).isGreaterThanOrEqualTo(WORK_NANOS / 1_000_000_000.0);
        assertThat(reading.loads()).isZero();
    }

    @Test
    @DisplayName("each ring keeps its own counts, and a ring no store was bound to is absent rather than zero")
    void ringsAreCountedApart() {
        SrsLogRingbufferStoreFactory factory = new SrsLogRingbufferStoreFactory(new Log());
        RingbufferStore<Object> orders = factory.newRingbufferStore(ORDERS, new Properties());
        RingbufferStore<Object> items = factory.newRingbufferStore(ITEMS, new Properties());

        orders.load(1L);
        orders.load(2L);
        items.storeAll(0L, new Object[] {item(1L)});

        assertThat(factory.stats().reading(ORDERS).loads()).isEqualTo(2);
        assertThat(factory.stats().reading(ORDERS).appendDuration().count()).isZero();
        assertThat(factory.stats().reading(ITEMS).loads()).isZero();
        assertThat(factory.stats().reading(ITEMS).appendDuration().count()).isOne();
        assertThat(factory.stats().reading("srs.mc-1.never")).isNull();
    }

    @Test
    @DisplayName("reading ahead counts what it answered, what it read for nothing and why it dropped a batch")
    void readingAheadCountsWhatItSavedAndWhatItCost() {
        RecordingSrsLog log = new RecordingSrsLog();
        SrsLogRingbufferStoreFactory factory = new SrsLogRingbufferStoreFactory(log);
        RingbufferStore<Object> store = factory.newRingbufferStore(ORDERS, new Properties());
        store.storeAll(0L, items(0, 10));

        store.load(0L);
        store.load(1L);
        store.load(2L);
        store.load(2L);
        store.storeAll(5L, items(5, 2));
        store.load(6L);
        log.unreadable = 12L;
        store.load(10L);

        SrsStoreReading reading = factory.stats().reading(ORDERS);
        SrsReadAheadReading readAhead = reading.readAhead();
        assertThat(reading.loads()).as("the misses at 0, 6 and 10").isEqualTo(3);
        assertThat(readAhead.hits()).isEqualTo(3);
        assertThat(List.of(readAhead.records(), readAhead.served())).as("of 1..9 and 7..9 kept, 1 and 2 were used")
                .containsExactly(12L, 2L);
        // Each record carries ten bytes of row payload: 3..9 dropped by the overlapping write, 7..9 by the miss at 10.
        assertThat(readAhead.unusedBytes()).isEqualTo(100L);
        assertThat(readAhead.invalidations()).containsExactlyInAnyOrderEntriesOf(Map.of(
                SrsReadAheadInvalidation.WRITE, 1L, SrsReadAheadInvalidation.UNREADABLE, 1L));
        assertThat(readAhead.duration().count()).as("the two batch reads that succeeded").isEqualTo(2);
        assertThat(readAhead.heldBytes()).isZero();

        RingbufferStore<Object> items = factory.newRingbufferStore(ITEMS, new Properties());
        items.storeAll(0L, items(0, 3));
        log.unreadable = 1L;
        items.load(0L);
        assertThat(factory.stats().reading(ITEMS).readAhead().invalidations())
                .as("a batch read that fails with no batch kept drops nothing")
                .containsEntry(SrsReadAheadInvalidation.UNREADABLE, 0L);
    }

    private static Object[] items(int first, int count) {
        Object[] items = new Object[count];
        for (int i = 0; i < count; i++) items[i] = item(first + i);
        return items;
    }

    private static SrsItem item(long ts) {
        return new SrsItem(new SourcePosition("t" + ts), Op.INSERT, ts, null, Map.of("id", ts), 0L);
    }

    /** Spins rather than sleeps, so a call is known to have taken at least this long. */
    private static void work() {
        long began = System.nanoTime();
        while (System.nanoTime() - began < WORK_NANOS) {
            Thread.onSpinWait();
        }
    }

    /** A log whose read sends three commands, and which can be told to refuse every call. */
    private static final class Log implements SrsLogStore {

        private boolean refuse;

        @Override
        public void store(String ring, long seq, SrsLogRecord record) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void storeAll(String ring, long firstSeq, List<SrsLogRecord> records) {
            work();
            if (refuse) throw new IllegalStateException("log refused");
        }

        @Override
        public Optional<SrsLogRecord> load(String ring, long seq) {
            StoreRoundTrips.observed();
            StoreRoundTrips.observed();
            StoreRoundTrips.observed();
            work();
            if (refuse) throw new IllegalStateException("log refused");
            return Optional.of(new SrsLogRecord("t" + seq, Op.INSERT, seq, null, Map.of("id", seq), 0L, null, 0L));
        }

        /** A read back reads ahead, so a miss costs what reading its one record here costs. */
        @Override
        public SrsLogBatch readBatch(String ring, long firstSeq, int maxSize) {
            return new SrsLogBatch(new SrsLogBounds(firstSeq, -1L), Map.of(firstSeq, load(ring, firstSeq).orElseThrow()));
        }

        @Override
        public long largestSequence(String ring) {
            return -1L;
        }

        @Override
        public void trim(String ring, long throughSeq) {
        }
    }
}
