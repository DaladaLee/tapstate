package io.tapstate.runtime.srs;

import com.hazelcast.config.Config;
import com.hazelcast.config.InMemoryFormat;
import com.hazelcast.config.RingbufferConfig;
import com.hazelcast.config.RingbufferStoreConfig;
import com.hazelcast.config.SerializerConfig;
import com.hazelcast.core.HazelcastInstance;
import io.tapstate.core.event.Op;
import io.tapstate.spi.capture.SourcePosition;
import io.tapstate.spi.store.SrsLogRecord;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;

import static io.tapstate.runtime.srs.SrsClusterTestSupport.startMember;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A ring with a backup is not written only through its owner's store. The backup keeps a store of its own,
 * the owner's writes reach the backup's ring but never that store, and a backup that once owned the ring and
 * read ahead then can be promoted again when the owner fails. So the cluster gives such a ring stores that do
 * not read ahead, and the promoted backup reads the log.
 */
class SrsReadAheadAcrossMembersTest {

    private static final int CAPACITY = 16;
    private static final int RINGS = 32;

    @Test
    void aPromotedBackupReadsTheLogBecauseARingWithABackupDoesNotReadAhead() throws Exception {
        RecordingSrsLog log = new RecordingSrsLog();
        assertThat(servedAfterPromotion(log, () -> new SrsLogRingbufferStoreFactory(log).withoutReadAhead()))
                .isEqualTo("rewritten-2");
    }

    /** Why: with read-ahead, the promoted backup serves the batch it read as owner, missing the rewrite. */
    @Test
    void aPromotedBackupThatReadAheadAsOwnerServesWhatItReadThen() throws Exception {
        RecordingSrsLog log = new RecordingSrsLog();
        assertThat(servedAfterPromotion(log, () -> new SrsLogRingbufferStoreFactory(log))).isEqualTo("first-2");
    }

    /**
     * The first member owns and reads below the head of every ring; a second joins and takes some over with the
     * first as their backup; the log is rewritten at one sequence of such a ring, as its new owner's duplicate-key
     * redo would; the new owner fails, and what the promoted first member serves there is returned.
     */
    private static String servedAfterPromotion(RecordingSrsLog log, Supplier<SrsLogRingbufferStoreFactory> stores)
            throws Exception {
        String cluster = "srs-read-ahead-" + System.nanoTime();
        HazelcastInstance first = startMember(config(cluster, stores.get()));
        HazelcastInstance second = null;
        try {
            List<String> rings = new ArrayList<>();
            for (int i = 0; i < RINGS; i++) {
                String ring = SrsRingbuffer.ringName("chain-a", "table-" + i);
                SrsRingbuffer buffer = new SrsRingbuffer(first.getRingbuffer(ring));
                for (int seq = 0; seq < 2 * CAPACITY; seq++) buffer.append(change("first-" + seq));
                assertThat(buffer.readOne(1L).srcPos().token()).isEqualTo("first-1");
                rings.add(ring);
            }

            second = startMember(config(cluster, stores.get()), first);
            awaitSafe(first, Duration.ofSeconds(20));
            UUID joined = second.getCluster().getLocalMember().getUuid();
            HazelcastInstance owner = second;
            String moved = rings.stream()
                    .filter(ring -> joined.equals(owner.getPartitionService().getPartition(ring).getOwner().getUuid()))
                    .findFirst().orElseThrow(() -> new AssertionError("no ring's partition moved to the joining member"));

            log.storeAll(moved, 2L, List.of(record("rewritten-2")));
            assertThat(new SrsRingbuffer(first.getRingbuffer(moved)).readOne(2L).srcPos().token())
                    .as("the new owner reads the log").isEqualTo("rewritten-2");

            second.getLifecycleService().terminate();
            awaitAlone(first, Duration.ofSeconds(20));
            return new SrsRingbuffer(first.getRingbuffer(moved)).readOne(2L).srcPos().token();
        } finally {
            if (second != null && second.getLifecycleService().isRunning()) second.getLifecycleService().terminate();
            first.shutdown();
        }
    }

    /** A member whose rings keep one synchronous backup and write through {@code stores}' log, as a cluster's do. */
    private static Config config(String cluster, SrsLogRingbufferStoreFactory stores) {
        Config config = new Config();
        config.setClusterName(cluster);
        config.getJetConfig().setEnabled(false);
        config.getSerializationConfig().addSerializerConfig(new SerializerConfig()
                .setTypeClass(SrsItem.class)
                .setImplementation(new SrsItemSerializer()));
        config.addRingBufferConfig(new RingbufferConfig("srs.*")
                .setCapacity(CAPACITY)
                .setInMemoryFormat(InMemoryFormat.OBJECT)
                .setTimeToLiveSeconds(0)
                .setBackupCount(1)
                .setRingbufferStoreConfig(new RingbufferStoreConfig()
                        .setEnabled(true)
                        .setFactoryImplementation(stores)));
        return config;
    }

    private static SrsItem change(String token) {
        return new SrsItem(new SourcePosition(token), Op.INSERT, 1L, null, Map.of("id", token), 0L, null, 4L);
    }

    private static SrsLogRecord record(String token) {
        return new SrsLogRecord(token, Op.INSERT, 1L, null, Map.of("id", token), 0L, null, 4L);
    }

    /** Waits for the failed member to leave; asking a cluster with a dead member whether it is safe waits minutes. */
    private static void awaitAlone(HazelcastInstance member, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (member.getCluster().getMembers().size() > 1 && System.nanoTime() < deadline) {
            Thread.sleep(25);
        }
        assertThat(member.getCluster().getMembers()).hasSize(1);
    }

    private static void awaitSafe(HazelcastInstance member, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!member.getPartitionService().isClusterSafe() && System.nanoTime() < deadline) {
            Thread.sleep(25);
        }
        assertThat(member.getPartitionService().isClusterSafe()).isTrue();
    }
}
