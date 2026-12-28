package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.hazelcast.config.Config;
import com.hazelcast.config.InMemoryFormat;
import com.hazelcast.config.RingbufferConfig;
import com.hazelcast.config.RingbufferStoreConfig;
import com.hazelcast.config.SerializerConfig;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import io.tapstate.core.event.Op;
import io.tapstate.runtime.srs.SrsItem;
import io.tapstate.runtime.srs.SrsItemSerializer;
import io.tapstate.runtime.srs.SrsLogRingbufferStoreFactory;
import io.tapstate.runtime.srs.SrsRingReader;
import io.tapstate.runtime.srs.SrsRingbuffer;
import io.tapstate.runtime.srs.StartFrom;
import io.tapstate.spi.capture.SourcePosition;
import io.tapstate.spi.store.SrsLogBatch;
import io.tapstate.spi.store.SrsLogBounds;
import io.tapstate.spi.store.SrsLogRecord;
import io.tapstate.spi.store.SrsLogStore;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * A durable reader drains the hot ring while appends overwrite what it is draining. The ring's partition
 * thread is the one the appends run on, so it must not be made to load the overwritten records back from
 * the log one at a time.
 */
class AnOverwrittenHotRingRunIsNotReloadedRecordByRecordIT {

    private static final int CAPACITY = 8;
    private static final String RING = "srs.hot-run.items";

    @Test
    void aRunOverwrittenWhileItIsEmittedIsNotLoadedBackThroughTheRing() {
        var log = new CountingLog();
        HazelcastInstance hz = Hazelcast.newHazelcastInstance(member(log));
        try {
            var ring = new SrsRingbuffer(hz.getRingbuffer(RING));
            ring.appendAll(items(0, 6));
            var reader = SrsRingReader.from(ring, StartFrom.earliest(), sequence -> { }, null, RING, log);
            var emitted = new ArrayList<Long>();

            // The first record handed downstream triggers a full ring of appends: the head passes every
            // record this fill still has to emit, as it does when capture outruns a reader.
            reader.fill((item, sequence) -> {
                if (emitted.isEmpty()) ring.appendAll(items(6, CAPACITY));
                assertThat(item.after()).containsEntry("id", (int) sequence);
                emitted.add(sequence);
            }, 100);

            assertThat(emitted).containsExactly(0L, 1L, 2L, 3L, 4L, 5L);
            assertThat(log.ringLoads).as("records loaded back through the ring's store").hasValue(0);

            // Another full ring moves the head past the cursor: the next fill continues from the durable batch
            // read into the hot ring without a gap or a repeat.
            ring.appendAll(items(6 + CAPACITY, CAPACITY));
            reader.fill((item, sequence) -> emitted.add(sequence), 100);
            assertThat(emitted).hasSize(6 + 2 * CAPACITY).doesNotHaveDuplicates().isSorted()
                    .startsWith(0L).endsWith(5L + 2 * CAPACITY);
            assertThat(log.ringLoads).hasValue(0);
        } finally {
            hz.shutdown();
        }
    }

    /** One isolated member whose SRS rings write through the log, as the server configures them. */
    private static Config member(SrsLogStore log) {
        Config config = new Config();
        config.setClusterName("hot-run-" + System.nanoTime());
        config.setProperty("hazelcast.phone.home.enabled", "false");
        config.setProperty("hazelcast.shutdownhook.enabled", "false");
        config.getNetworkConfig().getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        config.getNetworkConfig().getJoin().getAutoDetectionConfig().setEnabled(false);
        config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false);
        config.getJetConfig().setEnabled(false);
        config.addRingBufferConfig(new RingbufferConfig("srs.*")
                .setCapacity(CAPACITY)
                .setInMemoryFormat(InMemoryFormat.OBJECT)
                .setTimeToLiveSeconds(0)
                .setBackupCount(0)
                .setRingbufferStoreConfig(new RingbufferStoreConfig()
                        .setEnabled(true)
                        .setFactoryImplementation(new SrsLogRingbufferStoreFactory(log))));
        config.getSerializationConfig().addSerializerConfig(
                new SerializerConfig().setImplementation(new SrsItemSerializer()).setTypeClass(SrsItem.class));
        return config;
    }

    private static List<SrsItem> items(int first, int count) {
        var items = new ArrayList<SrsItem>(count);
        for (int id = first; id < first + count; id++) {
            items.add(new SrsItem(new SourcePosition("w" + id), Op.INSERT, 1L, null, Map.of("id", id), 0L, null, 1L));
        }
        return items;
    }

    /** An in-memory log that counts the single-record loads the ring's store makes. */
    private static final class CountingLog implements SrsLogStore {
        private final Map<String, NavigableMap<Long, SrsLogRecord>> rings = new ConcurrentHashMap<>();
        private final AtomicInteger ringLoads = new AtomicInteger();

        private NavigableMap<Long, SrsLogRecord> ring(String ring) {
            return rings.computeIfAbsent(ring, ignored -> new ConcurrentSkipListMap<>());
        }

        @Override public void store(String ring, long seq, SrsLogRecord record) { ring(ring).put(seq, record); }

        @Override public void storeAll(String ring, long firstSeq, List<SrsLogRecord> records) {
            for (int i = 0; i < records.size(); i++) ring(ring).put(firstSeq + i, records.get(i));
        }

        @Override public Optional<SrsLogRecord> load(String ring, long seq) {
            ringLoads.incrementAndGet();
            return Optional.ofNullable(ring(ring).get(seq));
        }

        @Override public SrsLogBatch readBatch(String ring, long firstSeq, int maxSize) {
            var records = new LinkedHashMap<Long, SrsLogRecord>(ring(ring).subMap(firstSeq, firstSeq + maxSize));
            return new SrsLogBatch(bounds(ring), records);
        }

        @Override public long largestSequence(String ring) {
            var events = ring(ring);
            return events.isEmpty() ? -1L : events.lastKey();
        }

        @Override public SrsLogBounds bounds(String ring) { return new SrsLogBounds(largestSequence(ring), -1L); }

        @Override public void trim(String ring, long throughSeq) { ring(ring).headMap(throughSeq, true).clear(); }
    }
}
