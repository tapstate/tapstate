package io.tapstate.runtime.srs;

import com.hazelcast.ringbuffer.RingbufferStore;
import io.tapstate.core.event.Op;
import io.tapstate.core.lifecycle.SrsStoreReading;
import io.tapstate.spi.capture.SourcePosition;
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

        @Override
        public long largestSequence(String ring) {
            return -1L;
        }

        @Override
        public void trim(String ring, long throughSeq) {
        }
    }
}
