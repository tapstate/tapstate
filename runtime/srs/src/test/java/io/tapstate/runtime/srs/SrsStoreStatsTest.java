package io.tapstate.runtime.srs;

import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.internal.metrics.ProbeLevel;
import com.hazelcast.internal.metrics.ProbeUnit;
import com.hazelcast.internal.metrics.impl.MetricDescriptorImpl;
import com.hazelcast.jet.core.metrics.JobMetrics;
import com.hazelcast.jet.core.metrics.Measurement;
import com.hazelcast.jet.core.metrics.MetricTags;
import io.tapstate.core.lifecycle.SrsStoreReading;
import io.tapstate.runtime.engine.SrsStoreReadings;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A ring store's counts cross the run's statistics from the member that counted them to the reader. What these
 * pin is that a reading arrives as it was counted, under its own ring, and that a partial scrape is no reading.
 */
class SrsStoreStatsTest {

    private static final String ORDERS = "srs.mck-tenant.v2.public.orders";
    private static final String ITEMS = "srs.mc-1.items";

    @Test
    void whatWasCountedArrivesUnderItsOwnRing() {
        SrsStoreStats stats = new SrsStoreStats();
        stats.ring(ORDERS).loaded(3, 4_000_000L);
        stats.ring(ORDERS).loaded(9, 6_000_000L);
        stats.ring(ORDERS).appended(2_000_000L);
        stats.ring(ITEMS).appended(30_000_000L);
        Scrapes scrapes = new Scrapes();
        scrapes.leave(stats, ORDERS);
        scrapes.leave(stats, ITEMS);

        Map<String, SrsStoreReading> readings = SrsStoreReadings.readings(scrapes.metrics());

        assertThat(readings).containsOnlyKeys(ORDERS, ITEMS);
        assertThat(readings.get(ORDERS)).isEqualTo(stats.reading(ORDERS));
        assertThat(readings.get(ORDERS).loads()).isEqualTo(2);
        assertThat(readings.get(ORDERS).loadRoundTrips().sum()).isEqualTo(12.0);
        assertThat(readings.get(ORDERS).loadNanos()).isEqualTo(10_000_000L);
        assertThat(readings.get(ITEMS).loads()).isZero();
        assertThat(readings.get(ITEMS).appendDuration().sum()).isEqualTo(0.03);
    }

    @Test
    void aRingNoStoreWasBoundToLeavesNothing() {
        Scrapes scrapes = new Scrapes();
        scrapes.leave(new SrsStoreStats(), ORDERS);

        assertThat(SrsStoreReadings.readings(scrapes.metrics())).isEmpty();
    }

    @Test
    void aScrapeMissingABucketIsNoReading() {
        SrsStoreStats stats = new SrsStoreStats();
        stats.ring(ORDERS).appended(2_000_000L);
        Scrapes scrapes = new Scrapes();
        scrapes.leave(stats, ORDERS);
        scrapes.values.remove(SrsStoreReading.APPEND_NANOS + 4);

        assertThat(SrsStoreReadings.readings(scrapes.metrics())).isEmpty();
    }

    private static MetricDescriptorImpl descriptor() {
        return new MetricDescriptorImpl(SrsStoreStatsTest::descriptor);
    }

    /** What the job's statistics would hold after the ring's source left its member's counts. */
    private static final class Scrapes implements MetricsCollectionContext {

        private final Map<String, List<Measurement>> values = new HashMap<>();

        void leave(SrsStoreStats stats, String ring) {
            stats.collect(ring, descriptor().withTag(MetricTags.MEMBER, "a").withTag(MetricTags.VERTEX, "source"),
                    this);
        }

        JobMetrics metrics() {
            return JobMetrics.of(values);
        }

        @Override
        public void collect(MetricDescriptor descriptor, String name, ProbeLevel level, ProbeUnit unit, long value) {
            Map<String, String> tags = new LinkedHashMap<>();
            descriptor.readTags(tags::put);
            values.computeIfAbsent(name, ignored -> new ArrayList<>()).add(Measurement.of(name, value, 1L, tags));
        }

        @Override
        public void collect(MetricDescriptor descriptor, Object source) {
            throw new AssertionError("Unexpected source");
        }

        @Override
        public void collect(MetricDescriptor descriptor, String name, ProbeLevel level, ProbeUnit unit,
                double value) {
            throw new AssertionError("Unexpected floating-point reading");
        }

        @Override
        public void collect(MetricDescriptor descriptor, long value) {
            throw new AssertionError("Unnamed metric");
        }

        @Override
        public void collect(MetricDescriptor descriptor, double value) {
            throw new AssertionError("Unnamed metric");
        }
    }
}
