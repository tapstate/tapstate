package io.tapstate.runtime.scheduler;

import io.tapstate.core.lifecycle.CasOutcome;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.lifecycle.FrontierStallPressure;
import io.tapstate.core.lifecycle.MetricFact;
import io.tapstate.core.lifecycle.MetricType;
import io.tapstate.core.lifecycle.NestOrigin;
import io.tapstate.core.lifecycle.NestColdLayerPressure;
import io.tapstate.core.lifecycle.NestStateWindow;
import io.tapstate.core.lifecycle.Observation;
import io.tapstate.core.lifecycle.ObservationFailure;
import io.tapstate.core.lifecycle.NestStateReading;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.SnapshotReading;
import io.tapstate.core.lifecycle.TableSnapshot;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.spi.store.ObservationStore;
import io.tapstate.spi.store.StateStore;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.IoError;
import io.tapstate.core.common.TapstateException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

/**
 * The runtime observation publisher reads a pipeline's converged actual state and writes it out as the
 * pipeline's latest observation, so the control read faces have a store-backed projection to read. L1
 * publishes no metric derived from the state at all -- failures are counted where one is witnessed, and
 * the state is published as the state; the remaining metrics are
 * absent and the snapshot dataset is published empty (no source yet). A pipeline with no checkpoint yet is
 * left unobserved rather than published as an empty doc.
 */
class ObservationPublisherTest {

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = PipelineState.class, names = {"FAILED", "STOPPED"})
    void settledScopedTerminalPublicationDoesNotReadTheReleasedDataPlaneAgain(PipelineState terminal) {
        state.seed("orders", terminal);
        var reads = new java.util.concurrent.atomic.AtomicInteger();
        var wired = withWatch(NestColdLayerAlert.NONE, id -> {
            reads.incrementAndGet(); return Map.of("nest.orders.doc.$root", new NestStateReading(8, 100, 400, 2_000));
        });
        var scope = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        var first = wired.publishScopedReading(scope, state, observations, null, true).orElseThrow();
        var second = wired.publishScopedReading(scope, state, observations, null, true).orElseThrow();
        assertThat(reads).as("terminal state refresh must not resample the released execution").hasValue(1);
        assertThat(second.measured()).isFalse();
        assertThat(first.measured()).isTrue();
        assertThat(second.observation().state()).isEqualTo(terminal);
        assertThat(second.observation().facts()).isEqualTo(first.observation().facts());
        assertThat(second.observation().metrics()).isEqualTo(first.observation().metrics());
        state.seed("orders", PipelineState.RUNNING);
        wired.publishScopedReading(scope, state, observations, null, true);
        assertThat(reads).hasValue(2);
    }

    @Test
    void coherentTerminalRefreshDoesNotSeparatelyRereadTheCheckpointOrProjection() {
        state.seed("orders", PipelineState.STOPPED);
        var first = publisher.publishScopedReading(new PipelineIntentScope("cluster", 1, "cache", "orders", 1),
                state, observations, null, true).orElseThrow().observation();
        var scoped = new ObservationStore() {
            public void save(Observation value) { throw new AssertionError("refresh already saved"); }
            public Optional<Observation> read(String id) { throw new AssertionError("refresh already read"); }
            public void delete(String id) { throw new AssertionError("no removal"); }
            public Optional<Observation> refreshTerminal(Observation expected, long epoch, Instant at) {
                assertThat(expected).isEqualTo(first); assertThat(epoch).isZero();
                return Optional.of(new Observation(expected.pipelineId(), expected.state(), expected.metrics(),
                        expected.snapshot(), expected.positions(), expected.failure(), at, expected.facts(), expected.initialLoad()));
            }
        };
        var checkpointReads = new StateStore() {
            public Optional<CheckpointDoc> read(String id) { throw new AssertionError("refresh already read checkpoint"); }
            public void create(String id, String json, Instant at) { throw new AssertionError("no lifecycle mutation"); }
            public CasOutcome compareAndSwap(String id, long epoch, String json, Instant at) { throw new AssertionError("no lifecycle mutation"); }
            public void delete(String id) { throw new AssertionError("no removal"); }
        };
        var refreshed = publisher.publishScopedReading(new PipelineIntentScope("cluster", 1, "cache", "orders", 1),
                checkpointReads, scoped, null, true).orElseThrow();
        assertThat(refreshed.measured()).isFalse();
        assertThat(refreshed.observation().facts()).isEqualTo(first.facts());
    }

    @Test
    void aRefusedCoherentRefreshCannotReuseAnotherExecutionsTerminalDetails() {
        state.seed("orders", PipelineState.FAILED);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        var first = publisher.publishScopedReading(scope, state, observations, null, true).orElseThrow().observation();
        var nextExecution = new ObservationStore() {
            public void save(Observation value) { observations.save(value); }
            public Optional<Observation> read(String id) { return Optional.of(first); }
            public void delete(String id) { throw new AssertionError("no removal"); }
            public Optional<Observation> refreshTerminal(Observation expected, long epoch, Instant at) {
                return Optional.empty();
            }
        };
        assertThat(publisher.publishScopedReading(scope, state, nextExecution, null, true)
                .orElseThrow().measured()).isTrue();
    }

    @Test
    void anOptionalTerminalReuseReadRefusalFallsBackToOrdinaryMeasurement() {
        state.seed("orders", PipelineState.STOPPED);
        var scoped = new RecordingObservationStore();
        var scope = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        publisher.publishScopedReading(scope, state, scoped, null, true).orElseThrow();
        scoped.nextReadFailure = new TapstateException(IoError.SRS_CHECKPOINT_UNPROVEN,
                Map.of("chain", "orders"), null);
        assertThat(publisher.publishScopedReading(scope, state, scoped, null, true).orElseThrow().measured()).isTrue();
        assertThat(publisher.publishScopedReading(scope, state, scoped, null, true).orElseThrow().measured()).isFalse();
    }

    @Test
    void aPartialFailedMeasurementIsRetriedBeforeAnyReuse() {
        state.seed("orders", PipelineState.FAILED);
        var reads = new java.util.concurrent.atomic.AtomicInteger();
        var wired = new ObservationPublisher(state, observations, id -> OptionalLong.empty(), id -> {
            if (reads.incrementAndGet() == 1)
                throw new TapstateException(IoError.SRS_CHECKPOINT_UNPROVEN, Map.of("chain", "orders"), null);
            return Map.of("orders", "recovered");
        });
        var scope = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        assertThat(wired.publishScopedReading(scope, state, observations, null, true).orElseThrow()
                .observation().positions()).isEmpty();
        var recovered = wired.publishScopedReading(scope, state, observations, null, true).orElseThrow();
        assertThat(recovered.observation().positions()).containsEntry("orders", "recovered");
        assertThat(recovered.measured()).isTrue();
        assertThat(wired.publishScopedReading(scope, state, observations, null, true).orElseThrow().measured()).isFalse();
        assertThat(reads).hasValue(2);
    }

    @Test
    void terminalReuseExpiresAndCannotCrossScopeEpochOrUnmeasuredProjection() {
        state.seed("orders", PipelineState.FAILED);
        var clock = new MutableClock(OBSERVED_AT);
        var wired = withClock(clock);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        var first = wired.publishScopedReading(scope, state, observations, null, true).orElseThrow();
        clock.advanceSeconds(1);
        var reused = wired.publishScopedReading(scope, state, observations, null, true).orElseThrow();
        assertThat(reused.measured()).isFalse();
        assertThat(reused.observation().observedAt()).isAfter(first.observation().observedAt());
        assertThat(reused.observation().facts()).isEqualTo(first.observation().facts());
        clock.advanceSeconds(29);
        assertThat(wired.publishScopedReading(scope, state, observations, null, true).orElseThrow().measured()).isTrue();
        assertThat(wired.publishScopedReading(scope, state, observations, null, false).orElseThrow().measured()).isTrue();
        var nextScope = new PipelineIntentScope("cluster", 1, "cache", "orders", 2);
        assertThat(wired.publishScopedReading(nextScope, state, observations, null, true).orElseThrow().measured()).isTrue();
        wired.forgetPipelinesOutside(List.of());
        assertThat(wired.publishScopedReading(nextScope, state, observations, null, true).orElseThrow().measured()).isTrue();
        wired.publishReconcileFailure("orders", 2);
        assertThat(wired.publishScopedReading(nextScope, state, observations, null, true).orElseThrow().measured()).isTrue();
        var checkpoint = state.docs.get("orders");
        state.docs.put("orders", new CheckpointDoc("orders", StateJson.of(PipelineState.FAILED), checkpoint.epoch() + 1, T0));
        assertThat(wired.publishScopedReading(nextScope, state, observations, null, true).orElseThrow().measured()).isTrue();
    }

    @Test
    void keyInstrumentsAreAdditionalAndKeepTheLegacyFactsAndFlatValues() {
        state.seed("orders", PipelineState.RUNNING);
        ObservationPublisher wired = withWatch(NestColdLayerAlert.NONE,
                id -> Map.of("nest.orders.doc.$root",
                        new NestStateReading(8, 100, 400, 2_000).withKeyCounts(800, 400)));
        wired.publish("orders");
        assertThat(observations.read("orders").orElseThrow().metrics())
                .containsEntry("nestStateAccesses.nest.orders.doc.$root", 100L)
                .containsEntry("nestStateBackfills.nest.orders.doc.$root", 400L)
                .containsEntry("nestStateKeyAccesses.nest.orders.doc.$root", 800L)
                .containsEntry("nestStateColdKeys.nest.orders.doc.$root", 400L);
    }

    @Test
    void mergesMonotonicLastIncrementalEventBySourceAndCarriesAcrossPausedStoppedAndFailed() {
        var liveDelivery = new java.util.concurrent.atomic.AtomicReference<>(io.tapstate.core.lifecycle.DeliveryReading.NONE);
        var wired = new ObservationPublisher(
                state, observations,
                id -> OptionalLong.empty(), id -> Map.of(), id -> SnapshotReading.NONE, id -> Map.of(), id -> Map.of(),
                new NestColdLayerWatch(NestColdLayerPressure.DEFAULT, NestColdLayerAlert.NONE),
                id -> Map.of(),
                new FrontierStallWatch(FrontierStallPressure.DEFAULT, FrontierStallAlert.NONE),
                id -> Map.of(), id -> Map.of(), id -> Map.of(),
                id -> io.tapstate.core.lifecycle.CaptureReading.NONE,
                id -> liveDelivery.get(),
                id -> io.tapstate.core.lifecycle.StageReading.NONE,
                Clock.fixed(OBSERVED_AT, ZoneOffset.UTC));

        Instant t1 = Instant.parse("2026-12-14T10:00:00Z");
        Instant t2 = Instant.parse("2026-12-14T10:05:00Z");
        Instant t3 = Instant.parse("2026-12-14T10:02:00Z");

        state.seed("orders", PipelineState.RUNNING);
        liveDelivery.set(new io.tapstate.core.lifecycle.DeliveryReading(
                Map.of(), Map.of(), Map.of(), null, Map.of(), null, null, null,
                Map.of("src_a", t1.toEpochMilli(), "src_b", t2.toEpochMilli())));
        var first = wired.publish("orders").orElseThrow().lastIncrementalEvent();
        assertThat(first).isNotNull();
        assertThat(first.at()).isEqualTo(t1);
        assertThat(first.bySource()).containsExactly(entry("src_a", t1), entry("src_b", t2));

        // Advancing src_a to t3 raises pipeline-wide min (at) to t3 while src_b never regresses.
        liveDelivery.set(new io.tapstate.core.lifecycle.DeliveryReading(
                Map.of(), Map.of(), Map.of(), null, Map.of(), null, null, null,
                Map.of("src_a", t3.toEpochMilli(), "src_b", t1.toEpochMilli())));
        var second = wired.publish("orders").orElseThrow().lastIncrementalEvent();
        assertThat(second.at()).isEqualTo(t3);
        assertThat(second.bySource()).containsExactly(entry("src_a", t3), entry("src_b", t2));

        // Transitioning to PAUSED, STOPPED, and FAILED with empty delivery readings carries the watermark.
        liveDelivery.set(io.tapstate.core.lifecycle.DeliveryReading.NONE);
        for (PipelineState next : List.of(PipelineState.PAUSED, PipelineState.STOPPED, PipelineState.FAILED)) {
            state.seed("orders", next);
            var carried = wired.publish("orders").orElseThrow().lastIncrementalEvent();
            assertThat(carried).as("state %s must carry lastIncrementalEvent", next).isEqualTo(second);
        }
    }

    private static final Instant T0 = Instant.parse("2026-07-01T00:00:00Z");
    private static final Instant OBSERVED_AT = Instant.parse("2026-07-01T12:34:56.789Z");

    private final MutableStateStore state = new MutableStateStore();
    private final RecordingObservationStore observations = new RecordingObservationStore();
    private final ObservationPublisher publisher = new ObservationPublisher(state, observations);

    /** A publisher whose only wired source is the nest readings, watching them through {@code alert}. */
    private ObservationPublisher withWatch(
            NestColdLayerAlert alert, Function<String, Map<String, NestStateReading>> readings) {
        return new ObservationPublisher(state, observations,
                id -> OptionalLong.empty(), id -> Map.of(), id -> SnapshotReading.NONE, id -> Map.of(), readings,
                new NestColdLayerWatch(new NestColdLayerPressure(0.5, 100), alert));
    }

    /** A publisher with nothing wired but the clock it reads the observation time from. */
    private ObservationPublisher withClock(Clock clock) {
        return new ObservationPublisher(state, observations,
                id -> OptionalLong.empty(), id -> Map.of(), id -> SnapshotReading.NONE, id -> Map.of(), id -> Map.of(),
                new NestColdLayerWatch(NestColdLayerPressure.DEFAULT, NestColdLayerAlert.NONE),
                id -> Map.of(),
                new FrontierStallWatch(FrontierStallPressure.DEFAULT, FrontierStallAlert.NONE),
                id -> Map.of(), id -> Map.of(), id -> Map.of(), clock);
    }

    /** Collects the namespaces reported, which is what a caller of the publisher can observe of the watch. */
    private static final class RecordingAlert implements NestColdLayerAlert {

        private final List<String> crossed = new ArrayList<>();
        private final List<String> cleared = new ArrayList<>();

        @Override
        public void crossed(String pipelineId, String namespace, NestStateWindow window) {
            crossed.add(namespace);
        }

        @Override
        public void cleared(String pipelineId, String namespace, NestStateWindow window) {
            cleared.add(namespace);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aPeriodicReadingLosesItsOriginalExecutionWhileCollecting(boolean batched) {
        state.seed("orders", PipelineState.RUNNING);
        var previous = publisher.publish("orders").orElseThrow();
        var checkpoint = state.read("orders").orElseThrow();
        var scope = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        var current = new AtomicBoolean(true);
        var collecting = withWatch(NestColdLayerAlert.NONE, id -> {
            current.set(false);
            return Map.of("nest.orders", new NestStateReading(8, 100, 400, 2_000));
        });

        var capture = new ObservationPublisher.CaptureSample(SnapshotReading.NONE, SnapshotReading.NONE, Map.of(), null);
        var result = batched
                ? collecting.publishRunning(scope, checkpoint, observations, capture, current::get)
                : collecting.publishRunningScoped(scope, checkpoint, observations, current::get);
        assertThat(result).isEmpty();
        assertThat(current).isFalse();
        assertThat(observations.read("orders").orElseThrow()).isSameAs(previous);
    }

    @Test
    void aFailedPassRetainsTheOriginalFlatValuesWhenItsStoredLagFactsHaveOverflow() {
        state.seed("orders", PipelineState.RUNNING);
        Map<String, Long> times = new LinkedHashMap<>();
        for (int i = 0; i < 1002; i++) {
            times.put("table_" + i, T0.toEpochMilli());
        }
        var wired = new ObservationPublisher(state, observations, id -> OptionalLong.empty(), id -> Map.of(),
                id -> new SnapshotReading(Map.of("landed", new TableSnapshot(1, 1L, 100, true)), T0),
                id -> Map.of(), id -> Map.of(),
                new NestColdLayerWatch(NestColdLayerPressure.DEFAULT, NestColdLayerAlert.NONE),
                id -> Map.of(), new FrontierStallWatch(FrontierStallPressure.DEFAULT, FrontierStallAlert.NONE),
                id -> Map.of(), id -> Map.of(), id -> Map.of(), id -> io.tapstate.core.lifecycle.CaptureReading.NONE,
                id -> new io.tapstate.core.lifecycle.DeliveryReading(Map.of(), Map.of(), times, T0),
                Clock.fixed(OBSERVED_AT, ZoneOffset.UTC));
        var raw = wired.publish("orders").orElseThrow();
        assertThat(observations.read("orders").orElseThrow().facts()).anySatisfy(fact ->
                assertThat(fact.points()).anySatisfy(point ->
                        assertThat(point.attributes()).containsEntry("otel.metric.overflow", "true")));

        wired.publishReconcileFailure("orders", 2);

        var saved = observations.read("orders").orElseThrow();
        assertThat(saved.metrics()).containsAllEntriesOf(raw.metrics()).containsEntry("reconcileFailuresInARow", 2L);
        assertThat(saved.snapshot()).isEqualTo(raw.snapshot());

        state.seed("orders", PipelineState.COMPLETED);
        observations.save(new Observation(saved.pipelineId(), PipelineState.COMPLETED, saved.metrics(),
                saved.snapshot(), saved.positions(), saved.failure(), saved.observedAt(), saved.facts(), saved.initialLoad()));
        var terminal = wired.publish("orders").orElseThrow();
        assertThat(terminal.metrics()).isEqualTo(raw.metrics());
        assertThat(terminal.facts()).filteredOn(fact -> fact.name().equals("tapstate.pipeline.lag"))
                .singleElement().satisfies(fact -> assertThat(fact.points()).hasSize(1001));
        assertThat(observations.read("orders").orElseThrow()).isEqualTo(terminal);
    }

    @Test
    void publishesTheActualStateAsAnObservation() {
        state.seed("orders", PipelineState.RUNNING);

        publisher.publish("orders");

        Observation published = observations.read("orders").orElseThrow();
        assertThat(published.pipelineId()).isEqualTo("orders");
        assertThat(published.state()).isEqualTo(PipelineState.RUNNING);
        // A healthy pipeline publishes no metric at all here: nothing has failed, no job is reporting a
        // record count, and nothing else is wired. What used to sit in this slot was errorCount, the
        // pipeline's own state written as a number -- always present because a state is always something.
        // The failures it stood in for are now counted per code and absent until one happens.
        assertThat(published.metrics()).isEmpty();
        assertThat(published.snapshot()).isEmpty();
        assertThat(published.positions()).isEmpty();
    }

    @Test
    void publishWiresTheRecordCountFromItsSourceIntoTheMetrics() {
        state.seed("orders", PipelineState.RUNNING);
        ObservationPublisher wired = new ObservationPublisher(
                state, observations, id -> OptionalLong.of(128L), id -> Map.of());

        wired.publish("orders");

        // recordCount rides the numeric metrics map on its own; nothing here is always-present any more.
        assertThat(observations.read("orders").orElseThrow().metrics())
                .containsOnly(entry("recordCount", 128L));
    }

    @Test
    void recordCountIsAbsentFromTheMetricsWhenItsSourceHasNoLiveJob() {
        state.seed("orders", PipelineState.RUNNING);
        ObservationPublisher wired = new ObservationPublisher(
                state, observations, id -> OptionalLong.empty(), id -> Map.of());

        wired.publish("orders");

        // A missing metric means the source is not wired (here: no live job), expressed by its absence
        // rather than a zero sentinel -- and with nothing else wired either, the map is empty.
        assertThat(observations.read("orders").orElseThrow().metrics()).isEmpty();
    }

    @Test
    void publishWiresHowFarEachChainsFrontierTrailsIntoTheMetrics() {
        state.seed("orders", PipelineState.RUNNING);
        ObservationPublisher wired = new ObservationPublisher(state, observations,
                id -> OptionalLong.empty(), id -> Map.of(), id -> SnapshotReading.NONE,
                id -> Map.of("orders", 0L, "order_items", 480L));

        wired.publish("orders");

        // One entry per chain, named by it. A frontier standing still is one symptom of two causes, and the
        // distance is what tells them apart: order_items is running ahead of positions it was ever given,
        // while orders is exactly where its bound lets it be. A zero and a large number are both readings.
        assertThat(observations.read("orders").orElseThrow().metrics())
                .containsOnly(
                        entry("frontierGap.orders", 0L), entry("frontierGap.order_items", 480L));
    }

    @Test
    void publishWiresHowLongEachChainHasBeenPinnedIntoTheMetrics() {
        state.seed("orders", PipelineState.RUNNING);
        ObservationPublisher wired = new ObservationPublisher(state, observations,
                id -> OptionalLong.empty(), id -> Map.of(), id -> SnapshotReading.NONE,
                id -> Map.of("orders", 0L, "order_items", 480L),
                id -> Map.of(),
                new NestColdLayerWatch(NestColdLayerPressure.DEFAULT, NestColdLayerAlert.NONE),
                id -> Map.of("orders", 96_000L));

        wired.publish("orders");

        // The two readings are carried side by side and are not interchangeable, which is why the values
        // here differ and both are asserted by name: orders is pinned for a minute and a half at a
        // distance of zero, and reading either number under the other's name would describe a pipeline
        // that is not this one. order_items has a distance and is not pinned, so it has no entry here -
        // a zero would say it is pinned and has just advanced, which is the healthy end of this scale.
        assertThat(observations.read("orders").orElseThrow().metrics())
                .containsOnly(
                        entry("frontierGap.orders", 0L), entry("frontierGap.order_items", 480L),
                        entry("frontierStalledMillis.orders", 96_000L));
    }

    @Test
    void theTimePinnedIsAbsentFromTheMetricsWhenNoChainIsPinned() {
        state.seed("orders", PipelineState.RUNNING);
        ObservationPublisher wired = new ObservationPublisher(state, observations,
                id -> OptionalLong.empty(), id -> Map.of(), id -> SnapshotReading.NONE,
                id -> Map.of("orders", 0L));

        wired.publish("orders");

        // A pipeline whose chains all keep up publishes no duration at all. A zero here would be a chain
        // reporting that it is pinned and just advanced, which is a reading rather than the absence of one.
        assertThat(observations.read("orders").orElseThrow().metrics())
                .containsOnly(entry("frontierGap.orders", 0L));
    }

    @Test
    void theFrontierGapIsAbsentFromTheMetricsWhenNoSinkReportsOne() {
        state.seed("orders", PipelineState.RUNNING);
        ObservationPublisher wired = new ObservationPublisher(
                state, observations, id -> OptionalLong.empty(), id -> Map.of(), id -> SnapshotReading.NONE);

        wired.publish("orders");

        // Absent means unmeasured, and a zero would read as a frontier keeping up with its bound - the
        // opposite reading, and the one an alarm over this number would stay quiet on.
        assertThat(observations.read("orders").orElseThrow().metrics()).isEmpty();
    }

    @Test
    void publishWiresWhatEachNestNamespaceHoldsAndWhatItCostsIntoTheMetrics() {
        state.seed("orders", PipelineState.RUNNING);
        ObservationPublisher wired = new ObservationPublisher(state, observations,
                id -> OptionalLong.empty(), id -> Map.of(), id -> SnapshotReading.NONE, id -> Map.of(),
                id -> Map.of("nest.orders.doc.$root", new NestStateReading(4_000L, 900L, 30L, 210L)));

        wired.publish("orders");

        // Counts per namespace rather than the one ratio they imply: a ratio published here would be an
        // average over the whole run, and a state layer that fell off its cliff a minute ago still reads
        // as healthy in it. Two scrapes of counts give any window a reader wants.
        assertThat(observations.read("orders").orElseThrow().metrics())
                .containsOnly(
                        entry("nestStateEntries.nest.orders.doc.$root", 4_000L),
                        entry("nestStateAccesses.nest.orders.doc.$root", 900L),
                        entry("nestStateBackfills.nest.orders.doc.$root", 30L),
                        entry("nestStateBackfillMillis.nest.orders.doc.$root", 210L),
                        entry("nestStatePendingHighWater.nest.orders.doc.$root", 0L));
    }

    @Test void coherentKeyCountsAreAdditionalFactsAndKeepLegacyUnits() {
        state.seed("orders", PipelineState.RUNNING);
        var reading = new NestStateReading(4, 2, 3, 21, 0, OptionalLong.empty(),
                new io.tapstate.core.lifecycle.NestKeyAccess(100, 50, 90, "member"));
        var wired = new ObservationPublisher(state, observations,
                id -> OptionalLong.empty(), id -> Map.of(), id -> SnapshotReading.NONE, id -> Map.of(),
                id -> Map.of("ns", reading));
        wired.publish("orders");
        assertThat(observations.read("orders").orElseThrow().metrics()).contains(
                entry("nestStateAccesses.ns", 2L), entry("nestStateBackfills.ns", 3L),
                entry("nestStateReadKeys.ns", 100L), entry("nestStateWriteKeys.ns", 50L), entry("nestStateColdKeys.ns", 90L));
    }

    /**
     * A namespace is named by a digest of its coordinates, which keeps it apart from every other and tells a
     * reader nothing. Where the reporter knows which step, level and map it is, that is published once per
     * namespace as an info reading beside the counts, so a reader can name it without the names riding on
     * every count's series. The flat face is unchanged: it has no spelling for a mapping, and the counts
     * keep the keys every reader was built against.
     */
    @Test
    void publishCarriesWhereEachNestNamespaceComesFromBesideItsCounts() {
        state.seed("orders", PipelineState.RUNNING);
        ObservationPublisher wired = new ObservationPublisher(state, observations,
                id -> OptionalLong.empty(), id -> Map.of(), id -> SnapshotReading.NONE, id -> Map.of(),
                id -> Map.of("nest.ab12.run.cd34", new NestStateReading(4_000L, 900L, 30L, 210L, 0L,
                        OptionalLong.empty(), new NestOrigin("order_doc", "[\"lines\"]", "state"))));

        wired.publish("orders");

        Observation published = observations.read("orders").orElseThrow();
        assertThat(published.facts())
                .filteredOn(fact -> fact.name().equals("tapstate.pipeline.nest.namespace.info"))
                .singleElement().satisfies(fact -> {
                    assertThat(fact.type()).isEqualTo(MetricType.GAUGE);
                    assertThat(fact.points()).singleElement().satisfies(point -> {
                        assertThat(point.value()).isEqualTo(1L);
                        assertThat(point.attributes()).containsOnly(
                                entry("tapstate.pipeline.id", "orders"),
                                entry("tapstate.nest.namespace", "nest.ab12.run.cd34"),
                                entry("tapstate.nest.step", "order_doc"),
                                entry("tapstate.nest.path", "[\"lines\"]"),
                                entry("tapstate.nest.map", "state"));
                    });
                });
        assertThat(published.metrics()).containsOnlyKeys(
                "nestStateEntries.nest.ab12.run.cd34",
                "nestStateAccesses.nest.ab12.run.cd34",
                "nestStateBackfills.nest.ab12.run.cd34",
                "nestStateBackfillMillis.nest.ab12.run.cd34",
                "nestStatePendingHighWater.nest.ab12.run.cd34");
    }

    @Test
    void aNamespaceWhoseOriginTheReporterCannotSayHasNoInfoReading() {
        state.seed("orders", PipelineState.RUNNING);
        ObservationPublisher wired = new ObservationPublisher(state, observations,
                id -> OptionalLong.empty(), id -> Map.of(), id -> SnapshotReading.NONE, id -> Map.of(),
                id -> Map.of("nest.ab12.run.cd34", new NestStateReading(4_000L, 900L, 30L, 210L)));

        wired.publish("orders");

        assertThat(observations.read("orders").orElseThrow().facts()).extracting(MetricFact::name)
                .doesNotContain("tapstate.pipeline.nest.namespace.info");
    }

    /**
     * The reading no other one can stand in for. What waits under a key lives inside that key's entry, so a
     * queue growing towards the limit that bounds it moves none of the numbers above - the namespace holds
     * the same entries, the layer behind it holds the same, and the key is hot enough to be served from
     * memory throughout. Every published number stays flat and then the run stops.
     *
     * <p>Zero and absent are the same thing here on purpose, unlike the stored reading beside it: a
     * namespace where nothing has waited has genuinely had nothing waiting, which is a fact about the run
     * rather than a question nobody could ask.
     */
    @Test
    void publishWiresHowDeepOneKeysWaitHasEverGotIntoTheMetrics() {
        state.seed("orders", PipelineState.RUNNING);
        ObservationPublisher wired = new ObservationPublisher(state, observations,
                id -> OptionalLong.empty(), id -> Map.of(), id -> SnapshotReading.NONE, id -> Map.of(),
                id -> Map.of("nest.orders.doc.$root",
                        new NestStateReading(4_000L, 900L, 30L, 210L, 9_512L, OptionalLong.empty())));

        wired.publish("orders");

        assertThat(observations.read("orders").orElseThrow().metrics())
                .describedAs("a key that got within five hundred of the limit says so before it is reached")
                .contains(entry("nestStatePendingHighWater.nest.orders.doc.$root", 9_512L));
    }

    /**
     * What is in memory and how much there is are two numbers, and publishing only the first would say a
     * namespace holds four thousand when it holds a hundred times that with the rest on the layer behind
     * it. Once what stays in memory is a budget, the entries reading is what the budget costs rather than
     * what the pipeline has.
     */
    @Test
    void publishWiresHowMuchANamespaceHoldsAltogetherBesideWhatIsInMemory() {
        state.seed("orders", PipelineState.RUNNING);
        ObservationPublisher wired = new ObservationPublisher(state, observations,
                id -> OptionalLong.empty(), id -> Map.of(), id -> SnapshotReading.NONE, id -> Map.of(),
                id -> Map.of("nest.orders.doc.$root",
                        new NestStateReading(4_000L, 900L, 30L, 210L, OptionalLong.of(400_000L))));

        wired.publish("orders");

        assertThat(observations.read("orders").orElseThrow().metrics())
                .contains(entry("nestStateEntries.nest.orders.doc.$root", 4_000L),
                        entry("nestStateStored.nest.orders.doc.$root", 400_000L));
    }

    /**
     * A run keeping its state in memory alone has no second number, and one published anyway would be the
     * first wearing the name of the second - a namespace reading as though its cold layer held exactly what
     * memory did, which is the one shape that says nothing is being evicted when nothing can be.
     */
    @Test
    void howMuchANamespaceHoldsAltogetherIsAbsentWhereThereIsNoColdLayerToAsk() {
        state.seed("orders", PipelineState.RUNNING);
        ObservationPublisher wired = new ObservationPublisher(state, observations,
                id -> OptionalLong.empty(), id -> Map.of(), id -> SnapshotReading.NONE, id -> Map.of(),
                id -> Map.of("nest.orders.doc.$root", new NestStateReading(4_000L, 900L, 30L, 210L)));

        wired.publish("orders");

        assertThat(observations.read("orders").orElseThrow().metrics())
                .doesNotContainKey("nestStateStored.nest.orders.doc.$root");
    }

    /**
     * The one number about a nest that nothing else on this face can stand in for. A pipeline discarding
     * every row it reads and one discarding none produce the same documents, the same record count and the
     * same state readings, because the rows counted here were never going to appear in a document at all.
     */
    @Test
    void publishWiresHowManyChangesANamespaceCouldNeverPlaceInADocument() {
        state.seed("orders", PipelineState.RUNNING);
        ObservationPublisher wired = new ObservationPublisher(state, observations,
                id -> OptionalLong.empty(), id -> Map.of(), id -> SnapshotReading.NONE, id -> Map.of(), id -> Map.of(),
                new NestColdLayerWatch(NestColdLayerPressure.DEFAULT, NestColdLayerAlert.NONE),
                id -> Map.of(),
                new FrontierStallWatch(FrontierStallPressure.DEFAULT, FrontierStallAlert.NONE),
                id -> Map.of("nest.orders.doc.items", 412L));

        wired.publish("orders");

        assertThat(observations.read("orders").orElseThrow().metrics())
                .contains(entry("nestDeadLettered.nest.orders.doc.items", 412L));
    }

    /**
     * And absent, not zero, for a namespace that discarded nothing. The distinction is load-bearing here in
     * a way it is not for the other readings: rows that never reach a document leave no other trace, so a
     * zero published every pass is exactly what this reading would look like if it stopped being wired.
     */
    @Test
    void aNamespaceThatDiscardedNothingReportsNothingRatherThanZero() {
        state.seed("orders", PipelineState.RUNNING);
        ObservationPublisher wired = new ObservationPublisher(state, observations,
                id -> OptionalLong.empty(), id -> Map.of(), id -> SnapshotReading.NONE, id -> Map.of(),
                id -> Map.of("nest.orders.doc.items", new NestStateReading(4_000L, 900L, 30L, 210L)));

        wired.publish("orders");

        assertThat(observations.read("orders").orElseThrow().metrics())
                .doesNotContainKey("nestDeadLettered.nest.orders.doc.items");
    }

    /**
     * What a large rebuild is doing, while it does it. One dimension row edited can owe a million rows of
     * writing, and for as long as that takes every other reading on this face says healthy - the state is
     * RUNNING, the error count is zero, the queues drain - while the target holds half the old value and
     * half the new one. Both numbers are asserted because either alone answers nothing: the rows sent have
     * nothing to be read against, and the rows there are say only that something big is happening.
     */
    @Test
    void publishWiresHowFarALargeRebuildHasGotAndHowFarItHasToGo() {
        state.seed("orders", PipelineState.RUNNING);
        // The engine hands over one reading per namespace: which row is being rebuilt is a value out of a
        // row, and travels in no reading that leaves it.
        String subject = "join.orders.widen.index.customers";
        ObservationPublisher wired = new ObservationPublisher(state, observations,
                id -> OptionalLong.empty(), id -> Map.of(), id -> SnapshotReading.NONE, id -> Map.of(), id -> Map.of(),
                new NestColdLayerWatch(NestColdLayerPressure.DEFAULT, NestColdLayerAlert.NONE),
                id -> Map.of(),
                new FrontierStallWatch(FrontierStallPressure.DEFAULT, FrontierStallAlert.NONE),
                id -> Map.of(),
                id -> Map.of(subject, 40_000L),
                id -> Map.of(subject, 1_000_000L));

        wired.publish("orders");

        assertThat(observations.read("orders").orElseThrow().metrics())
                .contains(entry("joinRecomputeRowsDone." + subject, 40_000L),
                        entry("joinRecomputeRowsExpected." + subject, 1_000_000L));
    }

    /**
     * And nothing at all where no rebuild worth reporting is running. This is the control the reading above
     * means nothing without: every dimension edit rebuilds something, so a publisher that put a pair here
     * on every pass would satisfy the case above and bury the one rebuild that mattered in a constant
     * stream - which is how a number meant for a rare, minutes-long wait comes to be scrolled past.
     */
    @Test
    void aPipelineWithNoLargeRebuildRunningReportsNeitherNumber() {
        state.seed("orders", PipelineState.RUNNING);
        ObservationPublisher wired = new ObservationPublisher(state, observations,
                id -> OptionalLong.empty(), id -> Map.of(), id -> SnapshotReading.NONE, id -> Map.of(), id -> Map.of(),
                new NestColdLayerWatch(NestColdLayerPressure.DEFAULT, NestColdLayerAlert.NONE),
                id -> Map.of(),
                new FrontierStallWatch(FrontierStallPressure.DEFAULT, FrontierStallAlert.NONE),
                id -> Map.of(), id -> Map.of(), id -> Map.of());

        wired.publish("orders");

        assertThat(observations.read("orders").orElseThrow().metrics().keySet())
                .noneMatch(name -> name.startsWith("joinRecompute"));
    }

    /**
     * The readings are fetched once per pass and the pass is the only place they exist together, so this is
     * where the watch that turns them into a window has to be fed from. Fetching them a second time for it
     * would pay for the cold layer's count twice a tick.
     */
    @Test
    void publishFeedsTheReadingsItPublishesToTheColdLayerWatch() {
        state.seed("orders", PipelineState.RUNNING);
        RecordingAlert alert = new RecordingAlert();
        ObservationPublisher wired = withWatch(alert,
                id -> Map.of("nest.orders.doc.$root",
                        new NestStateReading(100L, 4_000L, 3_800L, 19_000L, OptionalLong.of(400_000L)).withKeyCounts(4_000L, 3_800L)));

        wired.publish("orders");

        assertThat(alert.crossed).containsExactly("nest.orders.doc.$root");
    }

    /**
     * Each pass is one end of a window, which is the whole reason the watch is fed from here rather than
     * handed a reading out of context: the second pass has to be differenced against the first.
     */
    @Test
    void theWindowTheWatchJudgesIsBetweenTwoPassesAndNotTheRunningTotals() {
        state.seed("orders", PipelineState.RUNNING);
        RecordingAlert alert = new RecordingAlert();
        Map<String, NestStateReading> readings = new HashMap<>();
        readings.put("nest.orders.doc.$root",
                new NestStateReading(100L, 4_000L, 40L, 200L, OptionalLong.of(400_000L)).withKeyCounts(4_000L, 40L));
        ObservationPublisher wired = withWatch(alert, id -> Map.copyOf(readings));

        wired.publish("orders");
        readings.put("nest.orders.doc.$root",
                new NestStateReading(100L, 5_000L, 990L, 4_750L, OptionalLong.of(400_000L)).withKeyCounts(5_000L, 990L));
        wired.publish("orders");

        // The totals read 20% served from storage and the interval between the passes read 95%. Judging the
        // totals would have found nothing: a run healthy for most of its life drowns the hour it was not.
        assertThat(alert.crossed).containsExactly("nest.orders.doc.$root");
    }

    /**
     * The observation is the contract; the alert is a courtesy on top of it. Written the other way round a
     * fault in the alerting path would take the read face down with it, and the read face is what says the
     * pipeline is alive at all.
     */
    @Test
    void anAlertThatThrowsDoesNotCostThePipelineItsObservation() {
        state.seed("orders", PipelineState.RUNNING);
        NestColdLayerAlert throwing = new NestColdLayerAlert() {

            @Override
            public void crossed(String pipelineId, String namespace, NestStateWindow window) {
                throw new IllegalStateException("the alerting path is broken");
            }

            @Override
            public void cleared(String pipelineId, String namespace, NestStateWindow window) {
            }
        };
        ObservationPublisher wired = withWatch(throwing,
                id -> Map.of("nest.orders.doc.$root",
                        new NestStateReading(100L, 4_000L, 3_800L, 19_000L, OptionalLong.of(400_000L)).withKeyCounts(4_000L, 3_800L)));

        assertThatThrownBy(() -> wired.publish("orders")).isInstanceOf(IllegalStateException.class);

        assertThat(observations.read("orders")).isPresent();
    }

    @Test
    void theNestStateReadingsAreAbsentFromTheMetricsWhenNoNamespaceReportsAny() {
        state.seed("orders", PipelineState.RUNNING);
        ObservationPublisher wired = new ObservationPublisher(state, observations,
                id -> OptionalLong.empty(), id -> Map.of(), id -> SnapshotReading.NONE, id -> Map.of(), id -> Map.of());

        wired.publish("orders");

        // Absent means unmeasured. Zeroes would read as a state layer holding nothing and serving every
        // read from memory - the healthy end of both scales, and the reading an alarm stays quiet on.
        assertThat(observations.read("orders").orElseThrow().metrics()).isEmpty();
    }

    @Test
    void publishWiresThePerTableSinkAckedPositionsFromItsSource() {
        state.seed("orders", PipelineState.RUNNING);
        ObservationPublisher wired = new ObservationPublisher(
                state, observations, id -> OptionalLong.empty(), id -> Map.of("orders", "gtid:aaa-1:100"));

        wired.publish("orders");

        // The durable sink-acked source position rides the positions map, keyed by table, as a String.
        assertThat(observations.read("orders").orElseThrow().positions())
                .containsOnly(entry("orders", "gtid:aaa-1:100"));
    }

    @Test
    void anUnreadablePositionCannotHideAKnownFailureOrReplaceItsLastConfirmedFacts() {
        var broken = new java.util.concurrent.atomic.AtomicBoolean();
        var unavailable = new TapstateException(IoError.SRS_CHECKPOINT_UNPROVEN, Map.of("chain", "orders"), null);
        var cause = new ObservationFailure(IoError.DOCUMENT_UNREADABLE.code(),
                Map.of("id", "original-checkpoint", "field", "progress"));
        var wired = new ObservationPublisher(state, observations, id -> OptionalLong.of(17),
                id -> { if (broken.get()) throw unavailable; return Map.of("orders", "original-position"); },
                id -> new SnapshotReading(Map.of("orders", new TableSnapshot(1, 1L, 100, true)), T0));
        state.seed("orders", PipelineState.RUNNING);
        var previous = wired.publish("orders").orElseThrow();
        state.seed("orders", PipelineState.FAILED); broken.set(true);
        var failed = wired.publish("orders", cause).orElseThrow();
        assertThat(failed.state()).isEqualTo(PipelineState.FAILED);
        assertThat(failed.failure()).isEqualTo(cause);
        assertThat(failed.positions()).isEqualTo(previous.positions());
        assertThat(failed.snapshot()).isEqualTo(previous.snapshot());
        assertThat(failed.metrics()).containsOnly(entry("errors." + cause.code(), 1L));
        var next = wired.publish("orders").orElseThrow();
        assertThat(next.failure()).isEqualTo(cause);
        assertThat(next.metrics()).isEqualTo(failed.metrics());
        assertThat(next.positions()).isEqualTo(previous.positions());
    }

    @Test
    void unavailableCaptureMeasurementsDoNotHideAStopRefusal() {
        var closed = new java.util.concurrent.atomic.AtomicBoolean();
        var unavailable = new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
        var refusal = new ObservationFailure(IoError.SRS_CHECKPOINT_UNPROVEN.code(), Map.of("chain", "orders"));
        var wired = new ObservationPublisher(state, observations, id -> OptionalLong.of(17),
                id -> { if (closed.get()) throw unavailable; return Map.of("orders", "original-position"); },
                id -> new SnapshotReading(Map.of("orders", new TableSnapshot(1, 1L, 100, true)), T0));
        state.seed("orders", PipelineState.RUNNING);
        var previous = wired.publish("orders").orElseThrow();
        closed.set(true);

        var scope = new io.tapstate.spi.store.PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        var publication = wired.publishStopRefusalScoped(scope, state.read("orders").orElseThrow(),
                state, observations, refusal).orElseThrow();

        assertThat(publication.measured()).isFalse();
        var published = publication.observation();
        assertThat(observations.read("orders")).contains(published);
        assertThat(published.state()).isEqualTo(PipelineState.RUNNING);
        assertThat(published.failure()).isEqualTo(refusal);
        assertThat(published.snapshot()).isEqualTo(previous.snapshot());
        assertThat(published.positions()).isEqualTo(previous.positions());
        assertThat(published.metrics()).isEqualTo(previous.metrics());
        assertThat(published.facts()).isEqualTo(previous.facts());
        assertThat(published.initialLoad()).isEqualTo(previous.initialLoad());
    }

    @Test
    void aFailedCheckpointWithoutAPreviousObservationNeedsNoInventedMeasurement() {
        var unavailable = new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", "orders"), null);
        var cause = new ObservationFailure(unavailable.code().code(), Map.of("chain", "orders"));
        var wired = new ObservationPublisher(state, observations,
                id -> { throw unavailable; }, id -> Map.of());
        state.seed("orders", PipelineState.FAILED);
        var failed = wired.publish("orders", cause).orElseThrow();
        assertThat(failed.state()).isEqualTo(PipelineState.FAILED);
        assertThat(failed.failure()).isEqualTo(cause);
        assertThat(failed.positions()).isEmpty(); assertThat(failed.snapshot()).isEmpty();
        assertThat(failed.metrics()).containsOnly(entry("errors." + cause.code(), 1L));
    }

    @Test
    void aRunningCheckpointCannotTurnAMeasurementRefusalIntoATerminalResult() {
        var unavailable = new TapstateException(IoError.SRS_CHECKPOINT_UNPROVEN, Map.of("chain", "orders"), null);
        var wired = new ObservationPublisher(state, observations, id -> OptionalLong.empty(), id -> { throw unavailable; });
        state.seed("orders", PipelineState.RUNNING);
        assertThatThrownBy(() -> wired.publish("orders")).isSameAs(unavailable);
        assertThat(observations.read("orders")).isEmpty();
    }

    @Test
    void aProgrammerDefectStillEscapesEvenWhenTheCheckpointIsFailed() {
        var defect = new IllegalStateException("broken measurement invariant");
        var wired = new ObservationPublisher(state, observations, id -> OptionalLong.empty(), id -> { throw defect; });
        state.seed("orders", PipelineState.FAILED);
        assertThatThrownBy(() -> wired.publish("orders")).isSameAs(defect);
        assertThat(observations.read("orders")).isEmpty();
    }

    @Test
    void aTerminalDiagnosticCannotBypassItsScopedObservationWriteFence() {
        var unavailable = new TapstateException(IoError.SRS_CHECKPOINT_UNPROVEN, Map.of("chain", "orders"), null);
        var fenced = new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
        var wired = new ObservationPublisher(state, observations, id -> OptionalLong.empty(), id -> { throw unavailable; });
        var scoped = new ObservationStore() {
            @Override public void save(Observation value) { throw fenced; }
            @Override public Optional<Observation> read(String id) { return Optional.empty(); }
            @Override public void delete(String id) { throw new UnsupportedOperationException(); }
        };
        state.seed("orders", PipelineState.FAILED);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        assertThatThrownBy(() -> wired.publishScoped(scope, state, scoped,
                new ObservationFailure(unavailable.code().code(), Map.of("chain", "orders")))).isSameAs(fenced);
        assertThat(observations.read("orders")).isEmpty();
    }

    @Test
    void anIncompleteMeasurementDoesNotAdvanceEitherAlertWatch() {
        var broken = new java.util.concurrent.atomic.AtomicBoolean();
        var unavailable = new TapstateException(IoError.SRS_CHECKPOINT_UNPROVEN, Map.of("chain", "orders"), null);
        var alert = new RecordingAlert();
        var cold = new NestColdLayerWatch(new NestColdLayerPressure(0.5, 100), alert);
        var frontierEdges = new ArrayList<String>();
        var frontier = new FrontierStallWatch(FrontierStallPressure.EXPLAIN, new FrontierStallAlert() {
            @Override public void crossed(String id, io.tapstate.core.lifecycle.FrontierStall stall) {
                frontierEdges.add("crossed:" + stall.chain());
            }
            @Override public void cleared(String id, io.tapstate.core.lifecycle.FrontierStall stall) {
                frontierEdges.add("cleared:" + stall.chain());
            }
        });
        var wired = new ObservationPublisher(state, observations,
                id -> OptionalLong.empty(), id -> { if (broken.get()) throw unavailable; return Map.of(); },
                id -> SnapshotReading.NONE, id -> Map.of("chain", 4L),
                id -> Map.of(broken.get() ? "unpublished" : "original",
                        new NestStateReading(100L, 4_000L, 3_800L, 19_000L, OptionalLong.empty())
                                .withKeyCounts(4_000L, 3_800L)),
                cold, id -> Map.of(broken.get() ? "unpublished" : "original", 96_000L), frontier,
                id -> Map.of(), id -> Map.of(), id -> Map.of(), Clock.fixed(OBSERVED_AT, ZoneOffset.UTC));
        state.seed("orders", PipelineState.RUNNING);
        wired.publish("orders");
        assertThat(alert.crossed).containsExactly("original");
        assertThat(frontierEdges).containsExactly("crossed:original");
        state.seed("orders", PipelineState.FAILED); broken.set(true);
        wired.publish("orders", new ObservationFailure(unavailable.code().code(), Map.of("chain", "orders")));
        assertThat(cold.watching()).containsExactly("orders/original");
        assertThat(frontier.watching()).containsExactly("orders/original");
        assertThat(alert.crossed).containsExactly("original");
        assertThat(alert.cleared).isEmpty();
        assertThat(frontierEdges).containsExactly("crossed:original");
    }

    @Test
    void aFailedDiagnosticRetainsOnlyTheOriginalScopedObservation() {
        var scoped = new RecordingObservationStore();
        state.seed("orders", PipelineState.RUNNING);
        new ObservationPublisher(state, observations, id -> OptionalLong.empty(), id -> Map.of("orders", "global"))
                .publish("orders");
        new ObservationPublisher(state, scoped, id -> OptionalLong.empty(), id -> Map.of("orders", "scoped"))
                .publish("orders");
        var unavailable = new TapstateException(IoError.SRS_CHECKPOINT_UNPROVEN, Map.of("chain", "orders"), null);
        var wired = new ObservationPublisher(state, observations, id -> OptionalLong.empty(), id -> { throw unavailable; });
        state.seed("orders", PipelineState.FAILED);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        var failed = wired.publishScoped(scope, state, scoped,
                new ObservationFailure(unavailable.code().code(), Map.of("chain", "orders"))).orElseThrow();
        assertThat(failed.state()).isEqualTo(PipelineState.FAILED);
        assertThat(failed.positions()).containsOnly(entry("orders", "scoped"));
        assertThat(scoped.read("orders")).contains(failed);
        assertThat(observations.read("orders").orElseThrow().state()).isEqualTo(PipelineState.RUNNING);
        assertThat(observations.read("orders").orElseThrow().positions()).containsOnly(entry("orders", "global"));
    }

    @Test
    void aFailedStateOnItsOwnPublishesNoFailureMetric() {
        state.seed("orders", PipelineState.FAILED);

        publisher.publish("orders");

        Observation published = observations.read("orders").orElseThrow();
        assertThat(published.state()).isEqualTo(PipelineState.FAILED);
        // The inversion of what this case used to assert, and the point of the change. It used to read
        // errorCount = 1 here, derived from the state alone: a state wearing a count's name, which could
        // not say how many times anything had happened and went back down on recovery. Failures are now
        // counted where one is witnessed, and no cause was handed over on this pass -- the state is
        // already published as the state, one field up.
        assertThat(published.metrics()).isEmpty();
    }

    @Test
    void aRecoveredPipelineKeepsTheFailuresItAlreadyHad() {
        state.seed("orders", PipelineState.FAILED);
        publisher.publish("orders", new ObservationFailure("TS0440008", Map.of()));
        assertThat(observations.read("orders").orElseThrow().metrics())
                .containsOnly(entry("errors.TS0440008", 1L));

        // Recovery goes through STOPPED (stop -> start). The other inversion: the number used to drop back
        // to zero here, because it tracked the state. A counter that went down on recovery is one every
        // consumer reads as a restart -- and it made "has this pipeline ever failed" unanswerable the
        // moment it came back.
        state.seed("orders", PipelineState.STOPPED);
        publisher.publish("orders");

        assertThat(observations.read("orders").orElseThrow().metrics())
                .containsOnly(entry("errors.TS0440008", 1L));
    }

    @Test
    void publishWiresThePerTableSnapshotProgressFromItsSource() {
        state.seed("orders", PipelineState.RUNNING);
        ObservationPublisher wired = new ObservationPublisher(state, observations,
                id -> OptionalLong.empty(), id -> Map.of(),
                id -> new SnapshotReading(Map.of("orders", new TableSnapshot(500L, null, null)), T0));

        wired.publish("orders");

        // The snapshot dataset was published empty from the start -- the read face, its verb and its endpoint
        // were all reachable and always answered nothing. It now carries what its source reports.
        assertThat(observations.read("orders").orElseThrow().snapshot())
                .containsOnly(entry("orders", new TableSnapshot(500L, null, null)));
    }

    @Test
    void snapshotIsEmptyWhenItsSourceReportsNoTable() {
        state.seed("orders", PipelineState.RUNNING);

        publisher.publish("orders");

        // A publisher with no snapshot source publishes empty (unavailable), never a faked zero-row table.
        assertThat(observations.read("orders").orElseThrow().snapshot()).isEmpty();
    }

    @Test
    void completedObservationRetainsItsFinalConfirmedLoadAfterCaptureIsReleased() {
        state.seed("orders", PipelineState.RUNNING);
        ObservationPublisher running = new ObservationPublisher(state, observations,
                id -> OptionalLong.empty(), id -> Map.of(),
                id -> new SnapshotReading(Map.of("orders", new TableSnapshot(3, 3L, 100, true)), T0));
        Observation last = running.publish("orders").orElseThrow();
        state.seed("orders", PipelineState.COMPLETED);

        Observation completed = publisher.publish("orders").orElseThrow();
        assertThat(completed.snapshot()).isEqualTo(last.snapshot());
        assertThat(completed.facts()).isEqualTo(last.facts());
        assertThat(completed.state()).isEqualTo(PipelineState.COMPLETED);
        assertThat(new ObservationPublisher(state, observations).publish("orders").orElseThrow().snapshot())
                .isEqualTo(last.snapshot());

        var refusal = new ObservationFailure("TS0480001", Map.of());
        var scope = new io.tapstate.spi.store.PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        var refused = publisher.publishStopRefusalScoped(scope, state.read("orders").orElseThrow(),
                state, observations, refusal).orElseThrow().observation();
        assertThat(refused.failure()).isEqualTo(refusal);
        assertThat(refused.snapshot()).isEqualTo(last.snapshot());
        assertThat(refused.facts()).isEqualTo(last.facts());

        state.seed("orders", PipelineState.STOPPED);
        assertThat(publisher.publish("orders").orElseThrow().snapshot()).isEmpty();
    }

    @Test
    void publishCarriesTheCodedFailureOfAJobThatDied() {
        state.seed("orders", PipelineState.FAILED);

        publisher.publish("orders", new ObservationFailure(
                "TS0440008", Map.of("pipeline", "orders", "cause", "the sink rejected the batch")));

        Observation published = observations.read("orders").orElseThrow();
        // A dead job is observable as a state and a count, but neither says why. The failure carries the
        // canonical code and its named arguments, so the read face can answer that from the store alone.
        assertThat(published.failure()).isNotNull();
        assertThat(published.failure().code()).isEqualTo("TS0440008");
        assertThat(published.failure().params())
                .containsOnly(entry("pipeline", "orders"), entry("cause", "the sink rejected the batch"));
    }

    @Test
    void publishWithoutAFailureLeavesTheFailureUnset() {
        state.seed("orders", PipelineState.RUNNING);

        publisher.publish("orders");

        // A healthy pipeline has no failure to carry: absence, not an empty-string code.
        assertThat(observations.read("orders").orElseThrow().failure()).isNull();
    }

    @Test
    void republishWithoutACauseKeepsTheStoredFailureWhileThePipelineStaysFailed() {
        // The converge side reports the cause only on the pass that drives the transition; every later
        // pass publishes without one. The store is the only carrier that survives a process restart, so a
        // still-FAILED pipeline keeps the reason it already published rather than going reasonless the
        // moment its publisher loses whatever in-memory copy it held.
        state.seed("orders", PipelineState.FAILED);
        publisher.publish("orders", new ObservationFailure("TS0440008", Map.of("cause", "boom")));

        publisher.publish("orders", null);

        ObservationFailure kept = observations.read("orders").orElseThrow().failure();
        assertThat(kept).isNotNull();
        assertThat(kept.code()).isEqualTo("TS0440008");
        assertThat(kept.params()).containsOnly(entry("cause", "boom"));
    }

    @Test
    void republishClearsTheFailureWhenThePipelineRecovers() {
        state.seed("orders", PipelineState.FAILED);
        publisher.publish("orders", new ObservationFailure("TS0440008", Map.of("pipeline", "orders")));
        assertThat(observations.read("orders").orElseThrow().failure()).isNotNull();

        state.seed("orders", PipelineState.RUNNING);
        publisher.publish("orders");

        // The observation is current-state, not a history: a recovered pipeline must not keep answering with
        // the failure that killed its previous run.
        assertThat(observations.read("orders").orElseThrow().failure()).isNull();
    }

    @Test
    void publishOfAPipelineWithNoCheckpointWritesNothing() {
        publisher.publish("never-run");

        assertThat(observations.read("never-run")).isEmpty();
    }

    @Test
    void republishOverwritesTheLatestProjection() {
        state.seed("orders", PipelineState.RUNNING);
        publisher.publish("orders");

        state.seed("orders", PipelineState.PAUSED);
        publisher.publish("orders");

        assertThat(observations.read("orders").orElseThrow().state()).isEqualTo(PipelineState.PAUSED);
    }

    @Test
    void publishReconcileFailureRecordsTheCountAgainstNewWhenNothingHasBeenObservedYet() {
        publisher.publishReconcileFailure("orders", 3L);

        Observation published = observations.read("orders").orElseThrow();
        // A pipeline that never converged witnessed no lifecycle state, so the projection is NEW rather than a
        // fabricated FAILED; the consecutive-failure count is the observable error signal.
        assertThat(published.state()).isEqualTo(PipelineState.NEW);
        assertThat(published.metrics()).containsOnly(entry("reconcileFailuresInARow", 3L));
        assertThat(published.snapshot()).isEmpty();
    }

    @Test
    void publishReconcileFailurePreservesTheLastObservedStateAndCarriesTheCount() {
        state.seed("orders", PipelineState.RUNNING);
        publisher.publish("orders"); // the last state actually observed is RUNNING

        publisher.publishReconcileFailure("orders", 2L);

        Observation published = observations.read("orders").orElseThrow();
        // The last observed state is kept, not overwritten with FAILED — only the error count moves.
        assertThat(published.state()).isEqualTo(PipelineState.RUNNING);
        assertThat(published.metrics()).containsOnly(entry("reconcileFailuresInARow", 2L));
    }

    @Test
    void publishReconcileFailurePreservesThePreviouslyPublishedFailureAndPositions() {
        // A pass that could not run witnessed no transition in the failure reason or the source positions,
        // any more than it witnessed one in the state: a dead pipeline whose reconcile then starts throwing
        // must keep saying why it died and where each table's read had gotten to, not go blank on both.
        ObservationFailure priorFailure = new ObservationFailure("TS0440008", Map.of("cause", "boom"));
        Map<String, String> priorPositions = Map.of("orders", "binlog.000123:456");
        observations.save(new Observation(
                "orders", PipelineState.FAILED, Map.of("reconcileFailuresInARow", 1L), Map.of(),
                priorPositions, priorFailure));

        publisher.publishReconcileFailure("orders", 5L);

        Observation published = observations.read("orders").orElseThrow();
        assertThat(published.state()).isEqualTo(PipelineState.FAILED);
        assertThat(published.metrics()).containsOnly(entry("reconcileFailuresInARow", 5L));
        assertThat(published.failure()).isEqualTo(priorFailure);
        assertThat(published.positions()).isEqualTo(priorPositions);
    }

    @Test
    void publishRecordsWhenTheObservationWasTaken() {
        state.seed("orders", PipelineState.RUNNING);

        withClock(new MutableClock(OBSERVED_AT)).publish("orders");

        Observation published = observations.read("orders").orElseThrow();
        // Without this the read faces cannot tell a healthy run whose state has not changed from one whose
        // publisher stopped minutes ago: both are the same stored bytes. The exact instant is asserted rather
        // than its presence, because a stamp taken from the wrong source would still be present.
        assertThat(published.observedAt()).isEqualTo(OBSERVED_AT);
    }

    @Test
    void publishReconcileFailureRecordsWhenTheObservationWasTaken() {
        withClock(new MutableClock(OBSERVED_AT)).publishReconcileFailure("orders", 3L);

        Observation published = observations.read("orders").orElseThrow();
        // This path matters most of the three: when the converge pass keeps throwing it is the only one still
        // writing, so an unstamped projection here is exactly the case where staleness needs to be visible.
        assertThat(published.observedAt()).isEqualTo(OBSERVED_AT);
    }

    @Test
    void republishingMovesTheObservationTimeForward() {
        state.seed("orders", PipelineState.RUNNING);
        MutableClock clock = new MutableClock(OBSERVED_AT);
        ObservationPublisher wired = withClock(clock);
        wired.publish("orders");

        clock.advanceSeconds(90);
        wired.publish("orders");

        // The point of the field is an age that grows while nothing else about the pipeline changes: the
        // state, metrics and positions are identical across these two publishes. A stamp read once at
        // construction, or copied from the checkpoint's own touch time, passes both tests above and fails
        // here - and it is this case, not those, that a stalled publisher actually looks like.
        assertThat(observations.read("orders").orElseThrow().observedAt())
                .isEqualTo(OBSERVED_AT.plusSeconds(90));
    }

    /** A clock the test moves by hand, so an age can be witnessed without waiting for real time to pass. */
    private static final class MutableClock extends Clock {

        private Instant now;

        private MutableClock(Instant now) {
            this.now = now;
        }

        void advanceSeconds(long seconds) {
            now = now.plusSeconds(seconds);
        }

        @Override
        public Instant instant() {
            return now;
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            throw new UnsupportedOperationException("the publisher never rezones its clock");
        }
    }

    /** In-memory state store double: seedable checkpoints, read-only for what the publisher needs. */
    private static final class MutableStateStore implements StateStore {
        @Override
        public void delete(String pipelineId) {
            throw new UnsupportedOperationException("removal is not exercised by this double");
        }


        private final Map<String, CheckpointDoc> docs = new HashMap<>();

        void seed(String pipelineId, PipelineState state) {
            docs.put(pipelineId, CheckpointDoc.initial(pipelineId, StateJson.of(state), T0));
        }

        @Override
        public Optional<CheckpointDoc> read(String pipelineId) {
            return Optional.ofNullable(docs.get(pipelineId));
        }

        @Override
        public void create(String pipelineId, String stateJson, Instant touchTime) {
            throw new UnsupportedOperationException("not exercised by the publisher");
        }

        @Override
        public CasOutcome compareAndSwap(String pipelineId, long expectedEpoch, String nextStateJson, Instant touchTime) {
            throw new UnsupportedOperationException("not exercised by the publisher");
        }
    }

    /** In-memory observation store double. */
    private final class RecordingObservationStore implements ObservationStore {
        @Override
        public void delete(String pipelineId) {
            throw new UnsupportedOperationException("removal is not exercised by this double");
        }


        @Override
        public Optional<Observation> refreshTerminal(Observation expected, long epoch, Instant at) {
            var checkpoint = state.read(expected.pipelineId()).orElseThrow();
            if (checkpoint.epoch() != epoch || StateJson.parse(checkpoint.stateJson()) != expected.state()
                    || !read(expected.pipelineId()).filter(expected::equals).isPresent()) return Optional.empty();
            var updated = new Observation(expected.pipelineId(), expected.state(), expected.metrics(), expected.snapshot(),
                    expected.positions(), expected.failure(), at, expected.facts(), expected.initialLoad());
            save(updated);
            return Optional.of(updated);
        }

        private final Map<String, Observation> docs = new HashMap<>();
        private TapstateException nextReadFailure;

        @Override
        public void save(Observation observation) {
            docs.put(observation.pipelineId(), observation);
        }

        @Override
        public Optional<Observation> read(String pipelineId) {
            if (nextReadFailure != null) {
                var failure = nextReadFailure; nextReadFailure = null; throw failure;
            }
            return Optional.ofNullable(docs.get(pipelineId));
        }
    }
}
