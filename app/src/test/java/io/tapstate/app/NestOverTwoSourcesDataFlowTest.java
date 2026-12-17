package io.tapstate.app;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.hazelcast.config.Config;
import com.hazelcast.config.InMemoryFormat;
import com.hazelcast.config.RingbufferConfig;
import com.hazelcast.config.RingbufferStoreConfig;
import com.hazelcast.config.SerializerConfig;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.function.SupplierEx;
import com.hazelcast.jet.Job;
import com.hazelcast.jet.core.JobStatus;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.type.TapDateTime;
import io.tapdata.entity.schema.value.DateTime;
import io.tapdata.entity.schema.value.TapDateTimeValue;
import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.adapters.pdk.TapEventCodec;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.core.lifecycle.TableSnapshot;
import io.tapstate.core.lifecycle.ExecutionPlan;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.ReadMode;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.Settings;
import io.tapstate.core.model.SourceMode;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.TableRef;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.canonical.CanonicalWriter;
import io.tapstate.runtime.engine.Engine;
import io.tapstate.runtime.scheduler.LifecycleActuator;
import io.tapstate.runtime.scheduler.ObservationPublisher;
import io.tapstate.runtime.scheduler.PipelineConverger;
import io.tapstate.runtime.scheduler.RebuildAdmission;
import io.tapstate.runtime.srs.CaptureRunUnit;
import io.tapstate.runtime.srs.CaptureHandoff;
import io.tapstate.runtime.srs.MiningChainId;
import io.tapstate.runtime.srs.SnapshotBuffer;
import io.tapstate.runtime.srs.SrsCoordinator;
import io.tapstate.runtime.srs.SrsItem;
import io.tapstate.runtime.srs.SrsItemSerializer;
import io.tapstate.runtime.srs.SrsLogRingbufferStoreFactory;
import io.tapstate.runtime.srs.SrsRingbuffer;
import io.tapstate.spi.capture.CaptureBatch;
import io.tapstate.spi.capture.CaptureConfig;
import io.tapstate.spi.capture.CaptureListener;
import io.tapstate.spi.capture.CapturePort;
import io.tapstate.spi.capture.CaptureStart;
import io.tapstate.spi.capture.ConnectionReport;
import io.tapstate.spi.capture.DiscoveredSchema;
import io.tapstate.spi.capture.SourcePosition;
import io.tapstate.spi.capture.Subscription;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.WriteResult;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import io.tapstate.spi.store.SrsMetaStore;
import java.time.Duration;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The data-flow proof for a nest started end to end over two sources: two single-table capture units fill
 * two change rings, the store-backed topology reads both into one job, and what reaches the sink is whole
 * documents with their children attached.
 *
 * <p>This is the connector-free twin of the real two-source witness, and it exists because that one takes
 * minutes per run while this takes seconds. Everything the two share is the production path - two capture
 * units, two chains, the real assembly of the nest binding, the real ack-bearing sink - and what it drops
 * is only the connectors at either end.
 *
 * <p>The shape is the smallest that assembles anything: a root and one leaf embed, so no resolver vertex
 * is drawn and the assembler is fed by both sources directly. Two roots rather than one, because a single
 * root is satisfied by an implementation that piles every child onto whichever root arrived first.
 *
 * <p>Read mode is {@code snapshot_and_cdc} because this case exercises the complete snapshot-to-tail path.
 * The seeded rows arrive as snapshot reads and the changes behind them keep both chains live.
 */
class NestOverTwoSourcesDataFlowTest {

    private static final String PIPELINE = "nested_orders";
    private static final String PARENT_SOURCE = "src_orders";
    private static final String CHILD_SOURCE = "src_items";
    private static final String DEST_ID = "tgt_mongo";
    private static final String PARENT_TABLE = "orders";
    private static final String CHILD_TABLE = "order_items";
    private static final String STEP = "order_doc";
    private static final String EMBED_PATH = "items";

    private HazelcastInstance member;
    private InMemorySrsLogStore log;
    private PipelineCaptureCoordinator coordinator;
    private FakeSource source;
    private CountDownLatch captureCompletion;
    private HazelcastExecutionPlans plans;

    @BeforeEach
    void startMember() {
        log = new InMemorySrsLogStore();
        Config config = new Config();
        config.setClusterName("nest-two-source-test-" + System.nanoTime());
        config.setProperty("hazelcast.phone.home.enabled", "false");
        config.setProperty("hazelcast.shutdownhook.enabled", "false");
        config.getNetworkConfig().getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        config.getNetworkConfig().getJoin().getAutoDetectionConfig().setEnabled(false);
        config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false);
        config.getJetConfig().setEnabled(true).setCooperativeThreadCount(2);
        config.addRingBufferConfig(new RingbufferConfig("srs.*")
                .setCapacity(16)
                .setInMemoryFormat(InMemoryFormat.OBJECT)
                .setTimeToLiveSeconds(0)
                .setBackupCount(0)
                .setRingbufferStoreConfig(new RingbufferStoreConfig().setEnabled(true)
                        .setFactoryImplementation(new SrsLogRingbufferStoreFactory(log))));
        config.getSerializationConfig().addSerializerConfig(
                new SerializerConfig().setImplementation(new SrsItemSerializer()).setTypeClass(SrsItem.class));
        member = Hazelcast.newHazelcastInstance(config);
        CapturingSinkWriter.reset();
    }

    @AfterEach
    void stopMember() {
        if (member != null) {
            member.shutdown();
        }
    }

    @Test
    @DisplayName("two capture units feed one nest, and whole documents with their children reach the sink")
    void childrenFromTheSecondSourceAreAssembledIntoTheDocumentsOfTheFirst() {
        InMemoryStorePort store = seedStore();
        LifecycleActuator actuator = wireRuntime(store, new SrsCoordinator(store.meta()));

        actuator.start(PIPELINE);
        List<Map<String, Object>> documents;
        try {
            awaitAssembled("order-1");
            documents = List.copyOf(CapturingSinkWriter.collected());
        } finally {
            stopQuietly(actuator);
        }

        Map<Object, Map<String, Object>> latest = latestPerRoot(documents);
        assertThat(latest.keySet())
                .describedAs("every root that was read has a document, and nothing invented one")
                .containsExactlyInAnyOrder(1L, 2L);
        assertThat(elementsOf(latest.get(1L)))
                .describedAs("the three items naming order 1 are all in its document")
                .hasSize(3);
        assertThat(elementsOf(latest.get(2L)))
                .describedAs("order 2 keeps its own single item rather than order 1 taking it")
                .hasSize(1);
        assertThat(elementsOf(latest.get(1L)).stream().map(item -> item.get("sku")).toList())
                .containsExactlyInAnyOrder("sku-1", "sku-2", "sku-3");
        assertThat(elementsOf(latest.get(2L))).singleElement()
                .satisfies(item -> assertThat(item).containsEntry("sku", "sku-4"));
    }

    /**
     * A nest reading what a nest with nothing to assemble passed on takes those rows as it would take the root's
     * own: each still sits where it sat on its own stream, which is what a nest orders every row it keeps by. Moved
     * under the first nest's name on the way, a row would sit nowhere, and the second nest would fail the run on the
     * first of them.
     */
    @Test
    @DisplayName("a nest assembles the rows a nest with nothing to assemble passed on to it")
    void aNestAssemblesWhatANestWithNothingToAssemblePassedOn() {
        InMemoryStorePort store = seedStore(ReadMode.SNAPSHOT_AND_CDC, pipelineAfterAPassThrough());
        LifecycleActuator actuator = wireRuntime(store, new SrsCoordinator(store.meta()));

        actuator.start(PIPELINE);
        List<Map<String, Object>> documents;
        try {
            awaitAssembled("order-1");
            documents = List.copyOf(CapturingSinkWriter.collected());
        } finally {
            stopQuietly(actuator);
        }

        Map<Object, Map<String, Object>> latest = latestPerRoot(documents);
        assertThat(latest.keySet()).containsExactlyInAnyOrder(1L, 2L);
        assertThat(elementsOf(latest.get(1L))).hasSize(3);
        assertThat(elementsOf(latest.get(2L))).hasSize(1);
    }

    /**
     * Mutation evidence: forwarding the drain unchanged fails before the first document with "no order";
     * pinning every run to generation one lets the first half pass and makes the second await time out with
     * an empty sink. The snapshot-and-cdc sibling above stays green under both mutations.
     */
    @Test
    @DisplayName("a snapshot-only nest assembles with no change chain behind its ordered rows")
    void snapshotOnlyRowsAreAssembledWithoutInventingAResumePosition() {
        InMemoryStorePort store = seedStore(ReadMode.SNAPSHOT_ONLY);
        SrsCoordinator srsCoordinator = new SrsCoordinator(store.meta());
        // A neighbouring pipeline has the same physical source open and has already put a current change in
        // its shared ring. This bounded run shares the ring name as a buffer coordinate, but must neither
        // consume that change nor publish a durable cursor that can hold the neighbour's ring open.
        SourceResource parent = StoredArtifacts.requireSource(store.artifacts(), PARENT_SOURCE);
        SourceCaptureResolution shared = SourceCaptureResolution.of(parent, SourceDiscovery.model(store, parent));
        srsCoordinator.provisionSource("neighbouring-source", shared.chainId(),
                List.of(PARENT_TABLE, CHILD_TABLE), null);
        srsCoordinator.attachConsumer(shared.chainId(), "neighbouring-pipeline");
        new SrsRingbuffer(member.getRingbuffer(shared.ringName(PARENT_TABLE))).append(
                new SrsItem(new SourcePosition("neighbour-0"), Op.UPDATE, 1L,
                        Map.of("id", 1L, "name", "old"), Map.of("id", 1L, "name", "changed"), 0L));
        LifecycleActuator actuator = wireRuntime(store, srsCoordinator);

        actuator.start(PIPELINE);
        try {
            awaitAssembled("order-1");
            Job job = member.getJet().getJob(PIPELINE);
            assertThat(job).isNotNull();
            awaitCompleted(job);
            assertThat(store.meta().miningChainIdsWithConsumer(PIPELINE))
                    .describedAs("an ordering generation is not a durable change-chain position")
                    .isEmpty();

            // Keep the assembled state and run the same bounded read again. A constant made-up order
            // would lose every strict comparison against that state and emit no documents on this run.
            actuator.stop(PIPELINE, false);
            CapturingSinkWriter.reset();
            actuator.start(PIPELINE);
            awaitAssembled("order-1");
            awaitCompleted(member.getJet().getJob(PIPELINE));
        } finally {
            stopQuietly(actuator);
        }
    }

    /**
     * A bounded read that follows a chain-backed run enters the same stateful operators, so its first
     * generation must outrank the chain generation those operators retained rather than start a second
     * ordering domain at one. Equal generations lose the nest's strict comparison and emit nothing.
     */
    @Test
    @DisplayName("a snapshot-only run outranks chain-backed state kept from the preceding run")
    void snapshotOnlyRunOutranksRetainedChainBackedState() {
        InMemoryStorePort store = seedStore();
        SrsCoordinator srsCoordinator = new SrsCoordinator(store.meta());
        Map<String, List<Envelope>> rowsByTable = snapshotRows();
        LifecycleActuator actuator = wireRuntime(store, srsCoordinator, rowsByTable);

        actuator.start(PIPELINE);
        awaitAssembled("order-1");
        actuator.stop(PIPELINE, false);

        rowsByTable.put(PARENT_TABLE, List.of(
                order(1, "order-1-after-stop"), order(2, "order-2-after-stop")));
        store.artifacts().save(pipeline(ReadMode.SNAPSHOT_ONLY));
        CapturingSinkWriter.reset();
        actuator.start(PIPELINE);
        try {
            awaitAssembled("order-1-after-stop");
            assertThat(latestPerRoot(new ArrayList<>(CapturingSinkWriter.collected())).get(1L))
                    .containsEntry("name", "order-1-after-stop");
            awaitCompleted(member.getJet().getJob(PIPELINE));
        } finally {
            stopQuietly(actuator);
        }
    }

    /**
     * Both sources name the same connection, so they are one mining chain with a ring per table - which is
     * what a nest over two tables of one database is, and what the real two-source witness seeds. Stopping
     * such a pipeline must not fall over on the second source, and must still leave the chain closed.
     *
     * <p>It lives beside the data-flow proof because this is the first pipeline in the repo with two
     * sources on one connection: the fixture is the point, and duplicating it elsewhere would let the two
     * drift. Both halves are load-bearing - a stop that skipped the teardown entirely would no longer
     * throw, and would leave the chain open behind it.
     */
    @Test
    @DisplayName("stopping a pipeline whose two sources share one chain tears that chain down exactly once")
    void stoppingTwoSourcesThatShareOneChainDoesNotFallOverOnTheSecond() {
        InMemoryStorePort store = seedStore();
        SrsCoordinator srsCoordinator = new SrsCoordinator(store.meta());
        LifecycleActuator actuator = wireRuntime(store, srsCoordinator);
        MiningChainId chain = SourceCaptureResolution
                .of(StoredArtifacts.requireSource(store.artifacts(), PARENT_SOURCE)).chainId();

        actuator.start(PIPELINE);
        assertThat(srsCoordinator.isProvisioned(chain))
                .describedAs("the two sources opened one shared chain between them")
                .isTrue();
        assertThat(srsCoordinator.sourcesOf(chain))
                .describedAs("both sources merged onto it rather than opening one each")
                .containsExactlyInAnyOrder(PARENT_SOURCE, CHILD_SOURCE);

        actuator.stop(PIPELINE, true);

        assertThat(srsCoordinator.isProvisioned(chain))
                .describedAs("the shared chain is closed once, not once per source")
                .isFalse();
    }

    /**
     * Tears the run down without letting the teardown replace what the run itself proved. A failure thrown
     * from a finally block masks the assertion that was on its way out, which is how a data-flow result
     * gets reported as a teardown error; the teardown has a witness of its own above.
     */
    private static void stopQuietly(LifecycleActuator actuator) {
        try {
            actuator.stop(PIPELINE, true);
        } catch (RuntimeException e) {
            System.out.println("stop failed after the run: " + e);
        }
    }

    // ---- the pipeline under test ------------------------------------------------------

    @Test
    void snapshotOnlyWaitsForTargetSettlementThenCompletesAndKeepsItsFinalProgress() throws Exception {
        InMemoryStorePort store = seedStore(ReadMode.SNAPSHOT_ONLY);
        LifecycleActuator actuator = wireRuntime(store, new SrsCoordinator(store.meta()));
        CapturingSinkWriter.settlement = new CompletableFuture<>();
        ObservationPublisher publisher = new ObservationPublisher(store.state(), store.observations(),
                id -> OptionalLong.empty(), id -> Map.of(), coordinator::snapshotProgress);
        PipelineConverger converger = new PipelineConverger(store.desired(), store.state(), actuator,
                Clock.systemUTC(), RebuildAdmission.never(), publisher::publish);
        store.desired().save(new DesiredState(PIPELINE, PipelineState.RUNNING, "test"));
        converger.converge(PIPELINE);
        try {
            awaitPendingWrite();
            assertThat(coordinator.snapshotProgress(PIPELINE).byTable().values())
                    .hasSize(2).allMatch(reading -> !reading.landed());
            assertThat(actuator.completed(PIPELINE)).as("reading every row is not target settlement").isFalse();
            converger.converge(PIPELINE);
            assertThat(store.state().read(PIPELINE).orElseThrow().stateJson())
                    .isEqualTo(StateJson.of(PipelineState.RUNNING));
            CapturingSinkWriter.settlement.complete(null);
            awaitCompleted(member.getJet().getJob(PIPELINE));
            awaitAssembled("order-1");

            converger.converge(PIPELINE);
            publisher.publish(PIPELINE);
            long completedJob = member.getJet().getJob(PIPELINE).getId();
            assertThat(store.state().read(PIPELINE).orElseThrow().stateJson())
                    .isEqualTo(StateJson.of(PipelineState.COMPLETED));
            assertThat(coordinator.isCapturing(PIPELINE)).isFalse();
            assertThat(plans.current(List.of(PIPELINE))).isEmpty();
            assertThat(plans.last(PIPELINE)).isNotNull();
            assertThat(store.observations().read(PIPELINE).orElseThrow().snapshot())
                    .containsEntry(PARENT_TABLE, new TableSnapshot(2, 2L, 100, true))
                    .containsEntry(CHILD_TABLE, new TableSnapshot(4, 4L, 100, true));
            converger.converge(PIPELINE);
            new ObservationPublisher(store.state(), store.observations()).publish(PIPELINE);
            assertThat(member.getJet().getJob(PIPELINE).getId()).isEqualTo(completedJob);
            assertThat(store.observations().read(PIPELINE).orElseThrow().snapshot()).hasSize(2);
        } finally {
            CapturingSinkWriter.settlement.complete(null);
            stopQuietly(actuator);
        }
    }

    @Test
    void aFailedSnapshotTargetNeverBecomesACompletedOrLandedRun() {
        InMemoryStorePort store = seedStore(ReadMode.SNAPSHOT_ONLY);
        LifecycleActuator actuator = wireRuntime(store, new SrsCoordinator(store.meta()));
        CapturingSinkWriter.settlement = new CompletableFuture<>();
        PipelineConverger converger = new PipelineConverger(store.desired(), store.state(), actuator,
                Clock.systemUTC());
        store.desired().save(new DesiredState(PIPELINE, PipelineState.RUNNING, "test"));
        converger.converge(PIPELINE);
        try {
            awaitPendingWrite();
            CapturingSinkWriter.settlement.completeExceptionally(new IllegalStateException("test target refused"));
            Job job = member.getJet().getJob(PIPELINE);
            try {
                job.getFuture().get(20, TimeUnit.SECONDS);
                throw new AssertionError("a refused target write must fail the job");
            } catch (java.util.concurrent.ExecutionException expected) {
                assertThat(job.getStatus()).isEqualTo(JobStatus.FAILED);
            } catch (Exception unexpected) {
                throw new AssertionError(unexpected);
            }
            assertThat(actuator.completed(PIPELINE)).isFalse();
            assertThat(coordinator.snapshotProgress(PIPELINE).byTable().values())
                    .allMatch(reading -> !reading.landed());
            converger.converge(PIPELINE);
            assertThat(store.state().read(PIPELINE).orElseThrow().stateJson())
                    .isEqualTo(StateJson.of(PipelineState.FAILED));
        } finally {
            stopQuietly(actuator);
        }
    }

    @Test
    void sourceRowsMatchOnInstantKeysWithoutLosingNanoseconds() {
        var store = seedStore(ReadMode.SNAPSHOT_ONLY);
        var first = java.time.Instant.parse("2026-11-30T00:00:00.000000001Z");
        var second = first.plusNanos(1);
        var alias = java.time.OffsetDateTime.parse("2026-11-30T08:00:00.000000001+08:00").toInstant();
        Map<String, List<Envelope>> rows = Map.of(
                PARENT_TABLE, List.of(
                        Envelope.read(1, PARENT_TABLE, Map.of("id", first, "name", "first"), Map.of()),
                        Envelope.read(2, PARENT_TABLE, Map.of("id", second, "name", "second"), Map.of())),
                CHILD_TABLE, List.of(
                        Envelope.read(1, CHILD_TABLE, Map.of("id", 1L, "order_id", alias, "sku", "first-child"), Map.of()),
                        Envelope.read(2, CHILD_TABLE, Map.of("id", 2L, "order_id", second, "sku", "second-child"), Map.of())));
        var actuator = wireRuntime(store, new SrsCoordinator(store.meta()), rows);
        actuator.start(PIPELINE);
        try {
            awaitCompleted(member.getJet().getJob(PIPELINE));
            var latest = latestPerRoot(List.copyOf(CapturingSinkWriter.collected()));
            assertThat(latest).containsOnlyKeys(first, second);
            assertThat(elementsOf(latest.get(first))).singleElement().satisfies(
                    item -> assertThat(item).containsEntry("sku", "first-child"));
            assertThat(elementsOf(latest.get(second))).singleElement().satisfies(
                    item -> assertThat(item).containsEntry("sku", "second-child"));
        } finally {
            stopQuietly(actuator);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aBinaryLeafIdentityCanBeStoredInsideTheRootState(boolean nativeRouting) {
        var execution = nativeRouting ? new io.tapstate.core.model.ExecutionSpec(2, null) : null;
        var store = seedStore(ReadMode.SNAPSHOT_ONLY, pipeline(ReadMode.SNAPSHOT_ONLY, execution));
        var binaryId = new io.tapstate.core.event.Bytes((byte) 4, new byte[]{1});
        var rows = snapshotRows();
        rows.put(CHILD_TABLE, List.of(Envelope.read(1, CHILD_TABLE,
                Map.of("id", binaryId, "order_id", 1L, "sku", "binary-child"), Map.of())));
        var actuator = wireRuntime(store, new SrsCoordinator(store.meta()), rows);
        actuator.start(PIPELINE);
        try {
            awaitCompleted(member.getJet().getJob(PIPELINE));
            var latest = latestPerRoot(List.copyOf(CapturingSinkWriter.collected()));
            assertThat(elementsOf(latest.get(1L))).singleElement().satisfies(
                    item -> assertThat(item).containsEntry("id", binaryId).containsEntry("sku", "binary-child"));
        } finally {
            stopQuietly(actuator);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aRuntimeKeyTypeFailureSurvivesTheTerminalJetJob(boolean nativeRouting) throws Exception {
        var execution = nativeRouting ? new io.tapstate.core.model.ExecutionSpec(2, null) : null;
        var store = seedStore(ReadMode.SNAPSHOT_ONLY, pipeline(ReadMode.SNAPSHOT_ONLY, execution));
        var rows = snapshotRows();
        var invalidKey = new io.tapstate.core.event.Bytes((byte) 4, new byte[]{1});
        rows.put(CHILD_TABLE, List.of(Envelope.read(1, CHILD_TABLE,
                Map.of("id", 1L, "order_id", invalidKey, "sku", "invalid"), Map.of())));
        var actuator = wireRuntime(store, new SrsCoordinator(store.meta()), rows);
        var converger = new PipelineConverger(store.desired(), store.state(), actuator, Clock.systemUTC());
        store.desired().save(new DesiredState(PIPELINE, PipelineState.RUNNING, "test"));
        converger.converge(PIPELINE);
        try {
            Job job = member.getJet().getJob(PIPELINE);
            assertThatThrownBy(() -> job.getFuture().get(20, TimeUnit.SECONDS))
                    .isInstanceOf(java.util.concurrent.ExecutionException.class);
            assertThat(job.getStatus()).isEqualTo(JobStatus.FAILED);
            var failure = PipelineFailures.of(PIPELINE, actuator.failure(PIPELINE).orElseThrow());
            assertThat(failure.code()).isEqualTo("TS0490038");
            assertThat(failure.params()).containsEntry("field", "order_id")
                    .containsEntry("actual", io.tapstate.core.event.Bytes.class.getName())
                    .containsEntry("purpose", nativeRouting ? "partition routing" : "parent link");
            assertThat(failure.params().get("source")).isEqualTo(CHILD_TABLE);
            var childProgress = coordinator.snapshotProgress(PIPELINE).byTable().get(CHILD_TABLE);
            assertThat(childProgress == null || !childProgress.landed()).isTrue();
            converger.converge(PIPELINE);
            assertThat(store.state().read(PIPELINE).orElseThrow().stateJson())
                    .isEqualTo(StateJson.of(PipelineState.FAILED));
        } finally {
            stopQuietly(actuator);
        }
    }

    private void awaitPendingWrite() {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (CapturingSinkWriter.collected().isEmpty() && System.nanoTime() < deadline) {
            sleep();
        }
        assertThat(CapturingSinkWriter.collected()).isNotEmpty();
    }

    @Test
    void aSuccessfulJobWaitsForCaptureBookkeepingWithoutStartingAnotherSnapshot() throws Exception {
        InMemoryStorePort store = seedStore(ReadMode.SNAPSHOT_ONLY);
        captureCompletion = new CountDownLatch(1);
        LifecycleActuator actuator = wireRuntime(store, new SrsCoordinator(store.meta()));
        PipelineConverger converger = new PipelineConverger(store.desired(), store.state(), actuator,
                Clock.systemUTC());
        store.desired().save(new DesiredState(PIPELINE, PipelineState.RUNNING, "test"));
        converger.converge(PIPELINE);
        try {
            Job job = member.getJet().getJob(PIPELINE);
            awaitCompleted(job);
            assertThat(actuator.completed(PIPELINE)).isFalse();
            converger.converge(PIPELINE);
            assertThat(member.getJet().getJob(PIPELINE).getId()).isEqualTo(job.getId());
            assertThat(store.state().read(PIPELINE).orElseThrow().stateJson())
                    .isEqualTo(StateJson.of(PipelineState.RUNNING));
            captureCompletion.countDown();
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (!actuator.completed(PIPELINE) && System.nanoTime() < deadline) {
                sleep();
            }
            converger.converge(PIPELINE);
            assertThat(store.state().read(PIPELINE).orElseThrow().stateJson())
                    .isEqualTo(StateJson.of(PipelineState.COMPLETED));
            assertThat(member.getJet().getJob(PIPELINE).getId()).isEqualTo(job.getId());
        } finally {
            captureCompletion.countDown();
            stopQuietly(actuator);
        }
    }

    @Test
    void completingAnOldSubmissionNeverCancelsAReplacementWithTheSamePipelineName() {
        InMemoryStorePort store = seedStore(ReadMode.SNAPSHOT_ONLY);
        LifecycleActuator actuator = wireRuntime(store, new SrsCoordinator(store.meta()));
        actuator.start(PIPELINE);
        try {
            Job old = member.getJet().getJob(PIPELINE);
            awaitCompleted(old);
            new Engine(member).submit(PIPELINE, new IdleDagSource().dagFor(PIPELINE));
            Job replacement = member.getJet().getJob(PIPELINE);
            assertThat(replacement.getId()).isNotEqualTo(old.getId());
            actuator.complete(PIPELINE);
            assertThat(actuator.completed(PIPELINE)).isFalse();
            assertThat(replacement.getStatus().isTerminal()).isFalse();
        } finally {
            stopQuietly(actuator);
        }
    }

    @Test
    void anOldCompletionCannotRemoveAReplacementExecutionPlan() {
        InMemoryStorePort store = seedStore(ReadMode.SNAPSHOT_ONLY);
        LifecycleActuator actuator = wireRuntime(store, new SrsCoordinator(store.meta()));
        actuator.start(PIPELINE);
        try {
            awaitCompleted(member.getJet().getJob(PIPELINE));
            ExecutionPlan old = plans.last(PIPELINE);
            ExecutionPlan replacement = new ExecutionPlan(PIPELINE, old.claimGeneration(), old.executionGeneration(),
                    old.topologyRevision(), old.members(), old.nodes(), old.plannedAt().plusSeconds(1));
            plans.record(replacement);
            actuator.complete(PIPELINE);
            assertThat(plans.current(List.of(PIPELINE))).containsEntry(PIPELINE, replacement);
            assertThat(plans.last(PIPELINE)).isEqualTo(replacement);
        } finally {
            stopQuietly(actuator);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void snapshotAndCdcKeepsTailingAfterLandingAndAnArtifactEditCannotMakeItBounded(boolean srs)
            throws InterruptedException {
        InMemoryStorePort store = seedStore(ReadMode.SNAPSHOT_AND_CDC);
        PipelineResource pipeline = pipeline(ReadMode.SNAPSHOT_AND_CDC);
        store.artifacts().save(new PipelineResource(pipeline.id(), pipeline.metadata(),
                List.of(SourceRef.spec(PARENT_SOURCE, srs), SourceRef.spec(CHILD_SOURCE, srs)),
                pipeline.transforms(), pipeline.view(), pipeline.serve(), pipeline.settings(), pipeline.experimental()));
        LifecycleActuator actuator = wireRuntime(store, new SrsCoordinator(store.meta()));
        actuator.start(PIPELINE);
        try {
            awaitAssembled("order-1");
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (!coordinator.snapshotProgress(PIPELINE).byTable().values().stream().allMatch(TableSnapshot::landed)
                    && System.nanoTime() < deadline) {
                sleep();
            }
            assertThat(coordinator.snapshotProgress(PIPELINE).byTable().values())
                    .hasSize(2).allMatch(TableSnapshot::landed);
            Thread.sleep(300);
            long job = member.getJet().getJob(PIPELINE).getId();
            store.artifacts().save(pipeline(ReadMode.SNAPSHOT_ONLY));
            assertThat(actuator.completed(PIPELINE)).isFalse();
            source.listeners.get(PARENT_TABLE).onBatch(List.of(Envelope.update(100L, PARENT_TABLE,
                    Map.of("id", 1L, "name", "order-1"),
                    Map.of("id", 1L, "name", "after-idle"), Map.of())),
                    Optional.of(new SourcePosition("after-idle")));
            awaitAssembled("after-idle");
            assertThat(member.getJet().getJob(PIPELINE).getId()).isEqualTo(job);
            assertThat(member.getJet().getJob(PIPELINE).getStatus()).isEqualTo(JobStatus.RUNNING);
            assertThat(actuator.completed(PIPELINE)).isFalse();
        } finally {
            stopQuietly(actuator);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void zeroDatetimeInARollupOrderCanBeExplicitlyFiltered(boolean filtered) throws Exception {
        PipelineResource pipeline = betRollup(filtered);
        InMemoryStorePort store = seedStore(ReadMode.SNAPSHOT_AND_CDC, pipeline);
        store.schemas().save(discovered(CHILD_SOURCE, new SourceTable(CHILD_TABLE,
                List.of(new SourceField("id", "int"), new SourceField("player_id", "int"),
                        new SourceField("game", "varchar", TapstateType.STRING),
                        new SourceField("placed_at", "datetime", TapstateType.DATETIME),
                        new SourceField("amount", "int", TapstateType.INT64)), List.of("id"), List.of())));
        var normal = new DateTime(Instant.parse("2025-12-01T00:00:00Z"));
        var zero = new DateTime("0-0-0-0-0-0", DateTime.DATETIME_TYPE);
        var oldBet = bet(1, 103, "Old", normal, 2);
        var zeroBet = bet(61000001, 103, "ZeroDate", zero, 5);
        var rows = Map.of(PARENT_TABLE, List.of(order(103), order(104)),
                CHILD_TABLE, List.of(Envelope.read(1L, CHILD_TABLE, oldBet, Map.of())));
        var actuator = wireRuntime(store, new SrsCoordinator(store.meta()), rows);
        var converger = new PipelineConverger(store.desired(), store.state(), actuator, Clock.systemUTC());
        store.desired().save(new DesiredState(PIPELINE, PipelineState.RUNNING, "test"));
        converger.converge(PIPELINE);
        try {
            Job job = member.getJet().getJob(PIPELINE);
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (System.nanoTime() < deadline) {
                var tables = coordinator.snapshotProgress(PIPELINE).byTable();
                if (tables.size() == 2 && tables.values().stream().allMatch(TableSnapshot::landed)) {
                    break;
                }
                sleep();
            }
            assertThat(coordinator.snapshotProgress(PIPELINE).byTable().values()).hasSize(2).allMatch(TableSnapshot::landed);
            awaitBetRollup(job, 103, "Old", 1, 2);
            var listener = source.listeners.get(CHILD_TABLE);
            listener.onBatch(List.of(Envelope.insert(200L, CHILD_TABLE, zeroBet, Map.of())),
                    Optional.of(new SourcePosition("zero")));
            if (!filtered) {
                assertThatThrownBy(() -> job.getFuture().get(20, TimeUnit.SECONDS))
                        .isInstanceOf(java.util.concurrent.ExecutionException.class);
                assertThat(job.getStatus()).isEqualTo(JobStatus.FAILED);
                var failure = PipelineFailures.of(PIPELINE, actuator.failure(PIPELINE).orElseThrow());
                assertThat(failure.code()).isEqualTo("TS0490034");
                converger.converge(PIPELINE);
                assertThat(store.state().read(PIPELINE).orElseThrow().stateJson()).isEqualTo(StateJson.of(PipelineState.FAILED));
                assertThat(failure.params()).containsExactlyInAnyOrderEntriesOf(Map.of(
                        "field", "last_game", "root", "[103]", "declared", "datetime", "actual", "String"));
                return;
            }
            awaitBetRollup(job, 103, "Old", 2, 7);
            listener.onBatch(List.of(Envelope.insert(201L, CHILD_TABLE, bet(61000002, 104, "Later", normal, 4), Map.of())),
                    Optional.of(new SourcePosition("other-player")));
            awaitBetRollup(job, 104, "Later", 1, 4);
            var corrected = new DateTime(Instant.parse("2026-01-01T00:00:00Z"));
            listener.onBatch(List.of(Envelope.update(202L, CHILD_TABLE, zeroBet,
                    bet(61000001, 103, "ZeroDate", corrected, 5), Map.of())), Optional.of(new SourcePosition("corrected")));
            awaitBetRollup(job, 103, "ZeroDate", 2, 7);
            assertThat(job.getStatus()).isEqualTo(JobStatus.RUNNING);
        } finally {
            stopQuietly(actuator);
        }
    }

    private static PipelineResource betRollup(boolean filtered) {
        String filter = "=has(after.placed_at) && dyn(after.placed_at) != '0000-00-00 00:00:00'";
        String yaml = """
                version: tapstate/v1
                kind: pipeline
                id: nested_orders
                source: [{id: src_orders, srs: true}, {id: src_items, srs: true}]
                settings: {read_mode: snapshot_and_cdc, start_from: earliest}
                transforms:
                  - id: order_doc
                    type: nest
                    from: {o: orders, i: order_items}
                    root:
                      from: o
                      key: [id]
                      embed:
                        - from: i
                          on: {player_id: id}
                          as: rollup
                          arrayKey: [id]
                          rollup:
                            last_game: {last: {value: $game, by: $placed_at}%s}
                            bet_count: {count: true}
                            total_amount: {sum: $amount}
                serve:
                  from: order_doc
                  sync: [{id: sync_1, source: tgt_mongo}]
                """.formatted(filtered ? ", filter: \"" + filter + "\"" : "");
        var parser = new DslParser();
        var writer = new CanonicalWriter();
        String canonical = writer.write(parser.parse(yaml));
        if (filtered) {
            assertThat(canonical).contains(filter);
        } else {
            assertThat(canonical).doesNotContain("filter:");
        }
        var parsed = (PipelineResource) parser.parse(canonical);
        assertThat(writer.write(parsed)).isEqualTo(canonical);
        return parsed;
    }

    private static Map<String, Object> bet(long id, long player, String game, DateTime date, long amount) {
        var decoded = TapEventCodec.decodeChange(TapInsertRecordEvent.create().table(CHILD_TABLE).after(
                Map.of("placed_at", new TapDateTimeValue(date).tapType(new TapDateTime()))),
                new TapCodecsRegistry(), Map.of("placed_at", "datetime"));
        return Map.of("id", id, "player_id", player, "game", game, "amount", amount,
                "placed_at", decoded.after().get("placed_at"));
    }

    private static void awaitBetRollup(Job job, long player, String game, long count, long amount) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        var expected = Map.of("last_game", game, "bet_count", count, "total_amount", amount);
        while (System.nanoTime() < deadline && !job.getStatus().isTerminal()) {
            var latest = latestPerRoot(List.copyOf(CapturingSinkWriter.collected())).get(player);
            if (latest != null && latest.entrySet().containsAll(expected.entrySet())) {
                return;
            }
            sleep();
        }
        assertThat(latestPerRoot(List.copyOf(CapturingSinkWriter.collected())).get(player))
                .as("Player %s, job status %s, failure %s", player, job.getStatus(), failureOf(job))
                .containsAllEntriesOf(expected);
    }

    private static void awaitCompleted(Job job) {
        try {
            job.getFuture().get(20, TimeUnit.SECONDS);
        } catch (Exception failure) {
            throw new AssertionError("bounded job did not complete: " + job.getStatus(), failure);
        }
        assertThat(job.getStatus()).isEqualTo(JobStatus.COMPLETED);
    }

    /**
     * The runtime around the seeded store: one fake connector serving both capture units, the real capture
     * coordinator and store-backed topology, and a sink bound to a capturing writer. Everything between is
     * the production path.
     */
    private LifecycleActuator wireRuntime(InMemoryStorePort store, SrsCoordinator srsCoordinator) {
        return wireRuntime(store, srsCoordinator, snapshotRows());
    }

    private LifecycleActuator wireRuntime(
            InMemoryStorePort store,
            SrsCoordinator srsCoordinator,
            Map<String, List<Envelope>> rowsByTable) {
        SrsMetaStore meta = store.meta();
        member.getUserContext().put(CaptureRunUnit.SRS_META_USER_CONTEXT_KEY, meta);
        member.getUserContext().put(CaptureRunUnit.SRS_LOG_USER_CONTEXT_KEY, store.srsLog());
        member.getUserContext().put(PdkSinkWriterFactory.CONNECTOR_PROVISIONER_USER_CONTEXT_KEY,
                (ConnectorProvisioner) connectorId -> {
                    throw new UnsupportedOperationException("not resolved by this data-flow test");
                });
        SnapshotBuffer snapshotBuffer = new SnapshotBuffer();
        member.getUserContext().put(SnapshotBuffer.USER_CONTEXT_KEY, snapshotBuffer);

        // One fake connector for both capture units, telling them apart by the stream each asks for -
        // which is what a single-table capture unit names.
        source = new FakeSource(rowsByTable);
        CaptureRunUnit captureRunUnit = new CaptureRunUnit(source, srsCoordinator, meta, member);
        CaptureStarter starter = captureCompletion == null ? captureRunUnit::start
                : (spec, handoff) -> captureRunUnit.begin(spec, new CaptureHandoff() {
                    @Override
                    public void accept(Envelope event) {
                        handoff.accept(event);
                    }

                    @Override
                    public void loaded(String table) {
                        handoff.loaded(table);
                        try {
                            if (!captureCompletion.await(20, TimeUnit.SECONDS)) {
                                throw new AssertionError("capture bookkeeping was never released");
                            }
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(interrupted);
                        }
                    }
                });
        coordinator = new StoreBackedPipelineCaptureCoordinator(
                store, starter, srsCoordinator, snapshotBuffer);

        StoreBackedDagSource.SinkWriterBinder capturingSink =
                (connectorId, settings, writeMode, ddl, target, node) -> (SupplierEx<SinkWriter>) CapturingSinkWriter::new;
        plans = new HazelcastExecutionPlans(member);
        return new EngineLifecycleActuator(
                new Engine(member), new StoreBackedDagSource(store, capturingSink), coordinator,
                new NestStateTeardown(member, store.keyedState(), store.nestDeadLetters()),
                PipelineActuationOwnership.single(), plans, Clock.systemUTC());
    }

    private static Map<String, List<Envelope>> snapshotRows() {
        Map<String, List<Envelope>> rowsByTable = new LinkedHashMap<>();
        rowsByTable.put(PARENT_TABLE, List.of(order(1), order(2)));
        rowsByTable.put(CHILD_TABLE, List.of(item(1, 1), item(2, 1), item(3, 1), item(4, 2)));
        return rowsByTable;
    }

    /** The two sources, the sink connection and the nest pipeline, plus a discovered model for each source. */
    private InMemoryStorePort seedStore() {
        return seedStore(ReadMode.SNAPSHOT_AND_CDC);
    }

    private InMemoryStorePort seedStore(ReadMode readMode) {
        return seedStore(readMode, pipeline(readMode));
    }

    private InMemoryStorePort seedStore(ReadMode readMode, PipelineResource pipeline) {
        InMemoryArtifactStore artifacts = new InMemoryArtifactStore();
        artifacts.save(source(PARENT_SOURCE, PARENT_TABLE));
        artifacts.save(source(CHILD_SOURCE, CHILD_TABLE));
        artifacts.save(new SourceResource(DEST_ID, null, "fake", Map.of("host", "d"), null, null, null, null));

        artifacts.save(pipeline);

        InMemoryStorePort store = new InMemoryStorePort(artifacts, log);
        // Both models are discovered: the parent's resolves the target the sink writes, and each supplies
        // the key an embed falls back on when it declares no arrayKey of its own.
        store.schemas().save(discovered(PARENT_SOURCE,
                new SourceTable(PARENT_TABLE,
                        List.of(new SourceField("id", "int"), new SourceField("name", "string")),
                        List.of("id"), List.of())));
        store.schemas().save(discovered(CHILD_SOURCE,
                new SourceTable(CHILD_TABLE,
                        List.of(new SourceField("id", "int"), new SourceField("order_id", "int"),
                                new SourceField("sku", "string")),
                        List.of("id"), List.of())));
        return store;
    }

    private static PipelineResource pipeline(ReadMode readMode) {
        return pipeline(readMode, null);
    }

    private static PipelineResource pipeline(ReadMode readMode, io.tapstate.core.model.ExecutionSpec execution) {
        Embed item = new Embed("i", Map.of("order_id", "id"), EmbedAs.ARRAY, EMBED_PATH, List.of("id"),
                null, null, null);
        TransformBody.Nest body = new TransformBody.Nest(null, null,
                new NestRoot("o", List.of("id"), null, null, List.of(item)));
        Map<String, FromRef> aliases = new LinkedHashMap<>();
        aliases.put("o", FromRef.literal(PARENT_TABLE));
        aliases.put("i", FromRef.literal(CHILD_TABLE));
        Step step = Step.inline(STEP, FromClause.aliases(aliases), body, execution, null);
        return new PipelineResource(PIPELINE, null,
                List.of(SourceRef.spec(PARENT_SOURCE, true), SourceRef.spec(CHILD_SOURCE, true)),
                List.of(step), null,
                new ServeBlock.Inline(null, FromRef.literal(STEP),
                        List.of(new SyncElement("sync_1", DEST_ID, null, null, null)), null, null),
                new Settings(null, null, null, null, readMode, "earliest"), null);
    }

    /**
     * The same documents, assembled by a nest whose root reads a nest with nothing to assemble over the orders,
     * rather than the orders themselves.
     */
    private static PipelineResource pipelineAfterAPassThrough() {
        Step pass = Step.inline("pass", FromClause.aliases(Map.of("c", FromRef.literal(PARENT_TABLE))),
                new TransformBody.Nest(null, null, new NestRoot("c", List.of("id"), null, null, List.of())), null);
        Embed item = new Embed("i", Map.of("order_id", "id"), EmbedAs.ARRAY, EMBED_PATH, List.of("id"),
                null, null, null);
        Map<String, FromRef> aliases = new LinkedHashMap<>();
        aliases.put("p", FromRef.literal("pass"));
        aliases.put("i", FromRef.literal(CHILD_TABLE));
        Step step = Step.inline(STEP, FromClause.aliases(aliases),
                new TransformBody.Nest(null, null, new NestRoot("p", List.of("id"), null, null, List.of(item))), null);
        return new PipelineResource(PIPELINE, null,
                List.of(SourceRef.spec(PARENT_SOURCE, true), SourceRef.spec(CHILD_SOURCE, true)),
                List.of(pass, step), null,
                new ServeBlock.Inline(null, FromRef.literal(STEP),
                        List.of(new SyncElement("sync_1", DEST_ID, null, null, null)), null, null),
                new Settings(null, null, null, null, ReadMode.SNAPSHOT_AND_CDC, "earliest"), null);
    }

    private static SourceResource source(String id, String table) {
        return new SourceResource(id, null, "fake", Map.of("host", "h"), SourceMode.CDC,
                List.of(TableRef.literal(table)), null, null);
    }

    private static DiscoveredSourceModel discovered(String connectionId, SourceTable table) {
        return new DiscoveredSourceModel(connectionId, "fake", 0L, new SourceModel(List.of(table)));
    }

    private static Envelope order(long id) {
        return order(id, "order-" + id);
    }

    private static Envelope order(long id, String name) {
        return Envelope.read(id, PARENT_TABLE, Map.of("id", id, "name", name), Map.of());
    }

    private static Envelope item(long id, long orderId) {
        return Envelope.read(id, CHILD_TABLE,
                Map.of("id", id, "order_id", orderId, "sku", "sku-" + id), Map.of());
    }

    // ---- reading what came out --------------------------------------------------------

    /** The last state each root reached, keyed by its root key: a document is emitted per drain. */
    private static Map<Object, Map<String, Object>> latestPerRoot(List<Map<String, Object>> documents) {
        Map<Object, Map<String, Object>> latest = new LinkedHashMap<>();
        for (Map<String, Object> document : documents) {
            latest.put(document.get("id"), document);
        }
        return latest;
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> elementsOf(Map<String, Object> document) {
        assertThat(document).describedAs("no document was assembled for this root").isNotNull();
        Object embedded = document.get(EMBED_PATH);
        assertThat(embedded)
                .describedAs("the root reached the sink with nothing assembled under it: %s", document)
                .isNotNull();
        return (List<Map<String, Object>>) embedded;
    }

    /**
     * Waits until every root is current with every child attached. A retained root can be emitted when the
     * other source arrives first, so shape alone does not say the current root row has reached the nest. On
     * timeout it reports what the job is actually doing: zero documents is a symptom shared by a job that
     * failed, a job still starting and a job assembling nothing, and only the job status tells them apart.
     */
    private void awaitAssembled(String expectedRootName) {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline) {
            if (settled(CapturingSinkWriter.collected(), expectedRootName)) {
                return;
            }
            sleep();
        }
        Job job = member.getJet().getJob(PIPELINE);
        throw new AssertionError("the nest never assembled what was read: the sink holds "
                + CapturingSinkWriter.collected()
                + System.lineSeparator() + "  job status: " + (job == null ? "no job" : job.getStatus())
                + System.lineSeparator() + "  job failure: " + failureOf(job));
    }

    /** What killed the job, when it is the job that died rather than the data that never came. */
    private static String failureOf(Job job) {
        if (job == null || !job.getStatus().isTerminal()) {
            return "none reported";
        }
        try {
            job.join();
            return "none, the job completed";
        } catch (Exception e) {
            return String.valueOf(e);
        }
    }

    /** Whether every root is current and every child is attached somewhere, so waiting can stop. */
    private static boolean settled(Queue<Map<String, Object>> written, String expectedRootName) {
        Map<Object, Map<String, Object>> latest = latestPerRoot(new ArrayList<>(written));
        if (latest.size() != 2) {
            return false;
        }
        Map<String, Object> firstRoot = latest.get(1L);
        if (firstRoot == null || !expectedRootName.equals(firstRoot.get("name"))) {
            return false;
        }
        int attached = 0;
        for (Map<String, Object> document : latest.values()) {
            if (!(document.get(EMBED_PATH) instanceof List<?> elements)) {
                return false;
            }
            attached += elements.size();
        }
        return attached == 4;
    }

    private static void sleep() {
        try {
            Thread.sleep(50);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted while waiting for the assembled documents", e);
        }
    }

    // ---- doubles ----------------------------------------------------------------------

    /** One fake connector for both capture units, serving the rows of whichever stream is asked for. */
    private static final class FakeSource implements CapturePort {

        private final Map<String, List<Envelope>> rowsByTable;
        private final Map<String, CaptureListener> listeners = new ConcurrentHashMap<>();

        FakeSource(Map<String, List<Envelope>> rowsByTable) {
            this.rowsByTable = rowsByTable;
        }

        @Override
        public CaptureBatch snapshot(CaptureConfig config) {
            return new FakeBatch(rowsFor(config));
        }

        @Override
        public Subscription cdc(CaptureConfig config, CaptureStart start, CaptureListener listener) {
            config.streams().forEach(table -> listeners.put(table, listener));
            return () -> { };
        }

        private List<Envelope> rowsFor(CaptureConfig config) {
            List<String> streams = config.streams();
            return streams.isEmpty() ? List.of() : rowsByTable.getOrDefault(streams.get(0), List.of());
        }

        @Override
        public ConnectionReport testConnection(CaptureConfig config) {
            throw new UnsupportedOperationException();
        }

        @Override
        public DiscoveredSchema discoverSchema(CaptureConfig config) {
            throw new UnsupportedOperationException();
        }
    }

    private static final class FakeBatch implements CaptureBatch {

        private final Iterator<Envelope> rows;

        FakeBatch(List<Envelope> rows) {
            this.rows = new ArrayList<>(rows).iterator();
        }

        @Override
        public boolean hasNext() {
            return rows.hasNext();
        }

        @Override
        public Envelope next() {
            return rows.next();
        }

        @Override
        public Optional<SourcePosition> seam() {
            // Sampled by the source before its first row. The run refuses to start a tail without one,
            // because a tail that begins wherever it likes loses every change made while the snapshot ran.
            return Optional.of(new SourcePosition("seam-0"));
        }

        @Override
        public void close() {
        }
    }

    /** Records each assembled document into a JVM-static queue, shared with the test thread on one member. */
    private static final class CapturingSinkWriter implements SinkWriter {

        private static final Queue<Map<String, Object>> COLLECTED = new ConcurrentLinkedQueue<>();
        private static volatile CompletableFuture<Void> settlement;

        static Queue<Map<String, Object>> collected() {
            return COLLECTED;
        }

        static void reset() {
            COLLECTED.clear();
            settlement = null;
        }

        @Override
        public CompletionStage<WriteResult> write(List<Envelope> records) {
            for (Envelope record : records) {
                if (record.after() != null) {
                    COLLECTED.add(record.after());
                }
            }
            CompletableFuture<Void> pending = settlement;
            return pending == null ? CompletableFuture.completedFuture(new WriteResult(records.size()))
                    : pending.thenApply(ignored -> new WriteResult(records.size()));
        }

        @Override
        public void close() {
        }
    }
}
