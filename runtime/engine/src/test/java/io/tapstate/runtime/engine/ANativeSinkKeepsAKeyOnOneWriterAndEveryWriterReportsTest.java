package io.tapstate.runtime.engine;

import static org.assertj.core.api.Assertions.assertThat;

import com.hazelcast.config.Config;
import com.hazelcast.config.JoinConfig;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.function.SupplierEx;
import com.hazelcast.jet.Job;
import com.hazelcast.jet.core.AbstractProcessor;
import com.hazelcast.jet.core.DAG;
import com.hazelcast.jet.core.Processor;
import com.hazelcast.jet.core.ProcessorMetaSupplier;
import com.hazelcast.jet.core.ProcessorSupplier;
import com.hazelcast.jet.core.Watermark;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.lifecycle.NodeParallelism;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.TransformBody;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.WriteResult;
import io.tapstate.spi.transform.TransformPort;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A sink running four writers applies each row's changes on one writer in the order they were read, writes a
 * table with no key on one writer, spreads a load over more than one writer - and every one of the four
 * reports how far it has landed each table, including a writer that received none of a table's rows.
 *
 * <p>That last part is what the pipeline's durable position rests on: it is the lowest of what every writer
 * has landed, so a writer that has said nothing holds a table back entirely, and a writer never given a row of
 * the table only says anything because the table's bound reaches it too.
 *
 * <p>The sources never finish, as none do in a running pipeline, so nothing here is carried by an edge
 * falling silent by ending.
 */
class ANativeSinkKeepsAKeyOnOneWriterAndEveryWriterReportsTest {

    private static final FrontierBinding FRONTIER =
            new FrontierBinding(Map.of("orders_src", "orders", "logs_src", "logs"));
    private static final int WRITERS = 4;
    private static final int KEYS = 4;
    private static final int UPDATES = 5;

    /** What each writer instance was handed, by the order it was opened in. */
    private static final Map<Integer, List<Envelope>> WRITTEN = new ConcurrentHashMap<>();
    private static final AtomicInteger OPENED = new AtomicInteger();
    /** Every table each named writer reported progress on. */
    private static final Map<String, Set<String>> REPORTED = new ConcurrentHashMap<>();
    private static final List<Map<String, List<String>>> STARTED = Collections.synchronizedList(new ArrayList<>());

    private HazelcastInstance member;

    @BeforeEach
    void startMember() {
        Config config = new Config();
        config.getJetConfig().setEnabled(true).setCooperativeThreadCount(4);
        config.setProperty("hazelcast.phone.home.enabled", "false");
        config.setProperty("hazelcast.shutdownhook.enabled", "false");
        JoinConfig join = config.getNetworkConfig().getJoin();
        join.getMulticastConfig().setEnabled(false);
        join.getTcpIpConfig().setEnabled(false);
        join.getAutoDetectionConfig().setEnabled(false);
        config.getNetworkConfig().getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        member = Hazelcast.newHazelcastInstance(config);
        WRITTEN.clear();
        OPENED.set(0);
        REPORTED.clear();
        STARTED.clear();
    }

    @AfterEach
    void stopMember() {
        if (member != null) {
            member.shutdown();
        }
    }

    @Test
    void eachKeyStaysOnOneWriterAndEveryWriterReportsEveryTable() throws InterruptedException {
        PipelineResource pipeline = new PipelineResource("p", null,
                List.of(SourceRef.bare("orders_src"), SourceRef.bare("logs_src")), null, null,
                new ServeBlock.Inline(null,
                        new FromClause.Flow(List.of(FromRef.literal("orders_src"), FromRef.literal("logs_src"))),
                        List.of(new SyncElement("s", "dest", null, null, null)), null, null),
                null, null);
        ExecutionShape shape = new ExecutionShape(1,
                Map.of("serve.s", new NodeParallelism("serve.s", WRITERS, NodeParallelism.Origin.EXPLICIT,
                        NodeParallelism.Scope.NATIVE, 1, WRITERS, WRITERS, List.of())),
                Map.of(),
                Map.of("serve.s", Map.of(
                        "orders", new SinkTarget("orders", List.of("id")),
                        "logs", new SinkTarget("logs", List.of()))));
        ChainAxes axes = FRONTIER.axes();
        Map<FromRef, List<String>> upstreams = Map.of(
                FromRef.literal("orders_src"), List.of("orders_src"),
                FromRef.literal("logs_src"), List.of("logs_src"));
        DagBindings bindings = new DagBindings(
                sourceId -> sourceId.equals("orders_src")
                        ? endless("orders", axes.axisOf("orders"))
                        : endless("logs", axes.axisOf("logs")),
                step -> (SupplierEx<TransformPort>) () -> event -> List.of(event),
                element -> (SupplierEx<SinkWriter>) RecordingWriter::new,
                ref -> upstreams.getOrDefault(ref, List.of()));

        Job job = member.getJet().newJob(
                PipelineDagBuilder.build(pipeline, bindings, new RecordingAcks(), FRONTIER, shape));
        try {
            awaitAllWritersReported(List.of("orders", "logs"));
        } finally {
            job.cancel();
        }

        List<String> writers = List.of("serve.s#0", "serve.s#1", "serve.s#2", "serve.s#3");
        assertThat(STARTED).as("the run the execution started").containsExactly(
                Map.of("orders", writers, "logs", writers));
        for (String writer : writers) {
            assertThat(REPORTED.getOrDefault(writer, Set.of()))
                    .as("the tables writer %s reported progress on - given rows of them or not", writer)
                    .containsExactlyInAnyOrder("orders", "logs");
        }
        for (int key = 1; key <= KEYS; key++) {
            Map<Integer, List<Object>> byWriter = changesOf(key);
            assertThat(byWriter).as("the writers key %d's changes reached", key).hasSize(1);
            assertThat(byWriter.values().iterator().next())
                    .as("and the order they were applied in there")
                    .containsExactly(1, 2, 3, 4, 5);
        }
        assertThat(writersOf("logs", null))
                .as("the writers rows of a table with no key reached: one, so it is written serially")
                .hasSize(1);
        assertThat(writersOf("orders", io.tapstate.core.event.Op.READ))
                .as("the writers the load was spread over")
                .hasSizeGreaterThan(1);
    }

    @Test
    void uncoordinatedUniqueMatchFieldsKeepKeyMovesOnOneWriterPerTableWhileSpreadingSnapshots()
            throws InterruptedException {
        FrontierBinding frontier = new FrontierBinding(Map.of("orders_src", "orders", "customers_src", "customers"));
        PipelineResource pipeline = new PipelineResource("p_uncoordinated_unique", null,
                List.of(SourceRef.bare("orders_src"), SourceRef.bare("customers_src")), null, null,
                new ServeBlock.Inline(null,
                        new FromClause.Flow(List.of(FromRef.literal("orders_src"), FromRef.literal("customers_src"))),
                        List.of(new SyncElement("s", "pg_dest", null, null, null)), null, null),
                null, null);
        ExecutionShape shape = new ExecutionShape(1,
                Map.of("serve.s", new NodeParallelism("serve.s", WRITERS, NodeParallelism.Origin.EXPLICIT,
                        NodeParallelism.Scope.NATIVE, 1, WRITERS, WRITERS, List.of())),
                Map.of(),
                Map.of("serve.s", Map.of(
                        "orders", new SinkTarget("orders", List.of("order_no"),
                                SinkTarget.MatchMode.UNCOORDINATED_UNIQUE),
                        "customers", new SinkTarget("customers", List.of("cust_no"),
                                SinkTarget.MatchMode.UNCOORDINATED_UNIQUE))));
        ChainAxes axes = frontier.axes();
        Map<FromRef, List<String>> upstreams = Map.of(
                FromRef.literal("orders_src"), List.of("orders_src"),
                FromRef.literal("customers_src"), List.of("customers_src"));
        DagBindings bindings = new DagBindings(
                sourceId -> sourceId.equals("orders_src")
                        ? endlessMoveRows("orders", axes.axisOf("orders"))
                        : endlessMoveRows("customers", axes.axisOf("customers")),
                step -> (SupplierEx<TransformPort>) () -> event -> List.of(event),
                element -> new VerifiedUncoordinatedWriterFactory(true, false),
                ref -> upstreams.getOrDefault(ref, List.of()));

        DAG dag = PipelineDagBuilder.build(pipeline, bindings, new RecordingAcks(), frontier, shape);
        Job job = member.getJet().newJob(dag);
        try {
            awaitAllWritersReported(List.of("orders", "customers"));
        } finally {
            job.cancel();
        }

        List<String> writers = List.of("serve.s#0", "serve.s#1", "serve.s#2", "serve.s#3");
        for (String writer : writers) {
            assertThat(REPORTED.getOrDefault(writer, Set.of()))
                    .containsExactlyInAnyOrder("orders", "customers");
        }
        Map<Integer, List<String>> orderCdcByWriter = cdcSequenceByWriter("orders", "order_no");
        assertThat(orderCdcByWriter).as("all CDC key moves for orders reach one writer").hasSize(1);
        assertThat(orderCdcByWriter.values().iterator().next())
                .as("insert, key move, old-key reuse, and delete stay strictly ordered on that writer")
                .containsExactly("I:A", "U:A->B", "I:A", "U:B->C", "D:C");

        Map<Integer, List<String>> customerCdcByWriter = cdcSequenceByWriter("customers", "cust_no");
        assertThat(customerCdcByWriter).as("all CDC key moves for customers reach one writer").hasSize(1);
        assertThat(customerCdcByWriter.values().iterator().next())
                .containsExactly("I:C1", "U:C1->C2");

        assertThat(writersOf("orders", io.tapstate.core.event.Op.READ))
                .as("snapshot rows of uncoordinated unique tables still spread across writers")
                .hasSizeGreaterThan(1);
    }

    @Test
    void nonUniqueRawCopyNativeSinkSkipsLaneAdmissionAndWritesUpdateMissingOldMatchField()
            throws InterruptedException {
        FrontierBinding frontier = new FrontierBinding(Map.of("orders_src", "orders"));
        PipelineResource pipeline = new PipelineResource("p_non_unique_raw", null,
                List.of(SourceRef.bare("orders_src")), null, null,
                new ServeBlock.Inline(null,
                        new FromClause.Flow(List.of(FromRef.literal("orders_src"))),
                        List.of(new SyncElement("s", "mongo_dest", null, null, null)), null, null),
                null, null);
        ExecutionShape shape = new ExecutionShape(1,
                Map.of("serve.s", new NodeParallelism("serve.s", WRITERS, NodeParallelism.Origin.EXPLICIT,
                        NodeParallelism.Scope.NATIVE, 1, WRITERS, WRITERS, List.of())),
                Map.of(),
                Map.of("serve.s", Map.of(
                        "orders", new SinkTarget("orders", List.of("tag"), SinkTarget.MatchMode.NON_UNIQUE))));
        ChainAxes axes = frontier.axes();
        DagBindings bindings = new DagBindings(
                sourceId -> preflightingSource("orders", axes.axisOf("orders"),
                        ANativeSinkKeepsAKeyOnOneWriterAndEveryWriterReportsTest::nonUniqueMissingBeforeRows),
                step -> (SupplierEx<TransformPort>) () -> event -> List.of(event),
                element -> new UncoordinatedPreparingWriterFactory(),
                ref -> List.of("orders_src"));

        DAG dag = PipelineDagBuilder.build(pipeline, bindings, new RecordingAcks(), frontier, shape);
        Job job = member.getJet().newJob(dag);
        try {
            awaitAllWritersReported(job, List.of("orders"));
        } finally {
            job.cancel();
        }

        List<Envelope> writtenOrders = WRITTEN.values().stream()
                .flatMap(List::stream)
                .filter(e -> e.src().equals("orders"))
                .toList();
        assertThat(writtenOrders).singleElement().satisfies(row -> {
            assertThat(row.before()).containsEntry("id", 7).doesNotContainKey("tag");
            assertThat(row.after()).containsEntry("id", 7).containsEntry("tag", "new");
        });
    }

    @Test
    void mixedModeRawCopyNativeSinkCoordinatesUniqueStreamWhileWritingNonUniqueWithoutOldMatchField()
            throws InterruptedException {
        FrontierBinding frontier = new FrontierBinding(Map.of("orders_src", "orders", "events_src", "events"));
        PipelineResource pipeline = new PipelineResource("p_mixed_mode_raw", null,
                List.of(SourceRef.bare("orders_src"), SourceRef.bare("events_src")), null, null,
                new ServeBlock.Inline(null,
                        new FromClause.Flow(List.of(FromRef.literal("orders_src"), FromRef.literal("events_src"))),
                        List.of(new SyncElement("s", "mongo_dest", null, null, null)), null, null),
                null, null);
        ExecutionShape shape = new ExecutionShape(1,
                Map.of("serve.s", new NodeParallelism("serve.s", WRITERS, NodeParallelism.Origin.EXPLICIT,
                        NodeParallelism.Scope.NATIVE, 1, WRITERS, WRITERS, List.of())),
                Map.of(),
                Map.of("serve.s", Map.of(
                        "orders", new SinkTarget("orders", List.of("order_no"),
                                SinkTarget.MatchMode.COORDINATED_UNIQUE),
                        "events", new SinkTarget("events", List.of("tag"),
                                SinkTarget.MatchMode.NON_UNIQUE))));
        ChainAxes axes = frontier.axes();
        Map<FromRef, List<String>> upstreams = Map.of(
                FromRef.literal("orders_src"), List.of("orders_src"),
                FromRef.literal("events_src"), List.of("events_src"));
        DagBindings bindings = new DagBindings(
                sourceId -> sourceId.equals("orders_src")
                        ? preflightingSource("orders", axes.axisOf("orders"),
                                ANativeSinkKeepsAKeyOnOneWriterAndEveryWriterReportsTest::mixedOrderRows)
                        : preflightingSource("events", axes.axisOf("events"),
                                ANativeSinkKeepsAKeyOnOneWriterAndEveryWriterReportsTest::mixedEventRows),
                step -> (SupplierEx<TransformPort>) () -> event -> List.of(event),
                element -> new MixedModePreparingWriterFactory(),
                ref -> upstreams.getOrDefault(ref, List.of()));

        DAG dag = PipelineDagBuilder.build(pipeline, bindings, new RecordingAcks(), frontier, shape);
        Job job = member.getJet().newJob(dag);
        try {
            awaitAllWritersReported(job, List.of("orders", "events"));
        } finally {
            job.cancel();
        }

        List<Envelope> writtenEvents = WRITTEN.values().stream()
                .flatMap(List::stream)
                .filter(e -> e.src().equals("events"))
                .toList();
        assertThat(writtenEvents).singleElement().satisfies(row ->
                assertThat(row.after()).containsEntry("id", 7).containsEntry("tag", "new"));
        List<Envelope> writtenOrders = WRITTEN.values().stream()
                .flatMap(List::stream)
                .filter(e -> e.src().equals("orders"))
                .toList();
        assertThat(writtenOrders).hasSize(2);
    }

    @Test
    void mixedUncoordinatedUniqueJsTransformAndInferredRawStreamKeepBothKeyMovesSafeOnParallelSink()
            throws InterruptedException {
        FrontierBinding frontier = new FrontierBinding(Map.of("orders_src", "orders", "customers_src", "customers"));
        Step jsOrders = Step.inline("js_orders", FromClause.list(FromRef.literal("orders_src")),
                new TransformBody.Js("function process(r){ return r; }"), null);
        PipelineResource pipeline = new PipelineResource("p_mixed_uncoordinated_inferred", null,
                List.of(SourceRef.bare("orders_src"), SourceRef.bare("customers_src")),
                List.of(jsOrders), null,
                new ServeBlock.Inline(null,
                        new FromClause.Flow(List.of(FromRef.literal("js_orders"), FromRef.literal("customers_src"))),
                        List.of(new SyncElement("s", "mongo_dest", null, null, null)), null, null),
                null, null);
        ExecutionShape shape = new ExecutionShape(1,
                Map.of("serve.s", new NodeParallelism("serve.s", WRITERS, NodeParallelism.Origin.EXPLICIT,
                        NodeParallelism.Scope.NATIVE, 1, WRITERS, WRITERS, List.of())),
                Map.of(),
                Map.of("serve.s", Map.of(
                        "orders", new SinkTarget("orders", List.of("order_no"),
                                SinkTarget.MatchMode.UNCOORDINATED_UNIQUE),
                        "customers", new SinkTarget("customers", List.of("id"),
                                SinkTarget.MatchMode.INFERRED))));
        ChainAxes axes = frontier.axes();
        Map<FromRef, List<String>> upstreams = Map.of(
                FromRef.literal("orders_src"), List.of("orders_src"),
                FromRef.literal("js_orders"), List.of("js_orders"),
                FromRef.literal("customers_src"), List.of("customers_src"));
        DagBindings bindings = new DagBindings(
                sourceId -> sourceId.equals("orders_src")
                        ? endlessMoveRows("orders", axes.axisOf("orders"))
                        : preflightingSource("customers", axes.axisOf("customers"),
                                ANativeSinkKeepsAKeyOnOneWriterAndEveryWriterReportsTest::inferredCustomerMoveRows),
                step -> (SupplierEx<TransformPort>) () -> event -> List.of(event),
                element -> new MixedUncoordinatedInferredWriterFactory(),
                ref -> upstreams.getOrDefault(ref, List.of()));

        DAG dag = PipelineDagBuilder.build(pipeline, bindings, new RecordingAcks(), frontier, shape);
        assertThat(dag.getVertex("route.serve.s").getMetaSupplier().initIsCooperative()).isFalse();
        Job job = member.getJet().newJob(dag);
        try {
            awaitAllWritersReported(job, List.of("orders", "customers"));
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (WRITTEN.values().stream().flatMap(List::stream)
                    .filter(e -> e.src().equals("customers")).count() < 3
                    && System.nanoTime() < deadline) {
                if (job.getStatus() == com.hazelcast.jet.core.JobStatus.FAILED) {
                    job.join();
                }
                Thread.sleep(25);
            }
        } finally {
            job.cancel();
        }

        // Uncoordinated unique orders keep all CDC key moves strictly ordered on a single writer lane.
        Map<Integer, List<String>> orderCdcByWriter = cdcSequenceByWriter("orders", "order_no");
        assertThat(orderCdcByWriter).hasSize(1);
        assertThat(orderCdcByWriter.values().iterator().next())
                .containsExactly("I:A", "U:A->B", "I:A", "U:B->C", "D:C");

        // Inferred customers coordinate key moves through SinkLaneRouter without KEY_CHANGE_ON_PARALLEL_NODE.
        List<Envelope> writtenCustomers = WRITTEN.values().stream()
                .flatMap(List::stream)
                .filter(e -> e.src().equals("customers"))
                .toList();
        assertThat(writtenCustomers).hasSize(3);
        assertThat(writtenCustomers)
                .anySatisfy(row -> assertThat(row.op()).isEqualTo(io.tapstate.core.event.Op.UPDATE));
    }

    @Test
    void aChangedNestedDocumentIdFailsTheJobBeforeDispatch() {
        var frontier = new FrontierBinding(Map.of("orders_src", "orders"));
        var pipeline = new PipelineResource("nested_move", null,
                List.of(SourceRef.bare("orders_src")), null, null,
                new ServeBlock.Inline(null, new FromClause.Flow(List.of(FromRef.literal("orders_src"))),
                        List.of(new SyncElement("copy", "dest", null, null, null)), null, null),
                null, null);
        var shape = new ExecutionShape(1,
                Map.of("serve.copy", new NodeParallelism("serve.copy", WRITERS, NodeParallelism.Origin.EXPLICIT,
                        NodeParallelism.Scope.NATIVE, 1, WRITERS, WRITERS, List.of())),
                Map.of(), Map.of("serve.copy", Map.of("orders", new SinkTarget("orders", List.of("order_no"),
                        SinkTarget.MatchMode.COORDINATED_UNIQUE))));
        byte axis = frontier.axes().axisOf("orders");
        var bindings = new DagBindings(
                source -> preflightingSource("orders", axis, () -> List.of(Envelope.update(11, "orders",
                        Map.of("order_no", "A", "_id", Map.of("sub", List.of(
                                new io.tapstate.core.event.ConvertedValue(25L, null, "Int32", null, null)))),
                        Map.of("order_no", "B", "_id", Map.of("sub", List.of(26L))), null)
                        .withPosition(new ChainPosition(new SourceOrder(1, 1), "m1")))),
                step -> (SupplierEx<TransformPort>) () -> event -> List.of(event),
                element -> new MixedUncoordinatedInferredWriterFactory(), ref -> List.of("orders_src"));
        var job = member.getJet().newJob(PipelineDagBuilder.build(pipeline, bindings, new RecordingAcks(), frontier, shape));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> job.getFuture().get(20, java.util.concurrent.TimeUnit.SECONDS))
                .rootCause().isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(EngineError.TARGET_KEY_ORDER_UNKNOWN);
                    assertThat(error.args()).isEqualTo(Map.of("node", "serve.copy", "stream", "orders"));
                });
        assertThat(WRITTEN.values()).allSatisfy(rows -> assertThat(rows).isEmpty());
        assertThat(REPORTED).isEmpty();
    }

    @Test
    void uncoordinatedUniqueMatchFieldsRejectMissingPhysicalUniqueIndexAndAllowDeferredCreation()
            throws InterruptedException {
        FrontierBinding frontier = new FrontierBinding(Map.of("orders_src", "orders"));
        Step jsOrders = Step.inline("js_orders", FromClause.list(FromRef.literal("orders_src")),
                new TransformBody.Js("function process(r){ return r; }"), null);
        PipelineResource pipeline = new PipelineResource("p_uncoordinated_verify", null,
                List.of(SourceRef.bare("orders_src")), List.of(jsOrders), null,
                new ServeBlock.Inline(null, new FromClause.Flow(List.of(FromRef.literal("js_orders"))),
                        List.of(new SyncElement("s", "mongo_dest", null, null, null)), null, null),
                null, null);
        ExecutionShape shape = new ExecutionShape(1,
                Map.of("serve.s", new NodeParallelism("serve.s", WRITERS, NodeParallelism.Origin.EXPLICIT,
                        NodeParallelism.Scope.NATIVE, 1, WRITERS, WRITERS, List.of())),
                Map.of(),
                Map.of("serve.s", Map.of(
                        "orders", new SinkTarget("orders", List.of("order_no"),
                                SinkTarget.MatchMode.UNCOORDINATED_UNIQUE))));
        ChainAxes axes = frontier.axes();
        Map<FromRef, List<String>> upstreams = Map.of(
                FromRef.literal("orders_src"), List.of("orders_src"),
                FromRef.literal("js_orders"), List.of("js_orders"));

        // 1. Target lacking physical unique index on order_no fails closed at startup with TARGET_KEY_ORDER_UNKNOWN.
        DagBindings missingIndexBindings = new DagBindings(
                sourceId -> endlessMoveRows("orders", axes.axisOf("orders")),
                step -> (SupplierEx<TransformPort>) () -> event -> List.of(event),
                element -> new VerifiedUncoordinatedWriterFactory(false, false),
                ref -> upstreams.getOrDefault(ref, List.of()));
        DAG missingIndexDag = PipelineDagBuilder.build(pipeline, missingIndexBindings, new RecordingAcks(), frontier, shape);
        Job missingIndexJob = member.getJet().newJob(missingIndexDag);
        org.assertj.core.api.Assertions.assertThatThrownBy(missingIndexJob::join)
                .hasMessageContaining(EngineError.TARGET_KEY_ORDER_UNKNOWN.code())
                .hasStackTraceContaining("TapstateException");

        // 2. Non-verifying writer factory also fails closed at startup with TARGET_KEY_ORDER_UNKNOWN.
        DagBindings unverifiableBindings = new DagBindings(
                sourceId -> endlessMoveRows("orders", axes.axisOf("orders")),
                step -> (SupplierEx<TransformPort>) () -> event -> List.of(event),
                element -> (SupplierEx<SinkWriter>) RecordingWriter::new,
                ref -> upstreams.getOrDefault(ref, List.of()));
        DAG unverifiableDag = PipelineDagBuilder.build(pipeline, unverifiableBindings, new RecordingAcks(), frontier, shape);
        Job unverifiableJob = member.getJet().newJob(unverifiableDag);
        org.assertj.core.api.Assertions.assertThatThrownBy(unverifiableJob::join)
                .hasMessageContaining(EngineError.TARGET_KEY_ORDER_UNKNOWN.code())
                .hasStackTraceContaining("TapstateException");

        // 3. Deferred-creation uncoordinated unique target passes startup (first-write verifies its created index).
        REPORTED.clear();
        WRITTEN.clear();
        DagBindings deferredBindings = new DagBindings(
                sourceId -> endlessMoveRows("orders", axes.axisOf("orders")),
                step -> (SupplierEx<TransformPort>) () -> event -> List.of(event),
                element -> new VerifiedUncoordinatedWriterFactory(false, true),
                ref -> upstreams.getOrDefault(ref, List.of()));
        DAG deferredDag = PipelineDagBuilder.build(pipeline, deferredBindings, new RecordingAcks(), frontier, shape);
        Job deferredJob = member.getJet().newJob(deferredDag);
        try {
            awaitAllWritersReported(deferredJob, List.of("orders"));
        } finally {
            deferredJob.cancel();
        }
        assertThat(cdcSequenceByWriter("orders", "order_no")).hasSize(1);
    }

    @Test
    void peerClearingSinkVerifiesUncoordinatedUniquePeerBeforeClearing() throws Exception {
        // PreparesTargets defaults delegate supportsSelectedKeyVerification to supportsParallelKeyMoves and do not defer.
        PreparesTargets plainTargets = coordinator -> {};
        assertThat(plainTargets.supportsSelectedKeyVerification()).isFalse();
        assertThat(plainTargets.defersCreation("orders")).isFalse();
        PreparesTargets parallelTargets = new PreparesTargets() {
            private static final long serialVersionUID = 1L;
            @Override public void prepareTargets(HazelcastInstance coordinator) { }
            @Override public boolean supportsParallelKeyMoves() { return true; }
        };
        assertThat(parallelTargets.supportsSelectedKeyVerification()).isTrue();
        assertThat(parallelTargets.defersCreation("orders")).isFalse();

        FrontierBinding frontier = new FrontierBinding(Map.of("orders_src", "orders"));
        Step jsOrders = Step.inline("js_orders", FromClause.list(FromRef.literal("orders_src")),
                new TransformBody.Js("function process(r) { return r; }"), null);
        PipelineResource pipeline = new PipelineResource(
                "uncoordinated_peer_clear", null,
                List.of(SourceRef.bare("orders_src")),
                List.of(jsOrders),
                null,
                new ServeBlock.Inline(null, new FromClause.Flow(List.of(FromRef.literal("js_orders"))),
                        List.of(
                                new SyncElement("clearer", "dest_clear", null, null, null),
                                new SyncElement("u", "dest_unique", null, null, null)), null, null),
                null, null);
        ExecutionShape shape = new ExecutionShape(1,
                Map.of(
                        "serve.clearer", new NodeParallelism("serve.clearer", 1, NodeParallelism.Origin.EXPLICIT,
                                NodeParallelism.Scope.NATIVE, 1, 1, 1, List.of()),
                        "serve.u", new NodeParallelism("serve.u", WRITERS, NodeParallelism.Origin.EXPLICIT,
                                NodeParallelism.Scope.NATIVE, 1, WRITERS, WRITERS, List.of())),
                Map.of(),
                Map.of(
                        "serve.clearer", Map.of("orders", new SinkTarget("orders", List.of("order_no"),
                                SinkTarget.MatchMode.NON_UNIQUE)),
                        "serve.u", Map.of("orders", new SinkTarget("orders", List.of("order_no"),
                                SinkTarget.MatchMode.UNCOORDINATED_UNIQUE))));
        ChainAxes axes = frontier.axes();
        Map<FromRef, List<String>> upstreams = Map.of(
                FromRef.literal("orders_src"), List.of("orders_src"),
                FromRef.literal("js_orders"), List.of("js_orders"));

        // 1. Unverifiable uncoordinated unique peer (both non-PreparesTargets and non-verifying PreparesTargets)
        //    must fail before the clearing peer runs prepareTargets.
        for (SupplierEx<? extends SinkWriter> peer : List.<SupplierEx<? extends SinkWriter>>of(
                (SupplierEx<SinkWriter>) RecordingWriter::new,
                new UnverifiablePreparingWriterFactory())) {
            PEER_CLEAR_COUNT.set(0);
            DagBindings failBindings = new DagBindings(
                    sourceId -> endlessMoveRows("orders", axes.axisOf("orders")),
                    step -> (SupplierEx<TransformPort>) () -> event -> List.of(event),
                    element -> "clearer".equals(element.id()) ? new ClearingPeerWriterFactory() : peer,
                    ref -> upstreams.getOrDefault(ref, List.of()));
            DAG failDag = PipelineDagBuilder.build(pipeline, failBindings, new RecordingAcks(), frontier, shape);
            Job failJob = member.getJet().newJob(failDag);
            org.assertj.core.api.Assertions.assertThatThrownBy(failJob::join)
                    .hasMessageContaining(EngineError.TARGET_KEY_ORDER_UNKNOWN.code());
            assertThat(PEER_CLEAR_COUNT.get()).isZero();
        }

        // 2. Verifiable uncoordinated unique peer passes TargetPreparationGroup before peer clear runs.
        PEER_CLEAR_COUNT.set(0);
        REPORTED.clear();
        WRITTEN.clear();
        DagBindings okBindings = new DagBindings(
                sourceId -> endlessMoveRows("orders", axes.axisOf("orders")),
                step -> (SupplierEx<TransformPort>) () -> event -> List.of(event),
                element -> "clearer".equals(element.id()) ? new ClearingPeerWriterFactory()
                        : new VerifiedUncoordinatedWriterFactory(true, false),
                ref -> upstreams.getOrDefault(ref, List.of()));
        DAG okDag = PipelineDagBuilder.build(pipeline, okBindings, new RecordingAcks(), frontier, shape);
        Job okJob = member.getJet().newJob(okDag);
        try {
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (PEER_CLEAR_COUNT.get() == 0 && System.nanoTime() < deadline) {
                if (okJob.getStatus() == com.hazelcast.jet.core.JobStatus.FAILED) {
                    okJob.join();
                }
                Thread.sleep(25);
            }
            assertThat(PEER_CLEAR_COUNT.get()).isEqualTo(1);
        } finally {
            okJob.cancel();
        }
    }

    private static final java.util.concurrent.atomic.AtomicInteger PEER_CLEAR_COUNT =
            new java.util.concurrent.atomic.AtomicInteger();

    private static final class ClearingPeerWriterFactory implements SupplierEx<SinkWriter>, PreparesTargets {
        private static final long serialVersionUID = 1L;
        @Override public SinkWriter getEx() { return new RecordingWriter(); }
        @Override public void prepareTargets(HazelcastInstance coordinator) { PEER_CLEAR_COUNT.incrementAndGet(); }
        @Override public boolean mayClearTargets() { return true; }
    }

    private static final class UnverifiablePreparingWriterFactory implements SupplierEx<SinkWriter>, PreparesTargets {
        private static final long serialVersionUID = 1L;
        @Override public SinkWriter getEx() { return new RecordingWriter(); }
        @Override public void prepareTargets(HazelcastInstance coordinator) { }
    }

    private static void awaitAllWritersReported(List<String> expectedTables) throws InterruptedException {
        awaitAllWritersReported(null, expectedTables);
    }

    private static void awaitAllWritersReported(Job job, List<String> expectedTables) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!everyWriterReported(expectedTables) && System.nanoTime() < deadline) {
            if (job != null && job.getStatus() == com.hazelcast.jet.core.JobStatus.FAILED) {
                job.join();
            }
            Thread.sleep(25);
        }
    }

    private static boolean everyWriterReported(List<String> expectedTables) {
        for (int index = 0; index < WRITERS; index++) {
            Set<String> tables = REPORTED.get("serve.s#" + index);
            if (tables == null || !tables.containsAll(expectedTables)) {
                return false;
            }
        }
        return true;
    }

    private static Map<Integer, List<String>> cdcSequenceByWriter(String table, String keyField) {
        Map<Integer, List<String>> byWriter = new LinkedHashMap<>();
        WRITTEN.forEach((writer, rows) -> {
            for (Envelope row : rows) {
                if (!row.src().equals(table) || row.op() == io.tapstate.core.event.Op.READ) {
                    continue;
                }
                String label = switch (row.op()) {
                    case INSERT -> "I:" + row.after().get(keyField);
                    case UPDATE -> "U:" + row.before().get(keyField) + "->" + row.after().get(keyField);
                    case DELETE -> "D:" + row.before().get(keyField);
                    default -> row.op().name();
                };
                byWriter.computeIfAbsent(writer, ignored -> new ArrayList<>()).add(label);
            }
        });
        return byWriter;
    }

    /** Per writer instance, the values key {@code key}'s updates carried there, in the order it was handed them. */
    private static Map<Integer, List<Object>> changesOf(int key) {
        Map<Integer, List<Object>> byWriter = new LinkedHashMap<>();
        WRITTEN.forEach((writer, rows) -> {
            for (Envelope row : rows) {
                if (row.src().equals("orders") && row.op() == io.tapstate.core.event.Op.UPDATE
                        && Integer.valueOf(key).equals(row.after().get("id"))) {
                    byWriter.computeIfAbsent(writer, ignored -> new ArrayList<>()).add(row.after().get("v"));
                }
            }
        });
        return byWriter;
    }

    /** The writer instances handed rows of {@code table}, of operation {@code op} or of any where it is null. */
    private static Set<Integer> writersOf(String table, io.tapstate.core.event.Op op) {
        Set<Integer> writers = new HashSet<>();
        WRITTEN.forEach((writer, rows) -> {
            for (Envelope row : rows) {
                if (row.src().equals(table) && (op == null || row.op() == op)) {
                    writers.add(writer);
                }
            }
        });
        return writers;
    }

    /** A load of twelve keyed rows, then five updates to each of four of them, interleaved key by key. */
    private static List<Envelope> orders() {
        List<Envelope> rows = new ArrayList<>();
        for (int id = 1; id <= 12; id++) {
            rows.add(Envelope.read(id, "orders", Map.of("id", id), null)
                    .withPosition(new ChainPosition(SourceOrder.snapshotRow(1), null)));
        }
        long seq = 0;
        for (int value = 1; value <= UPDATES; value++) {
            for (int id = 1; id <= KEYS; id++) {
                rows.add(Envelope.update(seq, "orders", Map.of("id", id), Map.of("id", id, "v", value), null)
                        .withPosition(new ChainPosition(new SourceOrder(1, seq), "o" + seq)));
                seq++;
            }
        }
        return rows;
    }

    /** Six rows of a table with no key. */
    private static List<Envelope> logs() {
        List<Envelope> rows = new ArrayList<>();
        for (long seq = 0; seq < 6; seq++) {
            rows.add(Envelope.insert(seq, "logs", Map.of("line", "l" + seq), null)
                    .withPosition(new ChainPosition(new SourceOrder(1, seq), "l" + seq)));
        }
        return rows;
    }

    /**
     * A source that emits its table's rows, then a bound covering them, then nothing - and never ends. The rows
     * are made where the source runs: a graph carries only what it can serialize.
     */
    private static ProcessorMetaSupplier endless(String table, byte axis) {
        return ProcessorMetaSupplier.forceTotalParallelismOne(
                ProcessorSupplier.of((SupplierEx<Processor>) () -> new EndlessSource(table, axis,
                        table.equals("orders") ? orders() : logs())));
    }

    private static ProcessorMetaSupplier endlessMoveRows(String table, byte axis) {
        return ProcessorMetaSupplier.forceTotalParallelismOne(
                ProcessorSupplier.of((SupplierEx<Processor>) () -> new EndlessSource(table, axis,
                        table.equals("orders") ? ordersWithKeyMoves() : customersWithKeyMoves())));
    }

    private static List<Envelope> ordersWithKeyMoves() {
        List<Envelope> rows = new ArrayList<>();
        for (int i = 1; i <= 12; i++) {
            rows.add(Envelope.read(i, "orders", Map.of("order_no", "S" + i), null)
                    .withPosition(new ChainPosition(SourceOrder.snapshotRow(1), null)));
        }
        rows.add(Envelope.insert(10, "orders", Map.of("order_no", "A", "v", 1), null)
                .withPosition(new ChainPosition(new SourceOrder(1, 0), "m0")));
        rows.add(Envelope.update(11, "orders", Map.of("order_no", "A", "v", 1), Map.of("order_no", "B", "v", 2), null)
                .withPosition(new ChainPosition(new SourceOrder(1, 1), "m1")));
        rows.add(Envelope.insert(12, "orders", Map.of("order_no", "A", "v", 3), null)
                .withPosition(new ChainPosition(new SourceOrder(1, 2), "m2")));
        rows.add(Envelope.update(13, "orders", Map.of("order_no", "B", "v", 2), Map.of("order_no", "C", "v", 4), null)
                .withPosition(new ChainPosition(new SourceOrder(1, 3), "m3")));
        rows.add(Envelope.delete(14, "orders", Map.of("order_no", "C", "v", 4), null)
                .withPosition(new ChainPosition(new SourceOrder(1, 4), "m4")));
        return rows;
    }

    private static List<Envelope> customersWithKeyMoves() {
        return List.of(
                Envelope.insert(20, "customers", Map.of("cust_no", "C1", "v", 1), null)
                        .withPosition(new ChainPosition(new SourceOrder(1, 0), "c0")),
                Envelope.update(21, "customers", Map.of("cust_no", "C1", "v", 1), Map.of("cust_no", "C2", "v", 2), null)
                        .withPosition(new ChainPosition(new SourceOrder(1, 1), "c1")));
    }

    private static final class UncoordinatedPreparingWriterFactory implements SupplierEx<SinkWriter>, PreparesTargets {

        private static final long serialVersionUID = 1L;

        @Override
        public SinkWriter getEx() {
            return new RecordingWriter();
        }

        @Override
        public void prepareTargets(HazelcastInstance coordinator) {
            // No external tables to prepare in this in-memory test.
        }

        @Override
        public boolean supportsParallelKeyMoves() {
            return true;
        }

        @Override
        public Map<String, io.tapstate.spi.sink.TargetKeyConstraints> prepareTargetConstraints(
                HazelcastInstance coordinator) {
            throw new AssertionError("uncoordinated unique sink must not invoke lane-router constraint coordination");
        }
    }

    private static final class MixedModePreparingWriterFactory implements SupplierEx<SinkWriter>, PreparesTargets {

        private static final long serialVersionUID = 1L;

        @Override
        public SinkWriter getEx() {
            return new RecordingWriter();
        }

        @Override
        public void prepareTargets(HazelcastInstance coordinator) {
            // No external tables to prepare in this in-memory test.
        }

        @Override
        public boolean supportsParallelKeyMoves() {
            return true;
        }

        @Override
        public Map<String, io.tapstate.spi.sink.TargetKeyConstraints> prepareTargetConstraints(
                HazelcastInstance coordinator,
                Map<String, java.util.function.Consumer<io.tapstate.spi.sink.TargetKeyConstraints>> selectedKeys) {
            var constraints = prepareTargetConstraints(coordinator);
            selectedKeys.forEach((stream, check) -> check.accept(
                    constraints.getOrDefault(stream, io.tapstate.spi.sink.TargetKeyConstraints.unknown())));
            return constraints;
        }

        @Override
        public Map<String, io.tapstate.spi.sink.TargetKeyConstraints> prepareTargetConstraints(
                HazelcastInstance coordinator) {
            return Map.of(
                    "orders", new io.tapstate.spi.sink.TargetKeyConstraints(
                            List.of(List.of("order_no")), true, false,
                            Map.of("order_no", io.tapstate.core.common.TapstateType.INT64), true),
                    "events", io.tapstate.spi.sink.TargetKeyConstraints.unknown());
        }
    }

    private static final class MixedUncoordinatedInferredWriterFactory implements SupplierEx<SinkWriter>, PreparesTargets {

        private static final long serialVersionUID = 1L;

        @Override
        public SinkWriter getEx() {
            return new RecordingWriter();
        }

        @Override
        public void prepareTargets(HazelcastInstance coordinator) {
            // No external tables to prepare in this in-memory test.
        }

        @Override
        public boolean supportsParallelKeyMoves() {
            return true;
        }

        @Override
        public Map<String, io.tapstate.spi.sink.TargetKeyConstraints> prepareTargetConstraints(
                HazelcastInstance coordinator,
                Map<String, java.util.function.Consumer<io.tapstate.spi.sink.TargetKeyConstraints>> selectedKeys) {
            var constraints = prepareTargetConstraints(coordinator);
            selectedKeys.forEach((stream, check) -> check.accept(
                    constraints.getOrDefault(stream, io.tapstate.spi.sink.TargetKeyConstraints.unknown())));
            return constraints;
        }

        @Override
        public Map<String, io.tapstate.spi.sink.TargetKeyConstraints> prepareTargetConstraints(
                HazelcastInstance coordinator) {
            return Map.of(
                    "orders", new io.tapstate.spi.sink.TargetKeyConstraints(
                            List.of(List.of("order_no")), true, false,
                            Map.of("order_no", io.tapstate.core.common.TapstateType.STRING), true),
                    "customers", new io.tapstate.spi.sink.TargetKeyConstraints(
                            List.of(List.of("id")), true, false,
                            Map.of("id", io.tapstate.core.common.TapstateType.INT64), true));
        }
    }

    private static final class VerifiedUncoordinatedWriterFactory implements SupplierEx<SinkWriter>, PreparesTargets {

        private static final long serialVersionUID = 1L;
        private final boolean hasUniqueIndexes;
        private final boolean deferredCreation;

        private VerifiedUncoordinatedWriterFactory(boolean hasUniqueIndexes, boolean deferredCreation) {
            this.hasUniqueIndexes = hasUniqueIndexes;
            this.deferredCreation = deferredCreation;
        }

        @Override
        public SinkWriter getEx() {
            return new RecordingWriter();
        }

        @Override
        public void prepareTargets(HazelcastInstance coordinator) {
            // No external tables to prepare in this in-memory test.
        }

        @Override
        public boolean supportsParallelKeyMoves() {
            return false;
        }

        @Override
        public boolean supportsSelectedKeyVerification() {
            return true;
        }

        @Override
        public boolean defersCreation(String stream) {
            return deferredCreation;
        }

        @Override
        public VerifiedPreparation verifyBeforePeerClear(
                HazelcastInstance coordinator,
                Map<String, java.util.function.Consumer<io.tapstate.spi.sink.TargetKeyConstraints>> selectedKeys) {
            var constraints = prepareTargetConstraints(coordinator);
            if (!deferredCreation) {
                selectedKeys.forEach((stream, check) -> check.accept(
                        constraints.getOrDefault(stream, io.tapstate.spi.sink.TargetKeyConstraints.unknown())));
            }
            return () -> constraints;
        }

        @Override
        public Map<String, io.tapstate.spi.sink.TargetKeyConstraints> prepareTargetConstraints(
                HazelcastInstance coordinator,
                Map<String, java.util.function.Consumer<io.tapstate.spi.sink.TargetKeyConstraints>> selectedKeys) {
            var constraints = prepareTargetConstraints(coordinator);
            if (!deferredCreation) {
                selectedKeys.forEach((stream, check) -> check.accept(
                        constraints.getOrDefault(stream, io.tapstate.spi.sink.TargetKeyConstraints.unknown())));
            }
            return constraints;
        }

        @Override
        public Map<String, io.tapstate.spi.sink.TargetKeyConstraints> prepareTargetConstraints(
                HazelcastInstance coordinator) {
            if (!hasUniqueIndexes) {
                return Map.of();
            }
            return Map.of(
                    "orders", new io.tapstate.spi.sink.TargetKeyConstraints(
                            List.of(List.of("order_no")), true, false,
                            Map.of("order_no", io.tapstate.core.common.TapstateType.STRING), true),
                    "customers", new io.tapstate.spi.sink.TargetKeyConstraints(
                            List.of(List.of("cust_no")), true, false,
                            Map.of("cust_no", io.tapstate.core.common.TapstateType.STRING), true));
        }
    }

    private static List<Envelope> inferredCustomerMoveRows() {
        return List.of(
                Envelope.insert(1, "customers", Map.of("id", 1L, "name", "alice"), null)
                        .withPosition(new ChainPosition(new SourceOrder(1, 0), "c0")),
                Envelope.update(2, "customers", Map.of("id", 1L, "name", "alice"),
                                Map.of("id", 2L, "name", "alice-moved"), null)
                        .withPosition(new ChainPosition(new SourceOrder(1, 1), "c1")),
                Envelope.insert(3, "customers", Map.of("id", 1L, "name", "alice-reused"), null)
                        .withPosition(new ChainPosition(new SourceOrder(1, 2), "c2")));
    }

    private static List<Envelope> nonUniqueMissingBeforeRows() {
        return List.of(
                Envelope.update(1, "orders", Map.of("id", 7), Map.of("id", 7, "tag", "new"), null)
                        .withPosition(new ChainPosition(new SourceOrder(1, 0), "u0")));
    }

    private static List<Envelope> mixedOrderRows() {
        return List.of(
                Envelope.insert(1, "orders", Map.of("order_no", 10L, "v", 1), null)
                        .withPosition(new ChainPosition(new SourceOrder(1, 0), "o0")),
                Envelope.update(2, "orders", Map.of("order_no", 10L, "v", 1), Map.of("order_no", 11L, "v", 2), null)
                        .withPosition(new ChainPosition(new SourceOrder(1, 1), "o1")));
    }

    private static List<Envelope> mixedEventRows() {
        return List.of(
                Envelope.update(1, "events", Map.of("id", 7), Map.of("id", 7, "tag", "new"), null)
                        .withPosition(new ChainPosition(new SourceOrder(1, 0), "e0")));
    }

    private static ProcessorMetaSupplier preflightingSource(
            String table, byte axis, SupplierEx<List<Envelope>> rows) {
        return ProcessorMetaSupplier.forceTotalParallelismOne(ProcessorSupplier.of(
                (SupplierEx<Processor>) () -> new PreflightingEndlessSource(table, axis, rows.get())));
    }

    private static final class PreflightingEndlessSource extends AbstractProcessor
            implements io.tapstate.core.event.SourceKeyMovePreflight {

        private final List<Envelope> rows;
        private final Watermark bound;
        private io.tapstate.core.event.SourceKeyMovePreflight.Check preflight;
        private int next;
        private boolean announced;

        PreflightingEndlessSource(String table, byte axis, List<Envelope> rows) {
            this.rows = rows;
            SourceOrder last = rows.get(rows.size() - 1).position().order();
            this.bound = new Watermark(FrontierOrders.pack(table, last), axis);
        }

        @Override
        public void withKeyMovePreflight(io.tapstate.core.event.SourceKeyMovePreflight.Check preflight) {
            this.preflight = preflight;
        }

        @Override
        public boolean complete() {
            while (next < rows.size()) {
                Envelope row = rows.get(next);
                if (preflight != null) {
                    preflight.validate(row);
                }
                if (!tryEmit(row)) {
                    return false;
                }
                next++;
            }
            if (!announced && tryEmit(bound)) {
                announced = true;
            }
            return false;
        }
    }

    private static final class EndlessSource extends AbstractProcessor {

        private final List<Envelope> rows;
        private final Watermark bound;
        private int next;
        private boolean announced;

        EndlessSource(String table, byte axis, List<Envelope> rows) {
            this.rows = rows;
            SourceOrder last = rows.get(rows.size() - 1).position().order();
            this.bound = new Watermark(FrontierOrders.pack(table, last), axis);
        }

        @Override
        public boolean complete() {
            while (next < rows.size()) {
                if (!tryEmit(rows.get(next))) {
                    return false;
                }
                next++;
            }
            if (!announced && tryEmit(bound)) {
                announced = true;
            }
            return false;
        }
    }

    /** A writer recording what it is handed under the order it was opened in; every write settles at once. */
    private static final class RecordingWriter implements SinkWriter {

        private final int serial = OPENED.getAndIncrement();

        @Override
        public CompletionStage<WriteResult> write(List<Envelope> records) {
            WRITTEN.computeIfAbsent(serial, ignored -> Collections.synchronizedList(new ArrayList<>()))
                    .addAll(records);
            return CompletableFuture.completedFuture(new WriteResult(records.size()));
        }

        @Override
        public void close() {
        }
    }

    /** Acks recording every run started through them and every table each named writer reports on. */
    private static final class RecordingAcks implements SinkAckFactory {

        private static final long serialVersionUID = 1L;

        @Override
        public SinkAck resolve(HazelcastInstance on) {
            return new Unnamed();
        }

        @Override
        public void beginRun(HazelcastInstance coordinator, Map<String, List<String>> writersByChain) {
            STARTED.add(Map.copyOf(writersByChain));
        }
    }

    private static final class Unnamed implements SinkAck {

        private static final long serialVersionUID = 1L;

        @Override
        public void advance(String chain, ChainPosition position) {
            throw new AssertionError("a writer of a native sink reported without its name");
        }

        @Override
        public SinkAck forWriter(String writerId) {
            return new Named(writerId);
        }
    }

    private static final class Named implements SinkAck {

        private static final long serialVersionUID = 1L;

        private final String writerId;

        Named(String writerId) {
            this.writerId = writerId;
        }

        @Override
        public void advance(String chain, ChainPosition position) {
            REPORTED.computeIfAbsent(writerId, ignored -> ConcurrentHashMap.newKeySet()).add(chain);
        }

        @Override
        public void bounded(String chain, SourceOrder through) {
            REPORTED.computeIfAbsent(writerId, ignored -> ConcurrentHashMap.newKeySet()).add(chain);
        }
    }
}
