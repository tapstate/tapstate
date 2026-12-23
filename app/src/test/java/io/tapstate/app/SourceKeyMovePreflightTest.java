package io.tapstate.app;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.hazelcast.config.Config;
import com.hazelcast.config.SerializerConfig;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.function.SupplierEx;
import com.hazelcast.instance.impl.HazelcastInstanceProxy;
import com.hazelcast.jet.Job;
import com.hazelcast.jet.core.DAG;
import com.hazelcast.jet.core.Processor;
import com.hazelcast.jet.core.ProcessorMetaSupplier;
import com.hazelcast.jet.core.Watermark;
import com.hazelcast.jet.impl.JetServiceBackend;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceKeyMovePreflight;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.lifecycle.NodeParallelism;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.ViewBlock;
import io.tapstate.runtime.engine.DagBindings;
import io.tapstate.runtime.engine.EnvelopeSerializer;
import io.tapstate.runtime.engine.ExecutionShape;
import io.tapstate.runtime.engine.FrontierBinding;
import io.tapstate.runtime.engine.FrontierOrders;
import io.tapstate.runtime.engine.PipelineDagBuilder;
import io.tapstate.runtime.engine.PreparesTargets;
import io.tapstate.runtime.engine.SinkAck;
import io.tapstate.runtime.engine.SinkTarget;
import io.tapstate.runtime.srs.SnapshotBuffer;
import io.tapstate.runtime.srs.SourceBoundStamp;
import io.tapstate.runtime.srs.SourceChangeGuard;
import io.tapstate.runtime.srs.SourcePlacement;
import io.tapstate.runtime.srs.SrsSourceProcessor;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.TargetKeyConstraints;
import io.tapstate.spi.sink.WriteResult;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelineKeyMoveWindows;
import io.tapstate.spi.store.SrsChainStore;
import io.tapstate.spi.store.SrsConsumerStore;
import io.tapstate.spi.store.SrsLogStore;
import io.tapstate.spi.store.SrsModelStore;
import io.tapstate.spi.store.SrsStoreViews;
import io.tapstate.spi.store.SrsStores;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class SourceKeyMovePreflightTest {
    private static HazelcastInstance first;
    private static HazelcastInstance second;
    private static final AtomicInteger WRITES = new AtomicInteger();
    private static final AtomicInteger WRITER_OPENS = new AtomicInteger();
    private static final AtomicInteger PREPARATIONS = new AtomicInteger();
    private static final AtomicInteger TRANSFORMS = new AtomicInteger();
    private static final AtomicInteger SECOND_TRANSFORMS = new AtomicInteger();
    private static final ConcurrentLinkedQueue<Envelope> TRANSFORMED_WRITES = new ConcurrentLinkedQueue<>();
    private static final ConcurrentLinkedQueue<PipelineKeyMoveWindows.Window> INTERVALS_AT_WRITE =
            new ConcurrentLinkedQueue<>();
    private static final Map<String, List<Envelope>> FILTERED_WRITES = new ConcurrentHashMap<>();
    private static AtomicReference<PipelineKeyMoveWindows.Window> currentInterval;
    private static CountDownLatch transformedWrite;
    private static CompletableFuture<Void> targetWrite;
    private static CompletableFuture<Void> filteredWritesDone;
    private static CompletableFuture<Void> expansionObserved;
    private static CompletableFuture<WriteResult> expansionAcknowledged;
    private static volatile NativeProjectionRun nativeProjection;

    @BeforeAll static void start() {
        String name = "source-preflight-" + UUID.randomUUID();
        first = Hazelcast.newHazelcastInstance(config(name));
        second = Hazelcast.newHazelcastInstance(config(name));
        assertThat(first.getCluster().getMembers()).hasSize(2);
    }

    private static void cancelAndAwaitTermination(Job job) throws Exception {
        var completion = job.getFuture();
        if (completion.isDone()) return;
        // Both members share the test probes. A late write must not signal the next case.
        job.cancel();
        completion.handle((result, failure) -> null).get(20, TimeUnit.SECONDS);
    }

    private static boolean executionStarted(HazelcastInstance member, long jobId) {
        var node = ((HazelcastInstanceProxy) member).getOriginal().node.getNodeEngine();
        JetServiceBackend jet = node.getService(JetServiceBackend.SERVICE_NAME);
        return jet.getJobExecutionService().getExecutionContexts().stream().anyMatch(context -> {
            if (context.jobId() != jobId) return false;
            var execution = context.getExecutionFuture();
            return execution != null && !execution.isDone();
        });
    }

    @AfterAll static void stop() {
        if (second != null) second.shutdown();
        if (first != null) first.shutdown();
    }

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true"})
    void aRejectedRouteNeverArmsAnIntervalOrPoisonsTheNextExecution(boolean directSink, boolean serialMap) {
        var fixture = new Fixture();
        var pending = fixture.pending;
        WRITES.set(0);
        PREPARATIONS.set(0);
        String expected = directSink ? "TS0440017" : "TS0440013";
        var checks = new SoftAssertions();
        for (int attempt = 0; attempt < 2; attempt++) {
            var rows = new ArrayList<Envelope>();
            var original = Map.<String, Object>of("id", 1, "owner", "first");
            if (!serialMap) {
                // A rejected row must prevent admission of earlier candidates from the same source batch.
                rows.add(Envelope.update(1, "orders", original, Map.of("id", 1, "owner", "second"), null)
                        .withPosition(new ChainPosition(new SourceOrder(1, 1), null)));
            }
            rows.add(Envelope.update(2, "orders", original, Map.of("id", 2, "owner", "first"), null)
                    .withPosition(new ChainPosition(new SourceOrder(1, 2), null)));
            var source = fixture.source(List.of("id", "owner"), rows);
            var pipeline = pipeline(directSink);
            var bindings = new DagBindings(key -> source,
                    step -> () -> row -> List.of(row), element -> new TargetFactory(),
                    ref -> List.of(((FromRef.Literal) ref).ref()));
            DAG dag = PipelineDagBuilder.build(pipeline, bindings, null, null, shape(directSink, serialMap));
            var job = first.getJet().newJob(dag);
            checks.assertThatThrownBy(() -> job.getFuture().get(20, TimeUnit.SECONDS)).hasStackTraceContaining(expected);
            checks.assertThat(WRITES.get()).as("nothing in this source batch may reach a target").isZero();
            checks.assertThat(pending.get()).as("a routing rejection must leave no ambiguous recovery interval").isNull();
        }
        checks.assertThat(PREPARATIONS.get()).isEqualTo(directSink ? 2 : 0);
        checks.assertAll();
    }

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true"})
    void aSerialMapChecksEveryActualOutputOnceBeforeAdmittingTheOriginalPosition(
            boolean rejectedOutput, boolean multipleTargets)
            throws Exception {
        var fixture = new Fixture();
        TRANSFORMS.set(0);
        SECOND_TRANSFORMS.set(0);
        TRANSFORMED_WRITES.clear();
        INTERVALS_AT_WRITE.clear();
        int expectedWrites = (multipleTargets ? 2 : 1) * 2;
        transformedWrite = new CountDownLatch(expectedWrites);
        var originalPosition = new ChainPosition(new SourceOrder(1, 7), null);
        var rows = new ArrayList<Envelope>();
        rows.add(Envelope.update(7, "orders", Map.of("id", 1), Map.of("id", 2), null)
                .withPosition(originalPosition));
        if (!rejectedOutput) {
            rows.add(Envelope.update(8, "orders", Map.of("id", 2), Map.of("id", 2), null)
                    .withPosition(new ChainPosition(new SourceOrder(1, 8), null)));
        }
        var source = fixture.source(List.of("id"), rows);
        var mapped = new TransformBody.MapProjection(Map.of("id", FieldRule.literal(9)));
        var targets = multipleTargets
                ? List.of(new SyncElement("s", "target", null, null, null),
                        new SyncElement("other", "target", null, null, null))
                : List.of(new SyncElement("s", "target", null, null, null));
        var pipeline = new PipelineResource("flow", null, List.of(SourceRef.bare("input")),
                List.of(Step.inline("map", FromClause.list(FromRef.literal("input")), mapped, null),
                        Step.inline("second", FromClause.list(FromRef.literal("map")), mapped, null)), null,
                new ServeBlock.Inline(null, FromClause.list(FromRef.literal("second")),
                        targets, null, null), null, null);
        var bindings = new DagBindings(key -> source, step -> {
            if (step.id().equals("second")) return () -> event -> {
                SECOND_TRANSFORMS.incrementAndGet();
                return List.of(event);
            };
            return () -> event -> {
                TRANSFORMS.incrementAndGet();
                var stable = Envelope.update(event.ts(), event.src(), Map.of("id", 9), Map.of("id", 9), null);
                return rejectedOutput ? List.of(stable, event) : List.of(stable);
            };
        }, element -> new ObservingTargetFactory(), ref -> List.of(((FromRef.Literal) ref).ref()));
        var job = first.getJet().newJob(PipelineDagBuilder.build(pipeline, bindings, null, null, shape(false, true)));
        try {
            if (rejectedOutput) {
                assertThatThrownBy(() -> job.getFuture().get(20, TimeUnit.SECONDS))
                        .hasStackTraceContaining("TS0440013");
                assertThat(currentInterval.get()).isNull();
                assertThat(TRANSFORMED_WRITES).isEmpty();
            } else {
                assertThat(transformedWrite.await(20, TimeUnit.SECONDS)).as("the mapped row must reach its writer").isTrue();
                assertThat(TRANSFORMED_WRITES).hasSize(expectedWrites).allSatisfy(row -> {
                    assertThat(row.before()).containsEntry("id", 9);
                    assertThat(row.after()).containsEntry("id", 9);
                    assertThat(row.position().order()).isIn(new SourceOrder(1, 7), new SourceOrder(1, 8));
                });
                assertThat(TRANSFORMED_WRITES).filteredOn(row -> row.position().equals(originalPosition))
                        .hasSize(multipleTargets ? 2 : 1);
                assertThat(INTERVALS_AT_WRITE).isNotEmpty().allSatisfy(window -> {
                    assertThat(window.scope()).isEqualTo(fixture.scope);
                    assertThat(window.ranges()).containsValue(new PipelineKeyMoveWindows.Range(1, 7, 7));
                });
            }
            assertThat(TRANSFORMS.get()).as("each source row passes the first Map once")
                    .isEqualTo(rejectedOutput ? 1 : 2);
            assertThat(SECOND_TRANSFORMS.get()).as("each actual first-Map output passes the second Map once")
                    .isEqualTo(2);
        } finally {
            cancelAndAwaitTermination(job);
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false,true,false", "true,false,true,false", "false,true,true,false",
            "true,true,true,false", "false,true,false,false", "false,true,true,true", "false,false,true,true",
            "false,true,false,true"})
    void aRealMapProjectsBothImagesBeforeTheOriginalSourceIntervalCanBeArmed(
            boolean computed, boolean missingOldField, boolean explicitKey, boolean singleWriter) throws Exception {
        var fixture = new Fixture();
        TRANSFORMS.set(0);
        TRANSFORMED_WRITES.clear();
        INTERVALS_AT_WRITE.clear();
        transformedWrite = new CountDownLatch(1);
        var position = new ChainPosition(new SourceOrder(1, 7), null);
        var before = missingOldField
                ? Map.<String, Object>of("version", 1L, "tenant", "A")
                : Map.<String, Object>of("version", 1L, "id", 10L, "tenant", "A");
        var after = Map.<String, Object>of("version", 2L, "id", 10L, "tenant", "A");
        var input = Envelope.update(7, "orders", before, after, null).withPosition(position);
        var projection = new TransformBody.MapProjection(Map.of("external_id", computed
                ? FieldRule.computed("after.id + 100") : FieldRule.rename("id")));
        var step = Step.inline("map", FromClause.list(FromRef.literal("input")), projection, null);
        var pipeline = new PipelineResource("flow", null, List.of(SourceRef.bare("input")),
                List.of(step), null, new ServeBlock.Inline(null, FromClause.list(FromRef.literal("map")),
                        List.of(new SyncElement("s", "target", null, null, null)), null, null), null, null);
        var source = fixture.source(List.of("version"), List.of(input));
        var bindings = new DagBindings(key -> source, current -> {
            var factory = StoreBackedDagSource.transformPort(current, List.of());
            return () -> {
                var port = factory.get();
                return event -> {
                    TRANSFORMS.incrementAndGet();
                    return port.transform(event);
                };
            };
        }, element -> new ObservingTargetFactory(), ref -> List.of(((FromRef.Literal) ref).ref()));
        var prior = shape(false, true);
        var nodes = singleWriter ? Map.of("map", prior.nodes().get("map")) : prior.nodes();
        var shape = new ExecutionShape(2, nodes, Map.of(), Map.of("serve.s", Map.of(
                "orders", new SinkTarget("orders", List.of("tenant", "external_id"), explicitKey))));
        var job = first.getJet().newJob(PipelineDagBuilder.build(pipeline, bindings, null, null, shape));
        try {
            if (missingOldField && explicitKey) {
                assertThatThrownBy(() -> job.getFuture().get(20, TimeUnit.SECONDS))
                        .hasStackTraceContaining("TS0440012").hasStackTraceContaining("id");
                assertThat(fixture.pending.get()).as("an incomplete old output cannot arm recovery").isNull();
                assertThat(TRANSFORMED_WRITES).isEmpty();
            } else {
                assertThat(transformedWrite.await(20, TimeUnit.SECONDS)).isTrue();
                assertThat(TRANSFORMED_WRITES).singleElement().satisfies(row -> {
                    assertThat(row.before()).containsEntry("version", 1L).containsEntry("tenant", "A");
                    if (missingOldField) {
                        assertThat(row.before()).doesNotContainKey("external_id");
                    } else {
                        assertThat(row.before()).containsEntry("external_id", computed ? 110L : 10L);
                    }
                    assertThat(row.after()).containsEntry("external_id", computed ? 110L : 10L)
                            .containsEntry("version", 2L).containsEntry("tenant", "A");
                    assertThat(row.position()).isEqualTo(position);
                });
                assertThat(INTERVALS_AT_WRITE).hasSize(1);
            }
            assertThat(TRANSFORMS.get()).as("complete inputs reuse the Map result and incomplete images stop before it")
                    .isEqualTo(missingOldField && explicitKey ? 0 : 1);
        } finally {
            cancelAndAwaitTermination(job);
        }
    }

    @ParameterizedTest
    @CsvSource({"false,true,true,false", "false,true,false,false", "false,false,true,false", "false,true,true,true",
            "true,true,true,false", "true,true,false,false", "true,true,true,true"})
    void aMapCanMoveTheSelectedKeyWhileTheSourceKeyStaysUnchanged(
            boolean parallel, boolean explicitKey, boolean moves, boolean missingOldField) throws Exception {
        var fixture = new Fixture();
        TRANSFORMS.set(0);
        TRANSFORMED_WRITES.clear();
        INTERVALS_AT_WRITE.clear();
        transformedWrite = new CountDownLatch(2);
        var position = new ChainPosition(new SourceOrder(1, 7), "p7");
        var before = missingOldField ? Map.<String, Object>of("id", 1L, "tenant", "A")
                : Map.<String, Object>of("id", 1L, "tenant", "A", "order_no", 10L);
        var after = Map.<String, Object>of("id", 1L, "tenant", "A", "order_no", moves ? 11L : -10L);
        var source = fixture.source(List.of("id"), List.of(Envelope.update(7, "orders", before, after, null)
                .withPosition(position)));
        var projection = new TransformBody.MapProjection(Map.of("external_id", missingOldField
                ? FieldRule.computed("has(after.order_no) ? after.order_no : 0")
                : FieldRule.computed("after.order_no < 0 ? -after.order_no : after.order_no")));
        var map = Step.inline("map", FromClause.list(FromRef.literal("input")), projection, null);
        var pipeline = new PipelineResource("flow", null, List.of(SourceRef.bare("input")), List.of(map), null,
                new ServeBlock.Inline(null, FromClause.list(FromRef.literal("map")),
                        List.of(new SyncElement("legacy", "target", null, null, null),
                                new SyncElement("selected", "other_target", null, null, null)), null, null), null, null);
        var bindings = new DagBindings(key -> source, step -> {
            var factory = StoreBackedDagSource.transformPort(step, List.of());
            return () -> {
                var port = factory.get();
                return event -> {
                    TRANSFORMS.incrementAndGet();
                    return port.transform(event);
                };
            };
        }, element -> new ObservingTargetFactory(false), ref -> List.of(((FromRef.Literal) ref).ref()));
        String sink = "serve.selected";
        var width = new NodeParallelism(sink, 2, NodeParallelism.Origin.EXPLICIT,
                NodeParallelism.Scope.NATIVE, 2, 1, 2, List.of());
        var shape = new ExecutionShape(2, parallel ? Map.of(sink, width) : Map.of(), Map.of(), Map.of(sink, Map.of(
                "orders", new SinkTarget("orders", List.of("tenant", "external_id"), explicitKey))));
        var job = first.getJet().newJob(PipelineDagBuilder.build(pipeline, bindings, null,
                new FrontierBinding(Map.of("input", "orders")), shape));
        try {
            if (missingOldField) {
                assertThatThrownBy(() -> job.getFuture().get(20, TimeUnit.SECONDS))
                        .hasStackTraceContaining("TS0440012").hasStackTraceContaining("order_no");
                assertThat(TRANSFORMED_WRITES).isEmpty();
                assertThat(fixture.pending.get()).isNull();
            } else {
                if (!transformedWrite.await(20, TimeUnit.SECONDS)) job.getFuture().get(1, TimeUnit.SECONDS);
                assertThat(TRANSFORMED_WRITES).hasSize(2).allSatisfy(row -> {
                    assertThat(row.before()).containsEntry("id", 1L).containsEntry("external_id", 10L);
                    assertThat(row.after()).containsEntry("id", 1L).containsEntry("external_id", moves ? 11L : 10L);
                    assertThat(row.position()).isEqualTo(position);
                });
                int protectedWrites = explicitKey && moves ? 2 : 0;
                assertThat(INTERVALS_AT_WRITE).hasSize(protectedWrites).allSatisfy(window ->
                        assertThat(window.ranges()).containsValue(new PipelineKeyMoveWindows.Range(1, 7, 7)));
            }
            assertThat(TRANSFORMS.get()).as("complete inputs reuse one evaluation and incomplete images stop before it")
                    .isEqualTo(missingOldField ? 0 : 1);
        } finally {
            cancelAndAwaitTermination(job);
        }
    }

    @ParameterizedTest
    @CsvSource({"false,none", "true,none", "false,rename", "false,computed"})
    void validatesAMapBranchWhenTheSourceAlsoFeedsADirectTarget(boolean nativeWriter, String missingOldField) throws Exception {
        var fixture = new Fixture();
        TRANSFORMED_WRITES.clear();
        INTERVALS_AT_WRITE.clear();
        targetWrite = new CompletableFuture<>();
        transformedWrite = new CountDownLatch(2);
        boolean complete = missingOldField.equals("none");
        var before = complete ? Map.<String, Object>of("id", 1L, "tenant", "A", "order_no", 10L)
                : Map.<String, Object>of("id", 1L, "tenant", "A");
        var after = Map.<String, Object>of("id", 1L, "tenant", "A", "order_no", 11L);
        var position = new ChainPosition(new SourceOrder(1, 7), "p7");
        var source = fixture.source(List.of("id"), List.of(Envelope.update(7, "orders", before, after, null)
                .withPosition(position)));
        var rule = missingOldField.equals("computed")
                ? FieldRule.computed("has(after.order_no) ? after.order_no : 0") : FieldRule.rename("order_no");
        var map = Step.inline("map", FromClause.list(FromRef.literal("input")),
                new TransformBody.MapProjection(Map.of("external_id", rule)), null);
        var pipeline = new PipelineResource("flow", null, List.of(SourceRef.bare("input")), List.of(map),
                new ViewBlock.Inline("legacy", FromRef.literal("input"), "id", null),
                new ServeBlock.Inline(null, FromClause.list(FromRef.literal("map")),
                        List.of(new SyncElement("s", "target", null, null, null)), null, null), null, null);
        var bindings = new DagBindings(key -> source, step -> StoreBackedDagSource.transformPort(step, List.of()),
                element -> new ObservingTargetFactory(false, true), ref -> List.of(((FromRef.Literal) ref).ref()),
                List::of, view -> new ObservingTargetFactory(false, true), null, null, null);
        String sink = "serve.s";
        var nodes = nativeWriter ? Map.of(sink, new NodeParallelism(sink, 4, NodeParallelism.Origin.EXPLICIT,
                NodeParallelism.Scope.NATIVE, 2, 2, 4, List.of())) : Map.<String, NodeParallelism>of();
        var shape = new ExecutionShape(2, nodes, Map.of(), Map.of(sink, Map.of(
                "orders", new SinkTarget("orders", List.of("tenant", "external_id"), true))));
        var job = first.getJet().newJob(PipelineDagBuilder.build(pipeline, bindings, null,
                new FrontierBinding(Map.of("input", "orders")), shape));
        try {
            var outcome = CompletableFuture.anyOf(job.getFuture(), targetWrite);
            if (!complete) {
                assertThatThrownBy(() -> outcome.get(20, TimeUnit.SECONDS))
                        .hasStackTraceContaining("TS0440012").hasStackTraceContaining("order_no");
                assertThat(TRANSFORMED_WRITES).isEmpty();
                assertThat(fixture.pending.get()).isNull();
                return;
            }
            outcome.get(20, TimeUnit.SECONDS);
            if (!transformedWrite.await(5, TimeUnit.SECONDS)) job.getFuture().get(1, TimeUnit.SECONDS);
            assertThat(TRANSFORMED_WRITES).hasSize(2).allSatisfy(row -> assertThat(row.position()).isEqualTo(position));
            assertThat(INTERVALS_AT_WRITE).hasSize(2).allSatisfy(window ->
                    assertThat(window.ranges()).containsValue(new PipelineKeyMoveWindows.Range(1, 7, 7)));
            assertThat(TRANSFORMED_WRITES).filteredOn(row -> row.after().containsKey("external_id")).singleElement()
                    .satisfies(row -> {
                        assertThat(row.before()).containsEntry("external_id", 10L);
                        assertThat(row.after()).containsEntry("external_id", 11L);
                    });
            assertThat(TRANSFORMED_WRITES).filteredOn(row -> !row.after().containsKey("external_id")).singleElement()
                    .satisfies(row -> assertThat(row.after()).containsEntry("order_no", 11L));
        } finally {
            cancelAndAwaitTermination(job);
        }
    }

    @ParameterizedTest
    @CsvSource({"serial,false", "forked,false", "filtered,false", "serial,true", "forked,true", "filtered,true"})
    void aComputedSecondaryUniqueValueRequiresItsEarlierSourceField(String path, boolean complete) throws Exception {
        var fixture = new Fixture();
        var run = new NativeProjectionRun();
        nativeProjection = run;
        TRANSFORMED_WRITES.clear();
        INTERVALS_AT_WRITE.clear();
        targetWrite = new CompletableFuture<>();
        transformedWrite = new CountDownLatch(1);

        var before = new java.util.LinkedHashMap<String, Object>(Map.of("id", 1L, "tenant", "A",
                "external_id", 10L, "visible", true));
        var after = new java.util.LinkedHashMap<>(before);
        if (complete) before.put("raw_email", "old");
        after.put("raw_email", "new");
        var frontier = new FrontierBinding(Map.of("input", "orders"));
        byte axis = frontier.axes().axisOf("orders");
        var source = fixture.source(List.of("id"), List.of(nativeUpdate(1, before, after)),
                order -> new Watermark(FrontierOrders.pack("orders", order), axis));
        var steps = new ArrayList<Step>();
        String renameInput = "input";
        if (path.equals("filtered")) {
            steps.add(Step.inline("filter", FromClause.list(FromRef.literal("input")),
                    new TransformBody.Filter("after.visible == true"), null));
            renameInput = "filter";
        }
        steps.add(Step.inline("rename", FromClause.list(FromRef.literal(renameInput)),
                new TransformBody.MapProjection(Map.of("input_email", FieldRule.rename("raw_email"))), null));
        steps.add(Step.inline("map", FromClause.list(FromRef.literal("rename")), new TransformBody.MapProjection(Map.of(
                "email", FieldRule.computed("has(after.input_email) ? after.input_email : 'guessed'"))), null));
        var view = path.equals("forked") ? new ViewBlock.Inline("legacy", FromRef.literal("input"), "id", null) : null;
        var pipeline = new PipelineResource("flow", null, List.of(SourceRef.bare("input")), steps, view,
                new ServeBlock.Inline(null, FromClause.list(FromRef.literal("map")),
                        List.of(new SyncElement("s", "target", null, null, null)), null, null), null, null);
        var bindings = new DagBindings(key -> source, step -> StoreBackedDagSource.transformPort(step, List.of()),
                element -> new NativeFilterTargetFactory(), ref -> List.of(((FromRef.Literal) ref).ref()),
                List::of, ignored -> new ObservingTargetFactory(false, true), null, null, null);
        String sink = "serve.s";
        var width = new NodeParallelism(sink, 4, NodeParallelism.Origin.EXPLICIT,
                NodeParallelism.Scope.NATIVE, 2, 2, 4, List.of());
        var shape = new ExecutionShape(2, Map.of(sink, width), Map.of(), Map.of(sink, Map.of(
                "orders", new SinkTarget("orders", List.of("tenant", "external_id"), true))));
        var job = first.getJet().newJob(PipelineDagBuilder.build(pipeline, bindings, ignored -> new NativeFilterAck(""),
                frontier, shape));
        try {
            var outcome = CompletableFuture.anyOf(job.getFuture(), run.moving, targetWrite);
            if (!complete) {
                assertThatThrownBy(() -> outcome.get(20, TimeUnit.SECONDS))
                        .hasStackTraceContaining("TS0440012").hasStackTraceContaining("raw_email");
                assertThat(run.writes).isEmpty();
                assertThat(TRANSFORMED_WRITES).isEmpty();
                assertThat(fixture.pending.get()).isNull();
                return;
            }
            CompletableFuture.anyOf(job.getFuture(), run.moving).get(20, TimeUnit.SECONDS);
            assertThat(run.writes).singleElement().satisfies(row -> {
                assertThat(row.before()).containsEntry("email", "old");
                assertThat(row.after()).containsEntry("email", "new");
                assertThat(row.position().token()).isEqualTo("p1");
            });
            assertThat(fixture.pending.get().ranges()).containsValue(new PipelineKeyMoveWindows.Range(1, 1, 1));
            run.receipt.complete(new WriteResult(1, 1));
        } finally {
            cancelAndAwaitTermination(job);
        }
    }

    @ParameterizedTest
    @CsvSource({"serial,match,time", "forked,match,operation", "filtered,match,before",
            "serial,match,schema", "serial,secondary,time", "serial,payload,time",
            "serial,match,clock", "forked,match,calendar", "serial,match,whole-row",
            "forked,match,time-with-clock-payload", "serial,payload,clock",
            "filtered,match,clock", "filtered,secondary,clock", "filtered,payload,clock"})
    void aComputedOldKeyRequiresItsOriginalInputs(String path, String use, String dependency) throws Exception {
        var fixture = new Fixture();
        WRITES.set(0);
        targetWrite = new CompletableFuture<>();
        var before = Map.<String, Object>of("id", 1L, "tenant", "A", "external_id", 10L, "order_no", 10L,
                "visible", true, "email", "same");
        var after = new java.util.LinkedHashMap<>(before);
        after.put("order_no", 11L);
        var frontier = new FrontierBinding(Map.of("input", "orders"));
        byte axis = frontier.axes().axisOf("orders");
        var source = fixture.source(List.of("id"), List.of(nativeUpdate(1, before, after)),
                order -> new Watermark(FrontierOrders.pack("orders", order), axis));
        String field = switch (use) {
            case "match" -> "external_id";
            case "secondary" -> "email";
            default -> "audit";
        };
        String expression = switch (dependency) {
            case "time" -> use.equals("secondary") ? "string(ts)" : "ts";
            case "operation" -> "op == 'u' ? 11 : 10";
            case "before" -> "before.order_no";
            case "schema" -> "has(schema.revision) ? 11 : 10";
            case "clock" -> "now().getFullYear()";
            case "calendar" -> "today('UTC') > today('UTC').addDays(-1) ? 11 : 10";
            case "whole-row" -> "size(after)";
            case "time-with-clock-payload" -> "ts";
            default -> throw new IllegalArgumentException(dependency);
        };
        var steps = new ArrayList<Step>();
        String input = "input";
        if (path.equals("filtered")) {
            steps.add(Step.inline("visible", FromClause.list(FromRef.literal(input)),
                    new TransformBody.Filter("after.visible == true"), null));
            input = "visible";
        }
        var fields = new java.util.LinkedHashMap<String, FieldRule>();
        fields.put("derived", FieldRule.computed(expression));
        if (dependency.equals("time-with-clock-payload")) fields.put("audit", FieldRule.computed("now()"));
        steps.add(Step.inline("computed", FromClause.list(FromRef.literal(input)),
                new TransformBody.MapProjection(fields), null));
        steps.add(Step.inline("rename", FromClause.list(FromRef.literal("computed")),
                new TransformBody.MapProjection(Map.of(field, FieldRule.rename("derived"))), null));
        var view = path.equals("forked") ? new ViewBlock.Inline("legacy", FromRef.literal("input"), "id", null) : null;
        var pipeline = new PipelineResource("flow", null, List.of(SourceRef.bare("input")), steps, view,
                new ServeBlock.Inline(null, FromClause.list(FromRef.literal("rename")),
                        List.of(new SyncElement("s", "target", null, null, null)), null, null), null, null);
        var match = List.of("tenant", "external_id");
        var constraints = new TargetKeyConstraints(List.of(match, List.of("email")), true, false,
                Map.of("tenant", TapstateType.STRING, "external_id", TapstateType.INT64, "email", TapstateType.STRING), true);
        var bindings = new DagBindings(key -> source, step -> StoreBackedDagSource.transformPort(step, List.of()),
                element -> new TargetFactory(constraints, true), ref -> List.of(((FromRef.Literal) ref).ref()),
                List::of, ignored -> new TargetFactory(constraints, true), null, null, null);
        String sink = "serve.s";
        var width = new NodeParallelism(sink, 4, NodeParallelism.Origin.EXPLICIT,
                NodeParallelism.Scope.NATIVE, 2, 2, 4, List.of());
        boolean nativeWriter = !path.equals("serial") || !use.equals("match");
        var shape = new ExecutionShape(2, nativeWriter ? Map.of(sink, width) : Map.of(), Map.of(), Map.of(sink,
                Map.of("orders", new SinkTarget("orders", match, true))));
        var job = first.getJet().newJob(PipelineDagBuilder.build(pipeline, bindings, null, frontier, shape));
        try {
            var outcome = CompletableFuture.anyOf(job.getFuture(), targetWrite);
            if (use.equals("payload")) {
                outcome.get(20, TimeUnit.SECONDS);
                assertThat(WRITES).hasValue(1);
            } else {
                assertThatThrownBy(() -> outcome.get(20, TimeUnit.SECONDS))
                        .hasStackTraceContaining("TS0440012").hasStackTraceContaining(sink).hasStackTraceContaining("derived");
                assertThat(WRITES).hasValue(0);
            }
            assertThat(fixture.pending.get()).isNull();
        } finally {
            cancelAndAwaitTermination(job);
        }
    }

    @ParameterizedTest
    @CsvSource({"false,true,false,true", "true,true,false,true", "false,false,false,true",
            "true,false,true,true", "true,true,true,true", "true,true,true,false"})
    void verifiesAllSelectedSinksBeforeAPeerClears(boolean nativeWriters, boolean selectFirst, boolean validSecond, boolean clear)
            throws Exception {
        var fixture = new Fixture();
        var source = fixture.source(List.of("id"), List.of());
        var elements = List.of(new SyncElement("first", "a", null, null, null),
                new SyncElement("second", "b", null, null, null));
        var pipeline = new PipelineResource("flow", null, List.of(SourceRef.bare("input")), null, null,
                new ServeBlock.Inline(null, FromClause.list(FromRef.literal("input")), elements, null, null), null, null);
        var widths = new java.util.HashMap<String,NodeParallelism>();
        var streams = new java.util.HashMap<String,Map<String,SinkTarget>>();
        for (var sync : elements) {
            var node = "serve." + sync.id();
            if (nativeWriters) widths.put(node, new NodeParallelism(node, 2, NodeParallelism.Origin.EXPLICIT,
                    NodeParallelism.Scope.NATIVE, 2, 1, 2, List.of()));
            boolean explicit = selectFirst || sync.id().equals("second");
            if (nativeWriters || explicit) streams.put(node, Map.of("orders", new SinkTarget(sync.id(), List.of("id"), explicit)));
        }
        var bindings = new DagBindings(key -> source, step -> () -> row -> List.of(row),
                sync -> new ClearingFactory(sync.id(), validSecond, clear), ref -> List.of(((FromRef.Literal) ref).ref()));
        var dag = PipelineDagBuilder.build(pipeline, bindings, null, null, new ExecutionShape(2, widths, Map.of(), streams));
        VERIFIED_SINKS.clear();
        CLEARED_SINKS.clear();
        bothPrepared = new CompletableFuture<>();
        var job = first.getJet().newJob(dag);
        try {
            var outcome = CompletableFuture.anyOf(job.getFuture(), bothPrepared);
            if (validSecond) {
                outcome.get(20, TimeUnit.SECONDS);
                assertThat(CLEARED_SINKS).containsExactlyInAnyOrder("first","second");
            } else {
                assertThatThrownBy(() -> outcome.get(20, TimeUnit.SECONDS)).hasStackTraceContaining("TS0440017");
                assertThat(CLEARED_SINKS).isEmpty();
            }
            if (clear) assertThat(VERIFIED_SINKS).containsExactlyElementsOf(selectFirst ? List.of("first", "second") : List.of("second"));
            else assertThat(VERIFIED_SINKS).isEmpty();
        } finally {
            cancelAndAwaitTermination(job);
        }
    }

    private static final ConcurrentLinkedQueue<String> VERIFIED_SINKS = new ConcurrentLinkedQueue<>();
    private static final ConcurrentLinkedQueue<String> CLEARED_SINKS = new ConcurrentLinkedQueue<>();
    private static CompletableFuture<Void> bothPrepared;

    private record ClearingFactory(String name, boolean validSecond, boolean clear) implements SupplierEx<SinkWriter>, FixtureTargetConstraints {
        @Override public boolean mayClearTargets() { return clear; }
        @Override public boolean supportsParallelKeyMoves() { return true; }

        private Map<String, TargetKeyConstraints> evidence() {
            return Map.of("orders", validSecond || name.equals("first")
                    ? new TargetKeyConstraints(List.of(List.of("id")), true, false, Map.of("id", TapstateType.INT64), true)
                    : TargetKeyConstraints.unknown());
        }

        @Override public VerifiedPreparation verifyBeforePeerClear(
                HazelcastInstance coordinator, Map<String,java.util.function.Consumer<TargetKeyConstraints>> checks) {
            VERIFIED_SINKS.add(name);
            var observed = evidence();
            checks.forEach((stream, check) -> check.accept(observed.get(stream)));
            return () -> prepareTargetConstraints(coordinator);
        }

        @Override public void prepareTargets(HazelcastInstance coordinator) {
            CLEARED_SINKS.add(name);
            if (CLEARED_SINKS.size() == 2) bothPrepared.complete(null);
        }

        @Override public Map<String, TargetKeyConstraints> prepareTargetConstraints(HazelcastInstance coordinator) {
            prepareTargets(coordinator);
            return evidence();
        }

        @Override public SinkWriter getEx() { return mock(SinkWriter.class); }
    }

    @ParameterizedTest
    @CsvSource({"true,false,true", "true,true,true", "true,true,false", "false,false,false"})
    void aSingleWriterRequiresTargetUniquenessOnlyForExplicitMatchFields(
            boolean explicitKey, boolean compatibleIndex, boolean tableWide) throws Exception {
        var fixture = new Fixture();
        WRITER_OPENS.set(0);
        WRITES.set(0);
        PREPARATIONS.set(0);
        targetWrite = new CompletableFuture<>();
        var before = Map.<String, Object>of("tenant", "A", "id", 10L, "value", "old");
        var after = Map.<String, Object>of("tenant", "A", "id", 10L, "value", "new");
        var row = Envelope.update(7, "orders", before, after, null)
                .withPosition(new ChainPosition(new SourceOrder(1, 7), null));
        var source = fixture.source(List.of("id"), List.of(row));
        var key = List.of("tenant", "id");
        var index = compatibleIndex ? List.of("id", "tenant") : List.of("id");
        var constraints = new TargetKeyConstraints(List.of(index), true, false,
                Map.of("tenant", TapstateType.STRING, "id", TapstateType.INT64), tableWide);
        var bindings = new DagBindings(keyName -> source,
                step -> () -> original -> List.of(original), element -> new TargetFactory(constraints, true),
                ref -> List.of(((FromRef.Literal) ref).ref()));
        var shape = new ExecutionShape(2, Map.of(), Map.of(), Map.of("serve.s", Map.of(
                "orders", new SinkTarget("orders", key, explicitKey))));
        var job = first.getJet().newJob(PipelineDagBuilder.build(pipeline(true), bindings, null, null, shape));
        try {
            var outcome = CompletableFuture.anyOf(job.getFuture(), targetWrite);
            if (explicitKey && (!compatibleIndex || !tableWide)) {
                assertThatThrownBy(() -> outcome.get(20, TimeUnit.SECONDS)).hasStackTraceContaining("TS0440017");
                assertThat(WRITER_OPENS.get()).isZero();
                assertThat(WRITES.get()).isZero();
                assertThat(fixture.pending.get()).isNull();
            } else {
                outcome.get(20, TimeUnit.SECONDS);
                assertThat(WRITER_OPENS.get()).isEqualTo(1);
                assertThat(WRITES.get()).isEqualTo(1);
            }
            assertThat(PREPARATIONS.get()).isEqualTo(explicitKey ? 1 : 0);
        } finally {
            cancelAndAwaitTermination(job);
        }
    }

    @ParameterizedTest
    @CsvSource({"false,true,external_id", "true,true,external_id", "true,true,secondary",
            "false,true,payload", "true,true,payload", "true,false,external_id"})
    void aSelectedKeyNeedsItsNativeValueRepresentation(boolean parallel, boolean explicit, String field) throws Exception {
        String text = "0123456789abcdef12345678";
        var objectId = new ConvertedValue(text, "OBJECT_ID", "TapStringValue", null, null);
        verifyTargetKeyRepresentation(parallel, explicit, field, Op.UPDATE, objectId, text, explicit && !field.equals("payload"));
    }

    @ParameterizedTest
    @CsvSource({"false,true,external_id,UPDATE,high,true", "true,true,external_id,UPDATE,low,true",
            "true,true,secondary,UPDATE,high,true", "true,true,payload,UPDATE,low,false",
            "true,false,external_id,UPDATE,high,false", "true,true,external_id,UPDATE,pair,false",
            "false,true,external_id,INSERT,high,true", "false,true,external_id,DELETE,low,true",
            "false,true,external_id,READ,low,true", "true,true,secondary,READ,high,true",
            "true,true,external_id,READ,pair,false"})
    void anExplicitKeyRequiresWellFormedUnicode(boolean parallel, boolean explicit, String field, Op op,
            String surrogate, boolean rejected) throws Exception {
        String key = switch (surrogate) {
            case "high" -> "A\uD800B";
            case "low" -> "A\uDC00B";
            case "pair" -> "A\uD83D\uDE00B";
            default -> throw new IllegalArgumentException(surrogate);
        };
        verifyTargetKeyRepresentation(parallel, explicit, field, op, key, key, rejected);
    }

    private void verifyTargetKeyRepresentation(boolean parallel, boolean explicit, String field, Op op, Object oldValue,
            Object newValue, boolean rejected) throws Exception {
        var fixture = new Fixture();
        WRITES.set(0);
        targetWrite = new CompletableFuture<>();
        var after = new java.util.LinkedHashMap<>(Map.<String, Object>of("tenant", "A", "id", 1L,
                "external_id", "key", "secondary", "secondary", "payload", "payload"));
        after.put(field, newValue);
        var before = new java.util.LinkedHashMap<>(after);
        before.put(field, oldValue);
        var frontier = new FrontierBinding(Map.of("input", "orders"));
        byte axis = frontier.axes().axisOf("orders");
        var event = switch (op) {
            case INSERT -> Envelope.insert(1, "orders", after, null);
            case UPDATE -> Envelope.update(1, "orders", before, after, null);
            case DELETE -> Envelope.delete(1, "orders", before, null);
            case READ -> Envelope.read(1, "orders", after, null);
            default -> throw new IllegalArgumentException(op.name());
        };
        var row = event.withPosition(new ChainPosition(new SourceOrder(1, 1), "p1"));
        var source = fixture.source(List.of("id"), List.of(row),
                order -> new Watermark(FrontierOrders.pack("orders", order), axis));
        var match = List.of("tenant", "external_id");
        var constraints = new TargetKeyConstraints(List.of(match, List.of("secondary")), true, false,
                Map.of("tenant", TapstateType.STRING, "external_id", TapstateType.STRING, "secondary", TapstateType.STRING), true);
        var bindings = new DagBindings(ignored -> source, step -> () -> original -> List.of(original),
                ignored -> new TargetFactory(constraints, true), ref -> List.of(((FromRef.Literal) ref).ref()));
        String sink = "serve.s";
        var width = new NodeParallelism(sink, 4, NodeParallelism.Origin.EXPLICIT,
                NodeParallelism.Scope.NATIVE, 2, 2, 4, List.of());
        var shape = new ExecutionShape(2, parallel ? Map.of(sink, width) : Map.of(), Map.of(), Map.of(sink,
                Map.of("orders", new SinkTarget("orders", match, explicit))));
        var job = first.getJet().newJob(PipelineDagBuilder.build(pipeline(true), bindings, null, frontier, shape));
        try {
            var outcome = CompletableFuture.anyOf(job.getFuture(), targetWrite);
            if (rejected) {
                assertThatThrownBy(() -> outcome.get(20, TimeUnit.SECONDS))
                        .hasStackTraceContaining("TS0440017").hasStackTraceContaining(sink);
                assertThat(WRITES).hasValue(0);
            } else {
                outcome.get(20, TimeUnit.SECONDS);
                assertThat(WRITES).hasValue(1);
            }
            assertThat(fixture.pending.get()).isNull();
        } finally {
            cancelAndAwaitTermination(job);
        }
    }

    @ParameterizedTest
    @CsvSource({"true,false,missing", "true,true,missing", "false,false,missing", "false,true,missing",
            "true,false,row", "true,true,row", "true,false,event", "true,true,event", "false,false,event",
            "true,false,clock", "true,true,clock", "false,false,clock",
            "true,false,direct-clock", "true,true,direct-clock", "false,false,direct-clock",
            "true,false,whole-image", "false,false,whole-image"})
    void aSelectedFilterRequiresItsOriginalImageBeforeEitherTargetReceivesTheBatch(
            boolean selected, boolean deletion, String evidence) throws Exception {
        var fixture = new Fixture();
        WRITES.set(0);
        targetWrite = new CompletableFuture<>();
        var complete = Map.<String, Object>of("id", 10L, "tenant", "A", "active", true);
        var before = evidence.equals("missing") ? Map.<String, Object>of("id", 10L, "tenant", "A") : complete;
        var valid = Envelope.update(6, "orders", complete, complete, null)
                .withPosition(new ChainPosition(new SourceOrder(1, 6), null));
        var change = (deletion ? Envelope.delete(7, "orders", before, null)
                : Envelope.update(7, "orders", before, complete, null))
                .withPosition(new ChainPosition(new SourceOrder(1, 7), null));
        var eligibility = switch (evidence) {
            case "event" -> FieldRule.computed("ts < 7");
            case "clock" -> FieldRule.computed("now() > timestamp('2000-01-01T00:00:00Z')");
            default -> FieldRule.rename("active");
        };
        var map = Step.inline("project", FromClause.list(FromRef.literal("input")),
                new TransformBody.MapProjection(Map.of("projected_eligibility", eligibility,
                        "audit", FieldRule.computed("ts"))), null);
        var rename = Step.inline("rename", FromClause.list(FromRef.literal("project")),
                new TransformBody.MapProjection(Map.of("eligible", FieldRule.rename("projected_eligibility"))), null);
        String predicate = switch (evidence) {
            case "direct-clock" -> "now() > timestamp('2000-01-01T00:00:00Z')";
            case "whole-image" -> "op == 'd' ? size(before) > 0 : size(after) > 0";
            default -> "op == 'd' ? !has(before.eligible) || before.eligible : after.eligible";
        };
        var filter = Step.inline("visible", FromClause.list(FromRef.literal("rename")),
                new TransformBody.Filter(predicate), null);
        var pipeline = new PipelineResource("flow", null, List.of(SourceRef.bare("input")), List.of(map, rename, filter), null,
                new ServeBlock.Inline(null, FromClause.list(FromRef.literal("visible")),
                        List.of(new SyncElement("legacy", "target", null, null, null),
                                new SyncElement("selected", "other_target", null, null, null)), null, null), null, null);
        var source = fixture.source(List.of("id"), List.of(valid, change));
        var keys = List.of("tenant", "id");
        var constraints = new TargetKeyConstraints(List.of(keys), true, false,
                Map.of("tenant", TapstateType.STRING, "id", TapstateType.INT64), true);
        var bindings = new DagBindings(key -> source, step -> StoreBackedDagSource.transformPort(step, List.of()),
                element -> new TargetFactory(constraints, true), ref -> List.of(((FromRef.Literal) ref).ref()));
        var shape = new ExecutionShape(2, Map.of(), Map.of(), Map.of("serve.selected",
                Map.of("orders", new SinkTarget("orders", keys, selected))));
        var job = first.getJet().newJob(PipelineDagBuilder.build(pipeline, bindings, null, null, shape));
        try {
            var outcome = CompletableFuture.anyOf(job.getFuture(), targetWrite);
            if (selected && !evidence.equals("row")) {
                boolean predicateNeedsHistory = evidence.equals("direct-clock") || evidence.equals("whole-image");
                var failure = assertThatThrownBy(() -> outcome.get(20, TimeUnit.SECONDS))
                        .hasStackTraceContaining("visible")
                        .hasStackTraceContaining(predicateNeedsHistory ? "TS0440019" : "TS0440012");
                if (!predicateNeedsHistory) {
                    failure.hasStackTraceContaining(evidence.equals("missing") ? "active" : "projected_eligibility");
                }
                assertThat(WRITES.get()).as("the entire source batch is checked before it can reach the two writers").isZero();
            } else {
                outcome.get(20, TimeUnit.SECONDS);
                assertThat(WRITES.get()).isPositive();
            }
            assertThat(fixture.pending.get()).as("the unchanged source keys or delete leave no key-move interval").isNull();
        } finally {
            cancelAndAwaitTermination(job);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "op == 'c' && after.active",
            "op == 'd' ? before.active : op == 'u' && after.active",
            "op != 'd' && after.active",
            "ts >= 1 && after.active",
            "before.active && after.active",
            "has(schema.revision) && after.active"
    })
    void selectedFilterRejectsEventContextPredicatesBeforeWriting(String predicate) throws Exception {
        var fixture = new Fixture();
        WRITES.set(0);
        targetWrite = new CompletableFuture<>();
        var complete = Map.<String, Object>of("id", 10L, "tenant", "A", "active", true);
        var change = Envelope.update(7, "orders", complete, complete, null)
                .withPosition(new ChainPosition(new SourceOrder(1, 7), null));
        var filter = Step.inline("visible", FromClause.list(FromRef.literal("input")),
                new TransformBody.Filter(predicate), null);
        var pipeline = new PipelineResource("flow", null, List.of(SourceRef.bare("input")), List.of(filter), null,
                new ServeBlock.Inline(null, FromClause.list(FromRef.literal("visible")),
                        List.of(new SyncElement("selected", "other_target", null, null, null)), null, null), null, null);
        var source = fixture.feed("input", "orders", List.of("id"), null);
        var keys = List.of("tenant", "id");
        var constraints = new TargetKeyConstraints(List.of(keys), true, false,
                Map.of("tenant", TapstateType.STRING, "id", TapstateType.INT64), true);
        var bindings = new DagBindings(key -> source.supplier(), step -> StoreBackedDagSource.transformPort(step, List.of()),
                element -> new TargetFactory(constraints, true), ref -> List.of(((FromRef.Literal) ref).ref()));
        var shape = new ExecutionShape(2, Map.of(), Map.of(), Map.of("serve.selected",
                Map.of("orders", new SinkTarget("orders", keys, true))));
        var job = first.getJet().newJob(PipelineDagBuilder.build(pipeline, bindings, null, null, shape));
        try {
            // The rejection can end the job immediately. Let both members begin before delivering it.
            await().pollInterval(10, TimeUnit.MILLISECONDS).atMost(10, TimeUnit.SECONDS)
                    .until(() -> executionStarted(first, job.getId()) && executionStarted(second, job.getId()));
            source.append(List.of(change));
            var outcome = CompletableFuture.anyOf(job.getFuture(), targetWrite);
            assertThatThrownBy(() -> outcome.get(20, TimeUnit.SECONDS))
                    .hasStackTraceContaining("visible")
                    .hasStackTraceContaining("TS0440019");
            assertThat(WRITES.get()).isZero();
        } finally {
            cancelAndAwaitTermination(job);
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false,false", "true,false,false", "false,true,false", "false,false,true"})
    void selectedAndLegacyTargetsReceiveTheirOwnFilterVisibilityTransitions(
            boolean missingEarlierImage, boolean clockPayload, boolean parallelFilter) throws Exception {
        var fixture = new Fixture();
        FILTERED_WRITES.clear();
        filteredWritesDone = new CompletableFuture<>();
        transformedWrite = new CountDownLatch(2);
        var rows = missingEarlierImage ? List.of(Envelope.update(7, "orders", null, filterImage(70, true, true), null)
                .withPosition(new ChainPosition(new SourceOrder(1, 7), "p7"))) : List.of(
                filterUpdate(1, 10, false, true, 11, true, true),
                filterUpdate(2, 20, false, true, 21, true, false),
                filterUpdate(3, 30, true, true, 31, true, true),
                filterUpdate(4, 40, true, true, 41, true, false),
                filterUpdate(5, 50, false, false, 51, false, false),
                Envelope.delete(6, "orders", filterImage(60, true, true), null)
                        .withPosition(new ChainPosition(new SourceOrder(1, 6), "p6")),
                filterUpdate(7, 70, true, true, 70, true, true));
        var source = fixture.source(List.of("id"), rows);
        var firstFilter = Step.inline("first-filter", FromClause.list(FromRef.literal("input")),
                new TransformBody.Filter(missingEarlierImage ? "true" : "op == 'd' ? before.first : after.first"), null);
        var mapped = new LinkedHashMap<String, FieldRule>();
        mapped.put("external_id", FieldRule.rename("order_no"));
        mapped.put("derived", FieldRule.computed("after.order_no * 10"));
        if (clockPayload) mapped.put("audit_clock", FieldRule.computed("now().getFullYear()"));
        var map = Step.inline("map", FromClause.list(FromRef.literal("first-filter")),
                new TransformBody.MapProjection(mapped), null);
        var stages = new ArrayList<Step>(List.of(firstFilter, map));
        if (clockPayload) {
            stages.add(Step.inline("audit", FromClause.list(FromRef.literal("map")), new TransformBody.MapProjection(
                    Map.of("next_year", FieldRule.computed("after.audit_clock + 1"))), null));
        }
        var finalFilter = Step.inline("final-filter", FromClause.list(FromRef.literal(stages.getLast().id())),
                new TransformBody.Filter(missingEarlierImage ? "true"
                        : "op == 'd' ? before.second : after.second"), null);
        stages.add(finalFilter);
        var pipeline = new PipelineResource("flow", null, List.of(SourceRef.bare("input")),
                stages, null,
                new ServeBlock.Inline(null, FromClause.list(FromRef.literal("final-filter")),
                        List.of(new SyncElement("legacy", "target", null, null, null),
                                new SyncElement("selected", "other_target", null, null, null)), null, null), null, null);
        var bindings = new DagBindings(key -> source, step -> StoreBackedDagSource.transformPort(step, List.of()),
                element -> new FilterTargetFactory(element.id()), ref -> List.of(((FromRef.Literal) ref).ref()));
        var width = new NodeParallelism("first-filter", 4, NodeParallelism.Origin.EXPLICIT,
                NodeParallelism.Scope.NATIVE, 2, 2, 4, List.of());
        var shape = new ExecutionShape(2, parallelFilter ? Map.of("first-filter", width) : Map.of(),
                parallelFilter ? Map.of("first-filter", Map.of("orders", List.of("id"))) : Map.of(), Map.of("serve.selected", Map.of(
                "orders", new SinkTarget("orders", List.of("tenant", "external_id"), true))));
        var job = first.getJet().newJob(PipelineDagBuilder.build(pipeline, bindings, null, null, shape));
        try {
            if (missingEarlierImage) {
                assertThatThrownBy(() -> job.getFuture().get(20, TimeUnit.SECONDS))
                        .hasStackTraceContaining("TS0440012").hasStackTraceContaining("external_id");
                assertThat(FILTERED_WRITES).isEmpty();
                assertThat(fixture.pending.get()).isNull();
                return;
            }
            CompletableFuture.anyOf(job.getFuture(), filteredWritesDone).get(20, TimeUnit.SECONDS);
            assertThat(filteredWritesDone.isDone()).as("both writers reach the last update").isTrue();
            assertThat(FILTERED_WRITES.get("legacy")).extracting(row -> row.ts() + ":" + row.op())
                    .containsExactly("1:UPDATE", "2:DELETE", "3:UPDATE", "4:DELETE", "6:DELETE", "7:UPDATE");
            var selected = FILTERED_WRITES.get("selected");
            assertThat(selected).extracting(row -> row.ts() + ":" + row.op())
                    .containsExactly("1:INSERT", "3:UPDATE", "4:DELETE", "6:DELETE", "7:UPDATE");
            assertThat(selected).allSatisfy(row -> assertThat(row.position().token()).isEqualTo("p" + row.ts()));
            assertThat(selected.getFirst().before()).isNull();
            if (clockPayload) {
                var written = selected.getFirst().after();
                assertThat(((Number) written.get("next_year")).longValue()).isEqualTo(((Number) written.get("audit_clock")).longValue() + 1);
            }
            assertThat(selected.getFirst().after()).containsEntry("external_id", 11L);
            assertThat(selected.get(1).before()).containsEntry("external_id", 30L).containsEntry("derived", 300L);
            assertThat(selected.get(1).after()).containsEntry("external_id", 31L).containsEntry("derived", 310L);
            assertThat(selected.get(2).before()).containsEntry("external_id", 40L);
            assertThat(selected.get(3).before()).containsEntry("external_id", 60L);
            assertThat(fixture.pending.get().ranges()).containsValue(new PipelineKeyMoveWindows.Range(1, 3, 3));
        } finally {
            cancelAndAwaitTermination(job);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void selectedTargetsKeepTheSoftDeletedRowAfterItLeavesAFilter(boolean nativeWriter) throws Exception {
        var fixture = new Fixture();
        FILTERED_WRITES.clear();
        filteredWritesDone = new CompletableFuture<>();
        transformedWrite = new CountDownLatch(2);
        var rows = List.of(filterUpdate(1, 10, true, true, 11, false, true),
                Envelope.delete(2, "orders", filterImage(20, true, true), null)
                        .withPosition(new ChainPosition(new SourceOrder(1, 2), "p2")),
                filterUpdate(3, 30, false, true, 31, true, true),
                filterUpdate(4, 40, false, true, 41, false, true),
                filterUpdate(7, 70, true, true, 70, true, true));
        var frontier = new FrontierBinding(Map.of("input", "orders"));
        byte axis = frontier.axes().axisOf("orders");
        var source = fixture.source(List.of("id"), rows,
                order -> new Watermark(FrontierOrders.pack("orders", order), axis));
        var filter = Step.inline("visible", FromClause.list(FromRef.literal("input")),
                new TransformBody.Filter("op == 'd' ? before.first : after.first"), null);
        var map = Step.inline("soft-delete", FromClause.list(FromRef.literal("visible")),
                new TransformBody.MapProjection(Map.of("external_id", FieldRule.rename("order_no")), "deleted"), null);
        var pipeline = new PipelineResource("flow", null, List.of(SourceRef.bare("input")), List.of(filter, map), null,
                new ServeBlock.Inline(null, FromClause.list(FromRef.literal("soft-delete")),
                        List.of(new SyncElement("legacy", "target", null, null, null),
                                new SyncElement("selected", "other_target", null, null, null)), null, null), null, null);
        var bindings = new DagBindings(key -> source, step -> StoreBackedDagSource.transformPort(step, List.of()),
                element -> new FilterTargetFactory(element.id(), 4), ref -> List.of(((FromRef.Literal) ref).ref()));
        String selected = "serve.selected";
        var width = new NodeParallelism(selected, 4, NodeParallelism.Origin.EXPLICIT,
                NodeParallelism.Scope.NATIVE, 2, 2, 4, List.of());
        var shape = new ExecutionShape(2, nativeWriter ? Map.of(selected, width) : Map.of(), Map.of(), Map.of(selected,
                Map.of("orders", new SinkTarget("orders", List.of("tenant", "external_id"), true))));
        var job = first.getJet().newJob(PipelineDagBuilder.build(pipeline, bindings, null, frontier, shape));
        try {
            CompletableFuture.anyOf(job.getFuture(), filteredWritesDone).get(20, TimeUnit.SECONDS);
            assertThat(filteredWritesDone).isCompleted();
            for (String target : List.of("legacy", "selected")) {
                var actual = List.copyOf(FILTERED_WRITES.get(target));
                assertThat(actual).extracting(Envelope::ts).containsExactlyInAnyOrder(1L, 2L, 3L, 7L);
                assertThat(actual).allSatisfy(row -> assertThat(row.position().token()).isEqualTo("p" + row.ts()));
                assertThat(actual).filteredOn(row -> row.ts() <= 2).hasSize(2).allSatisfy(row -> {
                    assertThat(row.op()).isEqualTo(Op.UPDATE);
                    assertThat(row.before()).containsEntry("external_id", row.ts() * 10).containsEntry("deleted", false);
                    assertThat(row.after()).containsEntry("external_id", row.ts() * 10).containsEntry("deleted", true);
                });
                assertThat(actual).filteredOn(row -> row.ts() == 3).singleElement().satisfies(row -> {
                    assertThat(row.op()).isEqualTo(target.equals("selected") ? Op.INSERT : Op.UPDATE);
                    assertThat(row.after()).containsEntry("external_id", 31L).containsEntry("deleted", false);
                });
            }
            assertThat(fixture.pending.get()).isNull();
        } finally {
            cancelAndAwaitTermination(job);
        }
    }

    private static Envelope filterUpdate(long sequence, long oldNumber, boolean oldFirst, boolean oldSecond,
            long newNumber, boolean newFirst, boolean newSecond) {
        return Envelope.update(sequence, "orders", filterImage(oldNumber, oldFirst, oldSecond),
                filterImage(newNumber, newFirst, newSecond), null)
                .withPosition(new ChainPosition(new SourceOrder(1, sequence), "p" + sequence));
    }

    private static Map<String, Object> filterImage(long number, boolean first, boolean second) {
        return Map.of("id", 1L, "tenant", "A", "order_no", number, "first", first, "second", second);
    }

    @ParameterizedTest
    @CsvSource({"true,false,false", "false,false,false", "true,true,false", "true,false,true"})
    void nativeWritersCoordinateProjectedMovesBeforeOldKeyReuse(
            boolean confirmed, boolean missingSecondary, boolean secondaryOnly) throws Exception {
        var fixture = new Fixture();
        var run = new NativeProjectionRun();
        nativeProjection = run;
        var before = new java.util.LinkedHashMap<>(nativeImage("A", 10, "old", true));
        if (missingSecondary) before.remove("email");
        var rows = new ArrayList<Envelope>();
        rows.add(nativeUpdate(1, before, nativeImage("A", secondaryOnly ? 10 : 11, "moved", true)));
        rows.add(nativeUpdate(2, nativeImage("A", 20, "hidden", false), nativeImage("A", 21, "hidden", false)));
        rows.add(nativeUpdate(3, nativeImage("A", 30, "new", false),
                nativeImage("A", secondaryOnly ? 13 : 10, "old", true)));
        for (long i = 4; i <= 15; i++) {
            var stable = nativeImage("B", 100 + i, "independent-" + i, true);
            rows.add(nativeUpdate(i, stable, stable));
        }
        var frontier = new FrontierBinding(Map.of("input", "orders"));
        byte axis = frontier.axes().axisOf("orders");
        var source = fixture.source(List.of("id"), rows,
                order -> new Watermark(FrontierOrders.pack("orders", order), axis));
        var filter = Step.inline("visible", FromClause.list(FromRef.literal("input")),
                new TransformBody.Filter("after.first == true"), null);
        var map = Step.inline("map", FromClause.list(FromRef.literal("visible")),
                new TransformBody.MapProjection(Map.of("external_id", FieldRule.rename("order_no"))), null);
        var pipeline = new PipelineResource("flow", null, List.of(SourceRef.bare("input")),
                List.of(filter, map), null, new ServeBlock.Inline(null, FromClause.list(FromRef.literal("map")),
                        List.of(new SyncElement("s", "target", null, null, null)), null, null), null, null);
        var bindings = new DagBindings(key -> source, step -> StoreBackedDagSource.transformPort(step, List.of()),
                element -> new NativeFilterTargetFactory(), ref -> List.of(((FromRef.Literal) ref).ref()));
        String sink = "serve.s";
        var width = new NodeParallelism(sink, 4, NodeParallelism.Origin.EXPLICIT,
                NodeParallelism.Scope.NATIVE, 2, 2, 4, List.of());
        var shape = new ExecutionShape(2, Map.of(sink, width), Map.of(), Map.of(sink, Map.of(
                "orders", new SinkTarget("orders", List.of("tenant", "external_id"), true))));
        var dag = PipelineDagBuilder.build(pipeline, bindings, ignored -> new NativeFilterAck(""), frontier, shape);
        assertThat(dag.getOutboundEdges("input")).extracting(edge -> edge.getDestName())
                .containsExactly("selected-filter.serve.s.0");
        var job = first.getJet().newJob(dag);
        try {
            if (missingSecondary) {
                assertThatThrownBy(() -> job.getFuture().get(20, TimeUnit.SECONDS)).hasStackTraceContaining("TS0440017");
                assertThat(run.writes).isEmpty();
                assertThat(fixture.pending.get()).isNull();
                return;
            }
            CompletableFuture.anyOf(job.getFuture(), run.moving).get(20, TimeUnit.SECONDS);
            CompletableFuture.anyOf(job.getFuture(), run.independent).get(20, TimeUnit.SECONDS);
            assertThat(run.writes).noneMatch(row -> row.ts() == 2 || row.ts() == 3);
            assertThat(run.bounds.values()).noneMatch(order -> order.seq() >= 1);
            assertThat(fixture.pending.get().ranges()).containsValue(new PipelineKeyMoveWindows.Range(1, 1, 1));
            run.receipt.complete(new WriteResult(1, confirmed ? 1 : 0));
            if (confirmed) {
                CompletableFuture.anyOf(job.getFuture(), run.allThrough).get(20, TimeUnit.SECONDS);
                assertThat(run.allThrough.isDone()).isTrue();
                assertThat(run.writes).hasSize(14).noneMatch(row -> row.ts() == 2);
                assertThat(run.writes.stream().filter(row -> row.ts() == 3)).singleElement()
                        .satisfies(row -> assertThat(row.op()).isEqualTo(Op.INSERT));
            } else {
                assertThatThrownBy(() -> job.getFuture().get(20, TimeUnit.SECONDS)).hasStackTraceContaining("TS0440016");
                assertThat(run.writes).noneMatch(row -> row.ts() == 2 || row.ts() == 3);
                assertThat(run.bounds.values()).noneMatch(order -> order.seq() >= 1);
            }
        } finally {
            cancelAndAwaitTermination(job);
        }
    }

    private static Envelope nativeUpdate(long seq, Map<String, Object> before, Map<String, Object> after) {
        return Envelope.update(seq, "orders", before, after, null)
                .withPosition(new ChainPosition(new SourceOrder(1, seq), "p" + seq));
    }

    private static Map<String, Object> nativeImage(String tenant, long number, String email, boolean visible) {
        return Map.of("id", 1L, "tenant", tenant, "order_no", number, "email", email, "first", visible);
    }

    @ParameterizedTest
    @CsvSource({"true,true", "false,true", "true,false", "false,false"})
    void nativeInputsToTheSameTableKeepConflictOrder(boolean confirmed, boolean projected) throws Exception {
        var fixture = new Fixture();
        var run = new NativeProjectionRun();
        nativeProjection = run;
        var frontier = new FrontierBinding(Map.of("input", "orders", "archive", "archive"));
        var axes = frontier.axes();
        byte ordersAxis = axes.axisOf("orders");
        byte archiveAxis = axes.axisOf("archive");
        var orders = fixture.feed("input", "orders", List.of("id"),
                order -> new Watermark(FrontierOrders.pack("orders", order), ordersAxis));
        orders.append(List.of(nativeUpdate(1, sharedTargetImage("A", 10, "old", projected),
                sharedTargetImage("A", projected ? 11 : 10, "new", projected))));
        var archive = fixture.feed("archive", "archive", List.of("id"),
                order -> new Watermark(FrontierOrders.pack("archive", order), archiveAxis));
        var inputs = FromClause.list(FromRef.literal("input"), FromRef.literal("archive"));
        var union = Step.inline("merge", inputs, new TransformBody.Union(), null);
        var filter = Step.inline("visible", FromClause.list(FromRef.literal("merge")),
                new TransformBody.Filter("after.first == true"), null);
        var map = Step.inline("map", FromClause.list(FromRef.literal("visible")),
                new TransformBody.MapProjection(Map.of("external_id", FieldRule.rename("order_no"))), null);
        var pipeline = new PipelineResource("flow", null, List.of(SourceRef.bare("input"), SourceRef.bare("archive")),
                projected ? List.of(union, filter, map) : null, null,
                new ServeBlock.Inline(null, projected ? FromClause.list(FromRef.literal("map")) : inputs,
                        List.of(new SyncElement("s", "target", null, null, null)), null, null), null, null);
        var sources = Map.of("input", orders.supplier(), "archive", archive.supplier());
        var bindings = new DagBindings(sources::get, step -> StoreBackedDagSource.transformPort(step, List.of()),
                element -> new NativeFilterTargetFactory(List.of("orders", "archive")),
                ref -> List.of(((FromRef.Literal) ref).ref()));
        String sink = "serve.s";
        var width = new NodeParallelism(sink, 4, NodeParallelism.Origin.EXPLICIT,
                NodeParallelism.Scope.NATIVE, 2, 2, 4, List.of());
        var target = new SinkTarget("merged", List.of("tenant", "external_id"), true);
        var shape = new ExecutionShape(2, Map.of(sink, width), Map.of(), Map.of(sink,
                Map.of("orders", target, "archive", target)));
        var job = first.getJet().newJob(PipelineDagBuilder.build(pipeline, bindings,
                ignored -> new NativeFilterAck("", "archive"), frontier, shape));
        try {
            CompletableFuture.anyOf(job.getFuture(), run.moving).get(20, TimeUnit.SECONDS);
            assertThat(fixture.pending.get().ranges()).containsValue(new PipelineKeyMoveWindows.Range(1, 1, 1));
            var archiveRows = new ArrayList<Envelope>();
            long conflictingKey = projected ? 10L : 13L;
            for (long i = 3; i <= 15; i++) {
                var stable = i == 3 ? sharedTargetImage("A", conflictingKey, "old", projected)
                        : sharedTargetImage("B", 100 + i, "independent-" + i, projected);
                archiveRows.add(Envelope.update(i, "archive", stable, stable, null)
                        .withPosition(new ChainPosition(new SourceOrder(1, i), "archive-" + i)));
            }
            archive.append(archiveRows);
            CompletableFuture.anyOf(job.getFuture(), run.independent).get(20, TimeUnit.SECONDS);
            assertThat(run.writes).noneMatch(row -> row.ts() == 3);
            assertThat(run.bounds.values()).noneMatch(order -> order.seq() >= 3);

            run.receipt.complete(new WriteResult(1, confirmed ? 1 : 0));
            if (!confirmed) {
                assertThatThrownBy(() -> job.getFuture().get(20, TimeUnit.SECONDS)).hasStackTraceContaining("TS0440016");
                assertThat(run.writes).noneMatch(row -> row.ts() == 3);
                assertThat(run.bounds.values()).noneMatch(order -> order.seq() >= 3);
                return;
            }
            CompletableFuture.anyOf(job.getFuture(), run.allThrough).get(20, TimeUnit.SECONDS);
            assertThat(run.allThrough.isDone()).isTrue();
            assertThat(run.writes).hasSize(14);
            assertThat(run.writes.stream().filter(row -> row.ts() == 3)).singleElement().satisfies(row -> {
                assertThat(row.src()).isEqualTo("archive");
                assertThat(row.position().token()).isEqualTo("archive-3");
                assertThat(row.after()).containsEntry("external_id", conflictingKey);
            });
        } finally {
            cancelAndAwaitTermination(job);
        }
    }

    private static Map<String, Object> sharedTargetImage(String tenant, long number, String email, boolean projected) {
        var source = nativeImage(tenant, number, email, true);
        if (projected) return source;
        var direct = new java.util.LinkedHashMap<>(source);
        direct.put("external_id", number);
        return direct;
    }

    private static final class NativeProjectionRun {
        private final ConcurrentLinkedQueue<Envelope> writes = new ConcurrentLinkedQueue<>();
        private final Map<String, SourceOrder> bounds = new ConcurrentHashMap<>();
        private final CompletableFuture<Void> moving = new CompletableFuture<>();
        private final CompletableFuture<Void> independent = new CompletableFuture<>();
        private final CompletableFuture<Void> allThrough = new CompletableFuture<>();
        private final CompletableFuture<WriteResult> receipt = new CompletableFuture<>();
    }

    private record NativeFilterAck(String writer, String observedChain) implements SinkAck {
        NativeFilterAck(String writer) { this(writer, "orders"); }

        @Override public void advance(String chain, ChainPosition position) {}

        @Override public SinkAck forWriter(String id) { return new NativeFilterAck(id, observedChain); }

        @Override public void bounded(String chain, SourceOrder through) {
            if (!chain.equals(observedChain)) return;
            var run = nativeProjection;
            run.bounds.put(writer, through);
            if (run.bounds.size() == 4 && run.bounds.values().stream().allMatch(order -> order.seq() == 15)) {
                run.allThrough.complete(null);
            }
        }
    }

    /** These test factories read fixture metadata and never perform physical target preparation. */
    private interface FixtureTargetConstraints extends PreparesTargets {
        @Override
        default Map<String, TargetKeyConstraints> prepareTargetConstraints(HazelcastInstance member,
                Map<String, java.util.function.Consumer<TargetKeyConstraints>> selectedKeys) {
            var evidence = prepareTargetConstraints(member);
            selectedKeys.forEach((stream, check) -> check.accept(evidence.getOrDefault(stream, TargetKeyConstraints.unknown())));
            return evidence;
        }
    }

    private record NativeFilterTargetFactory(List<String> streams) implements SupplierEx<SinkWriter>, FixtureTargetConstraints {
        NativeFilterTargetFactory() { this(List.of("orders")); }

        @Override public void prepareTargets(HazelcastInstance member) {}
        @Override public boolean supportsParallelKeyMoves() { return true; }

        @Override public Map<String, TargetKeyConstraints> prepareTargetConstraints(HazelcastInstance member) {
            var constraints = new TargetKeyConstraints(List.of(List.of("tenant", "external_id"), List.of("email")),
                    true, false, Map.of("tenant", TapstateType.STRING, "external_id", TapstateType.INT64,
                            "email", TapstateType.STRING), true);
            var byStream = new java.util.LinkedHashMap<String, TargetKeyConstraints>();
            streams.forEach(stream -> byStream.put(stream, constraints));
            return byStream;
        }

        @Override public SinkWriter getEx() {
            return new SinkWriter() {
                @Override public java.util.concurrent.CompletionStage<WriteResult> write(List<Envelope> rows) {
                    var run = nativeProjection;
                    run.writes.addAll(rows);
                    if (rows.stream().anyMatch(row -> row.ts() == 1)) {
                        assertThat(rows).hasSize(1);
                        assertThat(currentInterval.get()).isNotNull();
                        run.moving.complete(null);
                        return run.receipt;
                    }
                    if (rows.stream().anyMatch(row -> row.ts() >= 4)) run.independent.complete(null);
                    return CompletableFuture.completedFuture(new WriteResult(rows.size()));
                }

                @Override public void close() {}
            };
        }
    }

    @Test
    void aSecondSerialExpansionStartsOnlyAfterTheOriginalIntervalIsArmed() throws Exception {
        var fixture = new Fixture();
        TRANSFORMS.set(0);
        SECOND_TRANSFORMS.set(0);
        TRANSFORMED_WRITES.clear();
        expansionObserved = new CompletableFuture<>();
        expansionAcknowledged = new CompletableFuture<>();
        var position = new ChainPosition(new SourceOrder(1, 7), null);
        var original = Envelope.update(7, "orders", Map.of("id", 1), Map.of("id", 2), null)
                .withPosition(position);
        var source = fixture.source(List.of("id"), List.of(original));
        var script = new TransformBody.Js("row");
        var pipeline = new PipelineResource("flow", null, List.of(SourceRef.bare("input")),
                List.of(Step.inline("map", FromClause.list(FromRef.literal("input")), script, null),
                        Step.inline("second", FromClause.list(FromRef.literal("map")), script, null)), null,
                new ServeBlock.Inline(null, FromClause.list(FromRef.literal("second")),
                        List.of(new SyncElement("s", "target", null, null, null)), null, null), null, null);
        var bindings = new DagBindings(key -> source, step -> {
            if (step.id().equals("second")) return () -> event -> {
                assertThat(currentInterval.get())
                        .as("a second expansion must start after admission, before allocating its outputs").isNotNull();
                SECOND_TRANSFORMS.incrementAndGet();
                return Collections.nCopies(1_000, event);
            };
            return () -> event -> {
                TRANSFORMS.incrementAndGet();
                var stable = Envelope.update(event.ts(), event.src(), Map.of("id", 9), Map.of("id", 9), null);
                return Collections.nCopies(1_000, stable);
            };
        }, element -> new ExpansionTargetFactory(), ref -> List.of(((FromRef.Literal) ref).ref()));
        var job = first.getJet().newJob(PipelineDagBuilder.build(pipeline, bindings, null, null, shape(false, true)));
        try {
            CompletableFuture.anyOf(job.getFuture(), expansionObserved).get(20, TimeUnit.SECONDS);
            assertThat(expansionObserved.isDone()).as("at least one expanded batch must reach the held writer").isTrue();
            assertThat(expansionAcknowledged.isDone()).as("the writer holds backpressure during observation").isFalse();
            assertThat(TRANSFORMS.get()).as("preparation and delivery share the first expansion").isEqualTo(1);
            assertThat(SECOND_TRANSFORMS.get()).isPositive();
            assertThat(TRANSFORMED_WRITES).isNotEmpty().allSatisfy(row -> {
                assertThat(row.position()).isEqualTo(position);
                assertThat(row.before()).containsEntry("id", 9);
                assertThat(row.after()).containsEntry("id", 9);
            });
            assertThat(currentInterval.get().ranges()).containsValue(new PipelineKeyMoveWindows.Range(1, 7, 7));
        } finally {
            cancelAndAwaitTermination(job);
            expansionAcknowledged.completeExceptionally(new java.util.concurrent.CancellationException("test stopped"));
        }
    }

    @Test
    void ordinaryRowsSkipPreflightAndALaterRefusalPreservesAnAlreadyAdmittedInterval() {
        var fixture = new Fixture();
        var pending = fixture.pending;
        var context = mock(com.hazelcast.jet.core.Processor.Context.class);
        when(context.hazelcastInstance()).thenReturn(first);
        when(context.executionId()).thenReturn(7L);
        var checks = new AtomicInteger();
        var refused = new io.tapstate.core.common.TapstateException(
                io.tapstate.runtime.engine.EngineError.TARGET_KEY_ORDER_UNKNOWN,
                Map.of("node", "target", "stream", "orders"), null);
        var guard = fixture.guard(List.of("id")).open(context, row -> {
                    checks.incrementAndGet();
                    if (row.after().get("id").equals(3)) throw refused;
                });
        guard.beforeBatch(List.of(Envelope.update(1, "orders", Map.of("id", 1, "value", "old"),
                Map.of("id", 1, "value", "new"), null)));
        assertThat(checks.get()).isZero();
        assertThat(pending.get()).isNull();
        var admitted = Envelope.update(2, "orders", Map.of("id", 1), Map.of("id", 2), null)
                .withPosition(new ChainPosition(new SourceOrder(1, 2), null));
        guard.beforeBatch(List.of(admitted));
        var original = pending.get();
        assertThat(original).isNotNull();
        var later = Envelope.update(3, "orders", Map.of("id", 2), Map.of("id", 3), null)
                .withPosition(new ChainPosition(new SourceOrder(1, 3), null));
        assertThatThrownBy(() -> guard.beforeBatch(List.of(later))).isSameAs(refused);
        assertThat(pending.get()).isSameAs(original);
        assertThat(checks.get()).isEqualTo(2);
    }

    private static final class Fixture {
        private final AtomicReference<PipelineKeyMoveWindows.Window> pending = new AtomicReference<>();
        private final SnapshotBuffer buffer = new SnapshotBuffer();
        private final PipelineIntentScope scope = new PipelineIntentScope("cluster", 1, "cache", "flow", 1);
        private final ExecutionFence fence = new ExecutionFence("flow", 1, 1, scope, "owner", "boot", 1L);

        Fixture() {
            currentInterval = pending;
            var windows = mock(PipelineKeyMoveWindows.class);
            when(windows.read("flow")).thenAnswer(call -> Optional.ofNullable(pending.get()));
            when(windows.arm(any(), anyLong(), anyString(), any(), any(), any(), any())).thenAnswer(call -> {
                var window = new PipelineKeyMoveWindows.Window(call.getArgument(0), call.getArgument(1),
                        call.getArgument(2), UUID.randomUUID(), Map.of(call.getArgument(3), call.getArgument(4)));
                pending.set(window);
                return window;
            });
            var views = mock(SrsStoreViews.class);
            when(views.srs(any(), any())).thenReturn(new SrsStores(mock(SrsChainStore.class),
                    mock(SrsModelStore.class), mock(SrsLogStore.class), mock(SrsConsumerStore.class)));
            var authorization = mock(ExecutionAuthorization.class);
            for (var member : List.of(first, second)) {
                member.getUserContext().put(ScopedKeyMoveGuard.STORE_KEY, windows);
                member.getUserContext().put(ExecutionAuthorization.USER_CONTEXT_KEY, authorization);
                member.getUserContext().put(SrsStoreViews.USER_CONTEXT_KEY, views);
            }
        }

        ScopedKeyMoveGuard guard(List<String> keys) {
            return guard("input", "orders", keys);
        }

        ScopedKeyMoveGuard guard(String input, String stream, List<String> keys) {
            return new ScopedKeyMoveGuard(fence, keys, new PipelineKeyMoveWindows.Stream("chain", input, stream, null));
        }

        ProcessorMetaSupplier source(List<String> keys, List<Envelope> rows) {
            return source(keys, rows, null);
        }

        ProcessorMetaSupplier source(List<String> keys, List<Envelope> rows, SourceBoundStamp stamp) {
            var source = feed("input", "orders", keys, stamp);
            source.append(rows);
            return source.supplier();
        }

        SourceFeed feed(String input, String stream, List<String> keys, SourceBoundStamp stamp) {
            String ring = "source-preflight." + UUID.randomUUID();
            first.getUserContext().put(SnapshotBuffer.USER_CONTEXT_KEY, buffer);
            return new SourceFeed(buffer, ring, SrsSourceProcessor.directMetaSupplier("flow", ring, stream, 1, stamp,
                    SourcePlacement.on(first.getCluster().getLocalMember().getAddress()), 32,
                    new StartTogether(guard(input, stream, keys))));
        }
    }

    private record StartTogether(ScopedKeyMoveGuard guard) implements SourceChangeGuard.Factory {
        @Override public SourceChangeGuard open(Processor.Context context) {
            return open(context, null);
        }

        @Override public SourceChangeGuard open(Processor.Context context, SourceKeyMovePreflight.Check preflight) {
            var delegate = guard.open(context, preflight);
            long jobId = context.jobId();
            return new SourceChangeGuard() {
                private boolean started;

                @Override public void poll() {
                    // A preloaded batch can fail preflight and cancel the peer before its start operation arrives.
                    if (!started) {
                        await().pollDelay(0, TimeUnit.MILLISECONDS).pollInterval(10, TimeUnit.MILLISECONDS)
                                .atMost(10, TimeUnit.SECONDS)
                                .until(() -> executionStarted(first, jobId) && executionStarted(second, jobId));
                        started = true;
                    }
                    delegate.poll();
                }

                @Override public void beforeBatch(Iterable<Envelope> rows) { delegate.beforeBatch(rows); }
                @Override public boolean needsUpdateEvidence() { return delegate.needsUpdateEvidence(); }
            };
        }
    }

    private record SourceFeed(SnapshotBuffer buffer, String ring, ProcessorMetaSupplier supplier) {
        void append(List<Envelope> rows) {
            for (var row : rows) buffer.append("flow", ring, row);
        }
    }

    private static PipelineResource pipeline(boolean direct) {
        return new PipelineResource("flow", null, List.of(SourceRef.bare("input")),
                direct ? null : List.of(Step.inline("map", FromClause.list(FromRef.literal("input")),
                        new TransformBody.Js("row"), null)), null,
                new ServeBlock.Inline(null, FromClause.list(FromRef.literal(direct ? "input" : "map")),
                        List.of(new SyncElement("s", "target", null, null, null)), null, null), null, null);
    }

    private static ExecutionShape shape(boolean direct, boolean serialMap) {
        String node = direct || serialMap ? "serve.s" : "map";
        var width = new NodeParallelism(node, 2, NodeParallelism.Origin.EXPLICIT,
                NodeParallelism.Scope.NATIVE, 2, 1, 2, List.of());
        if (serialMap) {
            var serial = new NodeParallelism("map", 1, NodeParallelism.Origin.EXPLICIT,
                    NodeParallelism.Scope.TOTAL_ONE, 2, null, 1, List.of());
            return new ExecutionShape(2, Map.of(node, width, "map", serial), Map.of(),
                    Map.of(node, Map.of("orders", new SinkTarget("orders", List.of("id")))));
        }
        return new ExecutionShape(2, Map.of(node, width),
                direct ? Map.of() : Map.of(node, Map.of("orders", List.of("id"))),
                direct ? Map.of(node, Map.of("orders", new SinkTarget("orders", List.of("id")))) : Map.of());
    }

    private static final class ExpansionTargetFactory implements SupplierEx<SinkWriter> {
        @Override public SinkWriter getEx() {
            return new SinkWriter() {
                @Override public java.util.concurrent.CompletionStage<WriteResult> write(List<Envelope> rows) {
                    assertThat(currentInterval.get()).as("expanded writes remain protected").isNotNull();
                    TRANSFORMED_WRITES.addAll(rows);
                    expansionObserved.complete(null);
                    return expansionAcknowledged;
                }
                @Override public void close() {}
            };
        }
    }

    private static final class ObservingTargetFactory implements SupplierEx<SinkWriter>, FixtureTargetConstraints {
        private final boolean requireInterval;
        private final boolean observeWrite;

        private ObservingTargetFactory() {
            this(true);
        }

        private ObservingTargetFactory(boolean requireInterval) {
            this(requireInterval, false);
        }

        private ObservingTargetFactory(boolean requireInterval, boolean observeWrite) {
            this.requireInterval = requireInterval;
            this.observeWrite = observeWrite;
        }

        @Override public void prepareTargets(HazelcastInstance member) {}
        @Override public boolean supportsParallelKeyMoves() { return true; }
        @Override public Map<String, TargetKeyConstraints> prepareTargetConstraints(HazelcastInstance member) {
            return Map.of("orders", new TargetKeyConstraints(List.of(List.of("tenant", "external_id")), true, false,
                    Map.of("tenant", TapstateType.STRING, "external_id", TapstateType.INT64), true));
        }

        @Override public SinkWriter getEx() {
            return new SinkWriter() {
                @Override public java.util.concurrent.CompletionStage<WriteResult> write(List<Envelope> rows) {
                    var window = currentInterval.get();
                    if (requireInterval) {
                        assertThat(window).as("the original source interval must be armed before any target write").isNotNull();
                    }
                    if (window != null) INTERVALS_AT_WRITE.add(window);
                    TRANSFORMED_WRITES.addAll(rows);
                    if (observeWrite) targetWrite.complete(null);
                    rows.forEach(row -> transformedWrite.countDown());
                    return CompletableFuture.completedFuture(new WriteResult(rows.size()));
                }
                @Override public void close() {}
            };
        }
    }

    private record FilterTargetFactory(String destination, int expectedRows) implements SupplierEx<SinkWriter>, FixtureTargetConstraints {
        FilterTargetFactory(String destination) { this(destination, 0); }

        @Override public void prepareTargets(HazelcastInstance member) {}
        @Override public boolean supportsParallelKeyMoves() { return true; }

        @Override public Map<String, TargetKeyConstraints> prepareTargetConstraints(HazelcastInstance member) {
            return Map.of("orders", new TargetKeyConstraints(List.of(List.of("tenant", "external_id")), true, false,
                    Map.of("tenant", TapstateType.STRING, "external_id", TapstateType.INT64), true));
        }

        @Override public SinkWriter getEx() {
            return new SinkWriter() {
                @Override public java.util.concurrent.CompletionStage<WriteResult> write(List<Envelope> rows) {
                    var captured = FILTERED_WRITES.computeIfAbsent(destination,
                            ignored -> Collections.synchronizedList(new ArrayList<>()));
                    boolean finished;
                    synchronized (captured) {
                        int previous = captured.size();
                        captured.addAll(rows);
                        finished = expectedRows > 0 ? previous < expectedRows && captured.size() >= expectedRows
                                : rows.stream().anyMatch(row -> row.ts() == 7);
                    }
                    if (finished) {
                        transformedWrite.countDown();
                        if (transformedWrite.getCount() == 0) filteredWritesDone.complete(null);
                    }
                    return CompletableFuture.completedFuture(new WriteResult(rows.size()));
                }

                @Override public void close() {}
            };
        }
    }

    private static final class TargetFactory implements SupplierEx<SinkWriter>, FixtureTargetConstraints {
        private final TargetKeyConstraints constraints;
        private final boolean observeWrite;

        TargetFactory() {
            this(TargetKeyConstraints.unknown(), false);
        }

        TargetFactory(TargetKeyConstraints constraints, boolean observeWrite) {
            this.constraints = constraints;
            this.observeWrite = observeWrite;
        }

        @Override public SinkWriter getEx() {
            WRITER_OPENS.incrementAndGet();
            return new SinkWriter() {
                @Override public java.util.concurrent.CompletionStage<WriteResult> write(List<Envelope> rows) {
                    WRITES.addAndGet(rows.size());
                    if (observeWrite) targetWrite.complete(null);
                    return CompletableFuture.completedFuture(new WriteResult(rows.size()));
                }
                @Override public void close() {}
            };
        }
        @Override public void prepareTargets(HazelcastInstance member) {}
        @Override public boolean supportsParallelKeyMoves() { return true; }
        @Override public Map<String, TargetKeyConstraints> prepareTargetConstraints(HazelcastInstance member) {
            PREPARATIONS.incrementAndGet();
            return Map.of("orders", constraints);
        }
    }

    private static Config config(String name) {
        var c = new Config().setClusterName(name);
        c.getJetConfig().setEnabled(true).setCooperativeThreadCount(2);
        c.setProperty("hazelcast.phone.home.enabled", "false");
        c.setProperty("hazelcast.shutdownhook.enabled", "false");
        c.setProperty("hazelcast.logging.type", "none");
        c.getNetworkConfig().setPort(15895).setPortAutoIncrement(true).setPortCount(2);
        var join = c.getNetworkConfig().getJoin();
        join.getAutoDetectionConfig().setEnabled(false);
        join.getMulticastConfig().setEnabled(false);
        join.getTcpIpConfig().setEnabled(true).setMembers(List.of("127.0.0.1:15895", "127.0.0.1:15896"));
        c.getNetworkConfig().getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        c.getSerializationConfig().addSerializerConfig(new SerializerConfig().setTypeClass(Envelope.class)
                .setImplementation(new EnvelopeSerializer()));
        return c;
    }
}
