package io.tapstate.runtime.srs;

import static com.hazelcast.jet.core.Edge.between;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.hazelcast.cluster.Address;
import com.hazelcast.collection.IList;
import com.hazelcast.config.Config;
import com.hazelcast.config.InMemoryFormat;
import com.hazelcast.config.RingbufferConfig;
import com.hazelcast.config.SerializerConfig;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.Job;
import com.hazelcast.jet.config.EdgeConfig;
import com.hazelcast.jet.core.AbstractProcessor;
import com.hazelcast.jet.core.DAG;
import com.hazelcast.jet.core.JobStatus;
import com.hazelcast.jet.core.Processor;
import com.hazelcast.jet.core.ProcessorMetaSupplier;
import com.hazelcast.jet.core.ProcessorSupplier;
import com.hazelcast.jet.core.Vertex;
import com.hazelcast.jet.core.Watermark;
import com.hazelcast.jet.core.processor.Processors;
import com.hazelcast.jet.core.processor.SinkProcessors;
import com.hazelcast.jet.core.test.TestOutbox;
import com.hazelcast.jet.core.test.TestProcessorMetaSupplierContext;
import com.hazelcast.jet.core.test.TestProcessorSupplierContext;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.lifecycle.AwaitedLoad;
import io.tapstate.runtime.engine.LoadGate;
import io.tapstate.core.lifecycle.LoadLandings;
import io.tapstate.runtime.engine.SinkAck;
import io.tapstate.runtime.engine.SinkAckFactory;
import io.tapstate.spi.capture.SourcePosition;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.LongConsumer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The core-API projected source over a per-table change ring: a {@code ProcessorMetaSupplier} that tails the
 * ring and emits each change already projected to the transform-facing {@link Envelope} currency - the shape
 * the engine's DAG builder wires as a source vertex. Where {@link SrsRingSourceTest} proves the pipeline-API
 * source over raw {@link SrsItem}s, this proves the core-API vertex that injects the stream name and carries
 * the source position into the envelope, runs inside a real Jet job, stays live as a tail, honours
 * backpressure without loss, and publishes its read cursor member-side. Runs over one embedded Jet-enabled
 * member (ring capacity 8).
 */
class SrsSourceProcessorTest {

    private static final String CURSOR_KEY = "test.source.cursor";
    private static final String PIPELINE = "orders_pipeline";

    private static HazelcastInstance hz;

    @BeforeAll
    static void startMember() {
        Config config = new Config();
        config.setClusterName("srs-source-p-test-" + System.nanoTime());
        config.setProperty("hazelcast.phone.home.enabled", "false");
        config.setProperty("hazelcast.shutdownhook.enabled", "false");
        config.getNetworkConfig().getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        config.getNetworkConfig().getJoin().getAutoDetectionConfig().setEnabled(false);
        config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false);
        config.getJetConfig().setEnabled(true);
        config.addRingBufferConfig(new RingbufferConfig("srs.*")
                .setCapacity(8)
                .setInMemoryFormat(InMemoryFormat.OBJECT)
                .setTimeToLiveSeconds(0)
                .setBackupCount(0));
        config.getSerializationConfig().addSerializerConfig(
                new SerializerConfig().setImplementation(new SrsItemSerializer()).setTypeClass(SrsItem.class));
        hz = Hazelcast.newHazelcastInstance(config);
    }

    @AfterAll
    static void stopMember() {
        if (hz != null) {
            hz.shutdown();
        }
    }

    @Test void nativeRecoveryUsesTheSavedArrivalFloorBeforeTheRequestedFreshStart() throws Exception {
        String ring = "srs.chain.native-floor", sink = "out-native-floor";
        var rows = new java.util.TreeMap<Long,io.tapstate.spi.store.SrsLogRecord>();
        var hot = new SrsRingbuffer(hz.getRingbuffer(ring));
        for (int i=0;i<4;i++) {
            hot.append(new SrsItem(new SourcePosition("w"+i),Op.INSERT,1,null,Map.of("id",i),0,null,1));
            rows.put((long)i,new io.tapstate.spi.store.SrsLogRecord("w"+i,Op.INSERT,1,null,Map.of("id",i),0,1));
        }
        io.tapstate.spi.store.SrsLogStore log = new io.tapstate.spi.store.SrsLogStore() {
            @Override public long largestSequence(String name) { return 3; }
            @Override public java.util.Optional<io.tapstate.spi.store.SrsLogRecord> load(String name,long seq) { return java.util.Optional.ofNullable(rows.get(seq)); }
            @Override public void store(String r,long q,io.tapstate.spi.store.SrsLogRecord value) { throw new AssertionError(); }
            @Override public void storeAll(String r,long q,List<io.tapstate.spi.store.SrsLogRecord> value) { throw new AssertionError(); }
            @Override public void trim(String r,long q) { throw new AssertionError(); }
        };
        hz.getUserContext().put(CaptureRunUnit.SRS_LOG_USER_CONTEXT_KEY,log);
        var cursor = new java.util.concurrent.atomic.AtomicLong(-1); hz.getUserContext().put("native-floor-read",cursor);
        var out = hz.<String>getList(sink); var job = hz.getJet().newJob(projectedDag(ring,"orders",sink,1024,new NativeRecoveryPublisher(1)));
        try {
            long until = System.nanoTime()+TimeUnit.SECONDS.toNanos(10);
            while(cursor.get()!=3 && !job.getFuture().isDone() && System.nanoTime()<until) Thread.sleep(10);
            assertThat(cursor).hasValue(3); awaitSize(out,2);
            assertThat(out).containsExactly("orders|w2|2|1:2","orders|w3|3|1:3");
        } finally {
            job.cancel(); hz.getUserContext().remove(CaptureRunUnit.SRS_LOG_USER_CONTEXT_KEY); hz.getUserContext().remove("native-floor-read"); out.destroy();
        }
    }
    @Test void aNativeReaderWithNoDurableLogRefusesBeforeAnyHotProjection() throws Exception {
        String ring="srs.chain.native-unbound",sink="out-native-unbound"; fill(ring,1);
        var out=hz.<String>getList(sink); var job=hz.getJet().newJob(projectedDag(ring,"orders",sink,1024,new NativeRecoveryPublisher(-1)));
        try {
            long until=System.nanoTime()+TimeUnit.SECONDS.toNanos(10);
            while(out.isEmpty() && !job.getFuture().isDone() && System.nanoTime()<until) Thread.sleep(10);
            assertThat(job.getFuture().isCompletedExceptionally()).isTrue();
            assertThatThrownBy(() -> job.getFuture().join()).hasStackTraceContaining(CaptureError.SRS_NOT_RECOVERABLE.code());
            assertThat(out).isEmpty();
        } finally { if(!job.getFuture().isDone()) job.cancel(); out.destroy(); }
    }

    @Test void sharedConsumersCountOnlyTheirOwnReplayAndPrivateSnapshot() throws Exception {
        String ring = "srs.chain.arrival-account", other = "srs.chain.other-arrivals";
        fill(ring, 3); fill(other, 5);
        var buffer = new SnapshotBuffer();
        buffer.append("later-run", ring, snapshotRow(100));
        hz.getUserContext().put(SnapshotBuffer.USER_CONTEXT_KEY, buffer);
        var first = hz.getJet().newJob(projectedDag(ring, "orders", "out-arrival-first", 1024,
                SrsReadCursorPublisherFactory.NONE));
        Job later = null;
        try {
            awaitSize(hz.getList("out-arrival-first"), 3);
            var graph = new DAG();
            var source = graph.newVertex("source", SrsSourceProcessor.metaSupplier("later-run", ring,
                    "orders", StartFrom.earliest(), 1L, 1L, SrsReadCursorPublisherFactory.NONE, null,
                    SourcePlacement.anyMember()));
            var project = graph.newVertex("project", Processors.mapP(SrsSourceProcessorTest::describe)).localParallelism(1);
            var sink = graph.newVertex("sink", SinkProcessors.writeListP("out-arrival-later")).localParallelism(1);
            graph.edge(between(source, project)).edge(between(project, sink));
            later = hz.getJet().newJob(graph, new com.hazelcast.jet.config.JobConfig().setName("arrival-later"));
            awaitSize(hz.getList("out-arrival-later"), 2);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while ((first.getMetrics().get("sourceRowsIn.i.orders").stream()
                    .mapToLong(value -> value.value()).sum() != 3
                    || later.getMetrics().get("sourceRowsIn.i.orders").isEmpty())
                    && System.nanoTime() < deadline) Thread.sleep(50);
            assertThat(first.getMetrics().get("sourceRowsIn.i.orders").stream().mapToLong(value -> value.value()).sum()).isEqualTo(3);
            assertThat(later.getMetrics().get("sourceRowsIn.i.orders").stream().mapToLong(value -> value.value()).sum()).isOne();
            assertThat(later.getMetrics().get("sourceRowsIn.r.orders").stream().mapToLong(value -> value.value()).sum()).isOne();
            assertThat(later.getMetrics().get("sourceBytesIn.orders").stream().mapToLong(value -> value.value()).sum()).isPositive();
            assertThat(later.getMetrics().get("sourceCountingSince")).isNotEmpty();
            assertThat(later.getMetrics().metrics()).doesNotContain("sourceRowsIn.i.other");
            var reading = new io.tapstate.runtime.engine.Engine(hz).capturedRows("arrival-later");
            assertThat(reading.rowsByTableAndOp()).containsExactly(Map.entry("orders", Map.of("i", 1L, "r", 1L)));
            assertThat(reading.bytesByTable().get("orders")).isPositive();
            assertThat(reading.countingSince()).isNotNull();
        } finally {
            first.cancel(); if (later != null) later.cancel();
            hz.getUserContext().remove(SnapshotBuffer.USER_CONTEXT_KEY);
            hz.getList("out-arrival-first").destroy(); hz.getList("out-arrival-later").destroy();
        }
    }
    private record NativeRecoveryPublisher(long floor) implements SrsReadCursorPublisherFactory {
        @Override public boolean requiresDurableLog() { return true; }
        @Override public java.util.OptionalLong recoverySequence(HazelcastInstance member) { return java.util.OptionalLong.of(floor); }
        @Override public LongConsumer resolve(HazelcastInstance member) {
            return sequence -> { var counter=member.getUserContext().get("native-floor-read"); if(counter instanceof java.util.concurrent.atomic.AtomicLong value) value.set(sequence); };
        }
    }

    static final String MODEL_CHECKS = "test.source.model.checks";
    static final String MODEL_CURSOR = "test.source.model.cursor";
    @Test
    void modelVerifierMustRunBeforeAHotItemIsProjectedOrItsReadCursorAdvances() throws Exception {
        String ring="srs.chain.model-rejection",sink="out-model-rejection";fill(ring,1);
        var checks=new AtomicInteger();var cursor=new java.util.concurrent.atomic.AtomicLong(-1);
        hz.getUserContext().put(MODEL_CHECKS,checks);hz.getUserContext().put(MODEL_CURSOR,cursor);
        var out=hz.<String>getList(sink);Job job=hz.getJet().newJob(projectedDag(ring,"orders",sink,1024,new ModelVerifyingPublisher()));
        try {
            long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(10);
            while(out.isEmpty()&&!job.getFuture().isDone()&&System.nanoTime()<deadline) Thread.sleep(10);
            assertThat(checks.get()).as("the member model check ran before projection").isPositive();
            assertThatThrownBy(() -> job.getFuture().get(10,TimeUnit.SECONDS)).hasStackTraceContaining("TS0480019");
            assertThat(out).isEmpty();assertThat(cursor.get()).isEqualTo(-1);
        } finally {
            if(!job.getFuture().isDone())job.cancel();hz.getUserContext().remove(MODEL_CHECKS);hz.getUserContext().remove(MODEL_CURSOR);out.destroy();
        }
    }
    record ModelVerifyingPublisher() implements SrsReadCursorPublisherFactory {
        @Override public LongConsumer resolve(HazelcastInstance member) {
            return sequence -> ((java.util.concurrent.atomic.AtomicLong)member.getUserContext().get(MODEL_CURSOR)).set(sequence);
        }
        @Override public SrsEventModelVerifier modelVerifier(HazelcastInstance member,String ring) {
            return (item,sequence) -> {
                ((AtomicInteger)member.getUserContext().get(MODEL_CHECKS)).incrementAndGet();
                throw new io.tapstate.core.common.TapstateException(io.tapstate.spi.store.IoError.SRS_EVENT_MODEL_UNAVAILABLE,
                        Map.of("ring",ring,"epoch",String.valueOf(item.epoch()),"version",String.valueOf(item.schemaVer())),null);
            };
        }
    }

    @Test
    void streams_changes_projected_to_envelopes_carrying_the_stream_name_and_source_position()
            throws InterruptedException {
        fill("srs.chain.orders", 5);

        // source -> project(Envelope to an assertable string) -> list. The projection is what a raw-SrsItem
        // source could not do: it injects the stream name and lifts the position token into the envelope.
        List<String> out = runProjectedToStrings("srs.chain.orders", "orders", "out-orders", 5, 1024);

        assertThat(out).containsExactly(
                "orders|w0|0|1:0", "orders|w1|1|1:1", "orders|w2|2|1:2", "orders|w3|3|1:3", "orders|w4|4|1:4");
    }

    @Test
    void loses_no_change_when_the_downstream_backpressures() throws InterruptedException {
        fill("srs.chain.bp", 6);

        // A one-deep edge queue forces the source's outbox to reject mid-fill, so the source must buffer the
        // unemitted remainder and finish it on a later run rather than advancing past it. Every change still
        // arrives, in order - the proof the projected source honours Jet backpressure without dropping a read.
        List<String> out = runProjectedToStrings("srs.chain.bp", "orders", "out-bp", 6, 1);

        assertThat(out).containsExactly(
                "orders|w0|0|1:0", "orders|w1|1|1:1", "orders|w2|2|1:2", "orders|w3|3|1:3", "orders|w4|4|1:4", "orders|w5|5|1:5");
    }

    @Test
    void keeps_tailing_the_ring_after_it_has_drained_the_initial_backlog() throws InterruptedException {
        fill("srs.chain.live", 3);

        // A change ring is a live tail, not a bounded read: once the initial backlog drains the source must
        // stay running and pick up changes appended afterwards. If it completed on catching up, an append made
        // while the job runs would never be tailed - fatal for a source whose offset truth is not in Jet state.
        Job job = hz.getJet().newJob(projectedDag(
                "srs.chain.live", "orders", "out-live", 1024, SrsReadCursorPublisherFactory.NONE));
        IList<String> out = hz.getList("out-live");
        try {
            awaitSize(out, 3);
            assertThat(job.getStatus()).isEqualTo(JobStatus.RUNNING);

            // Append after the job is already running: a live tail must deliver it.
            new SrsRingbuffer(hz.getRingbuffer("srs.chain.live"))
                    .append(new SrsItem(new SourcePosition("w3"), Op.INSERT, 1L, null, Map.of("id", 3), 0L));
            awaitSize(out, 4);

            assertThat(out).containsExactly(
                    "orders|w0|0|1:0", "orders|w1|1|1:1", "orders|w2|2|1:2", "orders|w3|3|1:3");
        } finally {
            job.cancel();
        }
    }

    @Test
    void aRunCarryingOnPastAConfirmedChangeStreamsOnlyWhatCameAfterIt() throws InterruptedException {
        fill("srs.chain.resume", 4);

        // The ring outlived the run that confirmed changes 0 and 1. The run replacing it carries on past them;
        // one started at the head would stream all four and hand the target the first two again.
        DAG dag = new DAG();
        Vertex source = dag.newVertex("source", SrsSourceProcessor.metaSupplier(
                PIPELINE, "srs.chain.resume", "orders", StartFrom.earliest(), 1L, 1L,
                SrsReadCursorPublisherFactory.NONE, null, SourcePlacement.anyMember()));
        Vertex project = dag.newVertex("project", Processors.mapP(SrsSourceProcessorTest::describe))
                .localParallelism(1);
        Vertex sink = dag.newVertex("sink", SinkProcessors.writeListP("out-resume")).localParallelism(1);
        dag.edge(between(source, project)).edge(between(project, sink));
        Job job = hz.getJet().newJob(dag);
        IList<String> out = hz.getList("out-resume");
        try {
            awaitSize(out, 2);
            assertThat(out).containsExactly("orders|w2|2|1:2", "orders|w3|3|1:3");
        } finally {
            job.cancel();
        }
    }

    @Test
    void publishes_the_read_cursor_member_side_as_it_drains() throws InterruptedException {
        PUBLISHED.clear();
        fill("srs.chain.cursor", 5);

        // The factory must resolve its sink off the member the source runs on: it is bound into the member's
        // user context and read back through the member argument, so a source that resolved with a wrong or
        // null instance would fail here rather than silently reporting nothing.
        hz.getUserContext().put(CURSOR_KEY, (LongConsumer) SrsSourceProcessorTest::collect);
        SrsReadCursorPublisherFactory factory =
                member -> (LongConsumer) member.getUserContext().get(CURSOR_KEY);
        Job job = hz.getJet().newJob(projectedDag("srs.chain.cursor", "orders", "out-cursor", 1024, factory));
        IList<String> out = hz.getList("out-cursor");
        try {
            awaitSize(out, 5);
        } finally {
            job.cancel();
            hz.getUserContext().remove(CURSOR_KEY);
        }

        // The source reports its read progress member-side: the last sequence it read (4, the 5th change).
        assertThat(PUBLISHED).isNotEmpty();
        assertThat(PUBLISHED.get(PUBLISHED.size() - 1)).isEqualTo(4L);
    }

    @Test
    void emits_all_buffered_snapshot_rows_before_it_tails_the_ring() throws InterruptedException {
        // A snapshot buffer bound member-side carries the source's snapshot rows; the ring holds the cdc tail.
        // The source must drain the whole buffer first, then tail the ring -- snapshot (op r, no position)
        // strictly before cdc (op i, positioned), the ordering that keeps a stale snapshot from landing after
        // a newer change. Distinct id ranges make the two streams unmistakable in the observed order.
        SnapshotBuffer buffer = new SnapshotBuffer();
        buffer.append(PIPELINE, "srs.chain.snapfirst", snapshotRow(100));
        buffer.append(PIPELINE, "srs.chain.snapfirst", snapshotRow(101));
        buffer.append(PIPELINE, "srs.chain.snapfirst", snapshotRow(102));
        fill("srs.chain.snapfirst", 2);
        hz.getUserContext().put(SnapshotBuffer.USER_CONTEXT_KEY, buffer);

        List<String> out;
        try {
            out = runProjectedToStrings("srs.chain.snapfirst", "orders", "out-snapfirst", 5, 1024);
        } finally {
            hz.getUserContext().remove(SnapshotBuffer.USER_CONTEXT_KEY);
        }

        // The three snapshot rows (no source position) come first, in buffered order, then the two cdc changes.
        assertThat(out).containsExactly(
                "orders|null|100|null", "orders|null|101|null", "orders|null|102|null", "orders|w0|0|1:0", "orders|w1|1|1:1");
    }

    @Test
    void everyChangeOfAGenerationOutranksEverySnapshotRowOfIt() throws InterruptedException {
        // The snapshot phase stamps its rows with the generation the snapshot began in before they reach the
        // buffer; the ring's changes take the same generation and the sequence the ring assigned them.
        SnapshotBuffer buffer = new SnapshotBuffer();
        buffer.append(PIPELINE, "srs.chain.inv1", snapshotRow(100).withOrder(SourceOrder.snapshotRow(1L)));
        buffer.append(PIPELINE, "srs.chain.inv1", snapshotRow(101).withOrder(SourceOrder.snapshotRow(1L)));
        fill("srs.chain.inv1", 2);
        hz.getUserContext().put(SnapshotBuffer.USER_CONTEXT_KEY, buffer);

        List<String> out;
        try {
            out = runProjectedToStrings("srs.chain.inv1", "orders", "out-inv1", 4, 1024);
        } finally {
            hz.getUserContext().remove(SnapshotBuffer.USER_CONTEXT_KEY);
        }

        // This is what makes a snapshot safe to replay against a stream that has already moved on: the two
        // are ordered against each other, and every change of the generation wins. Asserting only that the
        // rows arrive first would pass on a source that emits them in order but leaves them unordered --
        // and a stateful node reorders on the order, not on arrival.
        assertThat(out).containsExactly(
                "orders|null|100|1:" + SourceOrder.SNAPSHOT_SEQ,
                "orders|null|101|1:" + SourceOrder.SNAPSHOT_SEQ,
                "orders|w0|0|1:0",
                "orders|w1|1|1:1");
    }

    @Test
    void staysLiveOnceItsRowsAreOutAndItsRingIsOneNobodyFills() throws InterruptedException {
        // A source reading no chain of its own - its rows come from the snapshot buffer and its ring is one
        // nobody fills - has nothing left to do the moment the buffer is drained. It must keep running
        // anyway, because a source finishing is what lets every vertex behind it finish in turn, and a
        // vertex finishing is the one event that raises a bound above what an instance promised: with no
        // queue left to hold the bound down, the engine offers the highest value any of them ever reported.
        // A frontier handed that carries over whatever a finishing vertex was still holding and had never
        // sent, and nothing anywhere reports it. Nothing else in this vertex enforces that, so a bounded
        // read added later - the very shape this one stands in for - would take the property away silently.
        SnapshotBuffer buffer = new SnapshotBuffer();
        buffer.append(PIPELINE, "srs.chain.nofinish", snapshotRow(100));
        buffer.append(PIPELINE, "srs.chain.nofinish", snapshotRow(101));
        hz.getUserContext().put(SnapshotBuffer.USER_CONTEXT_KEY, buffer);

        Job job = hz.getJet().newJob(projectedDag(
                "srs.chain.nofinish", "orders", "out-nofinish", 1024, SrsReadCursorPublisherFactory.NONE, 0L));
        try {
            awaitSize(hz.getList("out-nofinish"), 2);
            Thread.sleep(500);

            assertThat(job.getStatus())
                    .describedAs("the source finished once it had nothing left to read, which finishes every "
                            + "vertex behind it and hands the sink a bound nobody stands behind")
                    .isEqualTo(JobStatus.RUNNING);
        } finally {
            job.cancel();
            hz.getUserContext().remove(SnapshotBuffer.USER_CONTEXT_KEY);
        }
    }

    @Test
    void snapshotOnlySourceNeverReadsPastOrFutureChangesFromTheSharedRing() throws InterruptedException {
        String ringName = "srs.chain.snapshot-only";
        SnapshotBuffer buffer = new SnapshotBuffer();
        buffer.append(PIPELINE, ringName, snapshotRow(100).withOrder(SourceOrder.snapshotRow(7L)));
        fill(ringName, 2);
        hz.getUserContext().put(SnapshotBuffer.USER_CONTEXT_KEY, buffer);

        DAG dag = new DAG();
        Vertex source = dag.newVertex("source", SrsSourceProcessor.snapshotOnlyMetaSupplier(
                PIPELINE, ringName, "orders", 7L, null, SourcePlacement.anyMember()));
        Vertex project = dag.newVertex("project", Processors.mapP(SrsSourceProcessorTest::describe))
                .localParallelism(1);
        Vertex sink = dag.newVertex("sink", SinkProcessors.writeListP("out-snapshot-only"))
                .localParallelism(1);
        dag.edge(between(source, project)).edge(between(project, sink));

        Job job = hz.getJet().newJob(dag);
        IList<String> out = hz.getList("out-snapshot-only");
        try {
            awaitSize(out, 1);
            Thread.sleep(500);
            assertThat(out).containsExactly("orders|null|100|7:" + SourceOrder.SNAPSHOT_SEQ);

            new SrsRingbuffer(hz.getRingbuffer(ringName))
                    .append(new SrsItem(new SourcePosition("w2"), Op.INSERT, 1L, null, Map.of("id", 2), 0L));
            Thread.sleep(500);

            assertThat(out).containsExactly("orders|null|100|7:" + SourceOrder.SNAPSHOT_SEQ);
            assertThat(job.getStatus()).isEqualTo(JobStatus.RUNNING);
        } finally {
            job.cancel();
            hz.getUserContext().remove(SnapshotBuffer.USER_CONTEXT_KEY);
            out.destroy();
        }
    }

    @Test
    void aSnapshotOnlySourceEndsAfterItsDeclaredLoadIncludingAnEmptyLoad() throws Exception {
        for (int rows : List.of(0, 3)) {
            exerciseDeclaredBufferSource(rows, false);
        }
    }

    @Test
    void aDirectChangeSourceKeepsReadingAfterItsLoadEndsAndItsBufferGoesQuiet() throws Exception {
        exerciseDeclaredBufferSource(3, true);
    }

    @Test
    void aQuietSharedRingStillReportsTheConsumerIsReady() throws Exception {
        String ring = "srs.chain.ready-empty";
        String output = "out-ready-empty";
        var cdcReady = new java.util.concurrent.CompletableFuture<Long>();
        hz.getUserContext().put(ChangeStreamReadyObserver.USER_CONTEXT_KEY,
                (ChangeStreamReadyObserver) (identity, job, execution, at) -> cdcReady.complete(job));
        Job job = hz.getJet().newJob(projectedDag(ring, "orders", output, 1024, SrsReadCursorPublisherFactory.NONE));
        var rows = hz.getList(output);
        try {
            assertThat(cdcReady.get(5, TimeUnit.SECONDS)).isEqualTo(job.getId());
            assertThat(rows).isEmpty();
        } finally {
            job.cancel();
            hz.getUserContext().remove(ChangeStreamReadyObserver.USER_CONTEXT_KEY);
            rows.destroy();
        }
    }

    private void exerciseDeclaredBufferSource(int rows, boolean direct) throws Exception {
        String ring = "srs.chain.bounded-" + rows + "-" + direct;
        String output = "out-bounded-" + rows + "-" + direct;
        SnapshotBuffer buffer = new SnapshotBuffer();
        buffer.declareSnapshot(PIPELINE, ring);
        hz.getUserContext().put(SnapshotBuffer.USER_CONTEXT_KEY, buffer);
        var initialModes = new CopyOnWriteArrayList<String>();
        var cdcReady = new java.util.concurrent.CompletableFuture<Long>();
        hz.getUserContext().put(ChangeStreamReadyObserver.USER_CONTEXT_KEY,
                (ChangeStreamReadyObserver) (identity, job, execution, at) -> cdcReady.complete(job));
        hz.getUserContext().put(SourceInitialLoadObserver.USER_CONTEXT_KEY, (SourceInitialLoadObserver) (member, identity, job, execution, stream, index, mode, epoch) -> {
            assertThat(member.getCluster().getLocalMember().getUuid()).isEqualTo(hz.getCluster().getLocalMember().getUuid()); assertThat(stream).isEqualTo("orders"); assertThat(epoch).isEqualTo(1);
            assertThat(job).isNotZero(); assertThat(execution).isNotZero(); initialModes.add(mode);
        });
        DAG dag = new DAG();
        ProcessorMetaSupplier supplier = direct
                ? SrsSourceProcessor.directMetaSupplier(PIPELINE, ring, "orders", 1L,
                        RECORDED_STAMP, SourcePlacement.anyMember())
                : SrsSourceProcessor.snapshotOnlyMetaSupplier(PIPELINE, ring, "orders", 1L,
                        RECORDED_STAMP, SourcePlacement.anyMember());
        // Native multi-writer sinks install this gate even for a load without a CDC tail.
        supplier = new LoadGate(SinkAckFactory.NONE,
                List.of(new AwaitedLoad("target", "orders", List.of("target#0")))).appliedTo(supplier);
        Vertex source = dag.newVertex("source", supplier);
        Vertex project = dag.newVertex("project", Processors.mapP(SrsSourceProcessorTest::describe))
                .localParallelism(1);
        Vertex sink = dag.newVertex("sink", SinkProcessors.writeListP(output)).localParallelism(1);
        dag.edge(between(source, project).setConfig(new EdgeConfig().setQueueSize(1)))
                .edge(between(project, sink));
        Job job = hz.getJet().newJob(dag);
        IList<String> out = hz.getList(output);
        try {
            long initialDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (initialModes.isEmpty() && System.nanoTime() - initialDeadline < 0) Thread.sleep(10);
            assertThat(initialModes).containsExactly("SNAPSHOT");
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (job.getStatus() != JobStatus.RUNNING && System.nanoTime() < deadline) {
                Thread.sleep(20);
            }
            assertThat(job.getStatus()).as("an empty buffer is not end of input").isEqualTo(JobStatus.RUNNING);
            buffer.handoff(PIPELINE, ring).changesReady();
            assertThat(cdcReady).as("the declared snapshot still prevents CDC").isNotDone();
            for (int row = 0; row < rows; row++) {
                buffer.append(PIPELINE, ring, snapshotRow(row).withOrder(SourceOrder.snapshotRow(1L)));
            }
            buffer.endSnapshot(PIPELINE, ring);
            if (direct) {
                awaitSize(out, rows);
                assertThat(cdcReady.get(5, TimeUnit.SECONDS)).isEqualTo(job.getId());
                assertThat(out).hasSize(rows);
                Thread.sleep(300);
                assertThat(job.getStatus()).isEqualTo(JobStatus.RUNNING);
                buffer.append(PIPELINE, ring, snapshotRow(99).withOrder(new SourceOrder(1L, 1L)));
                awaitSize(out, rows + 1);
                assertThat(job.getStatus()).as("a later change must still be consumed").isEqualTo(JobStatus.RUNNING);
            } else {
                job.getFuture().get(5, TimeUnit.SECONDS);
                assertThat(job.getStatus()).isEqualTo(JobStatus.COMPLETED);
                assertThat(out).hasSize(rows);
                assertThat(cdcReady).as("a bounded source has no CDC stream").isNotDone();
            }
        } finally {
            if (!job.getStatus().isTerminal()) {
                job.cancel();
            }
            hz.getUserContext().remove(SnapshotBuffer.USER_CONTEXT_KEY);
            hz.getUserContext().remove(SourceInitialLoadObserver.USER_CONTEXT_KEY);
            hz.getUserContext().remove(ChangeStreamReadyObserver.USER_CONTEXT_KEY);
            out.destroy();
        }
    }

    @Test void aNoInitialLoadReceiptIsActualAndAnObservationRefusalDoesNotStopTheSource() throws Exception {
        String ring = "srs.chain.no-initial-observation", output = "out-no-initial-observation";
        var buffer = new SnapshotBuffer(); var modes = new CopyOnWriteArrayList<String>();
        hz.getUserContext().put(SnapshotBuffer.USER_CONTEXT_KEY, buffer);
        hz.getUserContext().put(SourceInitialLoadObserver.USER_CONTEXT_KEY, (SourceInitialLoadObserver) (member, identity, job, execution, stream, index, mode, epoch) -> {
            modes.add(mode);
            throw new io.tapstate.core.common.TapstateException(CaptureError.OBSERVER_FAILED,
                    Map.of("captureId", "test", "openingId", "test", "phase", "initial-metadata"), null);
        });
        var dag = new DAG(); var source = dag.newVertex("source", SrsSourceProcessor.directMetaSupplier(PIPELINE, ring, "orders", 1, RECORDED_STAMP, SourcePlacement.anyMember()));
        var sink = dag.newVertex("sink", SinkProcessors.writeListP(output)); dag.edge(between(source, sink)); var job = hz.getJet().newJob(dag);
        try {
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5); while (modes.isEmpty() && System.nanoTime() - until < 0) Thread.sleep(10);
            assertThat(modes).containsExactly("NO_INITIAL_LOAD");
            assertThat(job.getStatus()).isEqualTo(JobStatus.RUNNING); assertThat(hz.getList(output)).isEmpty();
        } finally {
            job.cancel(); hz.getUserContext().remove(SourceInitialLoadObserver.USER_CONTEXT_KEY); hz.getUserContext().remove(SnapshotBuffer.USER_CONTEXT_KEY); hz.getList(output).destroy();
        }
    }

    @Test
    void refusesAChangeFoundOnARingWhoseChainHasNoGenerationOpen() throws InterruptedException {
        // A source with no generation reads no chain of its own, so its ring is one nobody fills. A change
        // sitting on it means a capture is writing a chain that was never opened -- and the alternative to
        // refusing it is putting every change of this job below every real generation, which reorders data
        // silently and no assertion on the rows would catch.
        fill("srs.chain.nogen", 2);

        Job job = hz.getJet().newJob(new DAG().vertex(new Vertex("source",
                SrsSourceProcessor.metaSupplier(PIPELINE, "srs.chain.nogen", "orders", StartFrom.earliest(), 0L,
                        SrsReadCursorPublisherFactory.NONE, SourcePlacement.anyMember()))));

        assertThatThrownBy(() -> job.join())
                .hasMessageContaining("srs.chain.nogen")
                .hasMessageContaining("no ring generation open");
    }

    @Test
    void tails_the_ring_unchanged_when_no_snapshot_buffer_is_bound() throws InterruptedException {
        // The cdc-only path: no buffer bound, so the source behaves exactly as before -- pure ring tail.
        fill("srs.chain.nobuffer", 3);

        List<String> out = runProjectedToStrings("srs.chain.nobuffer", "orders", "out-nobuffer", 3, 1024);

        assertThat(out).containsExactly("orders|w0|0|1:0", "orders|w1|1|1:1", "orders|w2|2|1:2");
    }

    @Test
    void stampsTheFrontierAtTheLastChangeItHasEmitted() throws InterruptedException {
        SEEN.clear();
        fill("srs.chain.bound", 3);

        // A source is the only vertex that can say a change exists at all, so the frontier starts here. What a
        // bound is encoded as belongs to whoever wires the job -- this ring knows a sequence, not an axis or a
        // packing -- so the test stamps its own: axis 7, the sequence itself.
        runRecordingBounds("srs.chain.bound", "orders", "out-bound", 3, 1024, "b:7:3");

        // The bound trails the changes it stands for. A source that spoke first would be promising changes
        // still sitting in its own outbox, and nothing later takes such a promise back.
        assertThat(SEEN).containsSubsequence("i:0", "i:1", "i:2", "b:7:3");
    }

    @Test
    void promisesTheSnapshotIsThroughOnceItsRowsHaveLeft() throws InterruptedException {
        SEEN.clear();
        SnapshotBuffer buffer = new SnapshotBuffer();
        buffer.append(PIPELINE, "srs.chain.boundsnap", snapshotRow(100).withOrder(SourceOrder.snapshotRow(1L)));
        buffer.append(PIPELINE, "srs.chain.boundsnap", snapshotRow(101).withOrder(SourceOrder.snapshotRow(1L)));
        hz.getUserContext().put(SnapshotBuffer.USER_CONTEXT_KEY, buffer);

        try {
            // Nothing is ever written to this ring: a full load is exactly the run where no change exists yet.
            runRecordingBounds("srs.chain.boundsnap", "orders", "out-boundsnap", 2, 1024, "b:7:0");

            // Every row of one snapshot carries the reserved position, so no higher position of this table
            // will ever settle while the load runs. Saying nothing until the first change leaves a sink with
            // no second proof to close those rows on, and a table read in full that nothing records as
            // written -- read again from the start on the next resume, for as long as the load lasts.
            assertThat(SEEN).containsSubsequence("i:100", "i:101", "b:7:0");
        } finally {
            hz.getUserContext().remove(SnapshotBuffer.USER_CONTEXT_KEY);
        }
    }

    @Test
    void neverPromisesAChangeStillWaitingInItsOwnBuffer() throws InterruptedException {
        SEEN.clear();
        fill("srs.chain.boundbp", 6);

        // A one-deep edge queue makes the outbox refuse mid-batch, so the source finishes emitting the read
        // remainder on a later run. A bound worked out while part of that batch is still buffered would be
        // claiming changes that have not left this vertex, and no later message takes such a claim back.
        runRecordingBounds("srs.chain.boundbp", "orders", "out-boundbp", 6, 1, "b:7:6");

        assertThat(SEEN).containsSubsequence("i:5", "b:7:6");
    }

    @Test
    void retriesARefusedBoundExactlyOnceWhenTheOutboxHasRoom() throws Exception {
        String ringName = "srs.chain.refused-bound";
        SnapshotBuffer buffer = new SnapshotBuffer();
        buffer.append(PIPELINE, ringName, snapshotRow(100).withOrder(SourceOrder.snapshotRow(1L)));
        hz.getUserContext().put(SnapshotBuffer.USER_CONTEXT_KEY, buffer);
        ProcessorMetaSupplier meta = SrsSourceProcessor.snapshotOnlyMetaSupplier(
                PIPELINE, ringName, "orders", 1L, RECORDED_STAMP, SourcePlacement.anyMember());
        try {
            withOneSlotOutbox(meta, (processor, outbox) -> {
                // The row takes the only slot, refusing its bound without relying on worker scheduling.
                assertThat(processor.complete()).isFalse();
                assertThat(outbox.queue(0)).hasSize(1);
                assertThat(describe((Envelope) outbox.queue(0).peek())).isEqualTo("orders|null|100|1:" + SourceOrder.SNAPSHOT_SEQ);
                outbox.reset();
                assertThat(processor.complete()).isFalse();
                assertThat(outbox.queue(0)).hasSize(1);

                List<Object> emitted = new ArrayList<>();
                outbox.drainQueueAndReset(0, emitted, false);
                assertThat(emitted).hasSize(1);
                assertThat(processor.complete()).isFalse();
                assertThat(outbox.queue(0)).containsExactly(new Watermark(0L, (byte) 7));

                outbox.drainQueueAndReset(0, emitted, false);
                assertThat(emitted).hasSize(2);
                assertThat(processor.complete()).isFalse();
                assertThat(outbox.queue(0)).isEmpty();
            });
        } finally {
            hz.getUserContext().remove(SnapshotBuffer.USER_CONTEXT_KEY);
        }
    }

    @Test
    void anInterruptedRingBatchPublishesItsBoundBeforeReadingTheNextBatch() throws Exception {
        String ring = "srs.chain.backpressured-read-batches";
        fill(ring, 6);
        var meta = SrsSourceProcessor.metaSupplier(PIPELINE, ring, "orders", StartFrom.earliest(),
                null, 1L, SrsReadCursorPublisherFactory.NONE, RECORDED_STAMP, SourcePlacement.anyMember(), 2);
        assertTwoRowsPerBound(meta);
    }

    @Test
    void aPrivateCaptureBatchPublishesBoundsOnlyForTheRowsAlreadyEmitted() throws Exception {
        String ring = "direct.backpressured-read-batches";
        var buffer = new SnapshotBuffer();
        for (int i = 0; i < 6; i++) {
            buffer.append(PIPELINE, ring, Envelope.insert(i, "orders", Map.of("id", i), null)
                    .withPosition(new ChainPosition(new SourceOrder(1, i), i == 5 ? "capture-end" : null)));
        }
        hz.getUserContext().put(SnapshotBuffer.USER_CONTEXT_KEY, buffer);
        try {
            var meta = SrsSourceProcessor.directMetaSupplier(PIPELINE, ring, "orders", 1L, RECORDED_STAMP,
                    SourcePlacement.anyMember(), 2);
            assertTwoRowsPerBound(meta);
        } finally {
            hz.getUserContext().remove(SnapshotBuffer.USER_CONTEXT_KEY);
        }
    }

    @Test
    void aRefusedKeyMoveBatchCannotEmitThePrecedingOldKeyOrAnyWatermark() throws Exception {
        String ring = "direct.key-move-admission";
        var buffer = new SnapshotBuffer();
        var original = Map.<String,Object>of("id", 1);
        buffer.append(PIPELINE, ring, Envelope.insert(1, "orders", original, null)
                .withPosition(new ChainPosition(new SourceOrder(1, 1), null)));
        buffer.append(PIPELINE, ring, Envelope.update(2, "orders", original, Map.of("id", 2), null)
                .withPosition(new ChainPosition(new SourceOrder(1, 2), null)));
        hz.getUserContext().put(SnapshotBuffer.USER_CONTEXT_KEY, buffer);
        try {
            SourceChangeGuard.Factory guard = context -> new SourceChangeGuard() {
                @Override public void beforeBatch(Iterable<Envelope> rows) {
                    assertThat(rows).extracting(Envelope::op).containsExactly(Op.INSERT, Op.UPDATE);
                    throw new IllegalStateException("registration interrupted");
                }
                @Override public void poll() {}
            };
            var meta = SrsSourceProcessor.directMetaSupplier(PIPELINE, ring, "orders", 1L, RECORDED_STAMP,
                    SourcePlacement.anyMember(), 2, guard);
            withOneSlotOutbox(meta, (processor, outbox) -> {
                org.assertj.core.api.Assertions.assertThatThrownBy(processor::complete)
                        .hasMessage("registration interrupted");
                assertThat(outbox.queue(0)).isEmpty();
            });
        } finally {
            hz.getUserContext().remove(SnapshotBuffer.USER_CONTEXT_KEY);
        }
    }

    @Test
    void aMixedEpochDrainFinishesTheFirstAdmissionBeforeRegisteringItsSuccessor() throws Exception {
        String ring = "direct.two-key-move-epochs";
        var buffer = new SnapshotBuffer();
        for (int epoch = 1; epoch <= 2; epoch++) {
            buffer.append(PIPELINE, ring, Envelope.update(epoch, "orders", Map.of("id", epoch),
                    Map.of("id", epoch + 1), null).withPosition(new ChainPosition(new SourceOrder(epoch, epoch), null)));
        }
        hz.getUserContext().put(SnapshotBuffer.USER_CONTEXT_KEY, buffer);
        try {
            var admitted = new ArrayList<Long>();
            SourceChangeGuard.Factory guard = context -> new SourceChangeGuard() {
                @Override public void beforeBatch(Iterable<Envelope> rows) {
                    long first = rows.iterator().next().position().order().epoch();
                    rows.forEach(row -> assertThat(row.position().order().epoch()).isEqualTo(first));
                    admitted.add(first);
                }
                @Override public void poll() {}
            };
            var meta = SrsSourceProcessor.directMetaSupplier(PIPELINE, ring, "orders", 1L, RECORDED_STAMP,
                    SourcePlacement.anyMember(), 8, guard);
            withOneSlotOutbox(meta, (processor, outbox) -> {
                List<Object> emitted = new ArrayList<>();
                for (int pass = 0; pass < 12; pass++) {
                    processor.complete();
                    outbox.drainQueueAndReset(0, emitted, false);
                }
                assertThat(admitted).containsExactly(1L, 2L);
                assertThat(emitted.stream().map(item -> item instanceof Watermark ? "bound"
                        : "epoch-" + ((Envelope) item).position().order().epoch()))
                        .containsExactly("epoch-1", "bound", "epoch-2", "bound");
            });
        } finally {
            hz.getUserContext().remove(SnapshotBuffer.USER_CONTEXT_KEY);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aDeferredSuffixEmitsNeitherItsFirstRowNorItsWatermarkUntilTheApprovedPrefixIsSettled(boolean newEpoch)
            throws Exception {
        String ring = "direct.pending-recovery-handover";
        var buffer = new SnapshotBuffer();
        for (int sequence = 1; sequence <= 2; sequence++) {
            buffer.append(PIPELINE, ring, Envelope.insert(sequence, "orders", Map.of("id", sequence), null)
                    .withPosition(new ChainPosition(new SourceOrder(newEpoch ? sequence : 1, sequence), null)));
        }
        hz.getUserContext().put(SnapshotBuffer.USER_CONTEXT_KEY, buffer);
        try {
            var settled = new java.util.concurrent.atomic.AtomicBoolean();
            var admitted = new ArrayList<Long>();
            SourceChangeGuard.Factory guard = context -> new SourceChangeGuard() {
                @Override public int admissiblePrefix(java.util.Collection<Envelope> rows) {
                    if (settled.get()) return rows.size();
                    return (int) rows.stream().takeWhile(row -> row.position().order().seq() <= 1).count();
                }

                @Override public void beforeBatch(Iterable<Envelope> rows) {
                    admitted.add(rows.iterator().next().position().order().seq());
                }

                @Override public void poll() {}
            };
            var meta = SrsSourceProcessor.directMetaSupplier(PIPELINE, ring, "orders", 1L, RECORDED_STAMP,
                    SourcePlacement.anyMember(), 8, guard);
            withOneSlotOutbox(meta, (processor, outbox) -> {
                List<Object> emitted = new ArrayList<>();
                for (int pass = 0; pass < 12; pass++) {
                    processor.complete();
                    outbox.drainQueueAndReset(0, emitted, false);
                }
                assertThat(admitted).containsExactly(1L);
                assertThat(emitted).hasSize(2);
                assertThat(emitted.getLast()).isInstanceOf(Watermark.class);

                settled.set(true);
                for (int pass = 0; pass < 6; pass++) {
                    processor.complete();
                    outbox.drainQueueAndReset(0, emitted, false);
                }
                assertThat(admitted).containsExactly(1L, 2L);
                assertThat(emitted.stream().map(item -> item instanceof Watermark ? "bound"
                        : "row-" + ((Envelope) item).position().order().seq()))
                        .containsExactly("row-1", "bound", "row-2", "bound");
            });
        } finally {
            hz.getUserContext().remove(SnapshotBuffer.USER_CONTEXT_KEY);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void anApprovedReaderRejectsALaterDurableFloorOrALaterActualConfirmation(boolean floorMoved) throws Exception {
        String ring = "srs.fixed-recovery-start";
        var log = new io.tapstate.spi.store.SrsLogStore() {
            @Override public long largestSequence(String name) { throw new AssertionError("Opened a log at the wrong position"); }
            @Override public java.util.Optional<io.tapstate.spi.store.SrsLogRecord> load(String name, long sequence) {
                throw new AssertionError("Read from a log at the wrong position");
            }
            @Override public void store(String name, long sequence, io.tapstate.spi.store.SrsLogRecord value) { throw new AssertionError(); }
            @Override public void storeAll(String name, long sequence, List<io.tapstate.spi.store.SrsLogRecord> values) { throw new AssertionError(); }
            @Override public void trim(String name, long through) { throw new AssertionError(); }
        };
        hz.getUserContext().put(CaptureRunUnit.SRS_LOG_USER_CONTEXT_KEY, log);
        var cursor = new AtomicInteger();
        try {
            SrsReadCursorPublisherFactory publisher = new SrsReadCursorPublisherFactory() {
                @Override public LongConsumer resolve(HazelcastInstance member) { return sequence -> cursor.incrementAndGet(); }
                @Override public RecoveryProgress recoveryProgress(HazelcastInstance member) {
                    long floor = floorMoved ? 10 : 9;
                    var confirmed = new ChainPosition(new SourceOrder(1, 10), "later");
                    return new RecoveryProgress(java.util.OptionalLong.of(floor), java.util.Optional.of(confirmed));
                }
            };
            SourceChangeGuard.Factory guard = context -> new SourceChangeGuard() {
                @Override public java.util.OptionalLong fixedReplayAfter() { return java.util.OptionalLong.of(9); }
                @Override public void beforeBatch(Iterable<Envelope> rows) { throw new AssertionError("A later cursor was admitted"); }
                @Override public void poll() {}
            };
            var meta = SrsSourceProcessor.metaSupplier(PIPELINE, ring, "orders", StartFrom.earliest(), 9L, 1L,
                    publisher, RECORDED_STAMP, SourcePlacement.anyMember(), 4, guard);
            assertThatThrownBy(() -> withOneSlotOutbox(meta, (processor, outbox) -> processor.complete()))
                    .hasStackTraceContaining(CaptureError.RECOVERY_LOG_GAP.code());
            assertThat(cursor).hasValue(0);
        } finally {
            hz.getUserContext().remove(CaptureRunUnit.SRS_LOG_USER_CONTEXT_KEY);
        }
    }

    private void assertTwoRowsPerBound(ProcessorMetaSupplier meta) throws Exception {
        withOneSlotOutbox(meta, (processor, outbox) -> {
            List<Object> emitted = new ArrayList<>();
            for (int pass = 0; pass < 16; pass++) {
                processor.complete();
                outbox.drainQueueAndReset(0, emitted, false);
            }
            assertThat(emitted.stream().map(item -> item instanceof Watermark bound
                    ? "bound-" + bound.timestamp() : "row-" + ((Envelope) item).position().order().seq()))
                    .containsExactly("row-0", "row-1", "bound-2", "row-2", "row-3",
                            "bound-4", "row-4", "row-5", "bound-6");
        });
    }

    private void withOneSlotOutbox(ProcessorMetaSupplier meta,
            java.util.function.BiConsumer<Processor, TestOutbox> check) throws Exception {
        Address address = hz.getCluster().getLocalMember().getAddress();
        meta.init(new TestProcessorMetaSupplierContext()
                .setHazelcastInstance(hz).setTotalParallelism(1).setLocalParallelism(1));
        ProcessorSupplier supplier = meta.get(List.of(address)).apply(address);
        supplier.init(new TestProcessorSupplierContext().setHazelcastInstance(hz));
        Processor processor = supplier.get(1).iterator().next();
        TestOutbox outbox = new TestOutbox(1);
        var node = ((com.hazelcast.instance.impl.HazelcastInstanceProxy) hz).getOriginal().node.nodeEngine;
        var context = new com.hazelcast.jet.impl.execution.init.Contexts.ProcCtx(node, 1, 1,
                new com.hazelcast.jet.config.JobConfig(), hz.getLoggingService().getLogger("source"), "source",
                0, 0, false, Map.of(), 1, 0, 1, new java.util.concurrent.ConcurrentHashMap<>(),
                (com.hazelcast.internal.serialization.InternalSerializationService) node.getSerializationService(),
                null, getClass().getClassLoader());
        var thread = com.hazelcast.jet.impl.execution.init.Contexts.container();
        var previous = thread.getContext();
        thread.setContext(context);
        try {
            processor.init(outbox, context);

            check.accept(processor, outbox);
        } finally {
            try {
                processor.close();
                supplier.close(null);
                meta.close(null);
            } finally {
                thread.setContext(previous);
            }
        }
    }

    @Test
    void saysNothingFurtherWhileTheRingStaysWhereItWas() throws InterruptedException {
        SEEN.clear();
        fill("srs.chain.boundidle", 2);

        // A source polls its ring continuously, so "nothing new" is the common case. The engine fails a job
        // outright on a bound that does not climb - equal counts - which makes a periodic repeat of the last
        // bound fatal rather than merely wasteful. Silence is the only correct thing to say.
        Job job = hz.getJet().newJob(recordingDag("srs.chain.boundidle", "orders", "out-boundidle", 1024));
        try {
            awaitSize(hz.getList("out-boundidle"), 2);
            Thread.sleep(500);

            assertThat(job.getStatus()).isEqualTo(JobStatus.RUNNING);
            assertThat(SEEN.stream().filter(entry -> entry.startsWith("b:")).toList())
                    .containsExactly("b:7:2");
        } finally {
            job.cancel();
        }
    }

    /**
     * A source hands its changes on in the batch its author asked for: at most that many are read from the ring
     * and sent on in one pass, each pass followed by the bound for what it sent. Without one it sends on what
     * the ring holds, up to the default batch, in one go.
     */
    @Test
    void readsAndSendsOnAtMostTheBatchItsAuthorAskedForAtATime() throws InterruptedException {
        SEEN.clear();
        fill("srs.chain.readbatch", 5);
        Job job = hz.getJet().newJob(recordingDag("srs.chain.readbatch", "orders", "out-readbatch", 1024, null, 2));
        try {
            awaitSeen("b:7:5");
            assertThat(SEEN).containsExactly("i:0", "i:1", "b:7:2", "i:2", "i:3", "b:7:4", "i:4", "b:7:5");
        } finally {
            job.cancel();
        }

        SEEN.clear();
        fill("srs.chain.readall", 5);
        Job whole = hz.getJet().newJob(recordingDag("srs.chain.readall", "orders", "out-readall", 1024));
        try {
            awaitSeen("b:7:5");
            assertThat(SEEN).containsExactly("i:0", "i:1", "i:2", "i:3", "i:4", "b:7:5");
        } finally {
            whole.cancel();
        }
    }

    @Test
    void pins_the_source_vertex_to_a_single_instance_across_the_cluster() throws Exception {
        // One reader per ring is what keeps the change stream in order; a per-member instance would re-lane it.
        // A static resolution check: a total-parallelism-one supplier hands the real supplier to one member and
        // a no-op to the rest, so resolving over several members yields more than one distinct supplier.
        ProcessorMetaSupplier meta = SrsSourceProcessor.metaSupplier(
                PIPELINE, "srs.chain.pins", "orders", StartFrom.earliest(), 1L,
                SrsReadCursorPublisherFactory.NONE, SourcePlacement.anyMember());
        List<Address> addresses = List.of(
                Address.createUnresolvedAddress("10.0.0.1", 5701),
                Address.createUnresolvedAddress("10.0.0.2", 5702),
                Address.createUnresolvedAddress("10.0.0.3", 5703));
        meta.init(new TestProcessorMetaSupplierContext().setTotalParallelism(3).setLocalParallelism(1));
        Function<? super Address, ? extends ProcessorSupplier> assignment = meta.get(addresses);

        assertThat(addresses.stream().map(assignment).distinct().count()).isGreaterThan(1);
    }

    /**
     * A source placed on a member the cluster running its job does not have is refused as the job starts, rather than
     * started nowhere.
     *
     * <p>The one instance runs only on the member its placement names, so on a cluster without that member it runs on
     * none: the job would run with its source reading nothing and nothing thrown. The engine's own pinning refuses such
     * a job as it starts, and a placement carried in a form of its own has to hand that check on too.
     */
    @Test
    void a_source_placed_on_a_member_the_cluster_does_not_have_is_refused_as_its_job_starts() {
        SourcePlacement placement = SourcePlacement.on(Address.createUnresolvedAddress("10.9.9.9", 5799));
        ProcessorMetaSupplier meta = SrsSourceProcessor.metaSupplier(PIPELINE, "srs.chain.absent", "orders",
                StartFrom.earliest(), 1L, SrsReadCursorPublisherFactory.NONE, placement);

        assertThatThrownBy(() -> meta.init(new TestProcessorMetaSupplierContext()
                        .setHazelcastInstance(hz).setTotalParallelism(1).setLocalParallelism(1)))
                .hasMessageContaining("does not contain the required member");
    }

    /**
     * The one instance runs on the member its placement names, and on no other, for both shapes of source.
     *
     * <p>A source drains a hand-off the capture fills on the member that started it, so an instance anywhere
     * else finds nothing to drain and reads nothing, with its job running and nothing thrown. Left to the
     * engine the member is picked at random on every resolution, so each member is named in turn and the
     * assignment resolved many times over: a random pick lands on the named member a third of the time,
     * and on it every time essentially never.
     */
    @Test
    void runs_the_one_instance_on_the_member_its_placement_names() {
        List<Address> addresses = List.of(
                Address.createUnresolvedAddress("10.0.0.1", 5701),
                Address.createUnresolvedAddress("10.0.0.2", 5702),
                Address.createUnresolvedAddress("10.0.0.3", 5703));
        for (Address named : addresses) {
            SourcePlacement placement = SourcePlacement.on(named);
            List<ProcessorMetaSupplier> shapes = List.of(
                    SrsSourceProcessor.metaSupplier(PIPELINE, "srs.chain.placed", "orders", StartFrom.earliest(),
                            1L, SrsReadCursorPublisherFactory.NONE, placement),
                    SrsSourceProcessor.snapshotOnlyMetaSupplier(
                            PIPELINE, "srs.chain.placed", "orders", 1L, null, placement));
            for (ProcessorMetaSupplier meta : shapes) {
                for (int resolution = 0; resolution < 20; resolution++) {
                    Function<? super Address, ? extends ProcessorSupplier> assignment = meta.get(addresses);
                    for (Address member : addresses) {
                        if (member.equals(named)) {
                            assertThat(assignment.apply(member))
                                    .describedAs("the named member %s runs the source", named)
                                    .isNotInstanceOf(ProcessorMetaSupplier.ExpectNothingProcessorSupplier.class);
                        } else {
                            assertThat(assignment.apply(member))
                                    .describedAs("%s is not the named member %s and runs nothing", member, named)
                                    .isInstanceOf(ProcessorMetaSupplier.ExpectNothingProcessorSupplier.class);
                        }
                    }
                }
            }
        }
    }

    /**
     * Runs source -> record -> list with a bounded edge queue, waiting until {@code size} changes arrive.
     * Everything the recording vertex is handed, changes and bounds alike, lands in {@link #SEEN} in the
     * order it arrived - which is what "a bound never overtakes the changes it covers" is a claim about.
     */
    /**
     * The source keeps taking what the capture buffers for it, not only what was there when it started.
     *
     * <p>An srs-disabled tail has no ring anyone fills: this buffer is the only channel its changes travel
     * on, and the capture keeps appending to it for as long as the pipeline runs. A source that looked at
     * the buffer once, as it initialized, delivers whatever burst happened to be there and strands every
     * change after it -- in a member-local queue nothing drains again, with the job still RUNNING, nothing
     * thrown and the tail reporting healthy. Measured before this held: the row appended after start never
     * arrived and was still sitting in the buffer.
     *
     * <p>The first row is awaited before the second is appended, so the second is known to have been added
     * after the drain at init rather than racing it -- which is the whole of what this case is about.
     */
    @Test
    void keeps_taking_what_the_capture_buffers_after_it_has_started() throws InterruptedException {
        SnapshotBuffer buffer = new SnapshotBuffer();
        buffer.append(PIPELINE, "srs.chain.late", snapshotRow(100));
        hz.getUserContext().put(SnapshotBuffer.USER_CONTEXT_KEY, buffer);
        com.hazelcast.jet.Job job =
                hz.getJet().newJob(recordingDag("srs.chain.late", "orders", "out-late", 1024));
        try {
            awaitSize(hz.getList("out-late"), 1);
            buffer.append(PIPELINE, "srs.chain.late", snapshotRow(101));
            awaitSize(hz.getList("out-late"), 2);
        } finally {
            job.cancel();
            hz.getUserContext().remove(SnapshotBuffer.USER_CONTEXT_KEY);
            hz.getList("out-late").destroy();
        }
    }

    // ---- a declared load, read while the job runs ---------------------------------------------------

    /**
     * A declared load arrives a part at a time while the source runs, so an empty buffer is not the end of
     * it. The ring waits until the load has been handed over in full: here it holds changes from the start,
     * and a source that read them the first time its buffer ran dry would put them ahead of the row that is
     * still to come.
     */
    @Test
    void aDeclaredLoadHoldsTheRingUntilItHasAllBeenHandedOver() throws InterruptedException {
        String ring = "srs.chain.declared";
        SnapshotBuffer buffer = new SnapshotBuffer();
        buffer.declareSnapshot(PIPELINE, ring);
        buffer.append(PIPELINE, ring, snapshotRow(100));
        buffer.append(PIPELINE, ring, snapshotRow(101));
        fill(ring, 2);
        hz.getUserContext().put(SnapshotBuffer.USER_CONTEXT_KEY, buffer);
        IList<String> out = hz.getList("out-declared");
        Job job = hz.getJet().newJob(projectedDag(ring, "orders", "out-declared", 1024, SrsReadCursorPublisherFactory.NONE));
        try {
            awaitSize(out, 2);
            Thread.sleep(300);
            assertThat(List.copyOf(out))
                    .as("the ring's changes wait while the load is still arriving")
                    .containsExactly("orders|null|100|null", "orders|null|101|null");

            buffer.append(PIPELINE, ring, snapshotRow(102));
            buffer.endSnapshot(PIPELINE, ring);
            awaitSize(out, 5);

            assertThat(List.copyOf(out)).containsExactly(
                    "orders|null|100|null", "orders|null|101|null", "orders|null|102|null",
                    "orders|w0|0|1:0", "orders|w1|1|1:1");
        } finally {
            job.cancel();
            hz.getUserContext().remove(SnapshotBuffer.USER_CONTEXT_KEY);
            out.destroy();
        }
    }

    /**
     * The load's bound says every row of it has left, so it waits for the last row rather than for the
     * buffer to run dry: promised on the rows that have left while more is arriving, it would record the
     * table as written with its tail still to come.
     */
    @Test
    void promisesADeclaredLoadOnlyOnceItHasAllBeenHandedOver() throws InterruptedException {
        SEEN.clear();
        String ring = "srs.chain.declaredbound";
        SnapshotBuffer buffer = new SnapshotBuffer();
        buffer.declareSnapshot(PIPELINE, ring);
        buffer.append(PIPELINE, ring, snapshotRow(100).withOrder(SourceOrder.snapshotRow(1L)));
        buffer.append(PIPELINE, ring, snapshotRow(101).withOrder(SourceOrder.snapshotRow(1L)));
        hz.getUserContext().put(SnapshotBuffer.USER_CONTEXT_KEY, buffer);
        Job job = hz.getJet().newJob(recordingDag(ring, "orders", "out-declaredbound", 1024));
        try {
            awaitSize(hz.getList("out-declaredbound"), 2);
            Thread.sleep(300);
            assertThat(SEEN).as("no bound while the load is still arriving").doesNotContain("b:7:0");

            buffer.endSnapshot(PIPELINE, ring);

            awaitSeen("b:7:0");
            assertThat(SEEN).containsSubsequence("i:100", "i:101", "b:7:0");
        } finally {
            job.cancel();
            hz.getUserContext().remove(SnapshotBuffer.USER_CONTEXT_KEY);
            hz.getList("out-declaredbound").destroy();
        }
    }

    /**
     * A declared load of a table with no rows has all left once it is handed over, and its bound says so. A sink
     * spreading the table over several writers holds the table's changes until its load has landed at each of
     * them, and a load whose bound is never promised never lands there: the changes would be held for good.
     */
    @Test
    void promisesADeclaredLoadOfNoRowsOnceItIsHandedOver() throws InterruptedException {
        SEEN.clear();
        String ring = "srs.chain.declaredempty";
        SnapshotBuffer buffer = new SnapshotBuffer();
        buffer.declareSnapshot(PIPELINE, ring);
        hz.getUserContext().put(SnapshotBuffer.USER_CONTEXT_KEY, buffer);
        Job job = hz.getJet().newJob(recordingDag(ring, "orders", "out-declaredempty", 1024));
        try {
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (job.getStatus() != JobStatus.RUNNING && System.nanoTime() < deadline) {
                Thread.sleep(50);
            }
            assertThat(job.getStatus()).isEqualTo(JobStatus.RUNNING);
            Thread.sleep(300);
            assertThat(SEEN).as("no bound while the load may still arrive").doesNotContain("b:7:0");

            buffer.endSnapshot(PIPELINE, ring);

            awaitSeen("b:7:0");
        } finally {
            job.cancel();
            hz.getUserContext().remove(SnapshotBuffer.USER_CONTEXT_KEY);
            hz.getList("out-declaredempty").destroy();
        }
    }

    /**
     * A source that starts on a load another instance of it has already taken rows from -- a job restarted
     * part way through the load -- cannot vouch for the rows that instance took and never sent on. It
     * carries on with the rest and promises nothing about the load, so the table stays owed and is read
     * again rather than recorded as written without them.
     */
    @Test
    void aSourceStartingOnALoadAlreadyBegunPromisesNothingOfIt() throws InterruptedException {
        SEEN.clear();
        String ring = "srs.chain.begun";
        SnapshotBuffer buffer = new SnapshotBuffer();
        buffer.declareSnapshot(PIPELINE, ring);
        buffer.append(PIPELINE, ring, snapshotRow(100).withOrder(SourceOrder.snapshotRow(1L)));
        assertThat(buffer.drain(PIPELINE, ring)).as("taken by an instance before this one").hasSize(1);
        buffer.append(PIPELINE, ring, snapshotRow(101).withOrder(SourceOrder.snapshotRow(1L)));
        buffer.endSnapshot(PIPELINE, ring);
        hz.getUserContext().put(SnapshotBuffer.USER_CONTEXT_KEY, buffer);
        Job job = hz.getJet().newJob(recordingDag(ring, "orders", "out-begun", 1024));
        try {
            awaitSize(hz.getList("out-begun"), 1);
            Thread.sleep(500);

            assertThat(SEEN).contains("i:101").doesNotContain("b:7:0");
        } finally {
            job.cancel();
            hz.getUserContext().remove(SnapshotBuffer.USER_CONTEXT_KEY);
            hz.getList("out-begun").destroy();
        }
    }

    /**
     * The sink records a load as written only on reaching the load's own position, so that bound goes out
     * before the bound of any change that follows it: promised first, the change's higher bound makes the
     * load's no advance at all, and it is never sent. Here a change is handed over with the load's rows,
     * which puts a change's position in hand while the load's bound is still owed.
     */
    @Test
    void theLoadsBoundGoesOutAheadOfTheBoundOfAChangeHandedOverWithIt() throws InterruptedException {
        SEEN.clear();
        String ring = "srs.chain.loadfirst";
        SnapshotBuffer buffer = new SnapshotBuffer();
        buffer.declareSnapshot(PIPELINE, ring);
        buffer.append(PIPELINE, ring, snapshotRow(100).withOrder(SourceOrder.snapshotRow(1L)));
        buffer.append(PIPELINE, ring, snapshotRow(101).withOrder(SourceOrder.snapshotRow(1L)));
        buffer.append(PIPELINE, ring, Envelope.insert(5L, "orders", Map.of("id", 5), null)
                .withPosition(new ChainPosition(new SourceOrder(1L, 5L), "t5")));
        hz.getUserContext().put(SnapshotBuffer.USER_CONTEXT_KEY, buffer);
        Job job = hz.getJet().newJob(recordingDag(ring, "orders", "out-loadfirst", 1024));
        try {
            awaitSize(hz.getList("out-loadfirst"), 3);
            Thread.sleep(300);
            assertThat(SEEN.stream().filter(entry -> entry.startsWith("b:")).toList())
                    .as("nothing promised while the load's own bound is still owed")
                    .isEmpty();

            buffer.endSnapshot(PIPELINE, ring);

            awaitSeen("b:7:6");
            assertThat(SEEN.stream().filter(entry -> entry.startsWith("b:")).toList())
                    .containsExactly("b:7:0", "b:7:6");
        } finally {
            job.cancel();
            hz.getUserContext().remove(SnapshotBuffer.USER_CONTEXT_KEY);
            hz.getList("out-loadfirst").destroy();
        }
    }

    /**
     * Where a sink spreads loads over several writers, a change could reach its writer while a load row of the
     * same key is still being written by another, and the older value would land last. So the ring's changes
     * wait until the loads they could overtake have landed - and so does every bound past the load's own, which
     * would say they had been read and passed on. The load and its bound go out as before, since the load
     * cannot land without them.
     */
    @Test
    void holdsTheRingsChangesAndEveryBoundPastItsLoadUntilTheLoadsHaveLanded() throws InterruptedException {
        SEEN.clear();
        LANDED.set(false);
        LOOKS.set(0);
        String ring = "srs.chain.gated";
        SnapshotBuffer buffer = new SnapshotBuffer();
        buffer.declareSnapshot(PIPELINE, ring);
        buffer.append(PIPELINE, ring, snapshotRow(100).withOrder(SourceOrder.snapshotRow(1L)));
        buffer.append(PIPELINE, ring, snapshotRow(101).withOrder(SourceOrder.snapshotRow(1L)));
        buffer.endSnapshot(PIPELINE, ring);
        fill(ring, 2);
        hz.getUserContext().put(SnapshotBuffer.USER_CONTEXT_KEY, buffer);
        Job job = hz.getJet().newJob(recordingDag(ring, "orders", "out-gated", 1024, gateOn("orders")));
        try {
            awaitSeen("b:7:0");
            // Looked twice: once the load was through the gate was asked, and said no, and time went on.
            awaitLooks(2);
            assertThat(SEEN).as("the load and its bound leave, and nothing after them while it lands")
                    .containsExactly("i:100", "i:101", "b:7:0");

            LANDED.set(true);

            awaitSeen("b:7:2");
            assertThat(SEEN).containsSubsequence("b:7:0", "i:0", "i:1", "b:7:2");
        } finally {
            job.cancel();
            hz.getUserContext().remove(SnapshotBuffer.USER_CONTEXT_KEY);
            hz.getList("out-gated").destroy();
        }
    }

    /**
     * The same wait for a change that reaches the source through its hand-off rather than a ring, handed over
     * right behind the load's last row: it is held there, not emitted with the load it follows.
     */
    @Test
    void holdsAChangeHandedOverBehindItsLoadUntilTheLoadsHaveLanded() throws InterruptedException {
        SEEN.clear();
        LANDED.set(false);
        LOOKS.set(0);
        String ring = "srs.chain.gatedhandoff";
        SnapshotBuffer buffer = new SnapshotBuffer();
        buffer.declareSnapshot(PIPELINE, ring);
        buffer.append(PIPELINE, ring, snapshotRow(100).withOrder(SourceOrder.snapshotRow(1L)));
        buffer.append(PIPELINE, ring, snapshotRow(101).withOrder(SourceOrder.snapshotRow(1L)));
        buffer.endSnapshot(PIPELINE, ring);
        buffer.append(PIPELINE, ring, Envelope.insert(5L, "orders", Map.of("id", 5), null)
                .withPosition(new ChainPosition(new SourceOrder(1L, 5L), "t5")));
        hz.getUserContext().put(SnapshotBuffer.USER_CONTEXT_KEY, buffer);
        Job job = hz.getJet().newJob(recordingDag(ring, "orders", "out-gatedhandoff", 1024, gateOn("orders")));
        try {
            awaitSeen("b:7:0");
            awaitLooks(2);
            assertThat(SEEN).as("the load and its bound leave, and the change behind them waits")
                    .containsExactly("i:100", "i:101", "b:7:0");

            LANDED.set(true);

            awaitSeen("b:7:6");
            assertThat(SEEN).containsSubsequence("b:7:0", "i:5", "b:7:6");
        } finally {
            job.cancel();
            hz.getUserContext().remove(SnapshotBuffer.USER_CONTEXT_KEY);
            hz.getList("out-gatedhandoff").destroy();
        }
    }

    /**
     * A source that started on a load an earlier instance had begun taking promises nothing of that load, so
     * the load never lands in this run - and changes waiting for it would wait for as long as the run lasts,
     * with the job running and nothing said. The run ends instead.
     */
    @Test
    void aSourceThatCannotVouchForItsOwnLoadEndsTheRunRatherThanHoldItsChangesForGood() {
        LANDED.set(false);
        String ring = "srs.chain.gatedbegun";
        SnapshotBuffer buffer = new SnapshotBuffer();
        buffer.declareSnapshot(PIPELINE, ring);
        buffer.append(PIPELINE, ring, snapshotRow(100).withOrder(SourceOrder.snapshotRow(1L)));
        assertThat(buffer.drain(PIPELINE, ring)).as("taken by an instance before this one").hasSize(1);
        buffer.append(PIPELINE, ring, snapshotRow(101).withOrder(SourceOrder.snapshotRow(1L)));
        buffer.endSnapshot(PIPELINE, ring);
        hz.getUserContext().put(SnapshotBuffer.USER_CONTEXT_KEY, buffer);
        Job job = hz.getJet().newJob(recordingDag(ring, "orders", "out-gatedbegun", 1024, gateOn("orders")));
        try {
            assertThatThrownBy(() -> job.getFuture().get(20, TimeUnit.SECONDS))
                    .hasStackTraceContaining("an earlier instance had begun");
        } finally {
            job.cancel();
            hz.getUserContext().remove(SnapshotBuffer.USER_CONTEXT_KEY);
            hz.getList("out-gatedbegun").destroy();
        }
    }

    private static void runRecordingBounds(String ringName, String src, String sinkName, int size, int queueSize,
            String bound) throws InterruptedException {
        Job job = hz.getJet().newJob(recordingDag(ringName, src, sinkName, queueSize));
        try {
            awaitSize(hz.getList(sinkName), size);
            awaitSeen(bound);
        } finally {
            job.cancel();
        }
    }

    /**
     * Waits until {@code entry} has been recorded. The changes reach the sink one vertex further on than the
     * bound is recorded at, so their arrival says nothing about whether the bound has been handed over yet;
     * waiting on the bound itself is what makes the order it arrived in a fact rather than a race.
     */
    private static void awaitSeen(String entry) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!SEEN.contains(entry)) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for " + entry + ", saw " + SEEN);
            }
            Thread.sleep(50);
        }
    }

    /**
     * source -> record -> list, with the source stamping its read progress. The stamp is the test's own -
     * axis 7 - because a change ring knows a sequence and nothing about which axis its stream was numbered
     * onto or how a bound is packed. It has the shape the real packing has rather than the sequence as it
     * stands: the reserved snapshot position at the bottom of the generation, every ring sequence one above
     * it. Handing the reserved position straight through makes a bound of the lowest long, which is the
     * value that means "no bound" and so is one no source can send.
     */
    private static DAG recordingDag(String ringName, String src, String sinkName, int queueSize) {
        return recordingDag(ringName, src, sinkName, queueSize, null);
    }

    /**
     * The same graph with the source's changes held at {@code gate}, or not held at all where it is null, and the
     * source reading in the batch it takes where its author wrote none.
     */
    private static DAG recordingDag(String ringName, String src, String sinkName, int queueSize, LoadGate gate) {
        return recordingDag(SrsSourceProcessor.metaSupplier(
                PIPELINE, ringName, src, StartFrom.earliest(), null, 1L, SrsReadCursorPublisherFactory.NONE,
                RECORDED_STAMP, SourcePlacement.anyMember()), sinkName, queueSize, gate);
    }

    /** The same graph with the source reading at most {@code readBatch} changes a pass. */
    private static DAG recordingDag(String ringName, String src, String sinkName, int queueSize, LoadGate gate,
            int readBatch) {
        return recordingDag(SrsSourceProcessor.metaSupplier(
                PIPELINE, ringName, src, StartFrom.earliest(), null, 1L, SrsReadCursorPublisherFactory.NONE,
                RECORDED_STAMP, SourcePlacement.anyMember(), readBatch), sinkName, queueSize, gate);
    }

    /** A bound one past the change it covers, on axis 7; the snapshot's reserved position bounds at zero. */
    private static final SourceBoundStamp RECORDED_STAMP = order -> new Watermark(
            order.seq() == SourceOrder.SNAPSHOT_SEQ ? 0L : order.seq() + 1, (byte) 7);

    private static DAG recordingDag(ProcessorMetaSupplier reading, String sinkName, int queueSize, LoadGate gate) {
        DAG dag = new DAG();
        Vertex source = dag.newVertex("source", gate == null ? reading : gate.appliedTo(reading));
        Vertex record = dag.newVertex("record", ProcessorMetaSupplier.forceTotalParallelismOne(
                ProcessorSupplier.of(RecordingBounds::new)));
        Vertex sink = dag.newVertex("sink", SinkProcessors.writeListP(sinkName)).localParallelism(1);
        dag.edge(between(source, record).setConfig(new EdgeConfig().setQueueSize(queueSize)))
                .edge(between(record, sink));
        return dag;
    }

    /** Whether the loads a gated source waits for have landed, as the test says; and how often it asked. */
    private static final AtomicBoolean LANDED = new AtomicBoolean();
    private static final AtomicInteger LOOKS = new AtomicInteger();

    /** A gate awaiting {@code table}'s load at one writer, landed when {@link #LANDED} says so. */
    private static LoadGate gateOn(String table) {
        return new LoadGate(new SwitchedLandings(),
                List.of(new AwaitedLoad("serve.s", table, List.of("serve.s#0"))));
    }

    private static void awaitLooks(int looks) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (LOOKS.get() < looks) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for the source to look at its gate " + looks
                        + " times, it looked " + LOOKS.get());
            }
            Thread.sleep(50);
        }
    }

    /** Acks that record nothing, over a record whose loads land when the test says so. */
    private static final class SwitchedLandings implements SinkAckFactory {

        private static final long serialVersionUID = 1L;

        @Override
        public SinkAck resolve(HazelcastInstance member) {
            return (chain, position) -> { };
        }

        @Override
        public LoadLandings loadLandings(HazelcastInstance member) {
            return awaited -> {
                LOOKS.incrementAndGet();
                return LANDED.get() ? List.of() : awaited;
            };
        }
    }

    /** What one vertex was handed, in arrival order: {@code i:<id>} for a change, {@code b:<axis>:<bound>}. */
    private static final List<String> SEEN = new CopyOnWriteArrayList<>();

    /** Records every change and every bound that reaches it, passing the changes on so the sink can be awaited. */
    private static final class RecordingBounds extends AbstractProcessor {

        @Override
        protected boolean tryProcess(int ordinal, Object item) {
            Envelope event = (Envelope) item;
            SEEN.add("i:" + event.after().get("id"));
            return tryEmit(String.valueOf(event.after().get("id")));
        }

        @Override
        public boolean tryProcessWatermark(int ordinal, Watermark watermark) {
            SEEN.add("b:" + watermark.key() + ":" + watermark.timestamp());
            return true;
        }

        @Override
        public boolean tryProcessWatermark(Watermark watermark) {
            return true;
        }
    }

    /** Runs source -> project-to-string -> list with a bounded edge queue, waiting until {@code size} arrive. */
    private static List<String> runProjectedToStrings(
            String ringName, String src, String sinkName, int size, int queueSize) throws InterruptedException {
        Job job = hz.getJet().newJob(
                projectedDag(ringName, src, sinkName, queueSize, SrsReadCursorPublisherFactory.NONE));
        IList<String> out = hz.getList(sinkName);
        try {
            awaitSize(out, size);
        } finally {
            job.cancel();
        }
        return List.copyOf(out);
    }

    /**
     * source -> project-to-string -> list, every stage at parallelism one as the production pipeline is (source,
     * transform and sink are each pinned to one instance): a default-parallelism map or list sink would fan the
     * single ordered stream across racing instances and the observed list order would no longer be the read order.
     */
    private static DAG projectedDag(String ringName, String src, String sinkName, int queueSize,
            SrsReadCursorPublisherFactory publisherFactory) {
        return projectedDag(ringName, src, sinkName, queueSize, publisherFactory, 1L);
    }

    /** The same graph over a source opened under {@code epoch}; zero is a source reading no chain of its own. */
    private static DAG projectedDag(String ringName, String src, String sinkName, int queueSize,
            SrsReadCursorPublisherFactory publisherFactory, long epoch) {
        DAG dag = new DAG();
        Vertex source = dag.newVertex("source",
                SrsSourceProcessor.metaSupplier(
                        PIPELINE, ringName, src, StartFrom.earliest(), epoch, publisherFactory,
                        SourcePlacement.anyMember()));
        Vertex project = dag.newVertex("project", Processors.mapP(SrsSourceProcessorTest::describe))
                .localParallelism(1);
        Vertex sink = dag.newVertex("sink", SinkProcessors.writeListP(sinkName)).localParallelism(1);
        dag.edge(between(source, project).setConfig(new EdgeConfig().setQueueSize(queueSize)))
                .edge(between(project, sink));
        return dag;
    }

    /** A stable, Hazelcast-serializable projection of an envelope: {@code src|token|id|epoch:seq}. */
    private static String describe(Envelope event) {
        ChainPosition at = event.position();
        return event.src() + "|" + (at == null ? null : at.token()) + "|" + event.after().get("id")
                + "|" + order(at);
    }

    /** A position's order rendered {@code epoch:seq}, or {@code null} where there is none. */
    private static String order(ChainPosition at) {
        return at == null || at.order() == null ? "null" : at.order().epoch() + ":" + at.order().seq();
    }

    /** A snapshot read envelope (op r, no source position) on the {@code orders} stream. */
    private static Envelope snapshotRow(int id) {
        return Envelope.read(1L, "orders", Map.of("id", id), Map.of());
    }

    /** Pre-fills a ring with {@code count} inserts at sequences {@code 0..count-1}, positions {@code w0..}. */
    private static void fill(String ringName, int count) {
        SrsRingbuffer ring = new SrsRingbuffer(hz.getRingbuffer(ringName));
        for (int i = 0; i < count; i++) {
            ring.append(new SrsItem(new SourcePosition("w" + i), Op.INSERT, 1L, null, Map.of("id", i), 0L));
        }
    }

    private static void awaitSize(IList<?> list, int size) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (list.size() < size) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for " + size + " changes, got " + list.size());
            }
            Thread.sleep(50);
        }
    }

    private static final List<Long> PUBLISHED = new CopyOnWriteArrayList<>();

    private static void collect(long lastReadSeq) {
        PUBLISHED.add(lastReadSeq);
    }
}
