package io.tapstate.runtime.engine;

import static org.assertj.core.api.Assertions.assertThat;

import com.hazelcast.config.Config;
import com.hazelcast.config.JoinConfig;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.function.SupplierEx;
import com.hazelcast.jet.core.AbstractProcessor;
import com.hazelcast.jet.core.DAG;
import com.hazelcast.jet.core.Processor;
import com.hazelcast.jet.core.ProcessorMetaSupplier;
import com.hazelcast.jet.core.ProcessorSupplier;
import com.hazelcast.jet.core.test.TestInbox;
import com.hazelcast.jet.core.test.TestOutbox;
import com.hazelcast.jet.core.test.TestProcessorContext;
import com.hazelcast.jet.core.test.TestProcessorMetaSupplierContext;
import com.hazelcast.jet.core.test.TestProcessorSupplierContext;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.TransformBody;
import io.tapstate.runtime.engine.nest.HeapNestStores;
import io.tapstate.runtime.engine.nest.NestBinding;
import io.tapstate.runtime.engine.nest.NestClock;
import io.tapstate.runtime.engine.nest.NestSettings;
import io.tapstate.runtime.engine.nest.NestStateLedger;
import io.tapstate.runtime.engine.nest.NestTable;
import io.tapstate.runtime.engine.nest.NestTopology;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.WriteResult;
import io.tapstate.spi.transform.TransformPort;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The window is a number in the settings until the graph reads it. This is what stands between the two:
 * the same six changes to one root, run three ways, counted at the sink.
 *
 * <p>It is a whole job rather than a processor built by hand because the failure it is here for lives in
 * the wiring, not in the operator. An assembler told to fold folds, and the tests that drive one directly
 * say so; a builder that never passes the setting on leaves every one of those green while the deployment
 * that configured a window runs without it, and nothing anywhere says so.
 *
 * <p>Two sends is what a folded run costs: the first change goes out on its own leading edge, and what the
 * rest of them add up to goes out when the inputs run out. Six is what no window costs.
 */
class TheSendWindowAPipelineRunsOnIsTheOneItWasGivenTest {

    /** Long enough that nothing in these runs can reach the end of it. */
    private static final long LONGER_THAN_THE_RUN = 10_000L;

    private static final int CHANGES = 6;

    /** What the sink was handed. Static because the writer is built on the member. */
    private static final List<Envelope> WRITTEN = Collections.synchronizedList(new ArrayList<>());

    private HazelcastInstance member;

    @BeforeEach
    void startMember() {
        WRITTEN.clear();
        Config config = new Config();
        config.getJetConfig().setEnabled(true).setCooperativeThreadCount(2);
        config.setProperty("hazelcast.phone.home.enabled", "false");
        config.setProperty("hazelcast.shutdownhook.enabled", "false");
        JoinConfig join = config.getNetworkConfig().getJoin();
        join.getMulticastConfig().setEnabled(false);
        join.getTcpIpConfig().setEnabled(false);
        join.getAutoDetectionConfig().setEnabled(false);
        config.getNetworkConfig().getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        member = Hazelcast.newHazelcastInstance(config);
    }

    @AfterEach
    void stopMember() {
        if (member != null) {
            member.shutdown();
        }
    }

    @Test
    void aTrackedRenameCannotPassAnEarlierInsertWaitingForDiscovery() throws Exception {
        // Choose keys which would take different preparation lanes with a two-way partition.
        var partitions = member.getPartitionService();
        java.util.function.ToIntFunction<String> lane = key -> partitions.getPartition(
                Collections.unmodifiableList(new ArrayList<>(List.of(key)))).getPartitionId() % 2;
        String next = java.util.stream.IntStream.range(2, 100).mapToObj(i -> "C" + i)
                .filter(key -> lane.applyAsInt(key) != lane.applyAsInt("C1")).findFirst().orElseThrow();
        runPrepared(next, 50);
        assertThat(WRITTEN.getLast().after()).containsEntry("order_id", next)
                .containsEntry("items", List.of(Prepared.replacement(next)));
        assertThat(WRITTEN).anySatisfy(row -> {
            assertThat(row.op()).isEqualTo(io.tapstate.core.event.Op.DELETE);
            assertThat(row.before()).containsEntry("order_id", "C1");
        });
    }

    @Test
    void zeroWindowKeepsThePreparedChildAndSendsEveryFollowingChange() throws Exception {
        runPrepared("C1", 0);
        assertThat(WRITTEN).extracting(row -> row.after().get("version")).containsExactly(0, 1, 2);
        assertThat(WRITTEN).allSatisfy(row ->
                assertThat(row.after()).containsEntry("items", List.of(Prepared.child())));
    }

    private void runPrepared(String next, long window) throws Exception {
        var spec = new TransformBody.Nest(null, null,
                new NestRoot("order", List.of("order_id"), null, true, List.of(itemEmbed())));
        var topology = NestTopology.compile("p", "order_doc", spec, tables()::get);
        var dag = new DAG();
        var orders = dag.newVertex("orders", () -> new PreparedSource(next)).localParallelism(1);
        var items = dag.newVertex("items", com.hazelcast.jet.core.processor.Processors.noopP()).localParallelism(1);
        var ports = new LinkedHashMap<com.hazelcast.jet.core.Vertex, Integer>();
        var binding = new NestBinding(tables()::get, HeapNestStores.onHeap(), (from, released) -> {},
                NestSettings.defaults().withSendWindow(topology.assembler().mapName(), window), false)
                .withReplicaLookups(new Prepared(topology));
        var axes = ChainAxes.assign(List.of("orders", "items"));
        var result = io.tapstate.runtime.engine.nest.NestDag.attach(dag, topology, "order_doc", "order", "order_doc",
                alias -> List.of(alias.equals("order") ? orders : items), binding,
                v -> ports.merge(v, 1, Integer::sum) - 1,
                new io.tapstate.runtime.engine.nest.NestFrontier(axes,
                        alias -> List.of(List.of(alias.equals("order") ? "orders" : "items"))),
                new NodeWidth("order_doc", 1, 1, null));
        var sink = dag.newVertex("collect", PreparedSink::new).localParallelism(1);
        dag.edge(com.hazelcast.jet.core.Edge.between(result, sink));
        member.getJet().newJob(dag).getFuture().get(30, TimeUnit.SECONDS);
    }

    private static final class PreparedSource extends AbstractProcessor {
        private final String next;
        private int emitted;

        PreparedSource(String next) { this.next = next; }

        @Override public boolean complete() {
            boolean move = !"C1".equals(next);
            var first = Map.<String, Object>of("order_id", "C1", "version", 0);
            var second = Map.<String, Object>of("order_id", next, "version", 1);
            if (emitted == 0) {
                var root = move ? Envelope.insert(1, "orders", first, null).withOrder(new SourceOrder(1, 10))
                        : Envelope.read(1, "orders", first, null).withOrder(SourceOrder.snapshotRow(1));
                if (!tryEmit(root)) return false;
                emitted++;
            }
            if (emitted == 1) {
                if (!tryEmit(Envelope.update(2, "orders", first, second, null).withOrder(new SourceOrder(1, 11)))) return false;
                emitted++;
            }
            if (move) return tryEmit(new com.hazelcast.jet.core.Watermark(
                    FrontierOrders.pack("orders", new SourceOrder(1, 11)), ChainAxes.assign(List.of("orders", "items")).axisOf("orders")));
            return tryEmit(Envelope.update(3, "orders", second, Map.of("order_id", next, "version", 2), null)
                    .withOrder(new SourceOrder(1, 12)));
        }
    }

    private record Prepared(NestTopology topology) implements NestBinding.ReplicaLookups {
        static Map<String, Object> child() { return Map.of("order_id", "C1", "item_id", 7, "amount", 37); }
        static Map<String, Object> replacement(String next) { return Map.of("order_id", next, "item_id", 8, "amount", 91); }
        @Override public int snapshotWidth(String owner) { return 2; }
        @Override public NestBinding.ReplicaLookup bind(HazelcastInstance member,
                io.tapstate.runtime.engine.nest.NestLookup lookup) { throw new AssertionError(); }
        @Override public NestBinding.ReplicaSnapshotRows bindSnapshot(HazelcastInstance member,
                io.tapstate.runtime.engine.nest.NestVertex root) {
            return new NestBinding.ReplicaSnapshotRows() {
                @Override public List<NestTopology.Branch> branches() { return topology.snapshotBranches(); }
                @Override public List<String> rowKey(int ordinal) { return List.of("item_id"); }
                @Override public java.util.Optional<List<NestBinding.SnapshotChild>> read(List<Envelope> roots) {
                    if (roots.getFirst().op() == io.tapstate.core.event.Op.INSERT) {
                        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(600));
                    }
                    String current = (String) roots.getFirst().after().get("order_id");
                    var selected = "C1".equals(current) ? child() : replacement(current);
                    return java.util.Optional.of(List.of(new NestBinding.SnapshotChild(1,
                            Envelope.read(0, "items", selected, null).withOrder(SourceOrder.snapshotRow(1)))));
                }
                @Override public Map<Object, Map<String, Object>> selected(int ordinal, Map<Object, Map<String, Object>> keys) {
                    var result = new LinkedHashMap<Object, Map<String, Object>>();
                    keys.forEach((id, fields) -> result.put(id, fields.get("item_id").equals(7)
                            ? child() : replacement((String) fields.get("order_id"))));
                    return result;
                }
            };
        }
    }

    private static final class PreparedSink extends AbstractProcessor {
        @Override protected boolean tryProcess(int ordinal, Object item) {
            if (item instanceof Envelope row) WRITTEN.add(row);
            return true;
        }
    }

    @Test
    void withNoWindowEveryChangeToOneRootReachesTheSink() {
        member.getJet().newJob(job(NestSettings.defaults().withSendWindow(documentNamespace(false), 0), false))
                .join();

        assertThat(WRITTEN)
                .describedAs("the control: with the window taken out, the sends are the changes - so the "
                        + "run below is measuring the window rather than how the source happened to batch")
                .hasSize(CHANGES);
    }

    @Test
    void withNoWindowEveryChangeReachesTheSinkWhenTheAssemblerMissesTwoSourceTurns() throws Exception {
        DAG dag = job(NestSettings.defaults().withSendWindow(documentNamespace(false), 0), false);
        var assemblerSpec = NestTopology.compile("p", "order_doc", body(false), tables()::get).assembler();
        Processor source = resolve(dag.getVertex("orders").getMetaSupplier());
        Processor assembler = resolve(dag.getVertex(assemblerSpec.name()).getMetaSupplier());
        Processor sink = resolve(dag.getVertex("serve.sync_1").getMetaSupplier());
        TestOutbox sourceOut = new TestOutbox(128);
        TestOutbox assemblerOut = new TestOutbox(128);
        source.init(sourceOut, new TestProcessorContext());
        assembler.init(assemblerOut, new TestProcessorContext());
        sink.init(new TestOutbox(new int[] {}, 128), new TestProcessorContext());
        TestInbox pending = new TestInbox();
        List<Envelope> emitted = new ArrayList<>();
        int rootOrdinal = assemblerSpec.inbound().indexOf(assemblerSpec.inboundFor(List.of()));
        try {
            for (int seq = 0; seq < CHANGES; seq++) {
                // Use the control's actual source: one emission per turn, still 20 ms apart.
                assertThat(source.complete()).isEqualTo(seq == CHANGES - 1);
                List<Envelope> turn = new ArrayList<>();
                sourceOut.drainQueueAndReset(0, turn, false);
                assertThat(turn).hasSize(1);
                emitted.addAll(turn);
                pending.addAll(turn);
                // Model a descheduled assembler while the second and third source turns run.
                // Source pacing does not guarantee a downstream drain between those turns.
                if (seq == 1) {
                    continue;
                }
                assembler.process(rootOrdinal, pending);
                assertThat(pending.isEmpty()).isTrue();
                assertThat(assembler.tryProcess()).isTrue();
                TestInbox documents = new TestInbox();
                assemblerOut.drainQueueAndReset(0, documents.queue(), false);
                sink.process(0, documents);
                assertThat(documents.isEmpty()).isTrue();
            }
            assertThat(assembler.complete()).isTrue();
            TestInbox tail = new TestInbox();
            assemblerOut.drainQueueAndReset(0, tail.queue(), false);
            sink.process(0, tail);
            assertThat(tail.isEmpty()).isTrue();
            assertThat(sink.complete()).isTrue();

            assertThat(emitted).extracting(event -> event.after().get("name"))
                    .containsExactly("name-0", "name-1", "name-2", "name-3", "name-4", "name-5");
            assertThat(WRITTEN)
                    .describedAs("the no-window control must count all six changes even when the assembler "
                            + "misses two paced source turns; every processor has completed, so this is not a late tail")
                    .hasSize(CHANGES);
        } finally {
            source.close();
            assembler.close();
            sink.close();
        }
    }

    private Processor resolve(ProcessorMetaSupplier meta) throws Exception {
        var address = member.getCluster().getLocalMember().getAddress();
        meta.init(new TestProcessorMetaSupplierContext()
                .setHazelcastInstance(member).setTotalParallelism(1).setLocalParallelism(1));
        ProcessorSupplier supplier = meta.get(List.of(address)).apply(address);
        supplier.init(new TestProcessorSupplierContext().setHazelcastInstance(member));
        return supplier.get(1).iterator().next();
    }

    @Test
    void withAWindowTheChangesInsideItReachTheSinkAsOneDocument() {
        member.getJet().newJob(job(NestSettings.defaults()
                        .withSendWindow(documentNamespace(false), LONGER_THAN_THE_RUN), false))
                .join();

        assertThat(WRITTEN)
                .describedAs("the leading edge, and then what the rest added up to when the inputs ran out. "
                        + "A builder that never passed the setting on would write six here")
                .hasSize(2);
        assertThat(WRITTEN.get(WRITTEN.size() - 1).after())
                .describedAs("folding merges versions rather than dropping the later ones")
                .containsEntry("name", "name-" + (CHANGES - 1));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"0,6", "10000,2"})
    void sharedMembershipUsesTheSameSendWindow(long window, int expected) {
        var items = new Embed("item", Map.of("order_id", "account"), EmbedAs.ARRAY, "items",
                List.of("item_id"), null, null, null);
        var nest = new TransformBody.Nest(null, null,
                new NestRoot("order", List.of("order_id"), null, null, List.of(items)));
        var topology = NestTopology.compile("p", "order_doc", nest, tables()::get);
        assertThat(topology.requiresMembership()).isTrue();
        var settings = NestSettings.defaults().withSendWindow(topology.assembler().mapName(), window);
        member.getJet().newJob(job(settings, nest)).join();
        assertThat(WRITTEN).hasSize(expected);
        assertThat(WRITTEN.getFirst().after()).containsEntry("name", "name-0");
        assertThat(WRITTEN.getLast().after()).containsEntry("name", "name-" + (CHANGES - 1));
    }

    @Test
    void anAppendRootCannotStartEvenWithAnExplicitWindow() {
        var settings = NestSettings.defaults().withSendWindow(documentNamespace(false), LONGER_THAN_THE_RUN);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> job(settings, true))
                .isInstanceOf(io.tapstate.core.common.TapstateException.class).hasMessageContaining("TS0490045");
        assertThat(WRITTEN).isEmpty();
    }

    // ---- the pipeline under test ------------------------------------------------------

    private static Embed itemEmbed() {
        return new Embed("item", Map.of("order_id", "order_id"), EmbedAs.ARRAY, "items",
                List.of("item_id"), null, null, null);
    }

    private static TransformBody.Nest body(boolean append) {
        return new TransformBody.Nest(null, null,
                new NestRoot("order", List.of("order_id"), append ? "append" : null, null,
                        List.of(itemEmbed())));
    }

    private static Map<String, NestTable> tables() {
        Map<String, NestTable> tables = new LinkedHashMap<>();
        tables.put("order", new NestTable("orders", List.of("order_id")));
        tables.put("item", new NestTable("order_items", List.of("item_id")));
        return tables;
    }

    /** The name the compiler gives this step's document level, asked of the compiler rather than spelled. */
    private static String documentNamespace(boolean append) {
        Map<String, NestTable> tables = tables();
        return NestTopology.compile("p", "order_doc", body(append), tables::get).assembler().mapName();
    }

    /** Six changes to one order, each its own drain, with no items ever arriving. */
    private static DAG job(NestSettings settings, boolean append) {
        return job(settings, body(append));
    }

    private static DAG job(NestSettings settings, TransformBody.Nest nest) {
        List<Map<String, Object>> orders = new ArrayList<>();
        for (int i = 0; i < CHANGES; i++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("order_id", 1);
            row.put("account", 7);
            row.put("name", "name-" + i);
            orders.add(row);
        }

        Map<String, FromRef> aliases = new LinkedHashMap<>();
        aliases.put("order", FromRef.literal("orders"));
        aliases.put("item", FromRef.literal("order_items"));
        Step step = Step.inline("order_doc", FromClause.aliases(aliases), nest, null);

        PipelineResource pipeline = new PipelineResource("p", null,
                List.of(SourceRef.bare("orders"), SourceRef.bare("order_items")),
                List.of(step), null,
                new ServeBlock.Inline("serve", FromRef.literal("order_doc"),
                        List.of(new SyncElement("sync_1", "dest", null, null, null)), null, null),
                null, null);

        Map<String, ProcessorMetaSupplier> sources = new LinkedHashMap<>();
        sources.put("orders", pacedSource("orders", orders));
        sources.put("order_items", pacedSource("order_items", List.of()));

        Map<String, NestTable> tables = tables();
        DagBindings bindings = new DagBindings(
                sources::get,
                s -> (SupplierEx<TransformPort>) () -> event -> List.of(event),
                syncElement -> (SupplierEx<SinkWriter>) CollectingSinkWriter::new,
                ref -> List.of(((FromRef.Literal) ref).ref()),
                new NestBinding(tables::get, HeapNestStores.onHeap(), (from, released) -> {
                }, member -> ReplayFloor.NONE, NestStateLedger.NONE, settings, NestClock.SYSTEM));

        return PipelineDagBuilder.build(pipeline, bindings);
    }

    /**
     * A source emitting one row per turn with a pause between them, so each row reaches the assembler as a
     * drain of its own. Emitting them together would leave the run with no window measuring the same one
     * send as the run with one, and the comparison would say nothing.
     */
    private static ProcessorMetaSupplier pacedSource(String src, List<Map<String, Object>> rows) {
        List<Map<String, Object>> plan = List.copyOf(rows);
        return ProcessorMetaSupplier.forceTotalParallelismOne(ProcessorSupplier.of(
                (SupplierEx<Processor>) () -> new PacedRows(src, plan)));
    }

    private static final class PacedRows extends AbstractProcessor {

        private final String src;
        private final List<Map<String, Object>> rows;
        private int next;

        PacedRows(String src, List<Map<String, Object>> rows) {
            this.src = src;
            this.rows = rows;
        }

        /** Not cooperative: it parks between rows, and parking a cooperative thread stops every vertex. */
        @Override
        public boolean isCooperative() {
            return false;
        }

        @Override
        public boolean complete() {
            if (next >= rows.size()) {
                return true;
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(20));
            Envelope event = Envelope.insert(next + 1L, src, rows.get(next), null)
                    .withOrder(new SourceOrder(1, next));
            if (!tryEmit(event)) {
                return false;
            }
            next++;
            return next >= rows.size();
        }
    }

    private static final class CollectingSinkWriter implements SinkWriter {

        @Override
        public CompletionStage<WriteResult> write(List<Envelope> records) {
            WRITTEN.addAll(records);
            return CompletableFuture.completedFuture(new WriteResult(records.size()));
        }

        @Override
        public void close() {
        }
    }
}
