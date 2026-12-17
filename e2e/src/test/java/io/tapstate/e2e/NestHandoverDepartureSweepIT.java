package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.function.SupplierEx;
import com.hazelcast.jet.core.AbstractProcessor;
import com.hazelcast.jet.core.DAG;
import com.hazelcast.jet.core.Edge;
import com.hazelcast.jet.core.Processor;
import com.hazelcast.jet.core.ProcessorMetaSupplier;
import com.hazelcast.jet.core.ProcessorSupplier;
import com.hazelcast.jet.core.Watermark;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.TransformBody;
import io.tapstate.runtime.engine.ChainAxes;
import io.tapstate.runtime.engine.FrontierOrders;
import io.tapstate.runtime.engine.JobWatch;
import io.tapstate.runtime.engine.NodeWidth;
import io.tapstate.runtime.engine.nest.NestBinding;
import io.tapstate.runtime.engine.nest.NestDag;
import io.tapstate.runtime.engine.nest.NestFrontier;
import io.tapstate.runtime.engine.nest.NestSettings;
import io.tapstate.runtime.engine.nest.NestStateLedger;
import io.tapstate.runtime.engine.nest.NestStore;
import io.tapstate.runtime.engine.nest.NestTable;
import io.tapstate.runtime.engine.nest.NestTopology;
import io.tapstate.runtime.engine.nest.NestVertex;
import io.tapstate.runtime.engine.nest.ParkedSubtree;
import io.tapstate.runtime.engine.nest.ResolverState;
import io.tapstate.runtime.engine.nest.RootAssembly;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class NestHandoverDepartureSweepIT {
    private static final String ROOT = "customer";
    private static final String LEAF = "policy";
    private static final ChainAxes AXES = ChainAxes.assign(List.of(ROOT, LEAF));
    private static final SourceOrder FLOOR = new SourceOrder(1, 12);
    private static final long LEAF_BOUND = FrontierOrders.pack(LEAF, FLOOR);
    private static volatile Scenario scenario;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void theSinkNeverRegainsADepartedPolicyWhenTheSweepRuns(boolean sweepBeforeMove) {
        var run = new Scenario();
        scenario = run;
        var config = new Config().setClusterName(UUID.randomUUID().toString());
        config.setProperty("hazelcast.phone.home.enabled", "false");
        config.getJetConfig().setEnabled(true).setCooperativeThreadCount(2);
        var network = config.getNetworkConfig().setPort(0);
        network.getJoin().getAutoDetectionConfig().setEnabled(false);
        network.getJoin().getMulticastConfig().setEnabled(false);
        network.getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        var member = Hazelcast.newHazelcastInstance(config);
        try {
            var job = member.getJet().newJob(pipeline());
            try {
                run.roots.add(insert(1, ROOT, Map.of("id", "c1")));
                run.roots.add(insert(2, ROOT, Map.of("id", "c3")));
                var older = policy("older", "c1", "p1");
                var stays = policy("stays", "c1", "p2");
                var olderRekeySlot = policy("older-rekey-slot", "c1", "p3");
                run.leaves.add(insert(2, LEAF, olderRekeySlot));
                run.leaves.add(insert(3, LEAF, older));
                run.leaves.add(insert(4, LEAF, stays));
                var departing = policy("departing", "c2", "p1");
                var probe = policy("probe", "c3", "probe");
                var rekeySource = policy("rekeying", "c2", "p3");
                var rekeyed = policy("rekeying", "c2", "p4");
                run.leaves.add(insert(5, LEAF, departing));
                run.leaves.add(insert(6, LEAF, probe));
                run.leaves.add(insert(7, LEAF, rekeySource));
                run.leaves.add(move(8, LEAF, departing, policy("departing", "c3", "p1")));
                run.leaves.add(move(9, LEAF, rekeySource, rekeyed));
                JobWatch.until(job, Duration.ofSeconds(20),
                        () -> run.policies("c1").size() == 3 && run.policies("c3").size() == 2,
                        () -> "initial documents " + run.documents);
                run.leaves.add(positioned(Envelope.delete(10, LEAF, probe, null), LEAF, 10));
                JobWatch.until(job, Duration.ofSeconds(20), () -> run.probeTombstones == 1,
                        () -> "probe tombstones " + run.probeTombstones);

                var handover = move(10, ROOT, Map.of("id", "c1"), Map.of("id", "c2"));
                if (!sweepBeforeMove) {
                    run.roots.add(handover);
                    JobWatch.until(job, Duration.ofSeconds(20), () -> run.waitingForParking,
                            () -> "whether the receiver tried to collect the hidden handover " + run.waitingForParking);
                }
                assertThat(run.documents).doesNotContainKey("c2");

                run.leaves.add(new Watermark(LEAF_BOUND, AXES.axisOf(LEAF)));
                JobWatch.until(job, Duration.ofSeconds(20), () -> run.leafBound == LEAF_BOUND,
                        () -> "sink leaf bound " + run.leafBound);
                run.floorAdvanced = true;
                run.now = 1_000;
                // Reclaiming an ordinary tombstone witnesses the sweep independently of leaf departures.
                JobWatch.until(job, Duration.ofSeconds(20), () -> run.probeTombstones == 0,
                        () -> "probe tombstones " + run.probeTombstones);

                run.parkingVisible = true;
                if (sweepBeforeMove) {
                    run.roots.add(handover);
                }
                JobWatch.until(job, Duration.ofSeconds(20), () -> run.documents.containsKey("c2"),
                        () -> "documents after releasing the handover " + run.documents);
                assertThat(run.policies("c2")).isEqualTo(List.of(rekeyed, stays));

                run.leaves.add(move(13, LEAF, rekeyed, rekeySource));
                JobWatch.until(job, Duration.ofSeconds(20), () -> run.policies("c2").contains(rekeySource),
                        () -> "documents after returning to the old slot " + run.documents);
                assertThat(run.policies("c2")).isEqualTo(List.of(stays, rekeySource));
            } finally {
                job.cancel();
            }
        } finally {
            member.shutdown();
            scenario = null;
        }
    }

    private static DAG pipeline() {
        var policies = new Embed(LEAF, Map.of("customer_id", "id"), EmbedAs.ARRAY, "policies",
                List.of("number"), null, true, null);
        var body = new TransformBody.Nest(null, null, new NestRoot(ROOT, List.of("id"), null, true, List.of(policies)));
        var tables = Map.of(ROOT, new NestTable(ROOT, List.of("id")), LEAF, new NestTable(LEAF, List.of("id")));
        var topology = NestTopology.compile("p", "document", body, tables::get);
        var dag = new DAG();
        var roots = dag.newVertex(ROOT, single(() -> new Source(scenario.roots, 1)));
        var leaves = dag.newVertex(LEAF, single(() -> new Source(scenario.leaves, 2)));
        var inputs = Map.of(ROOT, roots, LEAF, leaves);
        var outbound = new HashMap<com.hazelcast.jet.core.Vertex, Integer>();
        var binding = new NestBinding(tables::get, new Stores(), (vertex, released) -> { },
                member -> chain -> LEAF.equals(chain) && scenario.floorAdvanced ? Optional.of(FLOOR) : Optional.empty(),
                NestStateLedger.NONE, NestSettings.defaults().withSendWindow(topology.assembler().mapName(), 0),
                () -> scenario.now);
        var nest = NestDag.attach(dag, topology,
                "document", ROOT, "document", alias -> List.of(inputs.get(alias)), binding,
                vertex -> outbound.merge(vertex, 1, Integer::sum) - 1,
                new NestFrontier(AXES, alias -> List.of(List.of(alias))), NodeWidth.totalOne("document", null));
        dag.edge(Edge.from(nest).to(dag.newVertex("sink", single(Sink::new))).distributed());
        return dag;
    }

    private static ProcessorMetaSupplier single(SupplierEx<Processor> factory) {
        return ProcessorMetaSupplier.forceTotalParallelismOne(ProcessorSupplier.of(factory));
    }

    private static Map<String, Object> policy(String id, String customer, String number) {
        return Map.of("id", id, "customer_id", customer, "number", number);
    }

    private static Envelope insert(long sequence, String chain, Map<String, Object> row) {
        return positioned(Envelope.insert(sequence, chain, row, null), chain, sequence);
    }

    private static Envelope move(long sequence, String chain, Map<String, Object> before, Map<String, Object> after) {
        return positioned(Envelope.update(sequence, chain, before, after, null), chain, sequence);
    }

    private static Envelope positioned(Envelope event, String chain, long sequence) {
        var order = new SourceOrder(1, sequence);
        return event.withOrder(order).withPositions(Map.of(chain, new ChainPosition(order, chain + "-" + sequence)));
    }

    private static final class Scenario {
        final Queue<Object> roots = new ConcurrentLinkedQueue<>();
        final Queue<Object> leaves = new ConcurrentLinkedQueue<>();
        final Map<Object, Map<String, Object>> documents = new ConcurrentHashMap<>();
        final MemoryStore<RootAssembly> rootState = new MemoryStore<>() {
            @Override
            public void save(Object key, RootAssembly state) {
                super.save(key, state);
                if (List.of("c3").equals(key)) probeTombstones = state.tombstones();
            }
        };
        volatile long probeTombstones;
        volatile boolean waitingForParking;
        volatile boolean parkingVisible;
        volatile boolean floorAdvanced;
        volatile long now;
        volatile long leafBound;

        List<?> policies(String root) {
            Object values = documents.getOrDefault(root, Map.of()).get("policies");
            return values instanceof List<?> rows ? rows : List.of();
        }
    }

    private static final class Source extends AbstractProcessor {
        private final Queue<Object> events;
        private final int edges;
        private int nextEdge;

        Source(Queue<Object> events, int edges) {
            this.events = events;
            this.edges = edges;
        }

        @Override
        public boolean complete() {
            Object event = events.peek();
            if (event == null || !tryEmit(nextEdge, event)) return false;
            if (++nextEdge == edges) {
                events.remove();
                nextEdge = 0;
            }
            return false;
        }
    }

    private static final class Sink extends AbstractProcessor {
        @Override
        protected boolean tryProcess(int ordinal, Object item) {
            var document = (Envelope) item;
            if (document.op() == Op.DELETE) scenario.documents.remove(document.before().get("id"));
            else scenario.documents.put(document.after().get("id"), document.after());
            return true;
        }

        @Override
        public boolean tryProcessWatermark(int ordinal, Watermark mark) {
            if (mark.key() == AXES.axisOf(LEAF)) scenario.leafBound = mark.timestamp();
            return true;
        }
    }

    private static final class Stores implements NestBinding.NestStores {
        @Override public NestStore<ResolverState> forResolver(NestVertex vertex) { return new MemoryStore<>(); }
        @Override public NestStore<RootAssembly> forAssembler(NestVertex vertex) { return scenario.rootState; }
        @Override public NestStore<ParkedSubtree> forParking(NestVertex vertex) {
            return new MemoryStore<>() {
                @Override
                public ParkedSubtree load(Object key) {
                    var parked = super.load(key);
                    if (parked != null && !scenario.parkingVisible) {
                        scenario.waitingForParking = true;
                        return null;
                    }
                    return parked;
                }
            };
        }
    }

    private static class MemoryStore<S> implements NestStore<S> {
        private final Map<Object, S> states = new ConcurrentHashMap<>();

        @Override public S load(Object key) { return states.get(key); }
        @Override public void save(Object key, S value) { states.put(key, value); }
        @Override public void remove(Object key) { states.remove(key); }
        @Override public long count() { return states.size(); }
    }
}
