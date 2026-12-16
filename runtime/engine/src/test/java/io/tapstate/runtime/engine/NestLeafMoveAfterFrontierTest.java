package io.tapstate.runtime.engine;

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
import com.hazelcast.jet.core.Vertex;
import com.hazelcast.jet.core.Watermark;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.aggregate.ValueType;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.RollupField;
import io.tapstate.core.model.RollupFunction;
import io.tapstate.core.model.RollupPick;
import io.tapstate.core.model.TransformBody;
import io.tapstate.runtime.engine.nest.HeapNestStores;
import io.tapstate.runtime.engine.nest.NestBinding;
import io.tapstate.runtime.engine.nest.NestDag;
import io.tapstate.runtime.engine.nest.NestFrontier;
import io.tapstate.runtime.engine.nest.NestTable;
import io.tapstate.runtime.engine.nest.NestTopology;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.Test;

/** A tracked leaf move can overtake an earlier insert on the independent departure edge. */
class NestLeafMoveAfterFrontierTest {
    private static final String PLAYERS = "players";
    private static final String BETS = "bets";
    private static final int OLD_OWNER = 403;
    private static final int NEW_OWNER = 93;
    private static final int PROBE_OWNER = 94;
    private static final ChainAxes AXES = ChainAxes.assign(List.of(PLAYERS, BETS));
    private static final long BET_BOUND = FrontierOrders.pack(BETS, new SourceOrder(1, 6));
    private static final long PLAYER_BOUND = FrontierOrders.pack(PLAYERS, new SourceOrder(1, 4));
    private static final Map<Integer, Totals> DOCUMENTS = new ConcurrentHashMap<>();
    private static final Map<String, Long> BOUNDS = new ConcurrentHashMap<>();
    private static final Totals BASELINE = new Totals(1, 20, "Poker");
    private static final Totals DESTINATION = new Totals(1, 61, "Roulette");
    private static final Totals PROBE = new Totals(1, 10, "Slots");

    @Test
    void aTrackedBetLeavesItsOldOwnerWhenTheDepartureOvertakesItsInsert() {
        observe(true);
    }

    @Test
    void theSameBetAndMoveConvergeWhenTheInsertArrivesFirst() {
        observe(false);
    }

    private void observe(boolean departureFirst) {
        DOCUMENTS.clear();
        BOUNDS.clear();
        Config config = new Config();
        config.getJetConfig().setEnabled(true).setCooperativeThreadCount(2);
        config.setProperty("hazelcast.phone.home.enabled", "false");
        config.setProperty("hazelcast.shutdownhook.enabled", "false");
        var network = config.getNetworkConfig();
        network.getJoin().getMulticastConfig().setEnabled(false);
        network.getJoin().getTcpIpConfig().setEnabled(false);
        network.getJoin().getAutoDetectionConfig().setEnabled(false);
        network.getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        var member = Hazelcast.newHazelcastInstance(config);
        try {
            var job = member.getJet().newJob(pipeline(departureFirst));
            try {
                JobWatch.until(job, Duration.ofSeconds(30), () -> BOUNDS.getOrDefault(BETS, 0L) >= BET_BOUND,
                        () -> "sink bounds " + BOUNDS + ", documents " + DOCUMENTS);
                var actual = Map.copyOf(DOCUMENTS);
                var expected = Map.of(OLD_OWNER, BASELINE, NEW_OWNER, DESTINATION, PROBE_OWNER, PROBE);
                assertThat(actual).as("both moves reached their destinations before the sink frontier")
                        .containsEntry(NEW_OWNER, DESTINATION).containsEntry(PROBE_OWNER, PROBE)
                        .containsOnlyKeys(OLD_OWNER, NEW_OWNER, PROBE_OWNER);
                assertThat(actual).as("old owner rollup after the tracked bet move crossed the sink frontier")
                        .isEqualTo(expected);
            } finally {
                job.cancel();
            }
        } finally {
            member.shutdown();
        }
    }

    private static DAG pipeline(boolean departureFirst) {
        var embed = new Embed("b", Map.of("player_id", "id"), EmbedAs.ROLLUP, null, null, List.of("id"),
                null, true, null, Map.of(
                        "bets", RollupField.of(RollupFunction.COUNT, true, null, null, null),
                        "total_wagered", RollupField.of(RollupFunction.SUM, "$amount", null, null, 0),
                        "last_game", RollupField.of(RollupFunction.LAST,
                                new RollupPick("$game", List.of("$placed_at")), null, null, null)));
        var body = new TransformBody.Nest(null, null, new NestRoot("p", List.of("id"), null, null, List.of(embed)));
        var tables = Map.of("p", new NestTable(PLAYERS, List.of("id")),
                "b", new NestTable(BETS, List.of("id"), List.of(), List.of("id", "player_id", "amount", "game", "placed_at"),
                        Map.of("amount", ValueType.INT64, "game", ValueType.of(TapstateType.STRING),
                                "placed_at", ValueType.INT64)));
        var topology = NestTopology.compile("p", "player", body, tables::get);
        var dag = new DAG();
        var players = dag.newVertex(PLAYERS, single(Players::new));
        var bets = dag.newVertex(BETS, single(() -> new Bets(departureFirst)));
        var inputs = Map.of("p", players, "b", bets);
        var chain = Map.of("p", PLAYERS, "b", BETS);
        var outbound = new HashMap<Vertex, Integer>();
        var nest = NestDag.attach(dag, topology, "player", "p", "player", alias -> List.of(inputs.get(alias)),
                new NestBinding(tables::get, HeapNestStores.onHeap(), (from, released) -> { }),
                vertex -> outbound.merge(vertex, 1, Integer::sum) - 1,
                new NestFrontier(AXES, alias -> List.of(List.of(chain.get(alias)))),
                new NodeWidth("player", 2, 1, null));
        var departure = topology.assembler().inbound().stream().filter(edge -> edge.carriesDepartures())
                .findFirst().orElseThrow();
        assertThat(dag.getInboundEdges(nest.getName())).anySatisfy(edge -> {
            assertThat(edge.getSourceName()).isEqualTo(BETS);
            assertThat(edge.getSourceOrdinal()).isEqualTo(1);
            assertThat(edge.getDestOrdinal()).isEqualTo(departure.ordinal());
        });
        var sink = dag.newVertex("sink", single(Sink::new));
        dag.edge(Edge.from(nest).to(sink).distributed());
        return dag;
    }

    private static ProcessorMetaSupplier single(SupplierEx<Processor> processor) {
        return ProcessorMetaSupplier.forceTotalParallelismOne(ProcessorSupplier.of(processor));
    }

    private static Envelope insert(String table, long sequence, Map<String, Object> fields) {
        return Envelope.insert(sequence, table, fields, null).withOrder(new SourceOrder(1, sequence));
    }

    private static Map<String, Object> bet(int id, int player, int amount, String game, int placedAt) {
        return Map.of("id", id, "player_id", player, "amount", amount, "game", game, "placed_at", placedAt);
    }

    private static Envelope move(long sequence, Map<String, Object> before, int newOwner) {
        var after = new HashMap<>(before);
        after.put("player_id", newOwner);
        return Envelope.update(sequence, BETS, before, after, null).withOrder(new SourceOrder(1, sequence));
    }

    private abstract static class PacedSource extends AbstractProcessor {
        @Override
        public boolean isCooperative() {
            return false;
        }

        void pace() {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5));
        }
    }

    private static final class Players extends PacedSource {
        private final List<Integer> ids = List.of(OLD_OWNER, NEW_OWNER, PROBE_OWNER);
        private int next;
        private long bound = PLAYER_BOUND;

        @Override
        public boolean complete() {
            pace();
            while (next < ids.size()) {
                if (!tryEmit(insert(PLAYERS, next + 1L, Map.of("id", ids.get(next))))) {
                    return false;
                }
                next++;
            }
            if (tryEmit(new Watermark(bound, AXES.axisOf(PLAYERS)))) {
                bound++;
            }
            return false;
        }
    }

    /** Each edge sees the same ordered CDC stream. Only the relative delivery between edges changes. */
    private static final class Bets extends PacedSource {
        private static final Totals SEEDED = new Totals(2, 30, "Slots");
        private static final Totals INSERTED = new Totals(3, 91, "Roulette");

        private final boolean departureFirst;
        private final int[] next = new int[2];
        private final List<Envelope> events;
        private long bound = BET_BOUND;
        private boolean seeded;
        private boolean releaseInsert;
        private boolean releaseDeparture;

        Bets(boolean departureFirst) {
            this.departureFirst = departureFirst;
            var candidate = bet(10_005_972, OLD_OWNER, 61, "Roulette", 3);
            var probe = bet(2, OLD_OWNER, 10, "Slots", 2);
            events = List.of(insert(BETS, 1, bet(1, OLD_OWNER, 20, "Poker", 1)), insert(BETS, 2, probe),
                    insert(BETS, 3, candidate), move(4, candidate, NEW_OWNER), move(5, probe, PROBE_OWNER));
        }

        @Override
        public boolean complete() {
            pace();
            seeded |= SEEDED.equals(DOCUMENTS.get(OLD_OWNER));
            // A separate move on the departure edge proves that edge has passed the candidate's move.
            releaseInsert |= !departureFirst || (next[1] == events.size() && BASELINE.equals(DOCUMENTS.get(OLD_OWNER)));
            releaseDeparture |= departureFirst || INSERTED.equals(DOCUMENTS.get(OLD_OWNER));
            for (int edge = 0; edge < next.length; edge++) {
                while (next[edge] < events.size() && maySend(edge, next[edge])) {
                    if (!tryEmit(edge, events.get(next[edge]))) {
                        return false;
                    }
                    next[edge]++;
                }
            }
            if (next[0] == events.size() && next[1] == events.size()
                    && tryEmit(new Watermark(bound, AXES.axisOf(BETS)))) {
                bound++;
            }
            return false;
        }

        private boolean maySend(int edge, int index) {
            if (index < 2) {
                return true;
            }
            if (!seeded) {
                return false;
            }
            return edge == 0 ? releaseInsert : index == 2 || releaseDeparture;
        }
    }

    private record Totals(long bets, long total, String lastGame) { }

    private static final class Sink extends AbstractProcessor {
        @Override
        protected boolean tryProcess(int ordinal, Object item) {
            var after = ((Envelope) item).after();
            DOCUMENTS.put(((Number) after.get("id")).intValue(), new Totals(
                    ((Number) after.get("bets")).longValue(),
                    ((Number) after.get("total_wagered")).longValue(), (String) after.get("last_game")));
            return true;
        }

        @Override
        public boolean tryProcessWatermark(int ordinal, Watermark watermark) {
            BOUNDS.put(AXES.chainOn(watermark.key()), watermark.timestamp());
            return true;
        }
    }
}
