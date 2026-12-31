package io.tapstate.runtime.engine.nest;

import static io.tapstate.runtime.engine.nest.NestFixtures.row;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.embed;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.nest;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.tables;
import static org.assertj.core.api.Assertions.assertThat;

import com.hazelcast.jet.core.Watermark;
import com.hazelcast.jet.core.test.TestInbox;
import com.hazelcast.jet.core.test.TestOutbox;
import com.hazelcast.jet.core.test.TestProcessorContext;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.TransformBody;
import io.tapstate.runtime.engine.ChainAxes;
import io.tapstate.runtime.engine.FrontierOrders;
import io.tapstate.runtime.engine.ReplayFloor;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * A whole document parked while its root row changes key has to keep the durable frontier below the change
 * that started the move, for as long as it sits there.
 *
 * <p>The exclusion already exists for a subtree between two documents, and this is the same bucket - but it
 * is reached by a different path and so is witnessed on its own. Here the rows in flight are <em>the whole
 * document</em>: the key that held them has been deleted and the key that will hold them has not taken them.
 * Let the frontier past the rename and a restart resumes above it, so nothing replays the rename, nothing
 * collects what was parked, and an entire document is gone from both keys with the job RUNNING and every
 * count reading healthy.
 *
 * <p>The second test is what stops the first from being satisfied by holding forever, which would pin the
 * frontier on every rename ever made. The third says the hold is released by the landing rather than by this
 * instance being the one that landed it - which for a root move is not an edge case but the normal shape,
 * since old key and new key are by construction different values of the partition key.
 */
class ARootMoveInFlightKeepsTheFrontierBelowItTest {

    private static final String CUSTOMERS = "customer";
    private static final String POLICIES = "policy";
    private static final ChainAxes AXES = ChainAxes.assign(List.of(CUSTOMERS, POLICIES));

    private static final int ROOT_ROWS = 0;
    private static final int FROM_POLICIES = 1;
    private static final int DEPARTURES = 2;

    /** The twin carries the same stream as the edge it twins, so it promises on the same chain. */
    private static final Map<Integer, List<String>> CHAINS = Map.of(
            ROOT_ROWS, List.of(CUSTOMERS), FROM_POLICIES, List.of(POLICIES), DEPARTURES, List.of(CUSTOMERS));

    private static final TransformBody.Nest TREE = nest(new NestRoot("customer", List.of("customer_id"),
            null, true,
            List.of(embed("policy", "customer_id", "customer_id", EmbedAs.ARRAY, "policies",
                    List.of("policy_no")))));

    private static final NestTopology TOPOLOGY = NestTopology.compile("p", "doc", TREE, tables());

    /** Far above anything that arrives, so a level passing its edge's bound straight on is unmistakable. */
    private static final long FAR_ABOVE = FrontierOrders.pack(CUSTOMERS, new SourceOrder(1, 900));

    /** Where the rename is read as having happened, and the position the hold has to stay below. */
    private static final long MOVED_AT = 200L;

    private final HeapNestStore<RootAssembly> store = new HeapNestStore<>();
    private final NestBinding.NestStores stores = HeapNestStores.onHeap();
    private com.hazelcast.core.HazelcastInstance member;
    private final TestOutbox outbox = new TestOutbox(128);

    @Test
    void theBoundStaysBelowARenameWhoseDocumentIsStillParked() throws Exception {
        AssemblerProcessor losing = assembler();
        givenACustomerHoldingAPolicy("C1", losing);

        feed(losing, DEPARTURES, renamed("C1", "C2"));

        assertThat(boundsAfter(losing, FAR_ABOVE))
                .describedAs("that document is under no key at all while it sits parked; a frontier past "
                        + "the rename means a restart resumes above it, nothing replays it, and the whole "
                        + "document is gone from both keys with the job RUNNING")
                .containsExactly(FrontierOrders.pack(CUSTOMERS, at(MOVED_AT)) - 1);
    }

    /**
     * The other order, and the one the cases around it do not reach: the arriving half is worked first and
     * finds nothing parked, so what it knows - that this key is owed a document - is held in memory and
     * nowhere else. The rows it needs are still in the document the departure has yet to empty, so nothing
     * durable is missing; what is missing is anything to look again. Let the frontier past the change and a
     * restart resumes above it, so the departure is never replayed, the arrival never asks again, and the
     * document that was moved is under neither key with the job RUNNING and no count out of place.
     *
     * <p>Hard to notice because a move usually is worked the other way round, and every case that starts
     * with the departure holds the bound correctly.
     */
    @Test
    void theBoundStaysBelowAMoveWhoseArrivingHalfIsStillOwedTheDocument() throws Exception {
        AssemblerProcessor gaining = assembler();

        feed(gaining, ROOT_ROWS, renamed("C1", "C2"));

        assertThat(boundsAfter(gaining, FAR_ABOVE))
                .describedAs("this instance is owed a document and only it knows so; a bound past the "
                        + "change that made it owed is a promise nothing can keep after a restart")
                .containsExactly(FrontierOrders.pack(CUSTOMERS, at(MOVED_AT)) - 1);
    }

    @Test
    void anOwedCustomerMoveDoesNotHoldAnUnrelatedPolicyChain() throws Exception {
        AssemblerProcessor gaining = assembler();
        feed(gaining, ROOT_ROWS, renamed("C1", "C2"));
        long policyBound = FrontierOrders.pack(POLICIES, at(900));

        gaining.tryProcessWatermark(FROM_POLICIES, new Watermark(policyBound, AXES.axisOf(POLICIES)));

        assertThat(boundsIn(drained()))
                .as("a customer-only debt has no policy position to withhold")
                .containsExactly(policyBound);
        assertThat(boundsAfter(gaining, FAR_ABOVE))
                .as("the same pending debt still holds its own customer chain")
                .containsExactly(FrontierOrders.pack(CUSTOMERS, at(MOVED_AT)) - 1);
    }

    @Test
    void theBoundGoesPastOnceTheKeyThatWasOwedItHasTakenIt() throws Exception {
        AssemblerProcessor processor = assembler();
        givenACustomerHoldingAPolicy("C1", processor);
        feed(processor, DEPARTURES, renamed("C1", "C2"));
        boundsAfter(processor, FAR_ABOVE);

        feed(processor, ROOT_ROWS, renamed("C1", "C2"));

        // Where it ends up rather than how many steps it took: the root's chain arrives on two edges, so a
        // bound raised on one of them and then the other is raised twice, and the intermediate value is a
        // real promise this level could make at that moment.
        assertThat(boundsAfter(processor, FAR_ABOVE + 1))
                .describedAs("the hold is released by the document landing, not by time passing")
                .endsWith(FAR_ABOVE + 1);
    }

    /**
     * Two instances, one parking area between them - the shape a running pipeline always has here, because
     * the key being emptied and the key being filled are different values of the very column this vertex is
     * partitioned by. Nothing further arrives to prompt the recount, deliberately: what a level may promise
     * depends on what it holds as well as on what its edges said, and only the second of those turns up as a
     * message.
     */
    @Test
    void theHoldIsReleasedByTheLandingWhereverTheDocumentWasTakenIn() throws Exception {
        AssemblerProcessor losing = assembler(store);
        AssemblerProcessor gaining = assembler(new HeapNestStore<>());
        givenACustomerHoldingAPolicy("C1", losing);
        feed(losing, DEPARTURES, renamed("C1", "C2"));
        assertThat(boundsAfter(losing, FAR_ABOVE))
                .containsExactly(FrontierOrders.pack(CUSTOMERS, at(MOVED_AT)) - 1);

        feed(gaining, ROOT_ROWS, renamed("C1", "C2"));
        losing.tryProcess();

        assertThat(boundsIn(drained()))
                .describedAs("the document is under a key again, and the instance that let it go says so on "
                        + "its own rather than waiting for a bound that may never come")
                .containsExactly(FAR_ABOVE);
    }

    @Test
    void movingARootWithNoChildrenReleasesItsSourcePosition() throws Exception {
        AssemblerProcessor leaving = assembler(store);
        AssemblerProcessor arriving = assembler(new HeapNestStore<>());
        feed(leaving, ROOT_ROWS, customer(1, "C1"));
        feed(arriving, ROOT_ROWS, renamed("C1", "C2"));
        feed(leaving, DEPARTURES, renamed("C1", "C2"));
        arriving.tryProcess();
        assertThat(boundsAfter(arriving, FAR_ABOVE)).endsWith(FAR_ABOVE);
    }

    @Test
    void aReturnMoveCannotLeaveBeforeTheFirstOwnersChildArrives() throws Exception {
        startMember();
        exerciseReturnMove();
    }

    @Test
    @SuppressWarnings("unchecked")
    void preparedRootsAndTheirNativeChangesUseTheSameOwner() {
        var dag = new com.hazelcast.jet.core.DAG();
        var inputs = new LinkedHashMap<String, List<com.hazelcast.jet.core.Vertex>>();
        for (var alias : List.of(CUSTOMERS, POLICIES)) {
            inputs.put(alias, List.of(dag.newVertex(alias, com.hazelcast.jet.core.processor.Processors.noopP())));
        }
        var outputs = new LinkedHashMap<com.hazelcast.jet.core.Vertex, Integer>();
        var binding = new NestBinding(tables(), HeapNestStores.onHeap(), (from, released) -> {});
        var root = NestDag.attach(dag, TOPOLOGY, "doc", CUSTOMERS, "doc", inputs::get, binding,
                source -> outputs.merge(source, 1, Integer::sum) - 1, null,
                new io.tapstate.runtime.engine.NodeWidth("doc", 4, 1, null));
        var edge = dag.getInboundEdges(root.getName()).stream().filter(e -> e.getDestOrdinal() == 0).findFirst().orElseThrow();
        var routing = (com.hazelcast.jet.core.Partitioner<Object>) edge.getPartitioner();
        var seen = new ArrayList<Object>();
        routing.init(key -> { seen.add(key); return 0; });
        var after = row("customer_id", "C1");
        var read = Envelope.read(1, CUSTOMERS, after, null);
        routing.getPartition(com.hazelcast.jet.datamodel.Tuple2.tuple2(read, new NestSnapshotProcessor.Tree(java.util.UUID.randomUUID(), read.positions())), 17);
        routing.getPartition(Envelope.update(2, CUSTOMERS, after, after, null), 17);
        assertThat(seen).containsExactly(List.of("C1"), List.of("C1"));
    }

    @Test
    void aPreparedDeclarationReleasesAnEarlierGrandchildBeforeAcknowledging() throws Exception {
        startMember();
        var tree = nest(CUSTOMERS, List.of("customer_id"),
                embed(POLICIES, "customer_id", "customer_id", EmbedAs.ARRAY, "policies", List.of("policy_no"),
                        embed("claim", "policy_id", "policy_id", EmbedAs.ARRAY, "claims", List.of("claim_id"))));
        var vertex = NestTopology.compile("p", "doc", tree, tables()).resolvers().getFirst();
        var states = new HeapNestStore<ResolverState>();
        var resolver = new ResolverProcessor(vertex, states, (from, released) -> {});
        resolver.withSnapshotTransport(member);
        resolver.init(outbox, new TestProcessorContext());
        var claim = Envelope.insert(1, "claim", row("claim_id", "A", "policy_id", "P1"), null).withOrder(at(2));
        resolver.process(1, new TestInbox(List.of(claim)));
        assertThat(states.load(List.of("P1")).waiting()).hasSize(1);
        try (var receipts = new RootMoveAcks.Inbox(member)) {
            var ticket = receipts.reserve();
            var declaration = new NestSnapshotProcessor.Registration(List.of("P1"), List.of("C1"), POLICIES,
                    new io.tapstate.core.event.ChainPosition(SourceOrder.snapshotRow(1), null), Map.of(), List.of(),
                    Map.of(CUSTOMERS, new io.tapstate.core.event.ChainPosition(at(3), "root-insert")));
            resolver.process(vertex.inbound().size() + 1, new TestInbox(List.of(
                    new NestSnapshotProcessor.Delivery(ticket, declaration))));
            assertThat(receipts.take(ticket)).isTrue();
            var kept = states.load(List.of("P1"));
            assertThat(kept.waiting()).isEmpty();
            assertThat(kept.releases()).hasSize(1);
            assertThat(kept.releases().getFirst().covered()).containsEntry(CUSTOMERS, at(3));
            // Lose the old resolver's outgoing queue. The independent root edge has advanced,
            // while the claim edge has acknowledged only the original, parked arrival.
            var reopened = new HeapNestStore<ResolverState>();
            var encoded = NestStateEncoding.encode(kept);
            reopened.save(List.of("P1"), (ResolverState) NestStateEncoding.decode("policy", encoded));
            ReplayFloor advancedRoot = chain -> java.util.Optional.of(at(CUSTOMERS.equals(chain) ? 4 : 2));
            var resumed = new ResolverProcessor(vertex, reopened, (from, released) -> {}, advancedRoot);
            var recovered = new TestOutbox(128);
            resumed.init(recovered, new TestProcessorContext());
            resumed.process(vertex.inbound().size(), new TestInbox(List.of(new NestReleaseRecovery.Wake(List.of("P1")))));
            assertThat(recovered.queue(0)).as("a root-only ACK must not retire the unlanded claim")
                    .singleElement().satisfies(change -> assertThat(((KeyedElement) change).element().fields())
                            .containsEntry("claim_id", "A"));
            var settled = new ResolverProcessor(vertex, reopened, (from, released) -> {},
                    (ReplayFloor) chain -> java.util.Optional.of(at(5)));
            var afterBoth = new TestOutbox(128);
            settled.init(afterBoth, new TestProcessorContext());
            settled.process(vertex.inbound().size(), new TestInbox(List.of(new NestReleaseRecovery.Wake(List.of("P1")))));
            assertThat(afterBoth.queue(0)).isEmpty();
            assertThat(reopened.load(List.of("P1")).releases()).isEmpty();
            var output = new ArrayList<Object>();
            outbox.drainQueueAndReset(0, output, false);
            assertThat(output).singleElement().satisfies(item -> {
                var routed = (KeyedElement) item;
                assertThat(routed.key()).isEqualTo(List.of("C1"));
                assertThat(routed.element().fields()).containsEntry("claim_id", "A");
            });
        }
    }

    @Test
    void snapshotDeclarationsRespectTheResolverStoresKeyLimit() throws Exception {
        startMember();
        var tree = nest(CUSTOMERS, List.of("customer_id"),
                embed(POLICIES, "customer_id", "customer_id", EmbedAs.ARRAY, "policies", List.of("policy_no"),
                        embed("claim", "policy_id", "policy_id", EmbedAs.ARRAY, "claims", List.of("claim_id"))));
        var vertex = NestTopology.compile("p", "doc", tree, tables()).resolvers().getFirst();
        var persisted = new HeapNestStore<ResolverState>();
        var batches = new ArrayList<Integer>();
        var states = new NestStore<ResolverState>() {
            @Override public ResolverState load(Object key) { return persisted.load(key); }
            @Override public void save(Object key, ResolverState state) { persisted.save(key, state); }
            @Override public void remove(Object key) { persisted.remove(key); }
            @Override public long count() { return persisted.count(); }
            @Override public void saveAll(Map<Object, ResolverState> changed, java.util.Set<Object> first) {
                batches.add(changed.size());
                persisted.saveAll(changed, first);
            }
        };
        var resolver = new ResolverProcessor(vertex, states, (from, released) -> {}).withSnapshotTransport(member);
        resolver.init(outbox, new TestProcessorContext());
        try (var receipts = new RootMoveAcks.Inbox(member)) {
            var tickets = new ArrayList<RootMoveAcks.Ticket>();
            var input = new TestInbox();
            int limit = io.tapstate.spi.store.NestReleaseStore.MAX_WRITE_KEYS;
            for (int index = 0; index <= limit; index++) {
                var ticket = receipts.reserve();
                tickets.add(ticket);
                var declaration = new NestSnapshotProcessor.Registration(List.of(index), List.of("C1"), POLICIES,
                        new io.tapstate.core.event.ChainPosition(SourceOrder.snapshotRow(1), null),
                        Map.of(), List.of(), Map.of());
                input.add(new NestSnapshotProcessor.Delivery(ticket, declaration));
            }
            while (!input.isEmpty()) resolver.process(vertex.inbound().size() + 1, input);
            assertThat(batches).containsExactly(limit, 1);
            assertThat(persisted.count()).isEqualTo(limit + 1L);
            assertThat(tickets).allMatch(receipts::take);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = {1, 128})
    void aMembershipRootRenameSettlesBothMessagesInTheSameInbox(int capacity) throws Exception {
        startMember();
        var scenario = new MembershipMove();
        var output = new TestOutbox(capacity);
        var processor = scenario.assembler(store, output);
        scenario.seed(processor, output);
        scenario.rename();
        var dispatcher = scenario.dispatcher();
        try {
            var routed = scenario.dispatch(dispatcher);
            var inbox = new TestInbox(routed);
            processor.process(ROOT_ROWS, inbox);
            assertThat(inbox.isEmpty()).isTrue();
            scenario.assertMoved(store, processor, output);
            scenario.assertDispatcherReleased(dispatcher);
        } finally {
            dispatcher.close();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void aMembershipRootRenameKeepsOnlyTheNewRootsMembersWhicheverOwnerRunsFirst(boolean arrivalFirst)
            throws Exception {
        startMember();
        var scenario = new MembershipMove();
        var arrivingStore = new HeapNestStore<RootAssembly>();
        var arrivingOutput = new TestOutbox(128);
        var leaving = scenario.assembler(store, outbox);
        var arriving = scenario.assembler(arrivingStore, arrivingOutput);
        scenario.seed(leaving);
        scenario.rename();
        var dispatcher = scenario.dispatcher();
        try {
            var routed = scenario.dispatch(dispatcher);
            if (arrivalFirst) {
                arriving.process(ROOT_ROWS, new TestInbox(List.of(routed.get(1))));
                assertThat(arrivingOutput.queue(0)).isEmpty();
            }
            leaving.process(ROOT_ROWS, new TestInbox(List.of(routed.getFirst())));
            if (!arrivalFirst) arriving.process(ROOT_ROWS, new TestInbox(List.of(routed.get(1))));
            arriving.tryProcess();
            scenario.assertMoved(arrivingStore, arriving, arrivingOutput);
            scenario.assertDispatcherReleased(dispatcher);
        } finally {
            dispatcher.close();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"edit", "chain", "reuse", "return", "delete"})
    void replayedRootMovesWithdrawTheirOriginalKeysWithoutOverwritingNewerRegistration(String later)
            throws Exception {
        startMember();
        var scenario = new MembershipMove(true);
        var members = new ReplayState<NestMember>();
        var links = new ReplayState<java.util.Set<Object>>();
        var documents = new ReplayState<RootAssembly>();
        java.util.function.Supplier<NestMembership> open = () -> new NestMembership(TOPOLOGY, members, links,
                NestSettings.defaults(), lookup -> new HeapNestStore<>()).withRelations(scenario.relations);
        var registration = open.get();
        for (var row : List.of(scenario.first, scenario.second)) registration.apply(POLICIES,
                Envelope.insert(2, POLICIES, row, null).withOrder(at(2))).forEachRemaining(ignored -> {});
        registration.apply(CUSTOMERS, customer(1, "C1")).forEachRemaining(ignored -> {});
        scenario.seed(scenario.assembler(documents, outbox));
        var targetRows = new LinkedHashMap<String, Map<String, Object>>();
        targetRows.put("C1", row("customer_id", "C1", "name", "n", "policies", List.of(scenario.first)));
        var move = renamed("C1", "C2");
        Envelope follow;
        scenario.rename();
        if (later.equals("edit")) {
            follow = Envelope.update(201, CUSTOMERS, move.after(), row("customer_id", "C2", "name", "latest"), null)
                    .withOrder(at(201));
            scenario.rows.get(CUSTOMERS).put("C2", follow.after());
        } else if (later.equals("reuse")) {
            follow = Envelope.insert(201, CUSTOMERS, row("customer_id", "C1", "name", "replacement"), null)
                    .withOrder(at(201));
            scenario.rows.get(CUSTOMERS).put("C1", follow.after());
        } else if (later.equals("delete")) {
            follow = Envelope.delete(201, CUSTOMERS, move.after(), null).withOrder(at(201));
            scenario.rows.get(CUSTOMERS).clear();
        } else {
            var destination = later.equals("return") ? "C1" : "C3";
            follow = renamed("C2", destination).withOrder(at(201));
            scenario.rows.get(CUSTOMERS).clear();
            scenario.rows.get(CUSTOMERS).put(destination, follow.after());
        }
        scenario.replicaCuts.put(CUSTOMERS, at(201));
        // Both registrations survived, while neither root handover reached its assembler.
        registration.apply(CUSTOMERS, move).forEachRemaining(ignored -> {});
        registration.apply(CUSTOMERS, follow).forEachRemaining(ignored -> {});
        var registeredRows = members.snapshot();
        var registeredLinks = links.snapshot();
        var resumed = open.get();
        var assemblyOutput = new TestOutbox(128);
        var assembler = scenario.assembler(documents, assemblyOutput);
        var dispatcher = scenario.dispatcher();
        try {
            for (var event : List.of(move, follow)) {
                var changes = resumed.apply(CUSTOMERS, event);
                while (changes.hasNext()) dispatcher.process(ROOT_ROWS, new TestInbox(List.of(
                        com.hazelcast.jet.datamodel.Tuple2.tuple2(event, changes.next()))));
                var dispatchedRows = new ArrayList<Object>();
                scenario.dispatched.drainQueueAndReset(0, dispatchedRows, false);
                assembler.process(ROOT_ROWS, new TestInbox(dispatchedRows));
                scenario.now.addAndGet(100);
                assembler.tryProcess();
                var sent = new ArrayList<Object>();
                assemblyOutput.drainQueueAndReset(0, sent, false);
                for (var item : sent) {
                    if (!(item instanceof Envelope output)) continue;
                    if (output.before() != null) targetRows.remove(output.before().get("customer_id"));
                    if (output.after() != null) targetRows.put((String) output.after().get("customer_id"), output.after());
                }
            }
            assertThat(targetRows.keySet()).containsExactlyInAnyOrderElementsOf(scenario.rows.get(CUSTOMERS).keySet());
            scenario.rows.get(CUSTOMERS).forEach((key, source) -> assertThat(targetRows.get(key))
                    .containsEntry("customer_id", key).containsEntry("name", source.get("name"))
                    .containsEntry("policies", scenario.rows.get(POLICIES).values().stream()
                            .filter(policy -> key.equals(policy.get("customer_id"))).toList()));
            assertThat(members.snapshot()).containsExactlyEntriesOf(registeredRows);
            assertThat(links.snapshot()).containsExactlyEntriesOf(registeredLinks);
        } finally {
            dispatcher.close();
        }
    }

    private static final class ReplayState<S> implements NestStore<S> {
        private final Map<String, byte[]> encoded = new LinkedHashMap<>();
        public void save(Object key, S value) { encoded.put(NestStateKeys.nameOf(key), NestStateEncoding.encode(value)); }
        @SuppressWarnings("unchecked") public S load(Object key) {
            var value = encoded.get(NestStateKeys.nameOf(key));
            return value == null ? null : (S) NestStateEncoding.decode("fixture", value);
        }
        public void remove(Object key) { encoded.remove(NestStateKeys.nameOf(key)); }
        public long count() { return encoded.size(); }
        Map<String, String> snapshot() {
            var copy = new LinkedHashMap<String, String>();
            encoded.forEach((key, value) -> copy.put(key, java.util.Base64.getEncoder().encodeToString(value)));
            return copy;
        }
    }

    private final class MembershipMove {
        private final java.util.concurrent.atomic.AtomicLong now = new java.util.concurrent.atomic.AtomicLong(1_000);
        private final Map<String, Map<String, Map<String, Object>>> rows = new LinkedHashMap<>();
        private final NestRelations relations;
        private final Map<String, SourceOrder> replicaCuts = new LinkedHashMap<>(
                Map.of(CUSTOMERS, at(1), POLICIES, at(2)));
        private final TestOutbox dispatched = new TestOutbox(16);
        private final NestBinding.OutputTarget target;
        private final Map<String, Object> first = row("policy_id", "P1", "customer_id", "C1", "policy_no", "PN-P1",
                "policy_note", "old-private-note");
        private final Map<String, Object> second = row("policy_id", "P2", "customer_id", "C2", "policy_no", "PN-P2",
                "policy_note", "new-private-note");

        MembershipMove() { this(false); }

        MembershipMove(boolean identityTarget) {
            target = new NestBinding.OutputTarget("names", "customers", "origin",
                    List.of(identityTarget ? "customer_id" : "name"), identityTarget ? List.of() : List.of("customer_id"));
            rows.put(CUSTOMERS, new LinkedHashMap<>(Map.of("C1", row("customer_id", "C1", "name", "n"))));
            rows.put(POLICIES, new LinkedHashMap<>(Map.of("P1", first, "P2", second)));
            var readers = new LinkedHashMap<String, NestBinding.RowSource>();
            rows.forEach((alias, data) -> readers.put(alias, new NestBinding.RowSource() {
                public List<String> key() { return List.of(alias.equals(CUSTOMERS) ? "customer_id" : "policy_id"); }
                public Object scope() { return alias; }
                public void await(Envelope event) {
                    assertThat(NestKeys.orderOf(event).compareTo(replicaCuts.get(alias))).isLessThanOrEqualTo(0);
                }
                public boolean advancedBeyond(SourceOrder order) { return replicaCuts.get(alias).compareTo(order) > 0; }
                public Map<Object, Map<String, Object>> readPhysical(Map<Object, Map<String, Object>> selected) {
                    var found = new LinkedHashMap<Object, Map<String, Object>>();
                    selected.forEach((key, selection) -> found.put(key, data.get(selection.get(key().getFirst()))));
                    return found;
                }
            }));
            relations = new NestRelations(TOPOLOGY, readers);
        }

        AssemblerProcessor assembler(NestStore<RootAssembly> documents, TestOutbox output) throws Exception {
            var processor = new AssemblerProcessor(TOPOLOGY.assembler(), TOPOLOGY.slots(), documents,
                    "doc", AXES, CHAINS, ReplayFloor.NONE, NestSettings.defaults(), now::get,
                    NestSendPolicy.within(50), stores.forParking(TOPOLOGY.assembler()))
                    .withRelations(relations).withOutputTargets(List.of(target)).withRootHandoverTransport(member);
            processor.init(output, new TestProcessorContext());
            return processor;
        }

        void seed(AssemblerProcessor processor) { seed(processor, outbox); }

        void seed(AssemblerProcessor processor, TestOutbox output) {
            processor.process(ROOT_ROWS, new TestInbox(List.of(project(customer(1, "C1"), "C1", first))));
            assertThat(output.queue(0)).hasSize(1);
            output.queue(0).clear();
        }

        void rename() {
            now.addAndGet(100);
            replicaCuts.put(CUSTOMERS, at(MOVED_AT));
            rows.get(CUSTOMERS).clear();
            rows.get(CUSTOMERS).put("C2", row("customer_id", "C2", "name", "n"));
        }

        RootMoveDispatcher dispatcher() throws Exception {
            var dispatcher = new RootMoveDispatcher(TOPOLOGY.assembler(), NestSettings.defaults(), now::get, null, null);
            dispatcher.withRootHandoverTransport(member);
            dispatcher.init(dispatched, new TestProcessorContext());
            return dispatcher;
        }

        List<Object> dispatch(RootMoveDispatcher dispatcher) {
            dispatcher.process(ROOT_ROWS, new TestInbox(List.of(project(renamed("C1", "C2"), "C2", second))));
            var routed = new ArrayList<Object>();
            dispatched.drainQueueAndReset(0, routed, false);
            assertThat(routed).hasSize(2);
            return routed;
        }

        Object project(Envelope event, String key, Map<String, Object> policy) {
            var child = new NestElement(new ElementRef(List.of("policies"), null,
                    List.of(policy.get("policy_no")), null), policy, at(2), Map.of());
            return com.hazelcast.jet.datamodel.Tuple2.tuple2(event, new NestMembership.Update(
                    List.of(key), true, List.of(child), new LinkedHashMap<>(), true));
        }

        void assertMoved(NestStore<RootAssembly> documents, AssemblerProcessor processor, TestOutbox output) {
            now.addAndGet(100);
            var emitted = new ArrayList<Object>();
            for (int turn = 0; turn < 3; turn++) {
                output.drainQueueAndReset(0, emitted, false);
                processor.tryProcess();
            }
            output.drainQueueAndReset(0, emitted, false);
            var landed = emitted.stream().filter(Envelope.class::isInstance).map(Envelope.class::cast)
                    .filter(event -> event.after() != null && "C2".equals(event.after().get("customer_id"))).toList();
            assertThat(landed).singleElement().satisfies(event -> {
                assertThat(event.before()).containsEntry("customer_id", "C1");
                assertThat((List<?>) event.after().get("policies")).singleElement().satisfies(policy ->
                        assertThat(((Map<?, ?>) policy).get("policy_id")).isEqualTo("P2"));
            });
            assertThat(new String(NestStateEncoding.encode(documents.load(List.of("C2"))),
                    java.nio.charset.StandardCharsets.UTF_8)).doesNotContain("policy_note", "private-note");
        }

        void assertDispatcherReleased(RootMoveDispatcher dispatcher) {
            dispatcher.process(ROOT_ROWS, new TestInbox(List.of(customer(201, "C2"))));
            assertThat(dispatched.queue(0)).containsExactly(customer(201, "C2"));
        }
    }

    private void startMember() {
        var config = new com.hazelcast.config.Config().setClusterName(java.util.UUID.randomUUID().toString());
        var join = config.getNetworkConfig().getJoin();
        join.getAutoDetectionConfig().setEnabled(false);
        join.getMulticastConfig().setEnabled(false);
        config.getNetworkConfig().setPort(0);
        member = com.hazelcast.core.Hazelcast.newHazelcastInstance(config);
    }

    @org.junit.jupiter.api.AfterEach
    void closeMember() {
        if (member != null) member.shutdown();
    }

    private void exerciseReturnMove() throws Exception {
        var roots = stores.forAssembler(TOPOLOGY.assembler());
        AssemblerProcessor a = assembler(roots);
        AssemblerProcessor b = assembler(roots);
        givenACustomerHoldingAPolicy("C1", a);
        var outward = renamed("C1", "C2");
        var back = renamed("C2", "C1").withOrder(at(MOVED_AT + 1));
        var dispatch = new RootMoveDispatcher(TOPOLOGY.assembler(), NestSettings.defaults(), NestClock.SYSTEM, null, null);
        var routed = new TestOutbox(new int[] {32, 32}, 32);
        dispatch.withRootHandoverTransport(member);
        dispatch.init(routed, new TestProcessorContext());
        var separate = customer(300, "unrelated");
        dispatch.process(0, new TestInbox(List.of(outward, back, separate)));
        List<Object> emitted = new ArrayList<>();
        routed.drainQueueAndReset(0, emitted, false);
        assertThat(emitted.stream().map(RootMoveAcks::payload)).containsExactly(com.hazelcast.jet.datamodel.Tuple2.tuple2(List.of("C1"), outward),
                outward, separate);
        feed(b, ROOT_ROWS, emitted.get(1));
        feed(a, ROOT_ROWS, separate);
        assertThat(roots.load(List.of("unrelated")).rootPresent()).isTrue();
        feed(a, ROOT_ROWS, emitted.getFirst());
        b.tryProcess();
        dispatch.tryProcess();
        routed.drainQueueAndReset(0, emitted, false);
        assertThat(emitted.subList(3, 5).stream().map(RootMoveAcks::payload)).containsExactly(
                com.hazelcast.jet.datamodel.Tuple2.tuple2(List.of("C2"), back), back);
        feed(a, ROOT_ROWS, emitted.get(4));
        feed(b, ROOT_ROWS, emitted.get(3));
        a.tryProcess();
        assertThat(roots.load(List.of("C1")).render(TOPOLOGY.slots()).orElseThrow().toString()).contains("PN-P1");
        assertThat(boundsAfter(a, FAR_ABOVE)).endsWith(FAR_ABOVE);
    }

    @Test
    void aSweepAfterTheMoveKeepsLiveChildrenForTheOriginalKey() throws Exception {
        startMember();
        var roots = stores.forAssembler(TOPOLOGY.assembler());
        var floor = new java.util.concurrent.atomic.AtomicReference<SourceOrder>();
        var oldOwner = new AssemblerProcessor(TOPOLOGY.assembler(), TOPOLOGY.slots(), roots,
                "doc", AXES, CHAINS, chain -> java.util.Optional.ofNullable(floor.get()),
                NestSettings.defaults(), NestClock.SYSTEM, NestSendPolicy.within(0), stores.forParking(TOPOLOGY.assembler()));
        oldOwner.withRootHandoverTransport(member);
        oldOwner.init(outbox, new TestProcessorContext());
        givenACustomerHoldingAPolicy("C1", oldOwner);
        var routed = new TestOutbox(8);
        var dispatch = dispatcher(routed);
        try {
            dispatch.process(0, new TestInbox(List.of(renamed("C1", "C2"))));
            var halves = new ArrayList<Object>();
            routed.drainQueueAndReset(0, halves, false);
            feed(oldOwner, ROOT_ROWS, halves.getFirst());
            feed(assembler(roots), ROOT_ROWS, halves.getLast());
            assertThat(dispatch.complete()).isTrue();
            floor.set(at(MOVED_AT + 1));
            oldOwner.tryProcess();
            feed(oldOwner, ROOT_ROWS, customer(MOVED_AT + 2, "C1"));
            assertThat(roots.load(List.of("C1")).render(TOPOLOGY.slots()).orElseThrow().toString())
                    .contains("PN-P1");
        } finally {
            dispatch.close();
        }
    }

    @Test
    void aRootHandoverTransfersTheOriginalOutputOnceBeforeTheOldKeyCanBeReused() throws Exception {
        startMember();
        var roots = stores.forAssembler(TOPOLOGY.assembler());
        var target = new NestBinding.OutputTarget("dest", "people", "origin",
                List.of("name"), List.of("customer_id"));
        var oldOwner = assembler(roots).withOutputTargets(List.of(target));
        var newOwner = assembler(roots).withOutputTargets(List.of(target));
        givenACustomerHoldingAPolicy("C1", oldOwner);
        feed(newOwner, FROM_POLICIES, Envelope.insert(3, POLICIES,
                row("policy_id", "P2", "customer_id", "C2", "policy_no", "PN-P2"), null).withOrder(at(3)));
        var move = Envelope.update(MOVED_AT, "customer", row("customer_id", "C1", "name", "n"),
                row("customer_id", "C2", "name", "next"), null).withOrder(at(MOVED_AT));
        var out = new TestOutbox(8);
        var dispatch = dispatcher(out);
        try {
            dispatch.process(0, new TestInbox(List.of(move)));
            var halves = new ArrayList<Object>();
            out.drainQueueAndReset(0, halves, false);
            assertThat(halves).hasSize(2);
            newOwner.process(ROOT_ROWS, new TestInbox(List.of(halves.get(1))));
            assertThat(drained()).isEmpty();
            oldOwner.process(ROOT_ROWS, new TestInbox(List.of(halves.getFirst())));
            assertThat(drained()).isEmpty();
            newOwner.tryProcess();
            var sent = drained();
            assertThat(sent).hasSize(1);
            var row = (Envelope) sent.getFirst();
            assertThat(row.op()).isEqualTo(io.tapstate.core.event.Op.UPDATE);
            assertThat(row.before()).containsEntry("customer_id", "C1").containsEntry("name", "n");
            assertThat(row.after()).containsEntry("customer_id", "C2").containsEntry("name", "next");
            assertThat(row.after().toString()).contains("PN-P2").doesNotContain("PN-P1");
            assertThat(dispatch.complete()).isTrue();
            assertThat(roots.load(List.of("C1")).outputHistory().outputs().get(target).visible()).isFalse();
            oldOwner.process(ROOT_ROWS, new TestInbox(List.of(customer(MOVED_AT + 1, "C1"))));
            var reused = (Envelope) drained().getFirst();
            assertThat(reused.op()).isEqualTo(io.tapstate.core.event.Op.INSERT);
            assertThat(reused.after().toString()).contains("PN-P1").doesNotContain("PN-P2");
        } finally {
            dispatch.close();
        }
    }

    @Test
    void restartedDispatcherCannotClaimAnInterruptedTransferByReusingItsSourceOrder() throws Exception {
        startMember();
        var roots = stores.forAssembler(TOPOLOGY.assembler());
        var target = new NestBinding.OutputTarget("dest", "people", "origin", List.of("name"), List.of("customer_id"));
        var oldOwner = assembler(roots).withOutputTargets(List.of(target));
        givenACustomerHoldingAPolicy("C1", oldOwner);
        var move = renamed("C1", "C2");
        var out = new TestOutbox(8);
        var first = dispatcher(out);
        var at = ParkedSubtree.At.ofRoot(List.of("C2"));
        var parking = stores.forParking(TOPOLOGY.assembler());
        try {
            first.process(0, new TestInbox(List.of(move)));
            var halves = new ArrayList<Object>();
            out.drainQueueAndReset(0, halves, false);
            oldOwner.process(ROOT_ROWS, new TestInbox(List.of(halves.getFirst())));
            assertThat(drained()).isEmpty();
            assertThat(first.complete()).isFalse();
        } finally {
            first.close();
        }
        var original = parking.load(at).transfer();
        assertThat(original.history().outputs().get(target).values()).containsEntry("name", "n");
        var next = dispatcher(out);
        try {
            next.process(0, new TestInbox(List.of(move)));
            var replay = new ArrayList<Object>();
            out.drainQueueAndReset(0, replay, false);
            var receiver = assembler(roots).withOutputTargets(List.of(target));
            org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                    receiver.process(ROOT_ROWS, new TestInbox(List.of(replay.get(1)))))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(NestError.ROOT_HANDOVER_UNCONFIRMED));
            assertThat(parking.load(at).transfer()).isEqualTo(original);
            assertThat(roots.load(List.of("C2"))).isNull();
            assertThat(drained()).isEmpty();
            assertThat(next.complete()).isFalse();
        } finally {
            next.close();
        }
    }

    @Test
    void aLaterRootWaitsForTheChildAndReplayingTheMovePreservesBothReplacements() throws Exception {
        startMember();
        var roots = stores.forAssembler(TOPOLOGY.assembler());
        var oldOwner = assembler(roots);
        var newOwner = assembler(roots);
        givenACustomerHoldingAPolicy("C1", oldOwner);
        feed(newOwner, FROM_POLICIES, Envelope.insert(3, POLICIES,
                row("policy_id", "P2", "customer_id", "C2", "policy_no", "PN-P2"), null).withOrder(at(3)));
        var move = renamed("C1", "C2");
        var updated = Envelope.update(201, "customer", row("customer_id", "C2", "name", "n"),
                row("customer_id", "C2", "name", "updated"), null).withOrder(at(201));
        var replacement = customer(202, "C1");
        var unrelated = customer(203, "C3");

        var out = new TestOutbox(1);
        var dispatcher = dispatcher(out);
        var input = new TestInbox(List.of(move, updated, replacement, unrelated));
        var released = new ArrayList<Object>();
        for (int i = 0; i < 8 && released.size() < 3; i++) {
            dispatcher.process(0, input);
            dispatcher.tryProcess();
            out.drainQueueAndReset(0, released, false);
        }
        assertThat(released.stream().map(RootMoveAcks::payload)).containsExactly(
                com.hazelcast.jet.datamodel.Tuple2.tuple2(List.of("C1"), move), move, unrelated);
        feed(newOwner, ROOT_ROWS, released.get(1));
        dispatcher.tryProcess();
        assertThat(out.queue(0)).isEmpty();
        feed(oldOwner, ROOT_ROWS, released.get(0));
        newOwner.tryProcess();
        var next = new ArrayList<Object>();
        for (int i = 0; i < 3; i++) {
            dispatcher.tryProcess();
            out.drainQueueAndReset(0, next, false);
        }
        assertThat(next).containsExactly(updated, replacement);
        feed(newOwner, ROOT_ROWS, updated);
        feed(oldOwner, ROOT_ROWS, replacement);
        dispatcher.close();

        var replayOut = new TestOutbox(8);
        var reopened = dispatcher(replayOut);
        reopened.process(0, new TestInbox(List.of(move)));
        var halves = new ArrayList<Object>();
        replayOut.drainQueueAndReset(0, halves, false);
        assertThat(halves).hasSize(2);
        feed(assembler(roots), ROOT_ROWS, halves.get(0));
        feed(assembler(roots), ROOT_ROWS, halves.get(1));
        assertThat(reopened.complete()).isTrue();
        assertThat(roots.load(List.of("C1")).render(TOPOLOGY.slots()).orElseThrow().toString())
                .contains("PN-P1").doesNotContain("PN-P2");
        assertThat(roots.load(List.of("C2")).render(TOPOLOGY.slots()).orElseThrow().toString())
                .contains("updated", "PN-P2").doesNotContain("PN-P1");
        reopened.close();
    }

    @Test
    void anUnfinishedMoveHoldsItsSettlementAndRetriesARefusedBoundBeforeLaterData() throws Exception {
        startMember();
        var out = new TestOutbox(1);
        var processor = new RootMoveDispatcher(TOPOLOGY.assembler(), NestSettings.defaults(), NestClock.SYSTEM,
                AXES, Map.of(0, List.of(CUSTOMERS)));
        processor.withRootHandoverTransport(member);
        processor.init(out, new TestProcessorContext());
        var move = renamed("C1", "C2");
        var follow = customer(MOVED_AT + 1, "C1");
        var inbox = new TestInbox(List.of(move, follow));
        var rows = new ArrayList<Object>();
        processor.process(0, inbox);
        out.drainQueueAndReset(0, rows, false);
        processor.process(0, inbox);
        var mark = new Watermark(FAR_ABOVE, AXES.axisOf(CUSTOMERS));
        assertThat(processor.tryProcessWatermark(0, mark)).isFalse();
        out.drainQueueAndReset(0, rows, false);
        var first = (com.hazelcast.jet.datamodel.Tuple2<?, ?>) rows.getFirst();
        var ticket = (RootMoveAcks.Ticket) first.f0();
        RootMoveAcks.acknowledge(member, TOPOLOGY.assembler(), ticket, true);
        RootMoveAcks.acknowledge(member, TOPOLOGY.assembler(), ticket, false);
        processor.tryProcessWatermark(0, mark);
        var retried = new ArrayList<Object>();
        out.drainQueueAndReset(0, retried, false);
        assertThat(boundsIn(retried)).containsExactly(FrontierOrders.pack(CUSTOMERS, at(MOVED_AT)) - 1);
        for (int i = 0; i < 5; i++) {
            processor.tryProcessWatermark(0, mark);
            out.drainQueueAndReset(0, retried, false);
        }
        assertThat(retried).contains(follow);
        assertThat(boundsIn(retried)).endsWith(FAR_ABOVE);
        processor.close();

        var roomy = new TestOutbox(8);
        processor = dispatcher(roomy);
        processor.process(0, new TestInbox(List.of(move)));
        var settled = new TestInbox(List.of(new io.tapstate.runtime.engine.SettledPositions(move.positions())));
        processor.process(0, settled);
        assertThat(settled.isEmpty()).isFalse();
        processor.close();
    }

    private RootMoveDispatcher dispatcher(TestOutbox out) throws Exception {
        var dispatcher = new RootMoveDispatcher(TOPOLOGY.assembler(), NestSettings.defaults(), NestClock.SYSTEM,
                null, null);
        dispatcher.withRootHandoverTransport(member);
        dispatcher.init(out, new TestProcessorContext());
        return dispatcher;
    }

    private void givenACustomerHoldingAPolicy(String customerId, AssemblerProcessor processor) {
        feed(processor, ROOT_ROWS, customer(1, customerId));
        feed(processor, FROM_POLICIES, Envelope.insert(2, "policy",
                row("policy_id", "P1", "customer_id", customerId, "policy_no", "PN-P1"), null)
                .withOrder(at(2)));
    }

    private AssemblerProcessor assembler() throws Exception {
        return assembler(store);
    }

    private AssemblerProcessor assembler(NestStore<RootAssembly> documents) throws Exception {
        AssemblerProcessor processor = new AssemblerProcessor(TOPOLOGY.assembler(), TOPOLOGY.slots(), documents,
                "doc", AXES, CHAINS, ReplayFloor.NONE, NestSettings.defaults(), NestClock.SYSTEM,
                NestSendPolicy.within(0), stores.forParking(TOPOLOGY.assembler()));
        processor.withRootHandoverTransport(member);
        processor.init(outbox, new TestProcessorContext());
        return processor;
    }

    private static SourceOrder at(long seq) {
        return new SourceOrder(1L, seq);
    }

    private static Envelope customer(long seq, String id) {
        return Envelope.insert(seq, "customer", row("customer_id", id, "name", "n"), null).withOrder(at(seq));
    }

    private static Envelope renamed(String was, String is) {
        return Envelope.update(MOVED_AT, "customer",
                row("customer_id", was, "name", "n"),
                row("customer_id", is, "name", "n"), null).withOrder(at(MOVED_AT));
    }

    private void feed(AssemblerProcessor processor, int ordinal, Object... items) {
        TestInbox inbox = new TestInbox();
        inbox.queue().addAll(Arrays.asList(items));
        processor.process(ordinal, inbox);
        drained();
    }

    /**
     * The root's chain arrives on two edges - its own and its twin - so both have to have promised before
     * this level may say anything about it. That is the ordinary shape and not a quirk of the test: the twin
     * is drawn from the same upstream vertex, so a bound reaching one reaches both.
     */
    private List<Long> boundsAfter(AssemblerProcessor processor, long arriving) {
        processor.tryProcessWatermark(ROOT_ROWS, new Watermark(arriving, AXES.axisOf(CUSTOMERS)));
        processor.tryProcessWatermark(DEPARTURES, new Watermark(arriving, AXES.axisOf(CUSTOMERS)));
        return boundsIn(drained());
    }

    private static List<Long> boundsIn(List<Object> drained) {
        List<Long> bounds = new ArrayList<>();
        for (Object item : drained) {
            if (item instanceof Watermark bound) {
                bounds.add(bound.timestamp());
            }
        }
        return bounds;
    }

    private List<Object> drained() {
        List<Object> out = new ArrayList<>();
        outbox.drainQueueAndReset(0, out, false);
        return out;
    }
}
