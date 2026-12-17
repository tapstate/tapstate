package io.tapstate.runtime.engine.nest;

import com.hazelcast.jet.core.test.*;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.runtime.engine.ReplayFloor;
import java.io.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import static io.tapstate.runtime.engine.nest.NestFixtures.*;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.*;
import static org.assertj.core.api.Assertions.*;

class ADeferredParkingHandoffStaysDurableTest {
    private static final NestVertex VERTEX = NestTopology.compile("p", "doc",
            nest("customer", List.of("customer_id"), tracking(embed("policy", "customer_id", "customer_id",
                    EmbedAs.ARRAY, "policies", List.of("policy_no"),
                    embed("claim", "policy_id", "policy_id", EmbedAs.ARRAY, "claims", List.of("claim_id"))))), tables())
            .vertexAt(List.of("policies"));
    private static final List<Object> KEY = List.of("P2");
    private static final ParkedSubtree.At PARKED = new ParkedSubtree.At(VERTEX.pathId(), KEY);

    @Test void aFailedReceivingWriteCannotDeleteTheOnlyDurableParkedCopy() throws Exception {
        var state = new ColdState(); var parking = new HeapNestStore<ParkedSubtree>(); var out = new TestOutbox(16);
        var receiver = receiver(state, parking, out, 10);
        feed(receiver, 0, renamed()); out.drainQueueAndReset(0, new ArrayList<>(), false);
        feed(receiver, 0, deleted()); out.drainQueueAndReset(0, new ArrayList<>(), false);
        parking.save(PARKED, new ParkedSubtree(List.of(child("K1")))); state.fail = true;
        assertThatThrownBy(receiver::tryProcess).isInstanceOf(IllegalStateException.class);
        assertThat(parking.load(PARKED)).isNotNull();
        state.fail = false;
        var restarted = receiver(state, parking, new TestOutbox(16), 10);
        feed(restarted, 0, renamed());
        assertThat(state.load(KEY).waiting()).hasSize(1);
    }

    @Test void idleReceivingCannotExceedTheOriginalPendingLimitSilently() throws Exception {
        var state = new ColdState(); var parking = new HeapNestStore<ParkedSubtree>(); var out = new TestOutbox(16);
        var receiver = receiver(state, parking, out, 1);
        feed(receiver, 0, renamed()); feed(receiver, 0, deleted());
        feed(receiver, 1, Envelope.insert(4, "claim", row("claim_id", "K0", "policy_id", "P2"), null).withOrder(at(4)));
        out.drainQueueAndReset(0, new ArrayList<>(), false);
        parking.save(PARKED, new ParkedSubtree(List.of(child("K1"))));
        assertThatThrownBy(receiver::tryProcess).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(NestError.PENDING_LIMIT_EXCEEDED));
        assertThat(state.load(KEY).pending()).isEqualTo(2);
    }

    @Test void aLiveReceivingHandoffSurvivesBackpressureAndColdRestart() throws Exception {
        var state = new ColdState(); var parking = new HeapNestStore<ParkedSubtree>(); var out = new TestOutbox(1);
        var receiver = receiver(state, parking, out, 10);
        feed(receiver, 0, renamed()); out.drainQueueAndReset(0, new ArrayList<>(), false);
        parking.save(PARKED, new ParkedSubtree(List.of(child("K1"), child("K2"))));
        receiver.tryProcess();
        assertThat(parking.load(PARKED)).isNull();
        var restartedOut = new TestOutbox(16); var restarted = receiver(state, parking, restartedOut, 10);
        feed(restarted, 0, renamed());
        var recovered = new ArrayList<Object>(); restartedOut.drainQueueAndReset(0, recovered, false);
        assertThat(recovered).anySatisfy(item -> assertThat(((KeyedElement) item).element().fields()).containsEntry("claim_id", "K2"));
    }

    @Test void aRetryAfterTheParkingRemovalFailsKeepsOneReceivingObligation() throws Exception {
        var state = new ColdState(); var underlying = new HeapNestStore<ParkedSubtree>();
        var refuse = new java.util.concurrent.atomic.AtomicBoolean(true);
        NestStore<ParkedSubtree> parking = new NestStore<>() {
            @Override public ParkedSubtree load(Object key) { return underlying.load(key); }
            @Override public void save(Object key, ParkedSubtree value) { underlying.save(key, value); }
            @Override public void remove(Object key) {
                if (refuse.getAndSet(false)) throw new IllegalStateException("parking removal refused");
                underlying.remove(key);
            }
            @Override public long count() { return underlying.count(); }
        };
        var out = new TestOutbox(16); var receiver = receiver(state, parking, out, 1);
        feed(receiver, 0, renamed()); out.drainQueueAndReset(0, new ArrayList<>(), false);
        parking.save(PARKED, new ParkedSubtree(List.of(child("K1"))));
        assertThatThrownBy(receiver::tryProcess).isInstanceOf(IllegalStateException.class);
        assertThat(state.load(KEY).pending()).isEqualTo(1);
        var restarted = receiver(state, parking, new TestOutbox(16), 1);
        feed(restarted, 0, renamed());
        assertThat(state.load(KEY).pending()).isEqualTo(1);
        assertThat(parking.load(PARKED)).isNull();
    }

    @Test void aColdRestartMustFindAnOutstandingHandoffWithoutAnotherEventForItsKey() throws Exception {
        var state = new ColdState(); var parking = new HeapNestStore<ParkedSubtree>(); var out = new TestOutbox(1);
        var floors = new HashMap<String,io.tapstate.core.event.SourceOrder>();
        var axes = io.tapstate.runtime.engine.ChainAxes.assign(List.of("policy", "claim"));
        int twin = VERTEX.inbound().stream().filter(NestInbound::carriesDepartures).findFirst().orElseThrow().ordinal();
        Map<Integer,List<String>> edges = Map.of(0,List.of("policy"),1,List.of("claim"),twin,List.of("policy"));
        var first = new ResolverProcessor(VERTEX,state,(from,child) -> {},axes,edges,
                chain -> Optional.ofNullable(floors.get(chain)),NestClock.SYSTEM,NestSettings.defaults(),parking);
        first.init(out,new TestProcessorContext()); feed(first,0,renamed());
        out.drainQueueAndReset(0,new ArrayList<>(),false);
        var watermark = new com.hazelcast.jet.core.Watermark(io.tapstate.runtime.engine.FrontierOrders.pack("policy",at(50)),axes.axisOf("policy"));
        first.tryProcessWatermark(0,watermark); first.tryProcessWatermark(twin,watermark);
        out.drainQueueAndReset(0,new ArrayList<>(),false);
        parking.save(PARKED,new ParkedSubtree(List.of(child("K1"),child("K2"))));
        first.tryProcess();
        assertThat(parking.load(PARKED)).isNull();
        assertThat(state.load(KEY).pending()).isEqualTo(2);
        floors.put("policy",at(50));
        var restartedOut = new TestOutbox(16);
        var restarted = new ResolverProcessor(VERTEX,state,(from,child) -> {},axes,edges,
                chain -> Optional.ofNullable(floors.get(chain)),NestClock.SYSTEM,NestSettings.defaults(),parking);
        restarted.init(restartedOut,new TestProcessorContext());
        // The old parent is below the confirmed floor. The production startup input discovers only
        // pending handoffs and routes internal wakes, with no new source row for this key.
        var recoveryOut = new TestOutbox(16);
        var recovery = new NestReleaseRecovery(state::pendingReleases);
        recovery.init(recoveryOut, new TestProcessorContext());
        assertThat(recovery.complete()).isTrue();
        var wakes = new ArrayList<Object>(); recoveryOut.drainQueueAndReset(0, wakes, false);
        for (Object wake : wakes) feed(restarted, VERTEX.inbound().size(), wake);
        for (int i = 0; i < 3; i++) restarted.tryProcess();
        var recovered = new ArrayList<Object>(); restartedOut.drainQueueAndReset(0,recovered,false);
        assertThat(recovered).anySatisfy(item -> assertThat(((KeyedElement)item).element().fields()).containsEntry("claim_id","K2"));
    }

    @Test void aDiscoveredHandoffCannotTurnIntoNewEmptyStateAfterItsColdRowDisappears() throws Exception {
        var state = new ColdState(); var parking = new HeapNestStore<ParkedSubtree>();
        var first = receiver(state,parking,new TestOutbox(16),10);
        feed(first,1,Envelope.insert(1,"claim",row("claim_id","K1","policy_id","P2"),null).withOrder(at(1)));
        feed(first,0,renamed());
        var recoveryOut = new TestOutbox(16); var recovery = new NestReleaseRecovery(state::pendingReleases);
        recovery.init(recoveryOut,new TestProcessorContext()); assertThat(recovery.complete()).isTrue();
        var wakes = new ArrayList<Object>(); recoveryOut.drainQueueAndReset(0,wakes,false); assertThat(wakes).hasSize(1);
        state.remove(KEY);
        var restarted = receiver(state,parking,new TestOutbox(16),10);
        assertThatThrownBy(() -> feed(restarted,VERTEX.inbound().size(),wakes.getFirst()))
                .isInstanceOfSatisfying(TapstateException.class,error -> assertThat(error.code()).isEqualTo(io.tapstate.spi.store.IoError.DOCUMENT_UNREADABLE));
        assertThat(state.load(KEY)).isNull(); assertThat(state.count()).isZero();
    }

    @Test void releaseSweepSharesOneViewAndOnlyForgetsBelowTheDurableFloor() throws Exception {
        var state = new ColdState();
        var otherKey = List.of("P3");
        for (var key : List.of(KEY, otherKey)) {
            var kept = new ResolverState();
            kept.retainRelease(at(10), Map.of("policy", at(10), "claim", at(8)),
                    List.of(new KeyedElement(List.of("C1"), child("K1"), 1)), 1);
            state.save(key, kept);
        }
        var durable = new HashMap<String,SourceOrder>();
        var sweeps = new ArrayList<Map<String,SourceOrder>>();
        ReplayFloor floor = new ReplayFloor() {
            @Override public Optional<SourceOrder> of(String chain) { return Optional.ofNullable(durable.get(chain)); }
            @Override public ReplayFloor forReleaseSweep() {
                var observed = Map.copyOf(durable);
                sweeps.add(observed);
                return chain -> Optional.ofNullable(observed.get(chain));
            }
        };
        var clock = new java.util.concurrent.atomic.AtomicLong();
        var out = new TestOutbox(16);
        var receiver = new ResolverProcessor(VERTEX, state, (from, child) -> {}, null, null, floor, clock::get);
        receiver.init(out, new TestProcessorContext());
        for (var key : List.of(KEY, otherKey)) {
            feed(receiver, VERTEX.inbound().size(), new NestReleaseRecovery.Wake(key));
        }
        assertThat(sweeps).isEmpty();

        durable.put("policy", at(11));
        receiver.tryProcess();
        assertThat(sweeps).hasSize(1);
        assertThat(state.load(KEY).releases()).hasSize(1);
        assertThat(state.load(otherKey).releases()).hasSize(1);

        state.loads = 0;
        clock.addAndGet(5_000);
        receiver.tryProcess();
        assertThat(sweeps).hasSize(2);
        assertThat(state.loads).isZero();

        durable.put("claim", at(8));
        clock.addAndGet(5_000);
        receiver.tryProcess();
        assertThat(sweeps).hasSize(3);
        assertThat(state.loads).isZero();
        assertThat(state.load(KEY).releases()).hasSize(1);
        assertThat(state.load(otherKey).releases()).hasSize(1);

        state.loads = 0;
        durable.put("claim", at(9));
        clock.addAndGet(5_000);
        receiver.tryProcess();
        assertThat(sweeps).hasSize(4);
        assertThat(state.loads).isEqualTo(2);
        assertThat(state.load(KEY).releases()).isEmpty();
        assertThat(state.load(otherKey).releases()).isEmpty();
        var deliveries = new ArrayList<Object>();
        out.drainQueueAndReset(0, deliveries, false);
        assertThat(deliveries).hasSize(2).allMatch(KeyedElement.class::isInstance);
    }

    @Test void newReleasesAreCheckedWhileOldKeysWaitAndBothAreRecoverableAfterRestart() throws Exception {
        var state = new ColdState(true);
        var clock = new java.util.concurrent.atomic.AtomicLong();
        var out = new TestOutbox(32);
        var first = new ResolverProcessor(VERTEX, state, (from, child) -> {}, null, null, ReplayFloor.NONE, clock::get);
        first.init(out, new TestProcessorContext());
        feed(first, 1, childRow("K1", "P2"));
        feed(first, 0, parent("P2"));
        first.tryProcess();

        feed(first, 1, childRow("K2", "P3"));
        feed(first, 0, parent("P3"));
        state.loads = 0;
        clock.addAndGet(5_000);
        first.tryProcess();
        assertThat(state.loads).isEqualTo(1);
        assertThat(state.pendingReleases(null)).hasSize(2);

        var restartedOut = new TestOutbox(32);
        var restarted = new ResolverProcessor(VERTEX, state, (from, child) -> {}, null, null, ReplayFloor.NONE, clock::get);
        restarted.init(restartedOut, new TestProcessorContext());
        var recovery = new NestReleaseRecovery(state::pendingReleases);
        var recoveryOut = new TestOutbox(16);
        recovery.init(recoveryOut, new TestProcessorContext());
        assertThat(recovery.complete()).isTrue();
        var wakes = new ArrayList<Object>();
        recoveryOut.drainQueueAndReset(0, wakes, false);
        feed(restarted, VERTEX.inbound().size(), wakes.toArray());
        var delivered = new ArrayList<Object>();
        restartedOut.drainQueueAndReset(0, delivered, false);
        assertThat(delivered.stream().map(item -> ((KeyedElement) item).element().fields().get("claim_id"))
                .filter(Objects::nonNull)).containsExactlyInAnyOrder("K1", "K2");
    }

    @Test void aKeyWaitingOnSeveralReleasesCanReclaimOneWithoutDiscardingTheOthers() throws Exception {
        var state = new ColdState();
        var kept = new ResolverState();
        kept.retainRelease(at(10), Map.of("policy", at(10)),
                List.of(new KeyedElement(List.of("C1"), child("K1"), 1)), 1);
        kept.retainRelease(at(20), Map.of("claim", at(20)),
                List.of(new KeyedElement(List.of("C1"), child("K2"), 1)), 1);
        state.save(KEY, kept);
        var durable = new HashMap<String, SourceOrder>();
        var clock = new java.util.concurrent.atomic.AtomicLong();
        var receiver = new ResolverProcessor(VERTEX, state, (from, child) -> {}, null, null,
                chain -> Optional.ofNullable(durable.get(chain)), clock::get);
        receiver.init(new TestOutbox(16), new TestProcessorContext());
        feed(receiver, VERTEX.inbound().size(), new NestReleaseRecovery.Wake(KEY));
        receiver.tryProcess();

        durable.put("policy", at(11));
        clock.addAndGet(5_000);
        receiver.tryProcess();
        assertThat(state.load(KEY).releases()).extracting(ResolverState.Release::order).containsExactly(at(20));
        assertThat(state.pendingReleases(null)).hasSize(1);

        state.loads = 0;
        durable.put("policy", at(12));
        clock.addAndGet(5_000);
        receiver.tryProcess();
        assertThat(state.loads).isZero();

        durable.put("claim", at(21));
        clock.addAndGet(5_000);
        receiver.tryProcess();
        assertThat(state.load(KEY).releases()).isEmpty();
        assertThat(state.pendingReleases(null)).isEmpty();
    }

    @Test void aResolverCommitsAtMostSixteenKeysPerBatch() throws Exception {
        var cold = new ColdState(true);
        var receiver = receiver(cold, null, new TestOutbox(32), 10);
        var inbox = new TestInbox();
        for (int n = 0; n < 17; n++) inbox.queue().add(parent("P" + n));
        receiver.process(0, inbox);
        assertThat(cold.batchSizes).containsExactly(16, 1);
        assertThat(inbox.isEmpty()).isTrue();
    }

    @Test void aFailedResolverBatchCannotPublishDeclarationsOrLoseWaitingChildren() throws Exception {
        var cold = new ColdState(true);
        var out = new TestOutbox(16);
        var receiver = receiver(cold, null, out, 10);
        feed(receiver, 1, childRow("K1", "P2"), childRow("K2", "P3"));
        cold.fail = true;
        assertThatThrownBy(() -> feed(receiver, 0, parent("P2"), parent("P3")))
                .isInstanceOf(IllegalStateException.class);
        assertThat(cold.batchSizes).containsExactly(2, 2);
        for (String id : List.of("P2", "P3")) {
            assertThat(cold.load(List.of(id)).waiting()).hasSize(1);
            assertThat(cold.load(List.of(id)).releases()).isEmpty();
        }
        var deliveries = new ArrayList<Object>();
        out.drainQueueAndReset(0, deliveries, false);
        assertThat(deliveries).isEmpty();
    }

    @Test void aCommittedResolverBatchCanRecoverAfterBackpressureWithoutAnyNewRows() throws Exception {
        var cold = new ColdState(true);
        var axes = io.tapstate.runtime.engine.ChainAxes.assign(List.of("policy", "claim"));
        var out = new TestOutbox(1);
        var receiver = new ResolverProcessor(VERTEX, cold, (from, child) -> {}, axes,
                Map.of(0, List.of("policy"), 1, List.of("claim")), ReplayFloor.NONE, NestClock.SYSTEM);
        receiver.init(out, new TestProcessorContext());
        feed(receiver, 1, childRow("K1", "P2"), childRow("K2", "P3"));
        feed(receiver, 0, parent("P2"), parent("P3"));
        var watermark = new com.hazelcast.jet.core.Watermark(
                io.tapstate.runtime.engine.FrontierOrders.pack("policy", at(20)), axes.axisOf("policy"));
        assertThat(receiver.tryProcessWatermark(0, watermark)).isFalse();
        assertThat(cold.batchSizes).containsExactly(2, 2);
        assertThat(cold.pendingReleases(null)).hasSize(2);
        var first = new ArrayList<Object>();
        out.drainQueueAndReset(0, first, false);
        assertThat(first).singleElement().isInstanceOf(KeyedElement.class);

        var restoredOut = new TestOutbox(16);
        var restarted = receiver(cold, null, restoredOut, 10);
        var recovery = new NestReleaseRecovery(cold::pendingReleases);
        var wakes = new ArrayList<Object>();
        var recoveryOut = new TestOutbox(16);
        recovery.init(recoveryOut, new TestProcessorContext());
        assertThat(recovery.complete()).isTrue();
        recoveryOut.drainQueueAndReset(0, wakes, false);
        feed(restarted, VERTEX.inbound().size(), wakes.toArray());
        var delivered = new ArrayList<Object>();
        restoredOut.drainQueueAndReset(0, delivered, false);
        assertThat(delivered.stream().map(item -> ((KeyedElement) item).element().fields().get("claim_id"))
                .filter(Objects::nonNull)).containsExactlyInAnyOrder("K1", "K2");

        var tail = new ArrayList<Object>();
        for (int n = 0; n < 3; n++) {
            assertThat(receiver.tryProcessWatermark(0, watermark)).isFalse();
            out.drainQueueAndReset(0, tail, false);
        }
        assertThat(receiver.tryProcessWatermark(0, watermark)).isTrue();
        out.drainQueueAndReset(0, tail, false);
        assertThat(tail).hasSize(4);
        assertThat(tail.subList(0, 3)).allMatch(KeyedElement.class::isInstance);
        assertThat(tail.getLast()).isEqualTo(watermark);
        assertThat(cold.batchSizes).containsExactly(2, 2);
    }

    private static Envelope childRow(String id, String key) {
        return Envelope.insert(1, "claim", row("claim_id", id, "policy_id", key), null).withOrder(at(1));
    }

    private static Envelope parent(String key) {
        return Envelope.insert(2, "policy", row("policy_id", key, "policy_no", key, "customer_id", "C1"), null)
                .withOrder(at(2));
    }

    private static ResolverProcessor receiver(ColdState state, NestStore<ParkedSubtree> parking,
            TestOutbox out, long limit) throws Exception {
        var processor = new ResolverProcessor(VERTEX, state, (from, child) -> {}, null, null,
                ReplayFloor.NONE, NestClock.SYSTEM, NestSettings.defaults().withPendingLimit(VERTEX.mapName(), limit), parking);
        processor.init(out, new TestProcessorContext()); return processor;
    }
    private static NestElement child(String id) {
        return new NestElement(new ElementRef(List.of("policies", "claims"), KEY, List.of(id), null),
                row("claim_id", id, "policy_id", "P2"), at(1), Map.of());
    }
    private static Envelope renamed() {
        return Envelope.update(2, "policy", row("policy_id", "P1", "customer_id", "C1", "policy_no", "PN1"),
                row("policy_id", "P2", "customer_id", "C1", "policy_no", "PN1"), null).withOrder(at(2));
    }
    private static Envelope deleted() {
        return Envelope.delete(3, "policy", row("policy_id", "P2", "customer_id", "C1", "policy_no", "PN1"), null).withOrder(at(3));
    }
    private static void feed(ResolverProcessor processor, int ordinal, Object... events) {
        var inbox = new TestInbox(); Collections.addAll(inbox.queue(), events); processor.process(ordinal, inbox);
    }
    private static final class ColdState implements NestStore<ResolverState> {
        private final boolean batches;
        final List<Integer> batchSizes = new ArrayList<>();
        private final Map<Object, byte[]> entries = new LinkedHashMap<>();
        private final Map<String, byte[]> pending = new TreeMap<>(); boolean fail;
        private int loads;
        ColdState() { this(false); }
        ColdState(boolean batches) { this.batches = batches; }
        @Override public boolean batchesResolverState() { return batches; }
        @Override public void saveAll(Map<Object, ResolverState> states, Set<Object> firstFilings) {
            batchSizes.add(states.size());
            states.forEach(this::save);
        }
        List<io.tapstate.spi.store.NestReleaseStore.PendingKey> pendingReleases(String after) {
            return pending.entrySet().stream().filter(entry -> after == null || entry.getKey().compareTo(after) > 0)
                    .limit(io.tapstate.spi.store.NestReleaseStore.MAX_PAGE_KEYS)
                    .map(entry -> new io.tapstate.spi.store.NestReleaseStore.PendingKey(entry.getKey(),entry.getValue())).toList();
        }
        @Override public ResolverState load(Object key) {
            loads++;
            var bytes = entries.get(key); if (bytes == null) return null;
            try (var in = new ObjectInputStream(new ByteArrayInputStream(bytes))) { return (ResolverState) in.readObject(); }
            catch (Exception failure) { throw new AssertionError(failure); }
        }
        @Override public void save(Object key, ResolverState state) {
            if (fail) throw new IllegalStateException("receiving write refused");
            var bytes = new ByteArrayOutputStream();
            try (var out = new ObjectOutputStream(bytes)) { out.writeObject(state); }
            catch (IOException failure) { throw new AssertionError(failure); }
            entries.put(key, bytes.toByteArray());
            if (state.releases().isEmpty()) pending.remove(NestStateKeys.nameOf(key));
            else {
                var encoded = new ByteArrayOutputStream();
                try (var out = new ObjectOutputStream(encoded)) { out.writeObject(key); }
                catch (IOException failure) { throw new AssertionError(failure); }
                pending.put(NestStateKeys.nameOf(key), encoded.toByteArray());
            }
        }
        @Override public void remove(Object key) { entries.remove(key); pending.remove(NestStateKeys.nameOf(key)); }
        @Override public long count() { return entries.size(); }
    }
}
