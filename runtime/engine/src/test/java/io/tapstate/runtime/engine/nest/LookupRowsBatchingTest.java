package io.tapstate.runtime.engine.nest;

import static io.tapstate.runtime.engine.nest.NestFixtures.at;
import static io.tapstate.runtime.engine.nest.NestFixtures.row;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.embed;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.nest;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.tables;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.hazelcast.jet.core.test.TestInbox;
import com.hazelcast.jet.core.test.TestOutbox;
import com.hazelcast.jet.core.test.TestProcessorContext;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.runtime.engine.SettledPositions;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class LookupRowsBatchingTest {
    private static final NestLookup LOOKUP = NestTopology.compile("p", "doc",
            nest("order", List.of("order_id"),
                    embed("customer", "customer_id", "cust_ref", EmbedAs.OBJECT, "customer", null)),
            tables()).lookups().getFirst();

    @Test
    void preparedRootReadsDoNotRepeatRegistrationOrReadStateBeforeThePreparedDelivery() throws Exception {
        var rows = new CountingStore<Map<String, Object>>();
        var refs = new CountingStore<Set<Object>>();
        var out = new TestOutbox(16);
        var processor = new LookupProcessor(LOOKUP, rows, refs, 100L, null, null, true);
        processor.init(out, new TestProcessorContext());
        var inbox = snapshotOrders(3);

        processor.process(LookupProcessor.REGISTRATIONS, inbox);

        assertThat(inbox).isEmpty();
        assertThat(rows.readBatches).isEmpty();
        assertThat(refs.growthBatches).isEmpty();
        assertThat(refs.count()).isZero();
        assertThat(out.queue(0)).isEmpty();
    }

    @Test
    void preparedRootReadCopiesKeepFollowingCdcRegistrationsAndDepartures() throws Exception {
        var rows = new CountingStore<Map<String, Object>>();
        var refs = new CountingStore<Set<Object>>();
        var out = new TestOutbox(16);
        rows.save(List.of(7), row("customer_id", 7, "name", "Ada"));
        var processor = new LookupProcessor(LOOKUP, rows, refs, 100L, null, null, true);
        processor.init(out, new TestProcessorContext());
        var read = Envelope.read(1, "order", row("order_id", 1L, "cust_ref", 7), null).withOrder(at(1));
        var inserted = order(2, 7);
        var inbox = new TestInbox(List.of(read, inserted, read));

        processor.process(LookupProcessor.REGISTRATIONS, inbox);

        assertThat(inbox).isEmpty();
        var member = List.of((Object) 2L);
        var bucket = NestLookup.bucketKey(List.of(7), NestLookup.bucketOf(member));
        assertThat(refs.load(bucket)).containsExactly(member);
        assertThat(refs.count()).isEqualTo(1);
        assertThat(rows.readBatches).containsExactly(List.of(List.of(7)));
        assertThat(out.queue(0)).filteredOn(NestTouch.class::isInstance).hasSize(1);
        var moved = Envelope.update(3, "order", inserted.after(), row("order_id", 2L, "cust_ref", 8), null)
                .withOrder(at(3));
        processor.process(LookupProcessor.DEPARTED_REGISTRATIONS, new TestInbox(List.of(moved)));
        processor.process(LookupProcessor.REGISTRATIONS, new TestInbox(List.of(read, moved, read)));
        assertThat(refs.load(bucket)).isNull();
        var nextBucket = NestLookup.bucketKey(List.of(8), NestLookup.bucketOf(member));
        assertThat(refs.load(nextBucket)).containsExactly(member);
        assertThat(refs.count()).isEqualTo(1);
        processor.process(LookupProcessor.REGISTRATIONS, new TestInbox(List.of(
                Envelope.delete(4, "order", moved.after(), null).withOrder(at(4)))));
        assertThat(refs.count()).isZero();
    }

    @Test
    void aLateLookupRowReplacesAnEmptyDiscoveryAndWakesTheReferrer() throws Exception {
        var rows = new CountingStore<Map<String, Object>>();
        var refs = new CountingStore<Set<Object>>();
        var out = new TestOutbox(8);
        var customer = customer(7, "Ada");
        var awaited = new ArrayList<Envelope>();
        var replica = new NestBinding.ReplicaLookup() {
            @Override public void await(Envelope event) { awaited.add(event); }
            @Override public Map<Object, Map<String, Object>> discover(Set<List<Object>> keys) {
                assertThat(keys).containsExactly(List.of(7));
                return Map.of(List.of(7), NestLookup.gone());
            }
            @Override public Map<String, Object> selection(Map<String, Object> row) {
                assertThat(awaited).containsExactly(customer);
                return row;
            }
            @Override public Map<Object, Map<String, Object>> read(Map<Object, Map<String, Object>> selected) {
                throw new AssertionError("unexpected row read");
            }
        };
        var processor = new LookupProcessor(LOOKUP, rows, refs, 100L, null, replica);
        processor.init(out, new TestProcessorContext());
        // The order and the customer have independent sequences.
        processor.process(LookupProcessor.REGISTRATIONS, new TestInbox(List.of(order(101, 7))));
        assertThat(awaited).isEmpty();
        assertThat(rows.load(List.of(7))).isEqualTo(NestLookup.gone());
        out.queue(0).clear();
        processor.process(LookupProcessor.ROWS, new TestInbox(List.of(customer)));
        assertThat(rows.load(List.of(7))).isEqualTo(customer.after());
        assertThat(out.queue(0)).containsExactly(new NestTouch(List.of(101L), customer.ts(),
                customer.positions(), false, false));
    }

    @Test
    void snapshotRegistrationsUseAcknowledgedBoundedUnionsBeforeOrderedTouches() throws Exception {
        CountingStore<Map<String, Object>> rows = new CountingStore<>();
        CountingStore<Set<Object>> refs = new CountingStore<>();
        TestOutbox outbox = new TestOutbox(1024);
        for (int i = 0; i < 512; i++) rows.save(List.of(i), row("customer_id", i));
        LookupProcessor processor = processor(rows, refs, outbox);
        TestInbox inbox = snapshotOrders(512);
        processor.process(LookupProcessor.REGISTRATIONS, inbox);
        assertThat(inbox).isEmpty();
        assertThat(refs.growthBatches).containsExactly(256, 256);
        assertThat(refs.count()).isEqualTo(512);
        assertThat(outbox.queue(0)).filteredOn(NestTouch.class::isInstance)
                .extracting(item -> ((NestTouch) item).key())
                .containsExactlyElementsOf(java.util.stream.IntStream.range(0, 512).mapToObj(i -> List.of((Object) (long) i)).toList());
    }

    @Test
    void keepsBinaryIdentitiesAsReverseReferenceMembers() throws Exception {
        CountingStore<Map<String, Object>> rows = new CountingStore<>();
        CountingStore<Set<Object>> refs = new CountingStore<>();
        var binary = new io.tapstate.core.event.Bytes((byte) 4, new byte[]{1});
        List<Object> referrer = List.of(binary);
        Object bucket = NestLookup.bucketKey(List.of(7), NestLookup.bucketOf(referrer));
        var inbox = new TestInbox();
        inbox.add(Envelope.read(1, "order", row("order_id", binary, "cust_ref", 7), null).withOrder(at(1)));
        inbox.add(Envelope.read(2, "order", row("order_id", 2L, "cust_ref", 8), null).withOrder(at(2)));
        var processor = processor(rows, refs, new TestOutbox(16));
        processor.process(LookupProcessor.REGISTRATIONS, inbox);
        assertThat(inbox).isEmpty();
        assertThat(refs.growthBatches).containsExactly(2);
        assertThat(refs.load(bucket)).containsExactly(referrer);

        inbox.add(Envelope.delete(3, "order", row("order_id", binary, "cust_ref", 7), null).withOrder(at(3)));
        processor.process(LookupProcessor.REGISTRATIONS, inbox);
        assertThat(inbox).isEmpty();
        assertThat(refs.load(bucket)).isNull();
    }

    @Test
    void partialRegistrationUnionFailureKeepsEveryInputAndEmitsNoTouchBeforeFreshReplay() throws Exception {
        CountingStore<Map<String, Object>> rows = new CountingStore<>();
        CountingStore<Set<Object>> refs = new CountingStore<>();
        TestOutbox outbox = new TestOutbox(128);
        for (int i = 0; i < 16; i++) rows.save(List.of(i), row("customer_id", i));
        LookupProcessor processor = processor(rows, refs, outbox);
        refs.failGrowthAfterFirst = true;
        TestInbox inbox = snapshotOrders(16);
        assertThatThrownBy(() -> processor.process(LookupProcessor.REGISTRATIONS, inbox))
                .isInstanceOf(IllegalStateException.class).hasMessage("injected partial union failure");
        assertThat(inbox.size()).isEqualTo(16);
        assertThat(outbox.queue(0)).isEmpty();
        assertThat(refs.count()).isEqualTo(1);
        refs.failGrowthAfterFirst = false;
        processor(rows, refs, outbox).process(LookupProcessor.REGISTRATIONS, inbox);
        assertThat(inbox).isEmpty();
        assertThat(refs.count()).isEqualTo(16);
        assertThat(refs.states.values()).allSatisfy(value -> assertThat((Set<?>) value).hasSize(1));
        assertThat(outbox.queue(0)).hasSize(16);
    }

    @Test
    void registrationBackpressureKeepsOneAcknowledgedWaveAndPreservesEveryTouchPosition() throws Exception {
        CountingStore<Map<String, Object>> rows = new CountingStore<>();
        CountingStore<Set<Object>> refs = new CountingStore<>();
        TestOutbox outbox = new TestOutbox(1);
        for (int i = 0; i < 512; i++) rows.save(List.of(i), row("customer_id", i));
        LookupProcessor processor = processor(rows, refs, outbox);
        TestInbox inbox = snapshotOrders(512);
        processor.process(LookupProcessor.REGISTRATIONS, inbox);
        assertThat(inbox.size()).isEqualTo(256);
        List<NestTouch> touches = new ArrayList<>();
        for (int turn = 0; turn < 600; turn++) {
            outbox.queue(0).stream().map(NestTouch.class::cast).forEach(touches::add);
            outbox.queue(0).clear();
            if (inbox.isEmpty()) processor.tryProcess();
            else processor.process(LookupProcessor.REGISTRATIONS, inbox);
        }
        outbox.queue(0).stream().map(NestTouch.class::cast).forEach(touches::add);
        assertThat(inbox).isEmpty();
        assertThat(refs.growthBatches).containsExactly(256, 256);
        assertThat(touches).hasSize(512);
        for (int i = 0; i < 512; i++) {
            NestTouch touch = touches.get(i);
            assertThat(touch.key()).isEqualTo(List.of((long) i));
            assertThat(touch.onlyIfWaiting()).isTrue();
            assertThat(touch.positions()).containsEntry("order",
                    new io.tapstate.core.event.ChainPosition(at(i + 1), "registration-" + i));
        }
    }

    @Test
    void aDeletionFollowingReadRegistrationsRemovesItsMembershipOutsideTheUnion() throws Exception {
        CountingStore<Map<String, Object>> rows = new CountingStore<>();
        CountingStore<Set<Object>> refs = new CountingStore<>();
        LookupProcessor processor = processor(rows, refs, new TestOutbox(128));
        TestInbox inbox = snapshotOrders(16);
        inbox.add(Envelope.delete(17, "order", row("order_id", 0L, "cust_ref", 0), null).withOrder(at(17)));
        processor.process(LookupProcessor.REGISTRATIONS, inbox);
        assertThat(inbox).isEmpty();
        assertThat(refs.growthBatches).containsExactly(16);
        assertThat(refs.count()).isEqualTo(15);
        assertThat(refs.load(NestLookup.bucketKey(List.of(0), NestLookup.bucketOf(List.of(0L))))).isNull();
    }

    @Test
    void collidingRegistrationsPreserveOldMembersAndADeletionOnlyRemovesItsOwnMember() throws Exception {
        Map<Integer, List<Long>> buckets = new LinkedHashMap<>();
        List<Long> collision = List.of();
        for (long id = 0; id < 3 * NestLookup.BUCKETS; id++) {
            List<Long> candidates = buckets.computeIfAbsent(NestLookup.bucketOf(List.of(id)), ignored -> new ArrayList<>());
            candidates.add(id);
            if (candidates.size() == 3) { collision = candidates; break; }
        }
        assertThat(collision).hasSize(3);
        long old = collision.get(0), added = collision.get(1), removed = collision.get(2);
        CountingStore<Map<String, Object>> rows = new CountingStore<>();
        CountingStore<Set<Object>> refs = new CountingStore<>();
        Object bucket = NestLookup.bucketKey(List.of(7), NestLookup.bucketOf(List.of(old)));
        refs.add(bucket, List.of(old));
        TestInbox inbox = new TestInbox();
        inbox.add(Envelope.read(1, "order", row("order_id", added, "cust_ref", 7), null).withOrder(at(1)));
        inbox.add(Envelope.read(2, "order", row("order_id", removed, "cust_ref", 7), null).withOrder(at(2)));
        inbox.add(Envelope.delete(3, "order", row("order_id", removed, "cust_ref", 7), null).withOrder(at(3)));
        processor(rows, refs, new TestOutbox(128)).process(LookupProcessor.REGISTRATIONS, inbox);
        assertThat(inbox).isEmpty();
        assertThat(refs.growthBatches).containsExactly(1);
        assertThat(refs.load(bucket)).containsExactlyInAnyOrder(List.of(old), List.of(added));
    }

    private static TestInbox snapshotOrders(int count) {
        TestInbox inbox = new TestInbox();
        for (int i = 0; i < count; i++) inbox.add(Envelope.read(i, "order",
                row("order_id", (long) i, "cust_ref", i), null).withOrder(at(i + 1))
                .withPositions(Map.of("order", new io.tapstate.core.event.ChainPosition(at(i + 1), "registration-" + i))));
        return inbox;
    }

    @Test
    void customersArrivingBeforeOrdersReadEmptyReferencesAndWriteRowsInBoundedBatches() throws Exception {
        CountingStore<Map<String, Object>> rows = new CountingStore<>();
        CountingStore<Set<Object>> refs = new CountingStore<>();
        TestOutbox outbox = new TestOutbox(1024);
        LookupProcessor processor = processor(rows, refs, outbox);
        TestInbox inbox = new TestInbox();
        for (int i = 0; i < 16; i++) inbox.add(customer(i, "name-" + i));

        processor.process(LookupProcessor.ROWS, inbox);

        assertThat(inbox.isEmpty()).isTrue();
        assertThat(rows.count()).isEqualTo(16);
        assertThat(refs.count()).isZero();
        // Count the same bucket across a batch of customers. Never prefetch all their payloads.
        assertThat(refs.readBatches).hasSize(NestLookup.BUCKETS).allSatisfy(batch -> {
            assertThat(batch).hasSize(16);
            assertThat(batch.stream().map(NestLookup.At.class::cast).map(NestLookup.At::referenced))
                    .doesNotHaveDuplicates();
        });
        assertThat(rows.writeBatches).as("row writes must also reach the batch seam").hasSize(1);
        assertThat(rows.writeBatches.getFirst()).hasSize(16);
        assertThat(outbox.queue(0)).allMatch(SettledPositions.class::isInstance);
    }

    @Test
    void repeatedKeysKeepTheirIndividualWritesAndWakeOrder() throws Exception {
        CountingStore<Map<String, Object>> rows = new CountingStore<>();
        CountingStore<Set<Object>> refs = new CountingStore<>();
        TestOutbox outbox = new TestOutbox(1024);
        LookupProcessor processor = processor(rows, refs, outbox);
        TestInbox registration = new TestInbox();
        registration.add(Envelope.insert(1, "order", row("order_id", 1L, "cust_ref", 100), null).withOrder(at(1)));
        processor.process(LookupProcessor.REGISTRATIONS, registration);
        outbox.queue(0).clear();
        TestInbox inbox = new TestInbox();
        inbox.add(customer(100, "first"));
        inbox.add(customer(100, "second"));

        processor.process(LookupProcessor.ROWS, inbox);

        assertThat(rows.writtenNames).containsExactly("first", "second");
        assertThat(rows.load(List.of(100))).containsEntry("name", "second");
        assertThat(outbox.queue(0).stream().filter(NestTouch.class::isInstance)).hasSize(2);
    }

    @Test
    void aRegistrationDuringBackpressureInvalidatesPrefetchedRefsWithoutLosingFirstFiling() throws Exception {
        CountingStore<Map<String, Object>> rows = new CountingStore<>();
        CountingStore<Set<Object>> refs = new CountingStore<>();
        TestOutbox outbox = new TestOutbox(1);
        LookupProcessor processor = processor(rows, refs, outbox);
        TestInbox registrations = new TestInbox();
        registrations.add(order(1, 1));
        registrations.add(order(2, 2));
        processor.process(LookupProcessor.REGISTRATIONS, registrations);
        TestInbox inbox = new TestInbox();
        for (int i = 1; i <= 3; i++) inbox.add(customer(i, "name-" + i));

        processor.process(LookupProcessor.ROWS, inbox);
        assertThat(inbox.size()).isEqualTo(1);
        assertThat(rows.count()).isEqualTo(3);
        outbox.queue(0).clear();
        TestInbox late = new TestInbox();
        late.add(order(3, 3));
        processor.process(LookupProcessor.REGISTRATIONS, late);
        for (int i = 0; i < 4; i++) {
            outbox.queue(0).clear();
            if (processor.tryProcess()) break;
        }
        outbox.queue(0).clear();
        assertThat(processor.complete()).isFalse();

        processor.process(LookupProcessor.ROWS, inbox);

        assertThat(inbox.isEmpty()).isTrue();
        assertThat(rows.writeBatches).hasSize(1);
        var third = NestLookup.bucketKey(List.of(3), NestLookup.bucketOf(List.of(3L)));
        assertThat(refs.readBatches.stream().filter(keys -> keys.contains(third))).hasSize(3);
        assertThat(refs.readBatches.getLast()).contains(NestLookup.bucketKey(List.of(3), NestLookup.BUCKETS - 1));
        assertThat(outbox.queue(0)).singleElement().satisfies(item -> {
            assertThat(item).isInstanceOf(NestTouch.class);
            NestTouch touch = (NestTouch) item;
            assertThat(touch.key()).isEqualTo(List.of(3L));
            assertThat(touch.firstFiling()).isTrue();
        });
    }

    @Test
    void moreThanOneChunkKeepsBothTheInputAndReferenceKeyBatchesBounded() throws Exception {
        CountingStore<Map<String, Object>> rows = new CountingStore<>();
        CountingStore<Set<Object>> refs = new CountingStore<>();
        LookupProcessor processor = processor(rows, refs, new TestOutbox(1024));
        TestInbox inbox = new TestInbox();
        for (int i = 0; i < 40; i++) inbox.add(customer(i, "name-" + i));

        processor.process(LookupProcessor.ROWS, inbox);

        assertThat(inbox.isEmpty()).isTrue();
        assertThat(rows.count()).isEqualTo(40);
        assertThat(rows.writeBatches).hasSize(3).allSatisfy(batch -> assertThat(batch).hasSizeLessThanOrEqualTo(16));
        assertThat(refs.readBatches).hasSize(2 * NestLookup.BUCKETS + NestLookup.BUCKETS / 2)
                .allSatisfy(batch -> assertThat(batch).hasSizeLessThanOrEqualTo(16));
    }

    @Test
    void aPartiallyWrittenBatchRetainsEveryInputAndCanBeRetriedWithoutLosingRows() throws Exception {
        CountingStore<Map<String, Object>> rows = new CountingStore<>();
        rows.failAfterFirstWrite = true;
        CountingStore<Set<Object>> refs = new CountingStore<>();
        TestOutbox outbox = new TestOutbox(1024);
        LookupProcessor processor = processor(rows, refs, outbox);
        TestInbox registrations = new TestInbox();
        registrations.add(order(1, 1));
        registrations.add(order(2, 2));
        processor.process(LookupProcessor.REGISTRATIONS, registrations);
        TestInbox inbox = new TestInbox();
        inbox.add(customer(1, "first"));
        inbox.add(customer(2, "second"));

        assertThatThrownBy(() -> processor.process(LookupProcessor.ROWS, inbox))
                .isInstanceOf(IllegalStateException.class).hasMessage("injected partial write failure");
        assertThat(rows.count()).isEqualTo(1);
        assertThat(inbox.size()).isEqualTo(2);
        assertThat(outbox.queue(0)).isEmpty();

        rows.failAfterFirstWrite = false;
        processor.process(LookupProcessor.ROWS, inbox);
        assertThat(rows.count()).isEqualTo(2);
        assertThat(inbox.isEmpty()).isTrue();
        assertThat(outbox.queue(0).stream().filter(NestTouch.class::isInstance)
                .map(NestTouch.class::cast).map(NestTouch::key)).containsExactly(List.of(1L), List.of(2L));
    }

    @Test
    void aFailedRowBatchDoesNotConsumeTheInputsOrPublishTheirWakes() throws Exception {
        CountingStore<Map<String, Object>> rows = new CountingStore<>();
        rows.failBatch = true;
        CountingStore<Set<Object>> refs = new CountingStore<>();
        TestOutbox outbox = new TestOutbox(1024);
        LookupProcessor processor = processor(rows, refs, outbox);
        TestInbox inbox = new TestInbox();
        inbox.add(customer(1, "first"));
        inbox.add(customer(2, "second"));

        assertThatThrownBy(() -> processor.process(LookupProcessor.ROWS, inbox))
                .isInstanceOf(IllegalStateException.class).hasMessage("injected durable batch failure");
        assertThat(inbox.size()).isEqualTo(2);
        assertThat(outbox.queue(0)).isEmpty();
    }

    private static LookupProcessor processor(CountingStore<Map<String, Object>> rows,
            CountingStore<Set<Object>> refs, TestOutbox outbox) throws Exception {
        LookupProcessor processor = new LookupProcessor(LOOKUP, rows, refs, 100L, null);
        processor.init(outbox, new TestProcessorContext());
        return processor;
    }

    private static Envelope customer(int id, String name) {
        return Envelope.insert(id, "customer", row("customer_id", id, "name", name), null).withOrder(at(id));
    }

    private static Envelope order(long id, int customer) {
        return Envelope.insert(id, "order", row("order_id", id, "cust_ref", customer), null).withOrder(at(id));
    }

    private static final class CountingStore<S> implements NestStore<S> {
        private final Map<Object, S> states = new LinkedHashMap<>();
        private final List<List<Object>> readBatches = new ArrayList<>();
        private final List<List<Object>> writeBatches = new ArrayList<>();
        private final List<String> writtenNames = new ArrayList<>();
        private boolean failBatch;
        private boolean failAfterFirstWrite;
        private boolean failGrowthAfterFirst;
        private final List<Integer> growthBatches = new ArrayList<>();

        @Override public S load(Object key) { return states.get(key); }
        @Override public Map<Object, S> loadAll(Collection<Object> keys) {
            readBatches.add(List.copyOf(keys));
            return NestStore.super.loadAll(keys);
        }
        @Override public void save(Object key, S state) {
            states.put(key, state);
            if (state instanceof Map<?, ?> row && row.get("name") instanceof String name) writtenNames.add(name);
        }
        @Override public void saveAll(Map<Object, S> batch, Set<Object> firstFilings) {
            writeBatches.add(List.copyOf(batch.keySet()));
            if (failBatch) throw new IllegalStateException("injected durable batch failure");
            if (failAfterFirstWrite) {
                Map.Entry<Object, S> first = batch.entrySet().iterator().next();
                save(first.getKey(), first.getValue());
                throw new IllegalStateException("injected partial write failure");
            }
            NestStore.super.saveAll(batch, firstFilings);
        }
        @Override public void remove(Object key) { states.remove(key); }
        @Override public void addAll(Map<Object, Set<Object>> additions) {
            growthBatches.add(additions.size());
            if (failGrowthAfterFirst) {
                var first = additions.entrySet().iterator().next();
                NestStore.super.add(first.getKey(), first.getValue().iterator().next());
                throw new IllegalStateException("injected partial union failure");
            }
            NestStore.super.addAll(additions);
        }
        @Override public long count() { return states.size(); }
    }
}
