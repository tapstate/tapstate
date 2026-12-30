package io.tapstate.runtime.engine.nest;

import static io.tapstate.runtime.engine.nest.NestFixtures.row;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.nest;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.core.test.TestInbox;
import com.hazelcast.jet.core.test.TestOutbox;
import com.hazelcast.jet.core.test.TestProcessorContext;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.runtime.engine.ReplayFloor;
import io.tapstate.spi.store.IoError;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiPredicate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class NestDeleteReplayTest {
    private static final String CHAIN = "capture.payment_rows";

    @ParameterizedTest
    @ValueSource(strings = {"sparse", "full", "move"})
    void reclaimWithdrawnMembersAfterRestartOnlyBeyondTheirOwnFloor(String kind) {
        var f = new Fixture(false, 1000);
        var before = row("id", 11, "physical", 11, "owner", 7, "site", "A");
        var after = row("id", 12, "physical", 11, "owner", 7, "site", "A");
        f.add("payments", 11, 7);
        switch (kind) {
            case "sparse" -> f.remove("payments", 11, 101);
            case "full" -> f.feed("payments", Envelope.delete(1, CHAIN, before, null).withOrder(at(101)));
            case "move" -> f.feed("payments", Envelope.update(1, CHAIN, before, after, null).withOrder(at(101)));
        }
        f.restart();
        f.replay.sweep(chain -> Optional.empty());
        f.replay.sweep(chain -> Optional.of(at(chain.equals(CHAIN) ? 101 : 999)));
        assertThat(f.rows.tombstones()).isOne();
        f.replay.sweep(chain -> Optional.of(at(102)));
        assertThat(f.rows.tombstones()).isZero();
        assertThat(f.rows.count()).isEqualTo(kind.equals("move") ? 3 : 2);
    }

    @Test void independentChainsRetireOnlyTheirOwnVersionOfTheSameKey() {
        var f = new Fixture(false, 1000, "alternate");
        f.add("payments", 11, 7);
        f.remove("payments", 11, 101);
        var before = row("id", 11, "physical", 11, "owner", 7, "site", "A");
        f.feed("payments", Envelope.delete(1, "alternate", before, null).withOrder(at(101)));
        f.restart();
        assertThat(f.replay.sweep(chain -> chain.equals(CHAIN) ? Optional.of(at(102)) : Optional.empty())).isOne();
        assertThat(f.rows.tombstones()).isOne();
        assertThat(f.replay.sweep(chain -> chain.equals("alternate") ? Optional.of(at(102)) : Optional.empty())).isOne();
        assertThat(f.rows.count()).isEqualTo(2);
    }

    @Test void idleRestartDrainsCompleteAndSparseDeletesWithinOneSharedBudget() throws Exception {
        var f = new Fixture(false, 1000);
        for (int id = 1; id <= 50; id++) {
            f.add("payments", id, 7);
            if (id % 2 == 0) f.remove("payments", id, 100 + id);
            else f.feed("payments", Envelope.delete(1, CHAIN,
                    row("id", id, "physical", id, "owner", 7, "site", "A"), null).withOrder(at(100 + id)));
        }
        var out = new TestOutbox(16);
        var restarted = f.processor(out, new AtomicLong(), chain -> Optional.of(at(151)));
        assertThat(f.rows.tombstones()).isEqualTo(50);
        for (int i = 0; i < 4; i++) {
            long before = f.rows.tombstones();
            restarted.tryProcess();
            assertThat(before - f.rows.tombstones()).isBetween(1L, (long) NestDeleteReplay.BATCH);
        }
        assertThat(f.rows.count()).isEqualTo(2);
        assertThat(out.queue(0)).isEmpty();
    }

    @Test void cleanupPreservesReusedKeysAndLaterTombstones() {
        var f = new Fixture(false, 1000);
        for (int id : List.of(11, 12)) {
            f.add("payments", id, 7);
            f.remove("payments", id, 101);
            f.add("payments", id, 8, 102);
        }
        f.remove("payments", 12, 103);
        f.restart();
        f.replay.sweep(chain -> Optional.of(at(103)));
        assertThat(f.rows.tombstones()).isOne();
        assertThat(f.remove("payments", 11, 104)).extracting(NestMembership.Update::key)
                .containsExactly(List.of(2));
        f.replay.sweep(chain -> Optional.of(at(105)));
        assertThat(f.rows.count()).isEqualTo(2);
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void restartResumesOnEitherSideOfRemovingTheOldKey(boolean after) {
        var f = new Fixture(false, 1000);
        f.add("payments", 11, 7);
        var before = row("id", 11, "physical", 11, "owner", 7, "site", "A");
        var changed = row("id", 12, "physical", 11, "owner", 7, "site", "A");
        f.feed("payments", Envelope.update(1, CHAIN, before, changed, null).withOrder(at(101)));
        f.rows.failRemove = key -> key instanceof List<?> list && "payments".equals(list.getFirst());
        f.rows.after = after;
        assertThatThrownBy(() -> f.replay.sweep(chain -> Optional.of(at(102)))).hasMessage("injected");
        f.restart();
        f.replay.sweep(chain -> Optional.empty());
        assertThat(f.rows.count()).isEqualTo(3);
        assertThat(f.rows.tombstones()).isZero();
        assertThat(f.replay.pending()).isFalse();
    }

    @Test void fullDeleteCapacityRefusalPreservesTheLiveMember() {
        var f = new Fixture(false, 1);
        f.add("payments", 11, 7);
        f.add("payments", 12, 8);
        f.feed("payments", Envelope.delete(1, CHAIN, row("id", 11, "physical", 11, "owner", 7,
                "site", "A", "note", "private-business"), null).withOrder(at(101)));
        var second = Envelope.delete(1, CHAIN, row("id", 12, "physical", 12, "owner", 8, "site", "A"), null)
                .withOrder(at(102));
        assertThatThrownBy(() -> f.feed("payments", second)).isInstanceOfSatisfying(TapstateException.class,
                failure -> {
                    assertThat(failure.code()).isEqualTo(NestError.PENDING_LIMIT_EXCEEDED);
                    assertThat(failure.args()).containsEntry("limit", 1L).containsEntry("pending", 2L);
                    assertThat(failure.args().toString()).doesNotContain("private-business");
                });
        assertThat(f.rows.text()).doesNotContain("private-business");
        assertThat(f.rows.tombstones()).isOne();
        f.restart();
        f.replay.sweep(chain -> Optional.of(at(102)));
        assertThat(f.remove("payments", 12, 102)).extracting(NestMembership.Update::key).containsExactly(List.of(2));
        f.replay.sweep(chain -> Optional.of(at(103)));
        assertThat(f.rows.count()).isEqualTo(2);
    }

    @Test void safeFloorsAreScopedAndStrictAndRestartKeepsTheCleanupCursor() {
        var f = new Fixture(false, 1000);
        f.add("payments", 11, 7);
        f.remove("payments", 11, 101);
        assertThat(f.rows.proofs()).hasSize(1);
        f.replay.sweep(chain -> Optional.empty());
        f.replay.sweep(chain -> chain.equals("unrelated") ? Optional.of(at(999)) : Optional.empty());
        f.replay.sweep(chain -> Optional.of(at(101)));
        assertThat(f.rows.proofs()).hasSize(1);
        f.restart();
        assertThat(f.replay.sweep(chain -> Optional.of(at(102)))).isOne();
        assertThat(f.rows.proofs()).isEmpty();
        assertThat(f.rows.headers()).isEmpty();
        assertThat(f.rows.data).isNotEmpty();
    }

    @Test void theSameOrderDoesNotShareProofsAcrossAliasesRowsOrPhysicalOwners() {
        var f = new Fixture(true, 1000);
        f.add("payments", 11, 7);
        f.add("payments", 12, 8);
        f.add("other", 11, 8);
        f.remove("payments", 11, 101);
        f.remove("payments", 12, 101);
        f.remove("other", 11, 101);
        assertThat(f.rows.proofs()).hasSize(3);
        f.restart();
        assertThat(f.remove("other", 11, 101)).extracting(NestMembership.Update::key).containsExactly(List.of(2));
        assertThat(f.remove("payments", 12, 101)).extracting(NestMembership.Update::key).containsExactly(List.of(2));
        assertThat(f.remove("payments", 11, 101)).extracting(NestMembership.Update::key).containsExactly(List.of(1));
        assertThat(f.rows.proofs()).hasSize(3);
        f.add("payments", 11, 9, 102);
        var foreign = Envelope.delete(1, CHAIN, row("id", 11, "physical", 999), null).withOrder(at(101));
        assertThatThrownBy(() -> f.feed("payments", foreign)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
    }

    @Test void aForeignChainCannotWithdrawALiveMemberOnABoundInput() {
        var f = new Fixture(false, 1000);
        f.add("payments", 11, 7);
        var before = row("id", 11, "physical", 11, "owner", 7, "site", "A");
        var foreign = Envelope.delete(1, "unbound", before, null).withOrder(at(101));
        assertThatThrownBy(() -> f.feed("payments", foreign)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
        assertThat(f.rows.tombstones()).isZero();
        assertThat(f.remove("payments", 11, 101)).extracting(NestMembership.Update::key).containsExactly(List.of(1));
    }

    @Test void proofStateContainsOnlyRelationshipKeysAndSurvivesSameKeyReuse() {
        var f = new Fixture(false, 1000);
        f.add("payments", 11, 7);
        f.remove("payments", 11, 101);
        f.add("payments", 11, 8, 102);
        f.restart();
        assertThat(f.remove("payments", 11, 101)).extracting(NestMembership.Update::key).containsExactly(List.of(1));
        assertThat(f.rows.proofs()).singleElement().satisfies(node ->
                assertThat(node.relation()).containsOnlyKeys("id", "owner", "site"));
        assertThat(f.rows.text()).doesNotContain("private-business", "amount", "note");
    }

    @Test void aGrandchildProofRetainsExtraPredicatesAndItsOriginalAncestorRoute() {
        var on = new LinkedHashMap<String, String>();
        on.put("group", "id");
        on.put("site", "site");
        var detail = new Embed("payments", on, EmbedAs.ARRAY, "payments", List.of("id"), null, null, true, null);
        var group = new Embed("groups", Map.of("owner", "bucket"), EmbedAs.ARRAY, "groups", List.of("id"),
                null, null, true, List.of(detail));
        var tree = NestTopology.compile("p", "doc", nest("parents", List.of("id"), group),
                alias -> new NestTable(alias, List.of("id")));
        var rows = new State();
        var links = new HeapNestStore<Set<Object>>();
        var aliases = Map.of(0, "parents", 1, "groups", 2, "payments");
        var chains = Map.of(0, List.of("parents"), 1, List.of("groups"), 2, List.of(CHAIN));
        var sources = new LinkedHashMap<String, NestBinding.RowSource>();
        for (String alias : aliases.values()) sources.put(alias, new NestBinding.RowSource() {
            public List<String> key() { return List.of("id"); }
            public Object scope() { return alias; }
            public void await(Envelope event) {}
            public Map<Object, Map<String, Object>> readPhysical(Map<Object, Map<String, Object>> keys) { throw new AssertionError(); }
        });
        var settings = NestSettings.defaults();
        var member = new NestMembership(tree, rows, links, settings, ignored -> new HeapNestStore<>())
                .withRelations(new NestRelations(tree, sources))
                .withDeleteReplay(new NestDeleteReplay(tree, rows, settings, aliases, chains));
        for (int id = 1; id <= 3; id++) member.apply("parents", Envelope.insert(1, "parents",
                row("id", id, "bucket", id == 3 ? 8 : 7), null).withOrder(at(1))).forEachRemaining(ignored -> {});
        member.apply("groups", Envelope.insert(1, "groups", row("id", 5, "owner", 7, "site", "A"), null)
                .withOrder(at(1))).forEachRemaining(ignored -> {});
        member.apply("groups", Envelope.insert(1, "groups", row("id", 6, "owner", 8, "site", "B"), null)
                .withOrder(at(1))).forEachRemaining(ignored -> {});
        member.apply("payments", Envelope.insert(1, CHAIN, row("id", 11, "group", 5, "site", "A", "amount", "private-business"), null)
                .withOrder(at(100))).forEachRemaining(ignored -> {});
        var deletion = Envelope.delete(1, CHAIN, row("id", 11), null).withOrder(at(101));
        member.apply("payments", deletion).forEachRemaining(ignored -> {});
        member.apply("payments", Envelope.insert(1, CHAIN, row("id", 11, "group", 6, "site", "B"), null)
                .withOrder(at(102))).forEachRemaining(ignored -> {});
        var reopened = new NestMembership(tree, rows, links, settings, ignored -> new HeapNestStore<>())
                .withRelations(new NestRelations(tree, sources))
                .withDeleteReplay(new NestDeleteReplay(tree, rows, settings, aliases, chains));
        var result = new ArrayList<NestMembership.Update>();
        reopened.apply("payments", deletion).forEachRemaining(result::add);
        assertThat(result).extracting(NestMembership.Update::key).containsExactlyInAnyOrder(List.of(1), List.of(2));
        assertThat(rows.proofs()).singleElement().satisfies(proof -> assertThat(proof.relation())
                .containsOnlyKeys("id", "group", "site").containsEntry("group", 5).containsEntry("site", "A"));
        assertThat(rows.text()).doesNotContain("private-business", "amount");
    }

    @Test void malformedCursorTypesUseTheExistingStateDiagnostic() {
        var f = new Fixture(false, 1000);
        f.add("payments", 11, 7);
        f.remove("payments", 11, 101);
        var key = f.rows.keys.values().stream().filter(NestDeleteReplayTest::header).findFirst().orElseThrow();
        f.rows.save(key, new NestMember(CHAIN, at(101), List.of("bad-pointer", List.of(), 1L, List.of()), null));
        assertThatThrownBy(f::restart).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
        var attributes = new java.util.concurrent.ConcurrentHashMap<String, Object>();
        var member = (HazelcastInstance) java.lang.reflect.Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{HazelcastInstance.class}, (proxy, method, args) -> {
                    if (method.getName().equals("getUserContext")) return attributes;
                    throw new AssertionError(method.getName());
                });
        var context = new TestProcessorContext().setHazelcastInstance(member)
                .setJobConfig(new com.hazelcast.jet.config.JobConfig().setName("p"));
        var processor = new NestMembershipProcessor(f.tree, f.settings, f, f.aliases, null, f.chains);
        var registry = io.tapstate.runtime.engine.JobFailureRegistry.of(member);
        assertThatThrownBy(() -> processor.init(new TestOutbox(1), context))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(registry.get("p")).containsSame(failure);
                });
    }

    @ParameterizedTest @ValueSource(strings = {"proof-before", "proof-after", "head-before", "head-after", "ready-after", "member-before", "member-after"})
    void aPartialAppendCannotWithdrawBeforeItsProofAndIndexAreRecoverable(String point) {
        var f = new Fixture(false, 1000);
        f.add("payments", 11, 7);
        f.rows.fail = (key, node) -> switch (point.split("-")[0]) {
            case "proof" -> node(key) && !Boolean.TRUE.equals(node.owner().get(1));
            case "head" -> header(key);
            case "ready" -> node(key) && Boolean.TRUE.equals(node.owner().get(1));
            default -> !node(key) && !header(key) && node.relation() == null;
        };
        f.rows.after = point.endsWith("after");
        assertThatThrownBy(() -> f.remove("payments", 11, 101)).hasMessage("injected");
        f.restart();
        assertThat(f.remove("payments", 11, 101)).extracting(NestMembership.Update::key).containsExactly(List.of(1));
        assertThat(f.rows.proofs()).hasSize(1);
        f.restart();
        f.replay.sweep(chain -> Optional.of(at(102)));
        assertThat(f.rows.proofs()).isEmpty();
    }

    @Test void anInterruptedTailLinkIsRepairedBeforeOlderEntriesAreReclaimed() {
        var f = new Fixture(false, 1000);
        f.add("payments", 11, 7);
        f.add("payments", 12, 8);
        f.remove("payments", 11, 101);
        f.rows.fail = (key, value) -> node(key) && !((List<?>) value.owner().getFirst()).isEmpty();
        f.rows.after = true;
        assertThatThrownBy(() -> f.remove("payments", 12, 102)).hasMessage("injected");
        f.restart();
        f.replay.sweep(chain -> Optional.of(at(102)));
        assertThat(f.rows.proofs()).hasSize(1);
        assertThat(f.remove("payments", 12, 102)).extracting(NestMembership.Update::key).containsExactly(List.of(2));
        f.replay.sweep(chain -> Optional.of(at(103)));
        assertThat(f.rows.proofs()).isEmpty();
    }

    @ParameterizedTest @ValueSource(strings = {"head", "remove-before", "remove-after", "clear"})
    void interruptedRetirementRemainsReachableAfterRestart(String point) {
        var f = new Fixture(false, 1000);
        f.add("payments", 11, 7);
        f.remove("payments", 11, 101);
        if (point.equals("head")) {
            f.rows.fail = (key, value) -> header(key) && !((List<?>) value.owner().get(3)).isEmpty();
            f.rows.after = true;
        } else {
            f.rows.failRemove = point.equals("clear") ? NestDeleteReplayTest::header : NestDeleteReplayTest::node;
            f.rows.after = !point.equals("remove-before");
        }
        assertThatThrownBy(() -> f.replay.sweep(chain -> Optional.of(at(102)))).hasMessage("injected");
        f.restart();
        f.replay.sweep(chain -> Optional.empty());
        assertThat(f.rows.proofs()).isEmpty();
        assertThat(f.rows.headers()).isEmpty();
    }

    @Test void aPublishedProofWithALostCursorFailsBeforeAcknowledgingReplay() {
        var f = new Fixture(false, 1000);
        f.add("payments", 11, 7);
        f.remove("payments", 11, 101);
        for (var key : new ArrayList<>(f.rows.keys.values())) if (header(key)) f.rows.remove(key);
        f.restart();
        assertThatThrownBy(() -> f.remove("payments", 11, 101)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
    }

    @Test void aMissingSparseProofIsNotAbsenceButCompleteBeforeImagesStillReplay() {
        var sparse = new Fixture(false, 1000);
        sparse.add("payments", 11, 7);
        sparse.remove("payments", 11, 101);
        for (var key : new ArrayList<>(sparse.rows.keys.values())) if (node(key)) sparse.rows.remove(key);
        sparse.restart();
        assertThatThrownBy(() -> sparse.remove("payments", 11, 101))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
        var complete = new Fixture(false, 1000);
        complete.add("payments", 11, 7);
        var deletion = Envelope.delete(1, CHAIN,
                row("id", 11, "physical", 11, "owner", 7, "site", "A", "amount", "private-business"), null)
                .withOrder(at(101));
        assertThat(complete.feed("payments", deletion)).extracting(NestMembership.Update::key).containsExactly(List.of(1));
        assertThat(complete.rows.proofs()).isEmpty();
        complete.restart();
        assertThat(complete.feed("payments", deletion)).extracting(NestMembership.Update::key).containsExactly(List.of(1));
        assertThat(complete.rows.proofs()).isEmpty();
        assertThatThrownBy(() -> complete.remove("payments", 11, 101))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
    }

    @Test void capacityRefusalLeavesTheNextMemberLiveAndNoHistoryInventsNoParent() {
        var f = new Fixture(false, 1);
        f.add("payments", 11, 7);
        f.add("payments", 12, 8);
        f.remove("payments", 11, 101);
        assertThatThrownBy(() -> f.remove("payments", 12, 102)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(NestError.PENDING_LIMIT_EXCEEDED));
        assertThat(f.rows.proofs()).hasSize(1);
        f.replay.sweep(chain -> Optional.of(at(102)));
        assertThat(f.remove("payments", 12, 102)).extracting(NestMembership.Update::key).containsExactly(List.of(2));
        var unseen = new Fixture(false, 1000);
        assertThat(unseen.remove("payments", 99, 101)).isEmpty();
        unseen.restart();
        assertThat(unseen.remove("payments", 99, 101)).isEmpty();
        assertThat(unseen.rows.proofs()).singleElement().satisfies(proof -> assertThat(proof.relation()).isEmpty());
    }

    @Test void aCursorWriteFailureCannotPublishAWithdrawalOrSettledPosition() throws Exception {
        var f = new Fixture(false, 1000);
        f.add("payments", 11, 7);
        var output = new TestOutbox(16);
        var processor = f.processor(output, new AtomicLong(), ReplayFloor.NONE);
        f.rows.fail = (key, value) -> header(key);
        var inbox = new TestInbox(List.of(delete(11, 101)));
        assertThatThrownBy(() -> processor.process(1, inbox)).hasMessage("injected");
        assertThat(output.queue(0)).isEmpty();
        assertThat(inbox).hasSize(1);
        var resumed = f.processor(output, new AtomicLong(), ReplayFloor.NONE);
        resumed.process(1, inbox);
        assertThat(inbox).isEmpty();
        assertThat(output.queue(0)).singleElement().satisfies(value ->
                assertThat(value).isInstanceOf(com.hazelcast.jet.datamodel.Tuple2.class));
    }

    @Test void idleCleanupProgressesInBoundedBatchesAndOrdinaryTrafficDoesNotPollFloors() throws Exception {
        var f = new Fixture(false, 128);
        var clock = new AtomicLong();
        var safe = new AtomicReference<SourceOrder>();
        var reads = new AtomicInteger();
        ReplayFloor floor = chain -> { reads.incrementAndGet(); assertThat(chain).isEqualTo(CHAIN); return Optional.ofNullable(safe.get()); };
        var out = new TestOutbox(64);
        var processor = f.processor(out, clock, floor);
        int maximum = 0;
        for (int i = 0; i < 500; i++) {
            clock.set(i * 10L);
            var inserted = row("id", i + 100, "physical", i + 100, "owner", 7, "site", "A", "amount", "private-business");
            processor.process(1, new TestInbox(List.of(Envelope.insert(1, CHAIN, inserted, null).withOrder(at(i * 2L + 1000)))));
            out.queue(0).clear();
            processor.process(1, new TestInbox(List.of(delete(i + 100, i * 2L + 1001))));
            out.queue(0).clear();
            safe.set(at(i * 2L + 1001));
            maximum = Math.max(maximum, f.rows.proofs().size());
        }
        assertThat(maximum).isLessThanOrEqualTo(110);
        assertThat(reads.get()).isLessThan(100);
        assertThat(f.rows.headReads).isLessThan(10);
        safe.set(at(2000));
        clock.addAndGet(1000);
        for (int i = 0; i < 40; i++) {
            int before = f.rows.proofs().size();
            processor.tryProcess();
            assertThat(before - f.rows.proofs().size()).isLessThanOrEqualTo(NestDeleteReplay.BATCH);
        }
        assertThat(f.rows.proofs()).isEmpty();
        assertThat(out.queue(0)).isEmpty();
        assertThat(f.rows.count()).isEqualTo(2);
        int settledReads = reads.get();
        clock.addAndGet(1000);
        for (int i = 0; i < 20; i++) processor.tryProcess();
        assertThat(reads.get()).isEqualTo(settledReads);
    }

    private static SourceOrder at(long seq) { return new SourceOrder(1, seq); }
    private static Envelope delete(int id, long seq) {
        return Envelope.delete(1, CHAIN, row("id", id, "physical", id), null).withOrder(at(seq));
    }
    private static boolean node(Object key) { return key instanceof List<?> list && Boolean.TRUE.equals(list.getFirst()); }
    private static boolean header(Object key) { return key instanceof List<?> list && Boolean.FALSE.equals(list.getFirst()); }

    private static final class Fixture implements NestBinding.NestStores {
        final State rows = new State();
        final NestStore<Set<Object>> links = new HeapNestStore<>();
        final NestTopology tree;
        final NestSettings settings;
        final Map<Integer, String> aliases;
        final Map<Integer, List<String>> chains;
        final Map<String, NestBinding.RowSource> sources = new LinkedHashMap<>();
        NestDeleteReplay replay;
        NestMembership member;
        Fixture(boolean extra, int limit, String... additionalChains) {
            var on = new LinkedHashMap<String, String>();
            on.put("owner", "bucket");
            on.put("site", "site");
            var children = new ArrayList<Embed>();
            children.add(new Embed("payments", on, EmbedAs.ARRAY, "payments", List.of("id"), null, null, true, null));
            if (extra) children.add(new Embed("other", on, EmbedAs.ARRAY, "other", List.of("id"), null, null, true, null));
            tree = NestTopology.compile("p", "doc", nest(new io.tapstate.core.model.NestRoot("parents", List.of("id"),
                    null, true, children)), alias -> new NestTable(alias.equals("parents") ? "parents_table" : "shared_table",
                            List.of(alias.equals("parents") ? "id" : "physical")));
            settings = NestSettings.defaults().withPendingLimit(tree.assembler().mapName(), limit);
            aliases = extra ? Map.of(0, "parents", 1, "payments", 2, "other") : Map.of(0, "parents", 1, "payments");
            var origins = new LinkedHashMap<Integer, List<String>>();
            aliases.forEach((ordinal, alias) -> origins.put(ordinal, List.of(alias.equals("parents") ? "capture.parents" : CHAIN)));
            var payments = new ArrayList<>(List.of(CHAIN));
            payments.addAll(List.of(additionalChains));
            origins.put(1, payments);
            chains = Map.copyOf(origins);
            for (String alias : aliases.values()) sources.put(alias, new NestBinding.RowSource() {
                public List<String> key() { return List.of(alias.equals("parents") ? "id" : "physical"); }
                public Object scope() { return alias; }
                public void await(Envelope event) {}
                public Map<Object, Map<String, Object>> readPhysical(Map<Object, Map<String, Object>> keys) { throw new AssertionError("no hydration for registration"); }
            });
            restart();
            for (int id = 1; id <= 2; id++) feed("parents", Envelope.read(1, "capture.parents",
                    row("id", id, "bucket", id == 1 ? 7 : 8, "site", "A", "note", "private-business"), null).withOrder(at(1)));
        }
        void restart() {
            replay = new NestDeleteReplay(tree, rows, settings, aliases, chains);
            member = new NestMembership(tree, rows, links, settings, lookup -> new HeapNestStore<>())
                    .withRelations(new NestRelations(tree, sources)).withDeleteReplay(replay);
        }
        void add(String alias, int id, int owner) { add(alias, id, owner, 100); }
        void add(String alias, int id, int owner, long seq) {
            feed(alias, Envelope.insert(1, CHAIN, row("id", id, "physical", id, "owner", owner, "site", "A", "amount", "private-business"), null).withOrder(at(seq)));
        }
        List<NestMembership.Update> remove(String alias, int id, long seq) { return feed(alias, delete(id, seq)); }
        List<NestMembership.Update> feed(String alias, Envelope event) {
            var result = new ArrayList<NestMembership.Update>();
            member.apply(alias, event).forEachRemaining(result::add);
            return result;
        }
        NestMembershipProcessor processor(TestOutbox output, AtomicLong clock, ReplayFloor floor) throws Exception {
            var result = new NestMembershipProcessor(tree, settings, this, aliases, null, chains)
                    .withDeleteRecovery(ignored -> floor, clock::get).withReplicas(new NestBinding.ReplicaLookups() {
                        public NestBinding.ReplicaLookup bind(HazelcastInstance member, NestLookup lookup) { return null; }
                        public Map<String, NestBinding.RowSource> bindRows(HazelcastInstance member, NestVertex root) { return sources; }
                    });
            result.init(output, new TestProcessorContext());
            return result;
        }
        public NestStore<NestMember> forMembers(NestVertex root) { return rows; }
        public NestStore<Set<Object>> forLinks(NestVertex root) { return links; }
        public NestStore<RootAssembly> forAssembler(NestVertex root) { return new HeapNestStore<>(); }
        public NestStore<ResolverState> forResolver(NestVertex root) { throw new AssertionError(); }
        public NestStore<ParkedSubtree> forParking(NestVertex root) { throw new AssertionError(); }
    }

    private static final class State implements NestStore<NestMember> {
        final Map<String, byte[]> data = new LinkedHashMap<>();
        final Map<String, Object> keys = new LinkedHashMap<>();
        BiPredicate<Object, NestMember> fail;
        java.util.function.Predicate<Object> failRemove;
        boolean after;
        int headReads;
        public void save(Object key, NestMember value) {
            boolean hit = fail != null && fail.test(key, value);
            if (hit) fail = null;
            if (hit && !after) throw new IllegalStateException("injected");
            String id = NestStateKeys.nameOf(key);
            data.put(id, NestStateEncoding.encode(value));
            keys.put(id, key);
            if (hit) throw new IllegalStateException("injected");
        }
        public NestMember load(Object key) {
            if (header(key)) headReads++;
            var raw = data.get(NestStateKeys.nameOf(key));
            return raw == null ? null : (NestMember) NestStateEncoding.decode("test", raw);
        }
        public void remove(Object key) {
            boolean hit = failRemove != null && failRemove.test(key);
            if (hit) failRemove = null;
            if (hit && !after) throw new IllegalStateException("injected");
            String id = NestStateKeys.nameOf(key);
            data.remove(id); keys.remove(id);
            if (hit) throw new IllegalStateException("injected");
        }
        public long count() { return data.size(); }
        long tombstones() {
            return keys.values().stream().filter(key -> key instanceof List<?> list && list.getFirst() instanceof String)
                    .filter(key -> load(key).relation() == null).count();
        }
        List<NestMember> proofs() { return selected(true); }
        List<NestMember> headers() { return selected(false); }
        List<NestMember> selected(boolean proof) {
            var result = new ArrayList<NestMember>();
            keys.forEach((id, key) -> { if (proof ? node(key) : header(key)) result.add((NestMember) NestStateEncoding.decode("test", data.get(id))); });
            return result;
        }
        String text() { return data.values().stream().map(raw -> new String(raw, java.nio.charset.StandardCharsets.UTF_8)).reduce("", String::concat); }
    }
}
