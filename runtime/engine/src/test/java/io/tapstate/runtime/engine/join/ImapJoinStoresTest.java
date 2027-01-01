package io.tapstate.runtime.engine.join;

import com.hazelcast.config.Config;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.core.test.TestInbox;
import com.hazelcast.jet.core.test.TestOutbox;
import com.hazelcast.jet.core.test.TestProcessorContext;
import com.hazelcast.map.IMap;
import com.hazelcast.splitbrainprotection.SplitBrainProtectionException;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.sql.JoinKey;
import io.tapstate.core.sql.JoinKind;
import io.tapstate.runtime.engine.OperatorMapBinding;
import io.tapstate.runtime.engine.OperatorMapBindings;
import io.tapstate.runtime.engine.OperatorMapCapacity;
import io.tapstate.runtime.engine.OperatorMapConfigurations;
import io.tapstate.runtime.engine.OperatorMapCoordinates;
import io.tapstate.runtime.engine.OperatorRunManifest;
import io.tapstate.runtime.engine.SettledPositions;
import io.tapstate.spi.store.OperatorPlacement;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.KeyedStateStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A join's state on a real member, and the one thing about it that nothing else can show: that the
 * batch read is a batch all the way down.
 *
 * <p>The layer under these maps offers a read for many keys at once, and the bridge over it passes one
 * through. Neither is worth anything until something actually calls it: a run that asks key by key
 * answers identically and takes three orders of magnitude longer on a large recompute, and the only
 * signal is that it is slow. So the case below evicts the entries out of memory and counts what the
 * cold layer was asked - one call for a page, not one per key.
 */
class ImapJoinStoresTest {

    private static final String PIPELINE = "p1";
    private static final String STEP = "widen";
    private static final String DIMENSION = "c";

    private HazelcastInstance member;
    private RecordingColdLayer cold;
    private ImapJoinStores stores;
    private String scopedIndex;

    @BeforeEach
    void startMember(TestInfo test) {
        cold = new RecordingColdLayer();
        member = StandaloneJoinMember.start(memberConfig(),
                "ImapJoinStoresTest/" + test.getTestMethod().orElseThrow().getName());
        JoinStateMapStoreFactory.bindTo(member, cold);
        stores = new ImapJoinStores(member, PIPELINE, STEP, 4);
    }

    static Config memberConfig() {
        Config config = new Config().setClusterName("join-store-"+java.util.UUID.randomUUID());
        config.setProperty("hazelcast.phone.home.enabled","false"); config.setProperty("hazelcast.shutdownhook.enabled","false");
        config.setProperty("hazelcast.operation.thread.count","2"); config.setProperty("hazelcast.operation.generic.thread.count","2");
        config.setProperty("hazelcast.io.input.thread.count","1"); config.setProperty("hazelcast.io.output.thread.count","1");
        config.getNetworkConfig().setPort(0).setPortAutoIncrement(false);
        config.getNetworkConfig().getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        config.getNetworkConfig().getJoin().getAutoDetectionConfig().setEnabled(false);
        config.getJetConfig().setEnabled(false);
        config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false);
        config.getNetworkConfig().getJoin().getTcpIpConfig().setEnabled(false);
        config.getNetworkConfig().getJoin().getAutoDetectionConfig().setEnabled(false);
        config.addMapConfig(JoinMaps.backedStateMaps(JoinMaps.DEFAULT_ENTRIES_HELD_IN_MEMORY));
        return config;
    }

    @AfterEach
    void stopMember() {
        if (member != null) {
            member.shutdown();
        }
    }

    private ImapJoinStores scopedWriter() {
        return scopedWriter(member);
    }

    private ImapJoinStores scopedWriter(HazelcastInstance writerMember) {
        var scope = new PipelineIntentScope("cluster", 1, "cache", PIPELINE, 1);
        var bindings = java.util.stream.Stream.of(OperatorPlacement.Resource.JOIN_FACTS,
                OperatorPlacement.Resource.JOIN_INDEXES, OperatorPlacement.Resource.JOIN_DIMENSIONS,
                OperatorPlacement.Resource.JOIN_WRITERS)
                .map(kind -> OperatorMapCoordinates.join(scope, "cache", STEP, kind, DIMENSION))
                .map(place -> new OperatorMapBinding(place, "run", "a".repeat(64))).toList();
        var manifest = new OperatorRunManifest(PIPELINE, "run", bindings);
        scopedIndex = manifest.forStep(PIPELINE, STEP).join(OperatorPlacement.Resource.JOIN_INDEXES, DIMENSION).mapName();
        OperatorMapBindings.bindTo(member, (binding, active) -> cold);
        OperatorMapConfigurations.install(member, manifest,
                bindings.stream().map(b -> new OperatorMapCapacity(b.placement(), 1024)).toList());
        var writer = new JoinStoresBinding.Snapshot(manifest).bind(writerMember, PIPELINE, STEP);
        assertThat(writer.snapshotBatches()).isFalse();
        writer.enableSnapshotBatches();
        return writer;
    }

    private static Envelope order(long id, long customer) {
        return Envelope.read(1L, "orders", Map.of("id", id, "cust_id", customer), null);
    }

    private static String key(long id) {
        return JoinKey.of(List.of(id)).name();
    }

    @Test
    void snapshotReplaysPartiallySavedPagesAndMatchesALateDimensionOnce() {
        var writer = scopedWriter();
        var plan = JoinDriverTest.planOf(JoinKind.INNER);
        var first = new JoinDriver(plan, List.of("id"), STEP, writer);
        first.absorb(List.of(new SourceChange("o", order(1, 7)), new SourceChange("o", order(2, 8))));
        assertThat(cold.filings).containsExactly(2, 2);
        var next = List.of(new SourceChange("o", order(3, 7)), new SourceChange("o", order(4, 8)),
                new SourceChange("o", order(5, 7)));
        cold.rejectAfterFirstPage = true;
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> first.absorb(next))
                .isInstanceOf(IllegalStateException.class).hasMessage("partial index write");
        assertThat(writer.indexPage("c", key(7), 0)).containsExactly(key(1), key(3), key(5));
        assertThat(writer.indexPage("c", key(8), 0)).containsExactly(key(2));
        var replay = new JoinDriver(plan, List.of("id"), STEP, writer);
        replay.absorb(next);
        assertThat(writer.indexPage("c", key(7), 0)).containsExactly(key(1), key(3), key(5));
        assertThat(writer.indexPage("c", key(8), 0)).containsExactly(key(2), key(4));
        assertThat(replay.hasPending()).isFalse();
        List<Envelope> delivered = new ArrayList<>();
        replay.apply(List.of(new SourceChange("c", Envelope.read(2L, "customers",
                Map.of("id", 7L, "name", "Ada"), null))), delivered::add);
        assertThat(delivered).extracting(row -> row.after().get("order_id"))
                .containsExactlyInAnyOrder(1L, 3L, 5L);
    }

    @Test
    void snapshotRetriesOnlyTheRefusedHeadOperationAfterAnOverflowAppend() {
        var calls = new ArrayList<String>();
        var writer = scopedWriter(refusingHeadOperations(calls));
        var full = java.util.stream.LongStream.rangeClosed(1, ReverseIndex.DEFAULT_PAGE_SIZE)
                .mapToObj(ImapJoinStoresTest::key).toList();
        writer.appendNewFacts("c", Map.of(key(7), full, key(8), List.of(key(1001))));
        var driver = new JoinDriver(JoinDriverTest.planOf(JoinKind.LEFT), List.of("id"), STEP, writer);
        List<Envelope> delivered = new ArrayList<>();
        driver.apply(List.of(new SourceChange("o", order(1002, 7)), new SourceChange("o", order(1003, 8))),
                delivered::add);

        assertThat(calls).containsExactly("evict", "evict", "isLocked", "isLocked");
        assertThat(writer.indexPage("c", key(7), 1)).containsExactly(key(1002));
        assertThat(writer.indexPage("c", key(8), 0)).containsExactly(key(1001), key(1003));
        assertThat(delivered).extracting(row -> row.after().get("order_id")).containsExactly(1002L, 1003L);
    }

    private HazelcastInstance refusingHeadOperations(List<String> calls) {
        var head = new ReverseBucket.At(key(8), 0);
        return (HazelcastInstance) Proxy.newProxyInstance(
                HazelcastInstance.class.getClassLoader(), new Class<?>[]{HazelcastInstance.class},
                (proxy, method, args) -> {
                    Object result = method.invoke(member, args);
                    if (!(result instanceof IMap<?, ?> map)) return result;
                    return Proxy.newProxyInstance(IMap.class.getClassLoader(), new Class<?>[]{IMap.class},
                            (ignored, operation, inputs) -> {
                                String name = operation.getName();
                                if (name.equals("evict") || name.equals("isLocked")) {
                                    assertThat(inputs[0]).isEqualTo(head);
                                    boolean first = !calls.contains(name);
                                    calls.add(name);
                                    if (first) throw new SplitBrainProtectionException("refused");
                                }
                                Object answer = operation.invoke(map, inputs);
                                if (name.equals("getAll") && ((Map<?, ?>) answer).containsKey(head)) {
                                    // LRU removed the head between the batch read and explicit eviction.
                                    member.getMap(map.getName()).evict(head);
                                }
                                return answer;
                            });
                });
    }

    private List<Long> customersInOnePartition(int count) {
        var partitions = member.getPartitionService();
        int partition = partitions.getPartition(new ReverseBucket.At(key(1), 0)).getPartitionId();
        return java.util.stream.LongStream.iterate(1, id -> id + 1)
                .filter(id -> partitions.getPartition(new ReverseBucket.At(key(id), 0)).getPartitionId() == partition)
                .limit(count).boxed().toList();
    }

    @Test
    void snapshotBoundsWideHeadReadsUnderEviction() {
        var writer = scopedWriter();
        // One partition makes each getAll visible as one cold read and forces LRU eviction.
        var customers = customersInOnePartition(19);
        var initial = new LinkedHashMap<String, List<String>>();
        String padding = "x".repeat(760);
        for (long id : customers) {
            boolean full = id == customers.getFirst() || id == customers.getLast();
            int size = full ? ReverseIndex.DEFAULT_PAGE_SIZE : ReverseIndex.DEFAULT_PAGE_SIZE - 1;
            initial.put(key(id), java.util.stream.IntStream.range(0, size)
                    .mapToObj(i -> JoinKey.of(List.of(padding + id + "/" + i)).name()).toList());
        }
        writer.appendNewFacts(DIMENSION, initial);
        writer.indexAdd(DIMENSION, key(customers.getLast()), key(-1));
        var pages = member.getMap(scopedIndex);
        assertThat(pages.getLocalMapStats().getEvictionCount()).isPositive();
        pages.evictAll();
        cold.batches.clear();

        var driver = new JoinDriver(JoinDriverTest.planOf(JoinKind.LEFT), List.of("id"), STEP, writer);
        List<Envelope> delivered = new ArrayList<>();
        driver.apply(customers.stream().map(id -> new SourceChange("o", order(id, id))).toList(), delivered::add);

        assertThat(delivered).extracting(row -> row.after().get("order_id")).containsExactlyElementsOf(customers);
        var reads = cold.batches.stream().filter(keys -> keys.iterator().next().startsWith("0/"))
                .map(Collection::size).toList();
        assertThat(reads).containsExactly(8, 8, 3);
        pages.evictAll();
        for (long id : customers) {
            var expected = new ArrayList<>(initial.get(key(id)));
            if (expected.size() < ReverseIndex.DEFAULT_PAGE_SIZE) expected.add(key(id));
            assertThat(writer.indexPage(DIMENSION, key(id), 0)).isEqualTo(expected);
        }
        assertThat(writer.indexPage(DIMENSION, key(customers.getFirst()), 1)).containsExactly(key(customers.getFirst()));
        assertThat(writer.indexPage(DIMENSION, key(customers.getLast()), 1)).containsExactly(key(-1), key(customers.getLast()));
    }

    @Test
    void coldHeadsInOnePartitionStillCommitTogether() {
        var writer = scopedWriter();
        var additions = new LinkedHashMap<String, List<String>>();
        customersInOnePartition(16).forEach(id -> additions.put(key(id), List.of(key(10))));
        writer.appendNewFacts("c", additions);
        additions.replaceAll((bucket, ignored) -> List.of(key(11)));
        writer.appendNewFacts("c", additions);
        assertThat(cold.filings).containsExactly(16, 16);
        additions.keySet().forEach(bucket ->
                assertThat(writer.indexPage("c", bucket, 0)).containsExactly(key(10), key(11)));
    }

    @Test
    void snapshotKeepsThePageBoundaryAndCannotPublishFromARetiredBinding() {
        var writer = scopedWriter();
        String bucket = key(7);
        var prefix = java.util.stream.LongStream.range(1, ReverseIndex.DEFAULT_PAGE_SIZE)
                .mapToObj(ImapJoinStoresTest::key).toList();
        writer.appendNewFacts("c", Map.of(bucket, prefix));
        writer.appendNewFacts("c", Map.of(bucket, List.of(key(1000), key(1001))));
        assertThat(writer.indexPageCount("c", bucket)).isEqualTo(2);
        assertThat(writer.indexPage("c", bucket, 0)).hasSize(1000).endsWith(key(1000));
        assertThat(writer.indexPage("c", bucket, 1)).containsExactly(key(1001));

        var registry = OperatorMapBindings.resolve(member, true);
        var scope = new PipelineIntentScope("cluster", 1, "cache", PIPELINE, 1);
        var successor = registry.originals(scope).stream()
                .map(old -> new OperatorMapBinding(old.placement(), "next", "b".repeat(64))).toList();
        registry.install(successor);
        int before = cold.filings.size();
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                writer.appendNewFacts("c", Map.of(key(9), List.of(key(1002)))))
                .isInstanceOf(io.tapstate.core.common.TapstateException.class);
        assertThat(cold.filings).hasSize(before);
    }

    @Test
    void refusedSnapshotOutputKeepsTheMarkerBehindTheRowsWithoutReappending() throws Exception {
        var writer = scopedWriter();
        var driver = new JoinDriver(JoinDriverTest.planOf(JoinKind.LEFT), List.of("id"), STEP, writer);
        var processor = new JoinProcessor(driver, Map.of(0, "o"));
        var outbox = new TestOutbox(new int[]{2}, 2);
        processor.init(outbox, new TestProcessorContext().setVertexName("joined"));
        var marker = new SettledPositions(Map.of("orders",
                new ChainPosition(new SourceOrder(1, 4), "p4")));
        var inbox = new TestInbox(List.of(order(1, 7), order(2, 7), order(3, 8), order(1, 8), marker));
        List<Object> emitted = new ArrayList<>();
        processor.process(0, inbox);
        assertThat(inbox.isEmpty()).isFalse();
        for (int attempt = 0; attempt < 8 && !inbox.isEmpty(); attempt++) {
            outbox.drainQueueAndReset(0, emitted, false);
            processor.process(0, inbox);
        }
        outbox.drainQueueAndReset(0, emitted, false);
        assertThat(inbox.isEmpty()).isTrue();
        assertThat(emitted).extracting(item -> item instanceof JoinUpdate update
                        ? update.event().op() : item)
                .containsExactly(io.tapstate.core.event.Op.INSERT, io.tapstate.core.event.Op.INSERT,
                        io.tapstate.core.event.Op.INSERT, io.tapstate.core.event.Op.DELETE,
                        io.tapstate.core.event.Op.INSERT, marker);
        assertThat(cold.filings).containsExactly(3, 2);
        assertThat(writer.indexPage("c", key(7), 0)).containsExactly(key(2));
        assertThat(writer.indexPage("c", key(8), 0)).containsExactly(key(3), key(1));
        processor.close();
    }

    @Test
    @DisplayName("a fact row and a dimension row come back as they were written")
    void whatWasWrittenComesBack() {
        stores.putFact("f1", row("id", 1L));
        stores.putDimensionRow(DIMENSION, "d1", row("name", "Ada"));

        assertThat(stores.fact("f1")).isEqualTo(row("id", 1L));
        assertThat(stores.dimensionRow(DIMENSION, "d1")).isEqualTo(row("name", "Ada"));
        stores.removeFact("f1");
        assertThat(stores.fact("f1")).isNull();
    }

    @Test
    void aColdDimensionRemovalChecksTheSourceIdentity() {
        List<String> identityColumns = List.of("row_id");
        String grace = JoinKey.of(List.of(10L)).name();
        String returning = JoinKey.of(List.of(11L)).name();
        Map<String, Object> occupant = Map.of("row_id", 10L, "name", "Grace");
        IMap<String, Map<String, Object>> dimensions =
                member.getMap(JoinMaps.dimensionMirror(PIPELINE, STEP, DIMENSION));

        stores.putDimensionRow(DIMENSION, "old", occupant);
        dimensions.evict("old");

        assertThat(stores.removeDimensionRow(DIMENSION, "old", identityColumns, returning)).isFalse();
        assertThat(stores.dimensionRow(DIMENSION, "old")).isEqualTo(occupant);
        dimensions.evict("old");

        assertThat(stores.removeDimensionRow(DIMENSION, "old", identityColumns, grace)).isTrue();
        assertThat(stores.dimensionRow(DIMENSION, "old")).isNull();
        assertThat(stores.removeDimensionRow(DIMENSION, "old", identityColumns, grace))
                .as("a replay still recomputes dependents after the previous removal")
                .isTrue();

        stores.putDimensionRow(DIMENSION, "old", Map.of("name", "Missing source identity"));
        assertThat(stores.removeDimensionRow(DIMENSION, "old", identityColumns, returning)).isTrue();
        assertThat(stores.dimensionRow(DIMENSION, "old")).isNull();
    }

    /**
     * The one C13 asks for and the one nothing else can answer. The bridge and the port both offer a
     * batch; this is whether anything reaches them. Entries are pushed out of memory first, because a
     * read served from memory never reaches the layer at all and would pass whatever the caller did.
     *
     * <p><b>What it measured, which is not what a page-sized batch was expected to be.</b> A read of
     * many keys is split by the partition each key belongs to, and each partition asks the layer for
     * <em>its</em> keys alone. So the number of calls is bounded by the partition count rather than by
     * one: 8 keys across 271 partitions reach the layer as 8 calls of one key each - which is the
     * key-at-a-time read wearing the batch's name, and it passes any assertion written as "fewer calls
     * than keys" on a small enough sample.
     *
     * <p>The saving is therefore real only once a read carries many more keys than there are
     * partitions, and this case is sized to show that rather than to hide it.
     */
    @Test
    @DisplayName("a large read reaches the cold layer once per partition, never once per key")
    void aLargeReadReachesTheColdLayerOncePerPartitionNotOncePerKey() {
        int keyCount = 2_000;
        List<String> keys = new ArrayList<>(keyCount);
        for (int i = 0; i < keyCount; i++) {
            keys.add("f" + i);
            stores.putFact("f" + i, row("id", (long) i));
        }
        member.<String, Map<String, Object>>getMap(JoinMaps.factMirror(PIPELINE, STEP)).evictAll();
        cold.batches.clear();
        cold.singles.clear();

        Map<String, Map<String, Object>> found = stores.factsUnder(keys);

        assertThat(found).hasSize(keyCount);
        assertThat(cold.singles).as("nothing fell back to the key-at-a-time read").isEmpty();
        int keysAsked = cold.batches.stream().mapToInt(Collection::size).sum();
        // Not "exactly every key": pushing entries out of memory is best effort, and a handful measured
        // as still resident. What matters is that the bulk of them went to the layer and went in groups.
        assertThat(keysAsked).as("the layer really was reached, for nearly all of them")
                .isGreaterThan(keyCount / 2);
        // The partition count is the floor a read like this can reach, so this is "the batching is
        // working" rather than an arbitrary number. Written as a fraction of the keys, so a run that
        // quietly went back to one call per key reddens here.
        assertThat(cold.batches.size())
                .as("bounded by the partitions, not by the keys")
                .isLessThan(keyCount / 4);
        assertThat(keysAsked / cold.batches.size())
                .as("and a call carries several keys rather than one")
                .isGreaterThanOrEqualTo(4);
    }

    /**
     * What a restart trusts the rows of an earlier run on has to be there when that run's member is
     * not: it comes back from the layer behind the map once memory no longer holds it, and a run that
     * recorded nothing reads as having taken no batch in whole.
     */
    @Test
    @DisplayName("the batches a run took in whole come back from the layer behind the map")
    void theBatchesARunTookInWholeComeBackFromTheLayerBehindTheMap() {
        stores.putBatchesTakenIn("finished", 3);
        stores.putBatchesTakenIn("finished", 4);
        member.getMap(JoinMaps.writers(PIPELINE, STEP)).evictAll();

        assertThat(stores.batchesTakenIn("finished")).isEqualTo(4);
        assertThat(stores.batchesTakenIn("never-recorded")).isZero();
    }

    @Test
    @DisplayName("asking for no fact rows reaches neither the map nor the layer under it")
    void askingForNothingCostsNothing() {
        cold.batches.clear();

        assertThat(stores.factsUnder(List.of())).isEmpty();

        assertThat(cold.batches).isEmpty();
        assertThat(cold.singles).isEmpty();
    }

    /**
     * What the page walk costs, which is the one thing about it no other case here says. The walk ends
     * on the page after the last one, that page is by definition absent, and asking a read-through map
     * whether a key is there is a read: the answer for a key that is not in memory comes from the layer
     * under it. So every operation on a bucket pays one trip that is certain to find nothing.
     *
     * <p><b>The control arm is the head page, and it is what makes this a measurement.</b> It is asked
     * for in the same call and it is in memory, so it reaches the layer not at all - without that, a
     * layer reached once would be indistinguishable from a layer reached for everything.
     */
    @Test
    @DisplayName("counting a bucket's pages costs one trip to the layer, for the page that is not there")
    void theWalkPastTheLastPageIsATripToTheLayer() {
        stores.indexAdd(DIMENSION, "d1", "f0");
        cold.singles.clear();

        assertThat(stores.indexPageCount(DIMENSION, "d1")).isEqualTo(1);

        assertThat(cold.singles)
                .as("the page after the last, asked of the layer because it is nowhere in memory")
                .containsExactly("1/d1");
    }

    /**
     * The walk is what {@link ImapJoinStores#indexPageCount} and a removal need, and an append does
     * not: an append that starts below the end is told so by the page it tries, and moves on. Paying
     * the walk here bought nothing and cost a trip on every fact row that ever joined a bucket, which
     * on a first load is every fact row there is.
     */
    @Test
    @DisplayName("appending to a bucket reaches the layer not at all")
    void anAppendDoesNotWalkPastTheEnd() {
        stores.indexAdd(DIMENSION, "d1", "f0");
        cold.singles.clear();

        stores.indexAdd(DIMENSION, "d1", "f1");

        assertThat(cold.singles)
                .as("the head is in memory and nothing else has to be asked about")
                .isEmpty();
    }

    /**
     * A removal walks to the end to find the page holding the key, and the trailing-page trim that
     * follows it walks to the same end for the same reason. One walk answers both: nothing between
     * them opens a page, and a walk that starts low trims less rather than wrongly.
     */
    @Test
    @DisplayName("a removal walks past the end once, not once again for the trim behind it")
    void aRemovalWalksPastTheEndOnce() {
        stores.indexAdd(DIMENSION, "d1", "f0");
        stores.indexAdd(DIMENSION, "d1", "f1");
        cold.singles.clear();

        stores.indexRemove(DIMENSION, "d1", "f0");

        assertThat(cold.singles)
                .as("the page after the last, asked once for the whole removal")
                .containsExactly("1/d1");
    }

    @Test
    @DisplayName("a bucket fills a page and opens the next")
    void aBucketPagesAsItGrows() {
        for (int i = 0; i < 6; i++) {
            stores.indexAdd(DIMENSION, "d1", "f" + i);
        }

        assertThat(stores.indexPageCount(DIMENSION, "d1")).isEqualTo(2);
        assertThat(stores.indexPage(DIMENSION, "d1", 0)).containsExactly("f0", "f1", "f2", "f3");
        assertThat(stores.indexPage(DIMENSION, "d1", 1)).containsExactly("f4", "f5");
    }

    /**
     * The head's count is bumped after the append it describes, so a lost bump leaves it low. Reading
     * it as the truth would hide whole pages of fact rows - a fan-out that stops part way with nothing
     * saying so - which is why the count is probed rather than trusted.
     */
    @Test
    @DisplayName("a page-count hint left behind still finds every page")
    void aStaleHintDoesNotHideAPage() {
        for (int i = 0; i < 10; i++) {
            stores.indexAdd(DIMENSION, "d1", "f" + i);
        }
        assertThat(stores.indexPageCount(DIMENSION, "d1")).isEqualTo(3);

        // What a bump that never landed leaves: the head saying there is one page while there are three.
        member.<ReverseBucket.At, ReverseBucket>getMap(JoinMaps.reverseIndex(PIPELINE, STEP, DIMENSION))
                .set(new ReverseBucket.At("d1", 0),
                        new ReverseBucket(stores.indexPage(DIMENSION, "d1", 0), 0));

        assertThat(stores.indexPageCount(DIMENSION, "d1"))
                .as("probed upwards from the hint, so the pages past it are still there")
                .isEqualTo(3);
        assertThat(stores.indexPage(DIMENSION, "d1", 2)).containsExactly("f8", "f9");
    }

    @Test
    @DisplayName("an emptied trailing page is closed and an emptied bucket leaves no entry at all")
    void emptiedPagesAreClosed() {
        for (int i = 0; i < 6; i++) {
            stores.indexAdd(DIMENSION, "d1", "f" + i);
        }

        stores.indexRemove(DIMENSION, "d1", "f4");
        stores.indexRemove(DIMENSION, "d1", "f5");

        assertThat(stores.indexPageCount(DIMENSION, "d1")).isEqualTo(1);
        for (int i = 0; i < 4; i++) {
            stores.indexRemove(DIMENSION, "d1", "f" + i);
        }
        assertThat(stores.indexPageCount(DIMENSION, "d1")).isZero();
        assertThat(member.getMap(JoinMaps.reverseIndex(PIPELINE, STEP, DIMENSION)).size())
                .as("a bucket that outlived its rows is an entry spent on nothing").isZero();
    }

    /**
     * The head has to survive its own page emptying while pages follow it: it is the only thing naming
     * them, and losing it answers that this dimension key has no fact rows while page 1 still holds
     * some.
     */
    @Test
    @DisplayName("the head outlives its own keys while pages still follow it")
    void theHeadOutlivesItsOwnKeys() {
        for (int i = 0; i < 6; i++) {
            stores.indexAdd(DIMENSION, "d1", "f" + i);
        }

        for (int i = 0; i < 4; i++) {
            stores.indexRemove(DIMENSION, "d1", "f" + i);
        }

        assertThat(stores.indexPageCount(DIMENSION, "d1")).isEqualTo(2);
        assertThat(stores.indexPage(DIMENSION, "d1", 0)).isEmpty();
        assertThat(stores.indexPage(DIMENSION, "d1", 1)).containsExactly("f4", "f5");
    }

    /**
     * Several pages asked at once which fact keys they name answer what reading each page answers,
     * the pages that answer nothing included: one that is not there, and a head kept empty for the
     * pages after it. A question for a whole batch is only a batch read if it cannot answer
     * differently from the reads it replaces.
     */
    @Test
    @DisplayName("several pages asked at once name what reading each of them names")
    void severalPagesAskedAtOnceNameWhatReadingEachNames() {
        for (int i = 0; i < 6; i++) {
            stores.indexAdd(DIMENSION, "d1", "f" + i);
        }
        for (int i = 0; i < 4; i++) {
            stores.indexRemove(DIMENSION, "d1", "f" + i);
        }
        stores.indexAdd(DIMENSION, "d2", "g0");
        stores.indexAdd(DIMENSION, "d2", "g1");

        Map<ReverseBucket.At, Set<String>> named = stores.indexNames(DIMENSION, Map.of(
                new ReverseBucket.At("d1", 0), Set.of("f0", "f4"),
                new ReverseBucket.At("d1", 1), Set.of("f0", "f4", "f5"),
                new ReverseBucket.At("d2", 0), Set.of("g1", "g9"),
                new ReverseBucket.At("d3", 0), Set.of("h0")));

        assertThat(named).containsOnly(
                Map.entry(new ReverseBucket.At("d1", 1), Set.of("f4", "f5")),
                Map.entry(new ReverseBucket.At("d2", 0), Set.of("g1")));
        // One set asked of several pages, as the rest of a bucket is asked about, is copied once and
        // still answered page by page.
        Set<String> shared = Set.of("f4", "f5", "g1");
        assertThat(stores.indexNames(DIMENSION, Map.of(
                new ReverseBucket.At("d1", 0), shared,
                new ReverseBucket.At("d1", 1), shared,
                new ReverseBucket.At("d2", 0), shared))).containsOnly(
                        Map.entry(new ReverseBucket.At("d1", 1), Set.of("f4", "f5")),
                        Map.entry(new ReverseBucket.At("d2", 0), Set.of("g1")));
        assertThat(stores.indexNames(DIMENSION, Map.of())).isEmpty();
        assertThat(member.getMap(JoinMaps.reverseIndex(PIPELINE, STEP, DIMENSION)).size())
                .as("asking about a page that is not there leaves nothing behind").isEqualTo(3);
    }

    /**
     * The window the head's own deletion opens. A removal ends by lowering the hint onto the end it
     * walked to and then dropping the head if it is empty; an append that read the head before that
     * lowering opens the page the removal has just closed, and its bump is overwritten by the exact
     * lowering. The head is then dropped believing nothing follows it, and the page holding the fact
     * key that was just appended is named by nothing at all - after which the count answers that this
     * dimension key has no fact rows, and a recompute that reads the count stops before it starts.
     *
     * <p><b>The steps are driven in that order rather than raced by two threads, on purpose.</b> Each
     * one is a single entry processor and so is atomic on its own; what is in question is whether the
     * composition of them admits this end state, which this settles. A race that reproduces once in
     * ten thousand runs would not be something anyone could act on.
     */
    @Test
    @DisplayName("a page opened while the head is being dropped is still counted")
    void aPageOpenedWhileTheHeadIsDroppedIsStillCounted() {
        for (int i = 0; i < 5; i++) {
            stores.indexAdd(DIMENSION, "d1", "f" + i);
        }
        for (int i = 0; i < 4; i++) {
            stores.indexRemove(DIMENSION, "d1", "f" + i);
        }
        // An empty head and one key on page 1: the shape both writers below start from.
        IMap<ReverseBucket.At, ReverseBucket> pages =
                member.getMap(JoinMaps.reverseIndex(PIPELINE, STEP, DIMENSION));

        // A, removing the last key of page 1: the drop empties the page and the trim closes it.
        pages.executeOnKey(new ReverseBucket.At("d1", 1), new ImapJoinStores.Drop("f4"));
        pages.executeOnKey(new ReverseBucket.At("d1", 1), new ImapJoinStores.DropIfEmpty());
        // B, appending: it read the head while page 1 was still there, so it opens page 1 again.
        pages.executeOnKey(new ReverseBucket.At("d1", 1), new ImapJoinStores.Append("f5", 4));
        pages.executeOnKey(new ReverseBucket.At("d1", 0), new ImapJoinStores.Hint(1));
        // A again: the exact lowering onto the end it walked to, then the head dropped as empty.
        pages.executeOnKey(new ReverseBucket.At("d1", 0), new ImapJoinStores.Hint(0, true));
        pages.executeOnKey(new ReverseBucket.At("d1", 0), new ImapJoinStores.DropIfEmpty());

        assertThat(stores.indexPageCount(DIMENSION, "d1"))
                .as("the page B opened is still named, rather than the bucket answering as gone")
                .isEqualTo(2);
        assertThat(stores.indexPage(DIMENSION, "d1", 1)).containsExactly("f5");
    }

    /**
     * The reference the distributed one has to agree with. Two implementations of one contract drift in
     * ways no case aimed at either of them alone would catch, and the one that drifts is the one nothing
     * runs in a unit test.
     */
    @Test
    @DisplayName("the distributed state answers what the plain-map state answers")
    void itAgreesWithThePlainMapReference() {
        MapJoinStores reference = new MapJoinStores(4);
        List<String> script = List.of("f0", "f1", "f2", "f3", "f4", "f5", "f6");
        for (String key : script) {
            stores.indexAdd(DIMENSION, "d1", key);
            reference.indexAdd(DIMENSION, "d1", key);
        }
        for (String key : List.of("f6", "f5", "f4", "f0")) {
            stores.indexRemove(DIMENSION, "d1", key);
            reference.indexRemove(DIMENSION, "d1", key);
        }

        assertThat(stores.indexPageCount(DIMENSION, "d1"))
                .isEqualTo(reference.indexPageCount(DIMENSION, "d1"));
        for (int page = 0; page < reference.indexPageCount(DIMENSION, "d1"); page++) {
            assertThat(stores.indexPage(DIMENSION, "d1", page))
                    .as("page %d", page)
                    .isEqualTo(reference.indexPage(DIMENSION, "d1", page));
        }
    }

    private static Map<String, Object> row(String field, Object value) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put(field, value);
        return row;
    }

    /** A cold layer that says what it was asked, and how. */
    private static final class RecordingColdLayer implements KeyedStateStore {

        private final Map<String, byte[]> entries = new java.util.concurrent.ConcurrentHashMap<>();
        private final List<Integer> filings = new ArrayList<>();
        private boolean rejectAfterFirstPage;

        @Override
        public void saveAll(String namespace, Map<String, byte[]> values) {
            filings.add(values.size());
            for (var entry : values.entrySet()) {
                save(namespace, entry.getKey(), entry.getValue());
                if (rejectAfterFirstPage && entry.getKey().startsWith("0/")) {
                    rejectAfterFirstPage = false;
                    throw new IllegalStateException("partial index write");
                }
            }
        }
        private final List<String> singles = new ArrayList<>();
        private final List<Collection<String>> batches = new ArrayList<>();

        @Override
        public Optional<byte[]> load(String namespace, String key) {
            singles.add(key);
            return Optional.ofNullable(entries.get(namespace + " " + key));
        }

        @Override
        public Map<String, byte[]> loadAll(String namespace, Collection<String> keys) {
            batches.add(List.copyOf(keys));
            Map<String, byte[]> loaded = new LinkedHashMap<>();
            for (String key : keys) {
                byte[] state = entries.get(namespace + " " + key);
                if (state != null) {
                    loaded.put(key, state);
                }
            }
            return loaded;
        }

        @Override
        public void save(String namespace, String key, byte[] state) {
            entries.put(namespace + " " + key, state);
        }

        @Override
        public Optional<byte[]> saveIfAbsent(String namespace, String key, byte[] state) {
            return Optional.ofNullable(entries.putIfAbsent(namespace + " " + key, state));
        }

        @Override
        public void delete(String namespace, String key) {
            entries.remove(namespace + " " + key);
        }

        @Override
        public void dropNamespace(String namespace) {
            entries.keySet().removeIf(id -> id.startsWith(namespace + " "));
        }

        @Override
        public long count(String namespace) {
            return entries.keySet().stream().filter(id -> id.startsWith(namespace + " ")).count();
        }
    }
}
