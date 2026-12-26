package io.tapstate.archtests;

import com.hazelcast.config.IndexConfig;
import com.hazelcast.config.IndexType;
import com.hazelcast.config.MapConfig;
import com.hazelcast.jet.core.Processor;
import com.hazelcast.map.IMap;
import com.tngtech.archunit.core.domain.JavaAccess;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaModifier;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import io.tapstate.runtime.engine.ProtectedMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Two things a nest vertex may never do to the map holding its state, both of which work in front of you
 * and are wrong behind you.
 *
 * <p><b>Give any of it a lifetime.</b> State here is not a cache: an entry is what a later event is
 * answered from. A mapping that expires stops answering for the children that point at it, and they wait
 * for a parent that never comes back; an assembly that expires is rebuilt from whatever arrives next and
 * emitted as though it were whole. Both read as an idle pipeline, not as a failure.
 *
 * <p><b>Put the state across the map, or let an index be defined on it.</b> A write that carries the
 * state to its own key costs no serialization of the document; putting it costs one on every write, and
 * the document is the whole assembled thing. The carrying only stays free while no index exists on the
 * map - with one, what the carried write is handed is a clone of the state rather than the state - so an
 * index added years later would put the copy back with nothing to show for it and nothing reporting it.
 *
 * <p><b>One put is allowed, in one place, and it is a cost decision rather than a loosening.</b> A carried
 * write is handed the current entry, so on a key that is not resident the substrate fetches it from the
 * layer behind the map first - and that write overwrites what it is handed without reading it. Onto a key
 * a read has just found nothing under, a put buys that round trip back for one copy of a state holding
 * only what the drain just brought. The two store the same thing, so nothing but cost is at stake; the ban
 * is what keeps it to the one write where the arithmetic comes out that way.
 *
 * <p>After a resolver batch commits, its entries are published separately. This updates the in-memory
 * view without calling MapStore and repeating the durable transaction. The exception is limited to the
 * one resolver batch method.
 *
 * <p><b>Reach past one key.</b> Every edge into a nest vertex is partitioned by the key that vertex files
 * its state under, so the entry an event needs is on the member and the partition the event is already on.
 * A call that spans the map - listing it, sizing it, running over its entries - abandons that: it becomes
 * a cluster-wide operation whose cost grows with the whole keyspace rather than with the event. On a single
 * member it is merely a scan of everything and looks like it works, so the day this is wrong is the day a
 * second member appears, long after the code was written.
 *
 * <p><b>One reach past a single key is allowed, and it is not a loosening of the ban above.</b> A row that
 * a level points at belongs to no document - one of them can sit under thousands at once - so there is no
 * partition it could be on that is also the partition of a document naming it, and it is fetched by the key
 * set that document already carries. That grows with the document doing the asking, not with the keyspace,
 * which is the property every ban here exists to keep. It is confined to the one store that holds those
 * rows, and its own case asserts both halves: nothing else reads a key set, and that store still does - a
 * batch that quietly became a round trip per reference leaves every document correct and fails nothing, so
 * only a case that insists on its presence would ever notice.
 *
 * <p>Both bans are checked against a fixture that really uses each mechanism before production is scanned.
 * A ban that matches nothing passes for free and keeps passing after the API it names is renamed, so the
 * positive control per mechanism is what stops this gate from quietly disarming itself.
 *
 * <p>One class is allowed to name expiry: the one that declares what a state map is, and what it declares
 * is no expiry at all. Its values are pinned by their own cases; naming it here keeps the ban from being
 * loosened for everyone else in order to let that one declaration through.
 */
class NestStateMapGatesTest {

    /** Where nest state lives. Anything reaching a state map does so from inside this package. */
    private static final String NEST = "io.tapstate.runtime.engine.nest.";

    /** The single class that may name expiry, because naming it is how it is turned off. */
    private static final String DECLARES_WHAT_A_STATE_MAP_IS = NEST + "NestMaps";

    /**
     * The store behind every namespace, and the single class allowed either of the two exceptions below:
     * reading several keys in one call, and putting a state across the map. Both are allowed here and
     * nowhere else, and each case states its own reason for it.
     */
    private static final String THE_STORE_BEHIND_EVERY_NAMESPACE = NEST + "MapNestStore";

    private static final Map<String, Predicate<JavaAccess<?>>> EXPIRY_MECHANISMS = expiryMechanisms();

    private static final Map<String, Predicate<JavaAccess<?>>> WHOLE_MAP_MECHANISMS = wholeMapMechanisms();

    private static final Map<String, Predicate<JavaAccess<?>>> PUT_ACROSS_MECHANISMS = putAcrossMechanisms();

    private static final Map<String, Predicate<JavaAccess<?>>> PUT_ONTO_NOTHING_MECHANISMS =
            putOntoNothingMechanisms();

    private static final Map<String, Predicate<JavaAccess<?>>> BOUNDED_READ_MECHANISMS = boundedReadMechanisms();
    private static final Map<String, Predicate<JavaAccess<?>>> BOUNDED_WRITE_MECHANISMS = boundedWriteMechanisms();

    private static final Map<String, Predicate<JavaAccess<?>>> INDEX_MECHANISMS = indexMechanisms();

    private static JavaClasses productionClasses;
    private static JavaClasses fixtureClasses;

    @BeforeAll
    static void importClasses() {
        productionClasses = ProductionClassImports.packages("io.tapstate");
        fixtureClasses = new ClassFileImporter().importClasses(AVertexThatOversteps.class);
    }

    @Test
    @DisplayName("positive control: every banned mechanism is still detected on code that uses it")
    void eachMechanismIsDetectedOnAFixtureThatUsesIt() {
        EXPIRY_MECHANISMS.forEach((mechanism, detects) -> assertThat(accesses(fixtureClasses, detects, ""))
                .as("%s is no longer detected - the API it names has moved or been renamed, and this "
                        + "gate would pass over production code that uses it", mechanism)
                .isNotEmpty());
        WHOLE_MAP_MECHANISMS.forEach((mechanism, detects) -> assertThat(accesses(fixtureClasses, detects, ""))
                .as("%s is no longer detected - the API it names has moved or been renamed, and this "
                        + "gate would pass over production code that uses it", mechanism)
                .isNotEmpty());
        PUT_ACROSS_MECHANISMS.forEach((mechanism, detects) -> assertThat(accesses(fixtureClasses, detects, ""))
                .as("%s is no longer detected - the API it names has moved or been renamed, and this "
                        + "gate would pass over production code that uses it", mechanism)
                .isNotEmpty());
        PUT_ONTO_NOTHING_MECHANISMS.forEach((mechanism, detects) ->
                assertThat(accesses(fixtureClasses, detects, ""))
                        .as("%s is no longer detected - the API it names has moved or been renamed, and "
                                + "this gate would pass over production code that uses it", mechanism)
                        .isNotEmpty());
        BOUNDED_READ_MECHANISMS.forEach((mechanism, detects) -> assertThat(accesses(fixtureClasses, detects, ""))
                .as("%s is no longer detected - the API it names has moved or been renamed, and this "
                        + "gate would pass over production code that uses it", mechanism)
                .isNotEmpty());
        BOUNDED_WRITE_MECHANISMS.forEach((mechanism, detects) ->
                assertThat(accesses(fixtureClasses, detects, "")).as(mechanism).isNotEmpty());
        INDEX_MECHANISMS.forEach((mechanism, detects) -> assertThat(accesses(fixtureClasses, detects, ""))
                .as("%s is no longer detected - the API it names has moved or been renamed, and this "
                        + "gate would pass over production code that uses it", mechanism)
                .isNotEmpty());
    }

    @Test
    @DisplayName("nothing a nest vertex holds is given a lifetime")
    void noNestCodeGivesStateALifetime() {
        EXPIRY_MECHANISMS.forEach((mechanism, detects) -> assertThat(accesses(productionClasses, detects, NEST))
                .as("%s: state that expires stops answering the events it exists to answer, and an "
                        + "assembly rebuilt from what arrives after it is emitted as though it were whole",
                        mechanism)
                .isEmpty());
    }

    @Test
    @DisplayName("no nest code enumerates or mutates the whole state keyspace")
    void noNestCodeSpansTheWholeStateMap() {
        WHOLE_MAP_MECHANISMS.forEach((mechanism, detects) -> assertThat(accesses(productionClasses, detects, NEST))
                .as("%s: the entry an event needs is already on this partition, and spanning the map "
                        + "costs the whole keyspace instead - which a single member hides entirely",
                        mechanism)
                .isEmpty());
    }

    @Test
    @DisplayName("only the store holding the rows a level points at reads several keys at once")
    void readingASetOfKeysIsConfinedToTheStoreThatHoldsReferredToRows() {
        BOUNDED_READ_MECHANISMS.forEach((mechanism, detects) -> {
            List<String> found = accesses(productionClasses, detects, NEST);
            assertThat(found)
                    .as("%s is the one reach past a single key this design allows, and it is allowed in "
                            + "one place. A row a level points at belongs to no document - one of them "
                            + "can sit under thousands at once - so it cannot be on the partition of any "
                            + "document that names it, and it is read by a key set the document already "
                            + "carries. Anywhere else, the ban above is the rule", mechanism)
                    .allMatch(access -> access.startsWith(THE_STORE_BEHIND_EVERY_NAMESPACE + " ->"));
            assertThat(found)
                    .as("%s has left the one place it was allowed. Either those rows are no longer read "
                            + "in one call - which is a round trip per reference wearing the same shape, "
                            + "every document still correct and nothing failing - or this gate is now "
                            + "guarding nothing at all", mechanism)
                    .isNotEmpty();
        });
    }

    @Test
    @DisplayName("bounded independent replacement batches stay behind the state-map adapter")
    void namedReplacementBatchesAreConfinedToTheStateStore() {
        BOUNDED_WRITE_MECHANISMS.forEach((mechanism, detects) -> {
            assertThat(accesses(productionClasses, detects, NEST))
                    .as("%s may replace only a bounded caller-supplied set of independent state keys", mechanism)
                    .isNotEmpty()
                    .allMatch(access -> access.startsWith(THE_STORE_BEHIND_EVERY_NAMESPACE + " ->"));
        });
        assertThat(productionClasses.stream().flatMap(type -> type.getAccessesFromSelf().stream())
                .filter(access -> access.getName().equals("saveAll")
                        && access.getTargetOwner().getName().equals(NEST + "NestStore"))
                .map(access -> access.getOriginOwner().getName() + "." + access.getOrigin().getName()).toList())
                .containsOnly(NEST + "LookupProcessor.fileRows", NEST + "LookupProcessor.registerPrepared",
                        NEST + "LookupProcessor.filedReferencesIn", NEST + "ResolverProcessor.commitBatch",
                        NEST + "NestStore.saveAllEncoded");
        assertThat(productionClasses.stream().flatMap(type -> type.getAccessesFromSelf().stream())
                .filter(access -> access.getName().equals("saveAllEncoded")
                        && access.getTargetOwner().getName().equals(NEST + "NestStore"))
                .map(access -> access.getOriginOwner().getName()).toList())
                .containsOnly(NEST + "AssemblerProcessor", NEST + "AssemblerProcessor$RootWrites",
                        NEST + "AssemblerProcessor$ChildWrites", NEST + "RootStateBatch");
        assertThat(productionClasses.stream().flatMap(type -> type.getAccessesFromSelf().stream())
                .filter(access -> access.getName().equals("addAll")
                        && access.getTargetOwner().getName().equals(NEST + "NestStore"))
                .map(access -> access.getOriginOwner().getName() + "." + access.getOrigin().getName()).toList())
                .isNotEmpty().containsOnly(NEST + "NestReferencePages.flush");
    }

    @Test
    @DisplayName("every nest processor says which kind of thread it runs on")
    void everyNestProcessorDeclaresWhetherItIsCooperative() {
        List<String> silent = productionClasses.stream()
                .filter(type -> type.getName().startsWith(NEST))
                .filter(type -> type.isAssignableTo(Processor.class))
                .filter(type -> !type.getModifiers().contains(JavaModifier.ABSTRACT))
                .filter(type -> type.tryGetMethod("isCooperative").isEmpty())
                .map(JavaClass::getName)
                .toList();

        assertThat(silent)
                .as("a nest processor reaches the state layer, and a call into it waits. Waiting on a "
                        + "cooperative thread stops every other vertex sharing that thread, not just this "
                        + "one - and cooperative is what a processor is unless it says otherwise, so the "
                        + "whole of the mistake is saying nothing. It looks like nothing until some "
                        + "unrelated pipeline sharing the thread goes quiet. Declare it either way")
                .isEmpty();
    }

    @Test
    @DisplayName("state is carried to its key rather than put across the map")
    void noNestCodePutsStateAcrossTheMap() {
        Predicate<JavaAccess<?>> publishesCommittedResolverBatch = access ->
                targets(access, ProtectedMap.class) && access.getName().equals("putTransient")
                        && access.getOriginOwner().getName().equals(THE_STORE_BEHIND_EVERY_NAMESPACE)
                        && access.getOrigin().getName().equals("storeAndPublishResolverBatch");
        PUT_ACROSS_MECHANISMS.forEach((mechanism, detects) ->
                assertThat(accesses(productionClasses, detects.and(publishesCommittedResolverBatch.negate()), NEST))
                        .as("%s: a put serializes the whole assembled document on every write, where "
                                + "carrying it to its own key serializes none of it. Measured as the pair "
                                + "a level performs - read the state out, change it, write it back - on "
                                + "the object format these maps are configured with: put costs two "
                                + "serializations and two deserializations per write, carry costs one of "
                                + "each, at every state size measured. Measure it on the binary format "
                                + "instead and the two come out equal, which is the trap: that is a "
                                + "carrier this operator does not use", mechanism)
                        .isEmpty());
        assertThat(accesses(productionClasses, publishesCommittedResolverBatch, NEST))
                .as("only an already-committed resolver batch is published without writing it again")
                .hasSize(1);
    }

    @Test
    @DisplayName("only the write onto a key holding nothing puts a state across the map")
    void puttingAStateAcrossTheMapIsConfinedToTheWriteOntoAKeyHoldingNothing() {
        PUT_ONTO_NOTHING_MECHANISMS.forEach((mechanism, detects) -> {
            List<String> found = accesses(productionClasses, detects, NEST);
            assertThat(found)
                    .as("%s is the one put this design allows, and it is allowed in one place: the write "
                            + "onto a key a read has just found nothing under, where the copy it costs "
                            + "buys back the fetch a carried write would make for a value nobody reads. "
                            + "Anywhere else, the ban above is the rule - a put there costs a copy of the "
                            + "whole assembled document on every single write", mechanism)
                    .allMatch(access -> access.startsWith(THE_STORE_BEHIND_EVERY_NAMESPACE + " ->"));
            assertThat(found)
                    .as("%s has left the one place it was allowed, so either that write is carried again - "
                            + "which is a round trip behind the map per key per residency, every document "
                            + "still correct and nothing failing - or this gate is now guarding nothing "
                            + "at all", mechanism)
                    .isNotEmpty();
        });
    }

    @Test
    @DisplayName("no index is ever defined on a map holding nest state")
    void noNestCodeDefinesAnIndexOnAStateMap() {
        INDEX_MECHANISMS.forEach((mechanism, detects) ->
                assertThat(accesses(productionClasses, detects, NEST))
                        .as("%s: with an index defined, a carried write is handed a clone of the state "
                                + "instead of the state, and the copy this avoids comes back unreported",
                                mechanism)
                        .isEmpty());
    }

    private static Map<String, Predicate<JavaAccess<?>>> putAcrossMechanisms() {
        Map<String, Predicate<JavaAccess<?>>> mechanisms = new LinkedHashMap<>();
        named(mechanisms, "putting the state across the map", "put", "putAsync", "setAsync",
                "putIfAbsent", "putTransient", "replace");
        return Map.copyOf(mechanisms);
    }

    /**
     * Putting a state across the map. Kept apart from the ban above so it can be allowed in exactly one
     * place and stay banned in every other, the same way the bounded read is: it is the write onto a key
     * holding nothing, where a copy of the state is the cheaper of the two and everywhere else it is not.
     */
    private static Map<String, Predicate<JavaAccess<?>>> putOntoNothingMechanisms() {
        Map<String, Predicate<JavaAccess<?>>> mechanisms = new LinkedHashMap<>();
        named(mechanisms, "putting the state across the map", "set");
        return Map.copyOf(mechanisms);
    }

    /**
     * Reading several keys in one call. It is not a whole-map mechanism: the keys are handed in, so what it
     * costs grows with the document asking rather than with the keyspace - which is the property every ban
     * above is actually protecting. It is kept apart so it can be allowed in exactly one place and stay
     * banned in every other.
     */
    private static Map<String, Predicate<JavaAccess<?>>> boundedReadMechanisms() {
        Map<String, Predicate<JavaAccess<?>>> mechanisms = new LinkedHashMap<>();
        named(mechanisms, "reading a handed-in set of keys", "getAll");
        return Map.copyOf(mechanisms);
    }

    /** Named replacement/union batches stay in the adapter; owned handovers keep carried writes. */
    private static Map<String, Predicate<JavaAccess<?>>> boundedWriteMechanisms() {
        Map<String, Predicate<JavaAccess<?>>> mechanisms = new LinkedHashMap<>();
        named(mechanisms, "replacing a handed-in set of independent keys", "setAll");
        named(mechanisms, "unioning a handed-in set of owned keys", "executeOnKeys");
        return Map.copyOf(mechanisms);
    }

    private static Map<String, Predicate<JavaAccess<?>>> indexMechanisms() {
        Map<String, Predicate<JavaAccess<?>>> mechanisms = new LinkedHashMap<>();
        mechanisms.put("indexing a map after it exists",
                access -> onMap(access) && access.getName().equals("addIndex"));
        mechanisms.put("declaring a map that carries an index",
                access -> targets(access, MapConfig.class)
                        && (access.getName().equals("addIndexConfig")
                                || access.getName().equals("setIndexConfigs")));
        return Map.copyOf(mechanisms);
    }

    private static Map<String, Predicate<JavaAccess<?>>> expiryMechanisms() {
        Map<String, Predicate<JavaAccess<?>>> mechanisms = new LinkedHashMap<>();
        mechanisms.put("a write that carries a time to live",
                access -> onMap(access) && access.getTarget().getFullName().contains(TimeUnit.class.getName()));
        mechanisms.put("setting the time to live of an entry already written",
                access -> onMap(access) && access.getName().equals("setTtl"));
        mechanisms.put("a map configured to expire what it holds",
                access -> targets(access, MapConfig.class)
                        && (access.getName().equals("setTimeToLiveSeconds")
                                || access.getName().equals("setMaxIdleSeconds")));
        return Map.copyOf(mechanisms);
    }

    private static Map<String, Predicate<JavaAccess<?>>> wholeMapMechanisms() {
        Map<String, Predicate<JavaAccess<?>>> mechanisms = new LinkedHashMap<>();
        named(mechanisms, "listing what the map holds", "keySet", "values", "entrySet", "localKeySet");
        named(mechanisms, "measuring the whole map", "size", "isEmpty");
        named(mechanisms, "writing or removing across keys", "putAll", "removeAll",
                "clear", "evictAll");
        named(mechanisms, "reading across keys", "loadAll");
        named(mechanisms, "running over more than one entry", "executeOnEntries",
                "aggregate", "project", "forEach");
        return Map.copyOf(mechanisms);
    }

    private static void named(Map<String, Predicate<JavaAccess<?>>> mechanisms, String group, String... calls) {
        Set<String> names = Set.of(calls);
        for (String call : calls) {
            mechanisms.put(group + " (" + call + ")",
                    access -> onMap(access) && names.contains(access.getName())
                            && access.getName().equals(call));
        }
    }

    /**
     * A call on a state map, made on the map itself or on the view of it that waits out the cluster refusing
     * an operation. The view reaches the same map one operation at a time, so it answers to every ban here.
     */
    private static boolean onMap(JavaAccess<?> access) {
        return targets(access, IMap.class) || targets(access, ProtectedMap.class);
    }

    private static boolean targets(JavaAccess<?> access, Class<?> owner) {
        return access.getTargetOwner().getName().equals(owner.getName());
    }

    /**
     * Every access made from within {@code fromPackage} that the mechanism matches, named by where it was
     * made. The class allowed to declare what a state map is is left out: it names expiry in order to turn
     * it off, and what it sets is pinned where that declaration is read back.
     */
    private static List<String> accesses(JavaClasses classes, Predicate<JavaAccess<?>> detects,
            String fromPackage) {
        return classes.stream()
                .flatMap(type -> type.getAccessesFromSelf().stream())
                .filter(access -> access.getOriginOwner().getName().startsWith(fromPackage))
                .filter(access -> !access.getOriginOwner().getName().equals(DECLARES_WHAT_A_STATE_MAP_IS))
                .filter(detects)
                .map(access -> access.getOriginOwner().getName() + " -> " + access.getTarget().getFullName())
                .toList();
    }

    /**
     * Uses every banned mechanism, so the detectors above are checked against real bytecode rather than
     * against a name that may no longer exist. Never called: it exists to be read by the importer.
     */
    @SuppressWarnings("unused")
    private static final class AVertexThatOversteps {

        private static void writesThatExpire(IMap<Object, Object> map) {
            map.put("k", "v", 1, TimeUnit.MINUTES);
            map.set("k", "v", 1, TimeUnit.MINUTES);
            map.putIfAbsent("k", "v", 1, TimeUnit.MINUTES);
            map.putTransient("k", "v", 1, TimeUnit.MINUTES);
            map.setTtl("k", 1, TimeUnit.MINUTES);
        }

        private static MapConfig aMapThatExpires() {
            return new MapConfig("expiring").setTimeToLiveSeconds(60).setMaxIdleSeconds(60);
        }

        private static void putsStateAcrossTheMap(IMap<Object, Object> map) {
            map.put("k", "v");
            map.set("k", "v");
            map.putAsync("k", "v");
            map.setAsync("k", "v");
            map.putIfAbsent("k", "v");
            map.putTransient("k", "v", 1, TimeUnit.MINUTES);
            map.replace("k", "v");
        }

        private static void indexesTheMap(IMap<Object, Object> map) {
            map.addIndex(new IndexConfig(IndexType.HASH, "field"));
        }

        private static MapConfig aMapThatCarriesAnIndex() {
            return new MapConfig("indexed")
                    .addIndexConfig(new IndexConfig(IndexType.HASH, "field"))
                    .setIndexConfigs(List.of(new IndexConfig(IndexType.HASH, "field")));
        }

        private static void spansTheMap(IMap<Object, Object> map) {
            map.keySet();
            map.values();
            map.entrySet();
            map.localKeySet();
            map.size();
            map.isEmpty();
            map.putAll(Map.of());
            map.setAll(Map.of());
            map.removeAll(entry -> true);
            map.clear();
            map.evictAll();
            map.getAll(Set.of());
            map.loadAll(true);
            map.executeOnEntries(entry -> null);
            map.executeOnKeys(Set.of(), entry -> null);
            map.aggregate(null);
            map.project(null);
            map.forEach((key, value) -> { });
        }
    }
}
