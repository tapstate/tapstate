package io.tapstate.e2e;

import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.testsupport.DockerGate;

import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A stop that was asked to clear takes the assembly state with it, and leaves the target alone.
 *
 * <p>The neighbouring case says what a clearing stop does to the chain's own record and to the counters,
 * and says the rows already written are not its to take. It cannot say anything about the third kind of
 * state a pipeline holds, because the pipeline it drives has no step that holds any: assembly state is
 * what a nest keeps between changes. Native clearing retires the original scope and prepares an empty
 * successor; retired payload bytes can remain until their separate cleanup. This case therefore checks
 * the completed successor and the original scope's retirement, rather than treating all historical
 * payload rows as current assembly state.
 *
 * <p>Both directions are asserted, and the first is not ceremony. Assembly state is created lazily -- a
 * pipeline that never assembled anything holds none -- so "it is gone afterwards" is satisfied by a run
 * that never had any, on every implementation including one that clears nothing at all. The case waits
 * until the assembled document has reached the target and the state is visibly there before it stops.
 *
 * <p>And the target is read at the end for the same reason it is next door: a clear that reached into
 * the user's own database would satisfy every other assertion here.
 *
 * <p>The assembled documents are read from the collection named after the root table, not after the
 * step. What a nest is called is a name inside the pipeline; where its documents land is decided by the
 * model the sink resolved, which is the root's. Written down because the other reading costs an hour:
 * polling the step's name finds nothing, forever, and looks exactly like a pipeline that never
 * assembled.
 *
 * <p>Gated on Docker and on a directory of real connector jars
 * ({@code -Dtapstate.e2e.connectors-dir}); the real-process tier additionally needs the app module
 * packaged. Run it with:
 *
 * <pre>
 *   mvn -pl e2e -am verify -Dapi.version=1.44 \
 *     -Dtapstate.e2e.connectors-dir=/path/to/connectors \
 *     -Dit.test=AStopThatClearsTakesTheAssemblyStateWithItIT -Dtest=NoSuchUnitTestOnPurpose
 * </pre>
 */
class AStopThatClearsTakesTheAssemblyStateWithItIT {

    private static final Duration TIMEOUT = Duration.ofSeconds(120);

    private static final String PARENT_TABLE = "orders";
    private static final String CHILD_TABLE = "order_items";
    private static final String VIEW = "order_doc";
    private static final String ROOT_SOURCE = "src_orders";
    private static final String CHILD_SOURCE = "src_items";
    private static final String TARGET_ID = "tgt_mongo";

    /** The one collection the shared state store keeps every pipeline\u0027s assembly state in. */
    private static final String ASSEMBLY_STATE = io.tapstate.adapters.mongostore.SystemCollections.CACHE_NEST_STATE.collectionName();

    private static final int ROOTS = 2;
    private static final int CHILDREN_PER_ROOT = 2;

    /** The child added after the restart, under a root the run before it had already assembled. */
    private static final int LATE_CHILD_ID = 99;
    private static final String LATE_CHILD_SKU = "sku-after-the-stop";

    @BeforeAll
    static void requireDockerAndRealConnectors() {
        DockerGate.require();
        RealConnectorGate.require("mysql", "mongodb");
    }

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void aClearingStopEmptiesTheAssemblyStateAndLeavesTheTarget(Tiers tier) throws Exception {
        String suffix = "nest_purge_" + tier.name().toLowerCase(Locale.ROOT);
        Map<String, Object> source = SharedMySql.settings(suffix + "_src");
        seed(source);

        String targetUri = SharedMongo.replicaSetUrl(suffix + "_tgt");
        EndpointAddress target = EndpointAddress.uri(targetUri);

        try (PreparedNativeStore storage = PreparedNativeStore.create(); MongoEndpoints mongo = new MongoEndpoints();
                ServerHandle server = tier.launch(storage)) {
            String assemblyStateUri = storage.cacheUri();

            ControlPlane control = start(server, storage, suffix, source, targetUri);

            // Assembled and delivered: only then does this pipeline hold any assembly state at all.
            Await.until("the assembled documents to reach the target", TIMEOUT,
                    () -> mongo.count(target, PARENT_TABLE) == ROOTS,
                    () -> "%d of %d documents in %s".formatted(mongo.count(target, PARENT_TABLE), ROOTS, PARENT_TABLE));

            // The state is there before it is taken away. Without this, the assertion after the stop is
            // satisfied by a pipeline that never held any -- which is every implementation.
            Await.until("the assembly state of %s to be there before it is cleared".formatted(suffix),
                    TIMEOUT,
                    () -> !heldBy(mongo, assemblyStateUri, suffix).isEmpty(),
                    () -> "the shared state store held " + mongo.collections(assemblyStateUri)
                            + " with " + heldBy(mongo, assemblyStateUri, suffix).size() + " of this run\u0027s");
            long documentsBeforeTheStop = mongo.count(target, PARENT_TABLE);
            PipelineIntentScope original = NativePipelineScopes.current(storage, suffix);
            assertThat(heldBy(mongo, assemblyStateUri, original)).isNotEmpty();

            control.stop(suffix, true);
            PipelineIntentScope successor = NativePipelineScopes.awaitCleared(control, storage, original, TIMEOUT);

            assertThat(heldBy(mongo, assemblyStateUri, successor))
                    .as("the completed successor has no assembly state from the original run")
                    .isEmpty();
            Document retirement = mongo.documents(EndpointAddress.uri(assemblyStateUri),
                            SystemCollections.CACHE_OPERATOR_CLEANUP.collectionName()).stream()
                    .filter(row -> NativePipelineScopes.document(original).equals(row.get("_id")))
                    .map(row -> row.get("retirement", Document.class)).findFirst().orElseThrow();
            assertThat(retirement).containsEntry("phase", "RETIRED").containsEntry("targetScope", NativePipelineScopes.document(successor));
            assertThat(mongo.count(target, PARENT_TABLE))
                    .as("the documents already written to the user's own database, which a stop does not "
                            + "reach however much of the product's own state it is asked to take")
                    .isEqualTo(documentsBeforeTheStop);
        }
    }


    /**
     * A stop that was asked to keep leaves the assembly state alone, and the run that follows it assembles
     * as though nothing had happened.
     *
     * <p>The mirror of the case above, and it needs the other half of the claim to mean anything. That the
     * entries are still in the store after a keeping stop is checkable and is checked -- but on its own it
     * says only that something was left behind, not that what was left is usable. A run that kept the
     * bytes and could no longer read them would pass that and lose data silently.
     *
     * <p>Measured while witnessing this: the stop notes a teardown and then acts on the note, and only the
     * second of those decides anything. Making the note unconditional leaves both cases here green -- the
     * note is written and nothing reads it on a keeping stop. Making the act unconditional as well reddens
     * this case on both tiers and leaves the clearing one alone. The two guards are not a repetition.
     *
     * <p>So the reading is taken on the target. After the restart a new child is written under a root the
     * earlier run had already assembled, and the document that root became has to gain it. That is what a
     * run which never stopped would have done. An implementation that let the assembly state go has no
     * root to attach the child to: the change arrives, nothing is assembled from it, and every other face
     * is silent about the document that never grew.
     */
    @ParameterizedTest
    @EnumSource(Tiers.class)
    void aKeepingStopLeavesTheAssemblyStateUsableByTheRunAfterIt(Tiers tier) throws Exception {
        String suffix = "nest_keep_" + tier.name().toLowerCase(Locale.ROOT);
        Map<String, Object> source = SharedMySql.settings(suffix + "_src");
        seed(source);

        String targetUri = SharedMongo.replicaSetUrl(suffix + "_tgt");
        EndpointAddress target = EndpointAddress.uri(targetUri);

        try (PreparedNativeStore storage = PreparedNativeStore.create(); MongoEndpoints mongo = new MongoEndpoints();
                ServerHandle server = tier.launch(storage)) {
            String assemblyStateUri = storage.cacheUri();

            ControlPlane control = start(server, storage, suffix, source, targetUri);

            Await.until("the assembled documents to reach the target", TIMEOUT,
                    () -> mongo.count(target, PARENT_TABLE) == ROOTS,
                    () -> "%d of %d documents in %s"
                            .formatted(mongo.count(target, PARENT_TABLE), ROOTS, PARENT_TABLE));
            Await.until("the assembly state of %s to be there before the stop".formatted(suffix), TIMEOUT,
                    () -> !heldBy(mongo, assemblyStateUri, suffix).isEmpty(),
                    () -> "the shared state store held " + mongo.collections(assemblyStateUri));

            var originalScope = NativePipelineScopes.current(storage, suffix);
            control.stop(suffix, false);
            awaitState(control, suffix, PipelineState.STOPPED);
            assertThat(NativePipelineScopes.current(storage, suffix))
                    .as("a retaining stop preserves the original assembly and checkpoint scope")
                    .isEqualTo(originalScope);

            assertThat(heldBy(mongo, assemblyStateUri, suffix))
                    .as("the assembly state this pipeline held, after a stop that was asked to keep -- the "
                            + "half that is checkable here, and not on its own the claim")
                    .isNotEmpty();

            control.lifecycle(suffix, LifecycleVerb.START);
            awaitState(control, suffix, PipelineState.RUNNING);
            assertThat(NativePipelineScopes.current(storage, suffix))
                    .as("the restart resumes the retained assembly and checkpoint scope")
                    .isEqualTo(originalScope);

            // The claim. A child added under a root the earlier run assembled has to reach that root's
            // document, which only a run that can still read what it kept is able to do.
            addChild(source, LATE_CHILD_ID, 1, LATE_CHILD_SKU);
            Await.until("the late child to be assembled into the root the earlier run had built", TIMEOUT,
                    () -> assembled(mongo, target).stream()
                            .anyMatch(document -> document.contains(LATE_CHILD_SKU)),
                    () -> "the target held " + assembled(mongo, target));
        }
    }

    /** Everything the target's documents say, as text -- what a reader would see rather than a field. */
    private static List<String> assembled(MongoEndpoints mongo, EndpointAddress target) {
        return mongo.documents(target, PARENT_TABLE).stream().map(String::valueOf).toList();
    }

    private static void addChild(Map<String, Object> settings, int id, int rootId, String sku)
            throws Exception {
        try (Connection connection = SharedMySql.connect(settings);
                Statement statement = connection.createStatement()) {
            statement.execute("INSERT INTO " + CHILD_TABLE + " (id, order_id, sku) VALUES ("
                    + id + ", " + rootId + ", '" + sku + "')");
        }
    }
    /**
     * What the shared state store holds for this pipeline.
     *
     * <p>The store keeps every pipeline's assembly state in one collection, keyed within it rather than
     * split by collection. This raw inventory is used before stopping and for retained-state checks;
     * a completed clear is checked separately against its exact successor scope and retirement receipt.
     *
     * <p>Matched on the pipeline's id appearing anywhere in the entry rather than on a key this case
     * composes: how a namespace is built from the pipeline and the step is the product's affair, and what
     * this needs to know is which entries are this run's. Every case here takes an id of its own, so the
     * match cannot collect a neighbour's.
     */
    private static List<String> heldBy(MongoEndpoints mongo, String stateUri, String pipelineId) {
        return mongo.documents(EndpointAddress.uri(stateUri), ASSEMBLY_STATE).stream()
                .map(String::valueOf)
                .filter(entry -> entry.contains(pipelineId))
                .toList();
    }

    private static List<String> heldBy(MongoEndpoints mongo, String stateUri, PipelineIntentScope expected) {
        return mongo.documents(EndpointAddress.uri(stateUri), ASSEMBLY_STATE).stream()
                .filter(row -> row.get("_id") instanceof Document id
                        && id.get("placement") instanceof Document placement
                        && NativePipelineScopes.document(expected).equals(placement.get("scope")))
                .map(String::valueOf).toList();
    }

    /** Everything up to and including the start. */
    private static ControlPlane start(
            ServerHandle server, PreparedNativeStore storage, String pipelineId, Map<String, Object> source, String targetUri) {
        ControlPlane control = new ControlPlane(server.baseUrl());
        storage.loginAndAwaitBusiness(control);
        control.registerConnector("mysql", ConnectorJars.bytesFor("mysql"));
        control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));

        Map<String, String> resources = new LinkedHashMap<>();
        resources.put(ROOT_SOURCE + ".tap.yml", sourceYaml(ROOT_SOURCE, PARENT_TABLE, source));
        resources.put(CHILD_SOURCE + ".tap.yml", sourceYaml(CHILD_SOURCE, CHILD_TABLE, source));
        resources.put(TARGET_ID + ".tap.yml", targetYaml(targetUri));
        resources.put("pipeline.tap.yml", pipelineYaml(pipelineId));
        control.apply(resources);
        // Both models are discovered: the parent's resolves the collection the sink writes, and the
        // child's is where an embedded element's own key comes from.
        control.discoverSchema(ROOT_SOURCE, "mysql", source);
        control.discoverSchema(CHILD_SOURCE, "mysql", source);
        control.lifecycle(pipelineId, LifecycleVerb.START);
        return control;
    }

    private static String pipelineYaml(String pipelineId) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: [ %s, %s ]
                settings: { read_mode: snapshot_and_cdc }
                transforms:
                  - id: %s
                    type: nest
                    from: { o: %s, i: %s }
                    root:
                      from: o
                      key: [ id ]
                      embed:
                        - { from: i, on: { order_id: id }, as: array, path: items, arrayKey: [ id ] }
                serve:
                  from: %s
                  sync:
                    - source: %s
                """
                .formatted(pipelineId, ROOT_SOURCE, CHILD_SOURCE, VIEW, PARENT_TABLE, CHILD_TABLE,
                        VIEW, TARGET_ID);
    }

    private static String sourceYaml(String id, String table, Map<String, Object> config) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: mysql
                config: { host: %s, port: %s, database: %s, username: %s, password: %s }
                mode: cdc
                tables: [ %s ]
                """
                .formatted(
                        id,
                        config.get("host"),
                        config.get("port"),
                        config.get("database"),
                        config.get("username"),
                        config.get("password"),
                        table);
    }

    private static String targetYaml(String targetUri) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: mongodb
                config: { uri: "%s" }
                """
                .formatted(TARGET_ID, targetUri);
    }

    /** Roots with their children, written by a client of the database rather than through the product. */
    private static void seed(Map<String, Object> settings) throws Exception {
        try (Connection connection = SharedMySql.connect(settings);
                Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + CHILD_TABLE);
            statement.execute("DROP TABLE IF EXISTS " + PARENT_TABLE);
            statement.execute("CREATE TABLE " + PARENT_TABLE + " (id INT PRIMARY KEY, name VARCHAR(64))");
            statement.execute("CREATE TABLE " + CHILD_TABLE
                    + " (id INT PRIMARY KEY, order_id INT, sku VARCHAR(64))");
            for (int root = 1; root <= ROOTS; root++) {
                statement.execute("INSERT INTO " + PARENT_TABLE + " (id, name) VALUES ("
                        + root + ", 'order-" + root + "')");
                for (int child = 1; child <= CHILDREN_PER_ROOT; child++) {
                    int childId = (root - 1) * CHILDREN_PER_ROOT + child;
                    statement.execute("INSERT INTO " + CHILD_TABLE + " (id, order_id, sku) VALUES ("
                            + childId + ", " + root + ", 'sku-" + childId + "')");
                }
            }
        }
    }

    private static void awaitState(ControlPlane control, String pipelineId, PipelineState expected) {
        Await.until("%s to reach %s".formatted(pipelineId, expected), TIMEOUT,
                () -> control.state(pipelineId).filter(expected::equals).isPresent(),
                () -> String.valueOf(control.state(pipelineId)));
    }
}
