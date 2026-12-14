package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.spi.store.SrsConsumerId;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.testsupport.DockerGate;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * A new CDC-only consumer chooses its own ring cursor without replacing the shared source checkpoint.
 *
 * <p>Clearing the only consumer retires its original membership and cursor while preserving the Mongo
 * capture's shared checkpoint. A new ring-latest consumer can receive the source backlog appended after
 * its cursor was chosen. Keeping a consumer also retains its private progress: the newcomer carries a
 * row written while the owner was stopped, but excludes an older row behind the observed checkpoint.
 * The original retained consumer must then resume and deliver its own stopped-period change.
 *
 * <p>The two sources deliberately have different artifact ids and table selections but identical physical
 * Mongo coordinates. Mining-chain identity excludes the table subset, so they meet in the one persisted
 * chain whose source-qualified consumer progress is under test. The observed real connector places the
 * writes on known sides of stream teardown and startup; the result is read independently from the target.
 */
class ACdcOnlyPipelineDoesNotBorrowAnotherPipelinesSnapshotSeamIT {

    private enum CaptureCase { RETAINED_CONSUMER, CLEARED_CONSUMER, FRESH_CAPTURE_AFTER_CLEAR }

    private static final Duration TIMEOUT = Duration.ofSeconds(90);
    private static final String FIRST_SOURCE = "seam_owner_source";
    private static final String SECOND_SOURCE = "cdc_only_source";
    private static final String FIRST_TARGET = "seam_owner_target";
    private static final String SECOND_TARGET = "cdc_only_target";
    private static final String FIRST_PIPELINE = "seam_owner_pipeline";
    private static final String SECOND_PIPELINE = "cdc_only_pipeline";
    private static final String FIRST_COLLECTION = "seam_owner_orders";
    private static final String SECOND_COLLECTION = "cdc_only_orders";
    // The observer has its own implementation identity, so source-model comparison stays strict.
    // Keep marker widths fixed while this case tests the capture boundaries.
    private static final String SNAPSHOT_ROW = fixedWidthMarker("snapshot-row");
    private static final String PASSED_BY_THE_CHAIN = fixedWidthMarker("written-before-the-chain-moved-on");
    private static final String MOVES_THE_CHAIN_ON = fixedWidthMarker("moves-the-chain-on");
    private static final String WHILE_STOPPED = fixedWidthMarker("written-while-the-seam-owner-was-stopped");
    private static final String BEFORE_START = fixedWidthMarker("written-before-cdc-only-start");
    private static final String AFTER_START = fixedWidthMarker("written-after-cdc-only-start");

    @BeforeAll
    static void requireDockerAndTheRealConnector() {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
    }

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void clearingAPipelineConsumerKeepsTheSharedCheckpointForANewCdcOnlyConsumer(
            Tiers tier, @TempDir Path temporary) throws Exception {
        run(tier, temporary, CaptureCase.CLEARED_CONSUMER);
    }

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void theNewCaptureAfterClearingStartsAtItsOwnPresent(Tiers tier, @TempDir Path temporary) throws Exception {
        run(tier, temporary, CaptureCase.FRESH_CAPTURE_AFTER_CLEAR);
    }

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void aCdcOnlyPipelineOnAHeldSourceCarriesOnFromTheCheckpointAndNotTheSeam(
            Tiers tier, @TempDir Path temporary) throws Exception {
        run(tier, temporary, CaptureCase.RETAINED_CONSUMER);
    }

    private static void run(Tiers tier, Path temporary, CaptureCase scenario) throws Exception {
        boolean clearState = scenario != CaptureCase.RETAINED_CONSUMER;
        boolean freshCapture = scenario == CaptureCase.FRESH_CAPTURE_AFTER_CLEAR;
        String suffix = scenario.name().toLowerCase(Locale.ROOT) + "_" + tier.name().toLowerCase(Locale.ROOT);
        String sourceDatabase = "cdc_own_start_source_" + suffix;
        String sourceUri = SharedMongo.replicaSetUrl(sourceDatabase);
        String targetUri = SharedMongo.replicaSetUrl("cdc_own_start_target_" + suffix);
        Path witness = temporary.resolve("mongo-writes");
        Path tail = temporary.resolve("mongo-writes.tail");
        byte[] connector = ObservedMongoConnectorJar.build(ConnectorJars.bytesFor("mongodb"), witness);

        try (PreparedNativeStore storage = PreparedNativeStore.create(); MongoClient source = MongoClients.create(sourceUri);
                MongoEndpoints mongo = new MongoEndpoints();
                ServerHandle server = tier.launch(storage);
                StoreDocuments documents = StoreDocuments.nativeSrsAt(storage.cacheUri())) {
            seed(source, sourceDatabase, FIRST_COLLECTION, SNAPSHOT_ROW);
            ControlPlane control = connected(server, storage, connector);

            control.apply(workspace(
                    FIRST_SOURCE, FIRST_TARGET, FIRST_PIPELINE, FIRST_COLLECTION,
                    "snapshot_and_cdc", sourceUri, targetUri));
            control.discoverSchema(
                    FIRST_SOURCE, "mongodb", Map.of("uri", sourceUri, "database", sourceDatabase));
            control.lifecycle(FIRST_PIPELINE, LifecycleVerb.START);

            EndpointAddress target = EndpointAddress.uri(targetUri);
            Await.until("the seam-owning pipeline to land its snapshot", TIMEOUT,
                    () -> names(mongo, target, FIRST_COLLECTION).contains(SNAPSHOT_ROW),
                    () -> names(mongo, target, FIRST_COLLECTION).toString());
            Await.until("the seam-owning pipeline's tail to open", TIMEOUT,
                    () -> tailLines(tail).size() == 1 && tailLines(tail).getFirst().startsWith("START "),
                    () -> tailLines(tail).toString());

            String chain = Await.answered("the seam owner's source-qualified mining chain", TIMEOUT, () -> {
                List<String> candidates = documents.miningChainIds().stream()
                        .filter(id -> ownerConsumer(documents, id) != null).toList();
                return candidates.size() == 1 ? Optional.of(candidates.getFirst()) : Optional.empty();
            });
            if (!clearState) {
                seed(source, sourceDatabase, SECOND_COLLECTION, PASSED_BY_THE_CHAIN);
                Checkpoint beforeChange = Await.answered("the durable capture checkpoint before the owner's change",
                        TIMEOUT, () -> checkpoint(documents.chain(chain)));
                insert(source, sourceDatabase, FIRST_COLLECTION, 2, MOVES_THE_CHAIN_ON);
                Await.until("the seam owner to land its change after the older newcomer row", TIMEOUT,
                        () -> names(mongo, target, FIRST_COLLECTION).contains(MOVES_THE_CHAIN_ON),
                        () -> names(mongo, target, FIRST_COLLECTION).toString());
                Await.until("the seam owner's source-qualified table confirmation", TIMEOUT,
                        () -> hasOwnedCdcConfirmation(documents, chain),
                        () -> String.valueOf(ownerConsumer(documents, chain)));
                // Compare this capture's batch checkpoints, not the table confirmation's ring sequence.
                // The confirmed change can itself advance the checkpoint; no later heartbeat is required.
                Await.until("the delivered owner's change to have an advanced capture checkpoint", TIMEOUT,
                        () -> checkpoint(documents.chain(chain))
                                .filter(next -> next.epoch() == beforeChange.epoch()
                                        && next.sequence() > beforeChange.sequence()).isPresent(),
                        () -> String.valueOf(documents.chain(chain)));
            }

            var originalScope = NativePipelineScopes.current(storage, FIRST_PIPELINE);
            control.stop(FIRST_PIPELINE, clearState);
            awaitState(control, FIRST_PIPELINE, PipelineState.STOPPED);
            Await.until("the seam-owning pipeline's tail to return", TIMEOUT,
                    () -> tailLines(tail).size() == 2 && tailLines(tail).getLast().equals("END"),
                    () -> tailLines(tail).toString());

            long beforeStartSecond = 0;
            if (clearState) {
                NativePipelineScopes.awaitCleared(control, storage, originalScope, TIMEOUT);
                String originalConsumer = SrsConsumerId.of(FIRST_PIPELINE, FIRST_SOURCE).value();
                Await.until("clearing the sole consumer to retire its original membership and cursor", TIMEOUT,
                        () -> {
                            Document membership = documents.consumerMembership(chain, originalConsumer);
                            Document root = documents.chain(chain);
                            return (membership == null || Boolean.TRUE.equals(membership.getBoolean("detached")))
                                    && documents.consumerOffset(chain, originalConsumer) == null
                                    && (root == null || root.get("consumerCount", Number.class).longValue() == 0L);
                        },
                        () -> "membership=" + documents.consumerMembership(chain, originalConsumer)
                                + ", cursor=" + documents.consumerOffset(chain, originalConsumer)
                                + ", chain=" + documents.chain(chain));
                beforeStartSecond = seed(source, sourceDatabase, SECOND_COLLECTION, BEFORE_START);
            } else {
                assertThat(documents.chain(chain)).as("keeping state retains the shared checkpoint").isNotNull();
                assertThat(ownerConsumer(documents, chain)).as("keeping state retains the source's own consumer")
                        .isNotNull();
                insert(source, sourceDatabase, SECOND_COLLECTION, 2, BEFORE_START);
                insert(source, sourceDatabase, FIRST_COLLECTION, 3, WHILE_STOPPED);
            }
            var newcomer = workspace(
                    SECOND_SOURCE, SECOND_TARGET, SECOND_PIPELINE, SECOND_COLLECTION,
                    "cdc_only", sourceUri, targetUri);
            if (freshCapture) {
                // Clearing retires private state. A new key asks for a fresh capture on the same database.
                newcomer.compute(SECOND_SOURCE + ".tap.yml", (file, yaml) -> yaml + "srs: { key: fresh_after_clear }\n");
            }
            control.apply(newcomer);
            control.discoverSchema(
                    SECOND_SOURCE, "mongodb", Map.of("uri", sourceUri, "database", sourceDatabase));
            long preStartSourceSecond = beforeStartSecond;
            if (freshCapture) {
                // This connector uses whole seconds. Put the pre-start write strictly before that boundary.
                Await.until("the present request to be in a later second than the source write", TIMEOUT,
                        () -> Instant.now().getEpochSecond() > preStartSourceSecond,
                        () -> "source second=" + preStartSourceSecond);
                Files.writeString(witness.resolveSibling(witness.getFileName() + ".observe-start-second"), "");
            }
            Path hold = witness.resolveSibling(witness.getFileName() + ".hold-tail");
            Files.writeString(hold, "");
            try {
                control.lifecycle(SECOND_PIPELINE, LifecycleVerb.START);
                awaitState(control, SECOND_PIPELINE, PipelineState.RUNNING);
                Await.until("the CDC-only pipeline's tail to open", TIMEOUT,
                        () -> tailLines(tail).size() == 3 && tailLines(tail).getLast().startsWith("START "),
                        () -> tailLines(tail).toString());

                var newcomerScope = NativePipelineScopes.current(storage, SECOND_PIPELINE);
                String newcomerChain = Await.answered("the newcomer's own cursor before source replay", TIMEOUT,
                        () -> documents.miningChainIds().stream()
                                .filter(id -> hasInitialCursor(documents, id, newcomerScope)).findFirst());
                if (freshCapture) {
                    assertThat(newcomerChain).isNotEqualTo(chain);
                    assertThat(Long.parseLong(tailLines(tail).getLast().substring("START ".length())))
                            .as("the real connector reads from a source second after the pre-start insert")
                            .isGreaterThan(preStartSourceSecond);
                } else {
                    assertThat(newcomerChain).isEqualTo(chain);
                }
            } finally {
                Files.deleteIfExists(hold);
            }
            insert(source, sourceDatabase, SECOND_COLLECTION, clearState ? 2 : 3, AFTER_START);
            Await.until("the change written after the CDC-only start to reach the target", TIMEOUT,
                    () -> names(mongo, target, SECOND_COLLECTION).contains(AFTER_START),
                    () -> "rows=" + names(mongo, target, SECOND_COLLECTION)
                            + ", state=" + control.state(SECOND_PIPELINE)
                            + ", logs=" + control.logs(SECOND_PIPELINE));

            if (freshCapture) {
                assertThat(names(mongo, target, SECOND_COLLECTION)).containsExactly(AFTER_START);
            } else if (clearState) {
                assertThat(names(mongo, target, SECOND_COLLECTION))
                        .as("clearing private consumer state preserves the shared capture's source checkpoint")
                        .containsExactly(AFTER_START, BEFORE_START);
            } else {
                assertThat(names(mongo, target, SECOND_COLLECTION))
                        .as("the held chain replays from its checkpoint, past the older snapshot-seam row")
                        .containsExactly(AFTER_START, BEFORE_START);
                control.lifecycle(FIRST_PIPELINE, LifecycleVerb.START);
                awaitState(control, FIRST_PIPELINE, PipelineState.RUNNING);
                Await.until("the retained consumer to deliver its stopped-period change", TIMEOUT,
                        () -> names(mongo, target, FIRST_COLLECTION).contains(WHILE_STOPPED),
                        () -> "rows=" + names(mongo, target, FIRST_COLLECTION)
                                + ", state=" + control.state(FIRST_PIPELINE)
                                + ", logs=" + control.logs(FIRST_PIPELINE));
                assertThat(names(mongo, target, FIRST_COLLECTION))
                        .containsExactly(MOVES_THE_CHAIN_ON, SNAPSHOT_ROW, WHILE_STOPPED);
                assertThat(control.errorCount(FIRST_PIPELINE)).contains(0L);
            }
            assertThat(control.errorCount(SECOND_PIPELINE)).contains(0L);
        }
    }

    private static String fixedWidthMarker(String role) {
        return "%-80s".formatted(role);
    }

    private record Checkpoint(String token, long epoch, long sequence) { }

    private static Optional<Checkpoint> checkpoint(Document chain) {
        Document checkpoint = chain == null ? null : chain.get("checkpoint", Document.class);
        if (checkpoint == null || !(checkpoint.get("token") instanceof String token) || token.isBlank()
                || !(checkpoint.get("epoch") instanceof Number epoch) || epoch.longValue() < 1L
                || !(chain.get("epoch") instanceof Number active) || active.longValue() != epoch.longValue()
                || !(checkpoint.get("sequence") instanceof Number sequence)) {
            return Optional.empty();
        }
        return Optional.of(new Checkpoint(token, epoch.longValue(), sequence.longValue()));
    }

    private static Document ownerConsumer(StoreDocuments documents, String chain) {
        String id = SrsConsumerId.of(FIRST_PIPELINE, FIRST_SOURCE).value();
        Document consumer = documents.consumerOffset(chain, id);
        Document membership = documents.consumerMembership(chain, id);
        if (consumer == null || membership == null || !FIRST_PIPELINE.equals(membership.getString("pipelineId"))
                || !FIRST_SOURCE.equals(membership.getString("sourceId"))) {
            return null;
        }
        return consumer;
    }

    private static boolean hasInitialCursor(StoreDocuments documents, String chain, PipelineIntentScope scope) {
        String id = SrsConsumerId.of(SECOND_PIPELINE, SECOND_SOURCE).value();
        Document membership = documents.consumerMembership(chain, id);
        Document cursor = documents.consumerOffset(chain, id);
        var key = new Document("cacheIncarnation", scope.cacheIncarnation()).append("chain", chain).append("consumer", id);
        if (membership == null || cursor == null || !key.equals(membership.get("_id")) || !key.equals(cursor.get("_id"))
                || !SECOND_PIPELINE.equals(membership.getString("pipelineId"))
                || !SECOND_SOURCE.equals(membership.getString("sourceId"))
                || !Boolean.FALSE.equals(membership.getBoolean("detached"))
                || !Long.valueOf(scope.stateGeneration()).equals(membership.get("stateGeneration"))
                || !Long.valueOf(scope.stateGeneration()).equals(cursor.get("stateGeneration"))
                || !(membership.get("revision") instanceof Long revision) || revision < 1
                || !revision.equals(cursor.get("membershipRevision"))) return false;
        var starts = cursor.getList("ringDoneThrough", Document.class);
        return starts != null && starts.size() == 1 && SECOND_COLLECTION.equals(starts.getFirst().getString("table"))
                && starts.getFirst().get("sequence") instanceof Long sequence && sequence >= -1;
    }

    private static boolean hasOwnedCdcConfirmation(StoreDocuments documents, String chain) {
        Document consumer = ownerConsumer(documents, chain);
        if (consumer == null) return false;
        var tables = consumer.get("progress", Document.class).getList("sinkAckedByTable", Document.class);
        return tables.stream().filter(table -> FIRST_COLLECTION.equals(table.getString("table")))
                .map(table -> table.get("position", Document.class)).anyMatch(confirmed -> confirmed != null
                        && confirmed.get("epoch") instanceof Number epoch && epoch.longValue() > 0L
                        && confirmed.get("sequence") instanceof Number sequence && sequence.longValue() >= 0L
                        && confirmed.get("token") instanceof String token && !token.isBlank());
    }

    private static ControlPlane connected(ServerHandle server, PreparedNativeStore storage, byte[] connector) {
        ControlPlane control = new ControlPlane(server.baseUrl());
        storage.loginAndAwaitBusiness(control);
        control.registerConnector("mongodb", connector);
        return control;
    }

    private static Map<String, String> workspace(
            String sourceId,
            String targetId,
            String pipelineId,
            String collection,
            String readMode,
            String sourceUri,
            String targetUri) {
        Map<String, String> resources = new LinkedHashMap<>();
        resources.put(sourceId + ".tap.yml", sourceYaml(sourceId, collection, sourceUri));
        resources.put(targetId + ".tap.yml", targetYaml(targetId, targetUri));
        resources.put(pipelineId + ".tap.yml",
                pipelineYaml(pipelineId, sourceId, targetId, collection, readMode));
        return resources;
    }

    private static String sourceYaml(String sourceId, String collection, String sourceUri) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: mongodb
                config: { uri: "%s" }
                mode: cdc
                tables: [ %s ]
                """.formatted(sourceId, sourceUri, collection);
    }

    private static String targetYaml(String targetId, String targetUri) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: mongodb
                config: { uri: "%s" }
                """.formatted(targetId, targetUri);
    }

    // Only real CDC inserts can satisfy the newcomer's backlog assertion; snapshot reads are excluded.
    private static String pipelineYaml(
            String pipelineId, String sourceId, String targetId, String collection, String readMode) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: %s
                settings: { read_mode: %s }
                transforms:
                  - { id: all_rows, from: [%s], type: filter, expr: "%s" }
                serve:
                  from: all_rows
                  sync:
                    - source: %s
                """.formatted(pipelineId, sourceId, readMode, collection,
                        pipelineId.equals(SECOND_PIPELINE) ? "op == 'i'" : "true", targetId);
    }

    private static long seed(
            MongoClient source, String database, String collection, String name) {
        var rows = source.getDatabase(database).getCollection(collection);
        rows.drop();
        try (var session = source.startSession()) {
            rows.insertOne(session, row(1, name));
            return Integer.toUnsignedLong(session.getOperationTime().getTime());
        }
    }

    private static void insert(
            MongoClient source, String database, String collection, int id, String name) {
        source.getDatabase(database).getCollection(collection).insertOne(row(id, name));
    }

    private static Document row(int id, String name) {
        return new Document("_id", id).append("oid", id).append("name", name);
    }

    private static List<String> names(
            MongoEndpoints mongo, EndpointAddress target, String collection) {
        return mongo.documents(target, collection).stream()
                .map(document -> document.getString("name"))
                .sorted()
                .toList();
    }

    private static List<String> tailLines(Path tail) {
        try {
            return Files.exists(tail) ? Files.readAllLines(tail) : List.of();
        } catch (java.io.IOException failure) {
            throw new java.io.UncheckedIOException(failure);
        }
    }

    private static void awaitState(
            ControlPlane control, String pipelineId, PipelineState expected) {
        Await.until(pipelineId + " to reach " + expected, TIMEOUT,
                () -> control.state(pipelineId).filter(expected::equals).isPresent(),
                () -> String.valueOf(control.state(pipelineId)));
    }
}
