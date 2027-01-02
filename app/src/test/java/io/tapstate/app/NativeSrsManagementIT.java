package io.tapstate.app;

import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapstate.adapters.mongostore.CloudReadCommandProbe;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.control.core.Scope;
import io.tapstate.control.core.TokenService;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.runtime.srs.SrsRingbuffer;
import io.tapstate.spi.store.ConnectorArtifactMetadata.Origin;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SrsConsumerId;
import io.tapstate.spi.store.SrsManagementViews;
import io.tapstate.spi.store.SrsReplicaSettingsStore;
import io.tapstate.testsupport.RequiresDocker;
import org.awaitility.core.ConditionTimeoutException;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.MediaType;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientResponseException;
import org.springframework.web.filter.OncePerRequestFilter;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.*;
import static org.awaitility.Awaitility.await;

@RequiresDocker
class NativeSrsManagementIT {
    @Container
    private static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
            .withCommand("--replSet", "docker-rs", "--bind_ip_all", "--wiredTigerCacheSizeGB", "0.25");

    private static final Duration BOUND = Duration.ofSeconds(60);
    private static final String CONNECTOR_SHA256 = "7fbdbf1ef2965053c9c5e6d28c0c21c3aa2818938ab758b965cc278d61e0c7b4";
    private static final String TABLE = "orders";
    private static final String OTHER = "items";
    private static final String SOURCE_PATH = "/api/sources/input/srs";
    private static final String PIPELINE = "srs_handoff";
    private static final String SOURCE_PAGE_PROBE = "X-Srs-Test-Source-Page";
    private final AtomicReference<CloudReadCommandProbe.Observation> sourcePageCommands = new AtomicReference<>();

    @TempDir
    Path work;

    @Test
    @Timeout(180)
    void incompatibleAggregateCannotStartAnotherLog() throws Exception {
        withApp("srs_conflict", Set.of(TABLE), fixture -> {
            fixture.source().runCommand(new Document("collMod", TABLE)
                    .append("changeStreamPreAndPostImages", new Document("enabled", true)));
            await().atMost(BOUND).untilAsserted(() ->
                    assertThat(fixture.get(SOURCE_PATH)).containsEntry("logState", "RUNNING"));
            String capture = (String) fixture.get(SOURCE_PATH).get("capture");
            fixture.applyAggregate(true);
            fixture.command("start");
            await().atMost(BOUND).untilAsserted(() -> {
                Map<String, Object> status = fixture.http.get().uri("/api/pipelines/" + PIPELINE + "/status")
                        .header("Accept-Language", "en").retrieve().body(new ParameterizedTypeReference<>() {});
                assertThat(status).containsEntry("state", "FAILED");
                var failure = (Map<?, ?>) status.get("failure");
                assertThat(failure.get("code")).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT.code());
                var params = Map.<String, Object>of("source", "input", "capture", capture, "pipelines", PIPELINE);
                assertThat(failure.get("params")).isEqualTo(params);
                assertThat(failure.toString()).doesNotContain("mongodb://", "mongodb+srv://");
                assertThat((String) failure.get("message")).contains("input", capture, PIPELINE);
                assertThat((String) failure.get("solution")).contains("Source settings", "full reload", "checkpoints");
            });
            assertThat(SystemCollections.SRS_CHAINS.on(fixture.cache).countDocuments()).isOne();
            assertThat(SystemCollections.SRS_CONSUMERS.on(fixture.cache).countDocuments()).isZero();
            assertThat(fixture.get(SOURCE_PATH)).containsEntry("capture", capture).containsEntry("logState", "RUNNING");
            assertThat(fixture.replicaControl(TABLE)).isNull();
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @Timeout(180)
    void repeatedPreImageUsesTheRunningSourceLog(boolean repeat) throws Exception {
        withApp("srs_repeat", Set.of(TABLE), true, Set.of(), fixture -> {
            var source = fixture.source(TABLE);
            var target = fixture.target.getCollection(TABLE);
            var chains = SystemCollections.SRS_CHAINS.on(fixture.cache);
            var events = SystemCollections.SRS_EVENTS.on(fixture.cache);
            var bounds = SystemCollections.SRS_LOG_BOUNDS.on(fixture.cache);
            await().atMost(BOUND).untilAsserted(() ->
                    assertThat(fixture.get(SOURCE_PATH)).containsEntry("logState", "RUNNING"));
            String capture = (String) fixture.get(SOURCE_PATH).get("capture");
            String chain = chains.find(new Document("captureId", capture)).first().getString("_id");
            assertThat(chains.countDocuments()).isOne();
            fixture.applyPipelineDraft("""
                    version: tapstate/v1
                    kind: pipeline
                    id: %s
                    source: [{ id: input, srs: true%s }]
                    settings: { read_mode: snapshot_and_cdc }
                    serve:
                      from: orders
                      sync: [{ source: srs_output, write_mode: upsert, on_full_load: clear }]
                    """.formatted(PIPELINE, repeat ? ", nodeConfig: {preImage: true}" : ""));
            fixture.command("start");
            await().atMost(BOUND).untilAsserted(() ->
                    assertThat(target.find(new Document("_id", 1L)).first()).containsEntry("payload", TABLE));
            source.insertOne(row(2, "inserted"));
            await().atMost(BOUND).untilAsserted(() ->
                    assertThat(target.find(new Document("_id", 2L)).first()).containsEntry("payload", "inserted"));
            source.updateOne(new Document("_id", 2L), new Document("$set", new Document("payload", "updated")));
            await().atMost(BOUND).untilAsserted(() ->
                    assertThat(target.find(new Document("_id", 2L)).first()).containsEntry("payload", "updated"));
            assertThat(chains.countDocuments()).isOne();
            String ring = SrsRingbuffer.ringName(chain, TABLE);
            for (var value : List.of("inserted", "updated")) {
                await().atMost(BOUND).untilAsserted(() -> assertThat(events.countDocuments(
                        new Document("_id.ring", ring).append("after.payload", value))).isOne());
            }
            var member = SystemCollections.SRS_CONSUMERS.on(fixture.cache)
                    .find(new Document("pipelineId", PIPELINE).append("detached", false)).first();
            assertThat(bounds.find().map(row -> row.getString("_id")))
                    .containsExactlyInAnyOrder("srs-log-bounds:" + ring, "srs-log-tail:" + ring);
            assertThat(member.get("_id", Document.class)).containsEntry("chain", chain);
        });
    }

    @Test
    @Timeout(180)
    void anAggregateAndACopyShareOnlyTheSelectedTableAndResumeIndependently() throws Exception {
        withApp("srs_overlap", Set.of(TABLE, OTHER), true, Set.of(), fixture -> {
            // A reader can open orders before the saved Source has added items to its capture.
            var chains = SystemCollections.SRS_CHAINS.on(fixture.cache);
            await().atMost(BOUND).untilAsserted(() -> {
                assertThat(fixture.get(SOURCE_PATH)).containsEntry("logState", "RUNNING");
                assertThat(chains.find().first().getList("servingTables", String.class)).contains(TABLE, OTHER);
            });
            fixture.applyAggregate(true);
            fixture.command("start");
            var totals = fixture.target.getCollection("totals");
            var group = new Document("bucket", "retire");
            await().atMost(BOUND).untilAsserted(() -> assertThat(totals.find(group).first()).isNotNull());
            fixture.post("/api/artifacts:apply", Map.of("resolveStored", true, "drafts", List.of(
                    Map.of("source", "peer.tap.yml", "content", """
                            version: tapstate/v1
                            kind: pipeline
                            id: peer
                            source: [{ id: input, srs: true }]
                            settings: { read_mode: snapshot_and_cdc }
                            serve:
                              from: orders
                              sync: [{ source: srs_output, write_mode: upsert, on_full_load: clear }]
                            """))));
            fixture.post("/api/pipelines/peer:start", Map.of());
            var copy = fixture.target.getCollection(TABLE);
            await().atMost(BOUND).untilAsserted(() -> assertThat(copy.countDocuments()).isOne());
            fixture.command("pause");
            await().atMost(BOUND).untilAsserted(() -> assertThat(fixture.get("/api/pipelines/" + PIPELINE + "/status"))
                    .containsEntry("state", "PAUSED"));
            fixture.source(OTHER).insertOne(row(3, "unselected"));
            fixture.source(TABLE).insertOne(row(2, "selected"));
            await().atMost(BOUND).untilAsserted(() -> assertThat(copy.find(new Document("_id", 2L)).first())
                    .containsEntry("payload", "selected"));
            fixture.command("resume");
            await().atMost(BOUND).untilAsserted(() -> assertThat(number(totals.find(group).first(), "order_count")).isEqualTo(2));
            assertThat(chains.countDocuments()).isOne();
            String chain = chains.find().first().getString("_id");
            var members = SystemCollections.SRS_CONSUMERS.on(fixture.cache);
            for (String id : List.of(PIPELINE, "peer"))
                assertThat(members.countDocuments(new Document("pipelineId", id).append("detached", false)
                        .append("_id.chain", chain))).isOne();
            var events = SystemCollections.SRS_EVENTS.on(fixture.cache);
            await().atMost(BOUND).untilAsserted(() -> assertThat(events.countDocuments(
                    new Document("_id.ring", SrsRingbuffer.ringName(chain, OTHER))
                            .append("after.payload", "unselected"))).isOne());
            assertThat(copy.countDocuments()).isEqualTo(2);
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Timeout(180)
    void replicaWritesRequireOneAttributedAuditBeforeExecution(boolean rebuild) throws Exception {
        withApp("srs_audit", Set.of(TABLE), fixture -> {
            String capture = (String) fixture.get(SOURCE_PATH).get("capture");
            String path = SOURCE_PATH + "/replicas/" + TABLE;
            String query = "?capture=" + capture;
            await().atMost(BOUND).ignoreException(HttpClientErrorException.NotFound.class)
                    .untilAsserted(() -> assertThat(fixture.get(path + query)).containsEntry("state", "EXCLUDED"));
            if (rebuild) fixture.updateReplica(TABLE, capture);
            var original = rebuild ? fixture.ready(TABLE, capture) : fixture.get(path + query);
            var audit = SystemCollections.CONFIG_AUDIT.on(fixture.configuration());
            var attempts = new Document("operationId", "source.update").append("resourceId", "input")
                    .append("principal", fixture.subject());
            long before = audit.countDocuments(attempts);
            Runnable action = rebuild
                    ? () -> fixture.http().post().uri(path + "/rebuild" + query).header(SOURCE_PAGE_PROBE, "true")
                            .contentType(MediaType.APPLICATION_JSON).body(Map.of("expectedKeyVersion", original.get("keyVersion"),
                                    "expectedGeneration", original.get("generation"),
                                    "configurationRevision", original.get("configurationRevision")))
                            .retrieve().toBodilessEntity()
                    : () -> fixture.http().put().uri(path + query).header(SOURCE_PAGE_PROBE, "true")
                            .contentType(MediaType.APPLICATION_JSON).body(Map.of("enabled", true)).retrieve().toBodilessEntity();
            assertAuditRefusal(fixture, action);
            assertThat(fixture.get(path + query)).containsEntry("state", original.get("state"));
            assertThat(audit.countDocuments(attempts)).isEqualTo(before);
            action.run();
            assertThat(sourcePageCommands.get().collectionCommands()).containsEntry("insert:audit", 1);
            assertThat(audit.countDocuments(attempts)).isEqualTo(before + 1);
            await().atMost(BOUND).untilAsserted(() -> {
                var settled = fixture.get(path + query);
                assertThat(settled).containsEntry("state", "READY");
                if (rebuild) assertThat(number(settled, "generation")).isGreaterThan(number(original, "generation"));
            });
        });
    }

    private void assertAuditRefusal(Fixture fixture, Runnable action) {
        var config = fixture.configuration();
        config.runCommand(new Document("collMod", "audit")
                .append("validator", new Document("operationId", new Document("$ne", "source.update"))));
        try {
            assertThatThrownBy(action::run).isInstanceOfSatisfying(RestClientResponseException.class,
                    failure -> assertThat(failure.getResponseBodyAsString()).contains("TS0210015"));
            assertThat(sourcePageCommands.get().collectionCommands()).containsEntry("insert:audit", 1)
                    .doesNotContainKeys("update:srs_replica_settings", "update:srs_replica_control");
        } finally {
            config.runCommand(new Document("collMod", "audit").append("validator", new Document()));
        }
    }

    @Test
    @Timeout(180)
    void sourceDeletionRefusesAnEnabledReplicaAndPreservesItsManagementPath() throws Exception {
        withApp("srs_source_delete", Set.of(TABLE), fixture -> {
            String capture = (String) fixture.get(SOURCE_PATH).get("capture");
            String path = SOURCE_PATH + "/replicas/" + TABLE + "?capture=" + capture;
            await().atMost(BOUND).ignoreException(HttpClientErrorException.NotFound.class)
                    .untilAsserted(() -> assertThat(fixture.get(path)).containsEntry("state", "EXCLUDED"));
            fixture.updateReplica(TABLE, capture);
            var original = fixture.ready(TABLE, capture);
            var source = "/api/sources/input";
            var etag = fixture.http().get().uri(source).retrieve().toBodilessEntity().getHeaders().getETag();
            assertThat(etag).isNotBlank();
            Runnable delete = () -> fixture.http().delete().uri(source).header("If-Match", etag)
                    .header(SOURCE_PAGE_PROBE, "true").retrieve().toBodilessEntity();
            assertThatThrownBy(delete::run).isInstanceOfSatisfying(RestClientResponseException.class, failure -> {
                assertThat(failure.getStatusCode().value()).isEqualTo(409);
                assertThat(failure.getResponseBodyAsString())
                        .contains(io.tapstate.core.common.SourceErrorDefinitions.SRS_HAS_ENABLED_REPLICAS.code(), TABLE);
            });
            var commands = sourcePageCommands.get();
            assertThat(commands.collectionCommands()).containsEntry("find:srs_replica_settings", 1);
            assertThat(commands.commands()).doesNotContainKey("delete");
            assertThat(fixture.get(path)).containsEntry("state", "READY").containsEntry("collection", original.get("collection"));
            fixture.updateReplica(TABLE, capture, Map.of("enabled", false, "expectedKeyVersion", original.get("keyVersion")));
            delete.run();
            assertThatThrownBy(() -> fixture.get(source)).isInstanceOf(HttpClientErrorException.NotFound.class);
        });
    }

    @Test
    @Timeout(180)
    void aSparseUpdatePreservesTheRowWithAnExplicitNullId() throws Exception {
        withApp("srs_null_id", Set.of(TABLE), fixture -> {
            String capture = (String) fixture.get(SOURCE_PATH).get("capture");
            String path = SOURCE_PATH + "/replicas/" + TABLE + "?capture=" + capture;
            await().atMost(BOUND).ignoreException(HttpClientErrorException.NotFound.class)
                    .untilAsserted(() -> assertThat(fixture.get(path)).containsEntry("state", "EXCLUDED"));
            fixture.updateReplica(TABLE, capture);
            var original = fixture.ready(TABLE, capture);
            var replica = fixture.cache().getCollection((String) original.get("collection"));
            var source = fixture.source(TABLE);
            var key = new Document("_id", null);
            source.insertOne(new Document(key).append("payload", "before").append("keep", "unchanged").append("obsolete", 1));
            await().atMost(BOUND).untilAsserted(() ->
                    assertThat(replica.find(key).first()).containsEntry("payload", "before"));
            source.updateOne(key, new Document("$set", new Document("payload", "after"))
                    .append("$unset", new Document("obsolete", "")));
            await().atMost(BOUND).untilAsserted(() -> {
                assertThat(replica.find(key).first()).containsEntry("payload", "after")
                        .containsEntry("keep", "unchanged").doesNotContainKey("obsolete");
                assertThat(replica.find(new Document("_id", 1L)).first()).containsEntry("payload", TABLE);
            });
        });
    }

    @Test
    @Timeout(180)
    void rebuildKeepsThePhysicalReplicaAndDoesNotResetItsSibling() throws Exception {
        withApp("srs_management", Set.of(TABLE, OTHER, "returns"), false, Set.of(TABLE, OTHER), fixture -> {
            String capture = (String) fixture.get(SOURCE_PATH).get("capture");
            String ordersPath = SOURCE_PATH + "/replicas/" + TABLE;
            String itemsPath = SOURCE_PATH + "/replicas/" + OTHER;
            var first = fixture.ready(TABLE, capture);
            var sibling = fixture.ready(OTHER, capture);
            var originalPlacement = fixture.replicaControl(TABLE);
            var siblingPlacement = fixture.replicaControl(OTHER);
            assertThat(originalPlacement.getString("homeJob")).isNotBlank().isEqualTo(siblingPlacement.getString("homeJob"));
            String collection = (String) first.get("collection");
            var sourceRows = fixture.source(TABLE);
            var replicas = fixture.cache.getCollection(collection);
            assertThat(replicas.find(new Document("_id", 1L)).first()).containsEntry("payload", TABLE);

            sourceRows.updateOne(new Document("_id", 1L),
                    new Document("$set", new Document("payload", "edited"))
                            .append("$unset", new Document("obsolete", "")));
            await().atMost(BOUND).untilAsserted(() -> {
                assertThat(replicas.find(new Document("_id", 1L)).first()).containsEntry("payload", "edited")
                        .doesNotContainKey("obsolete");
                var log = fixture.get(SOURCE_PATH + "/logs/" + TABLE + "?capture=" + capture);
                assertThat(log).containsEntry("collection", "srs_events").containsKeys("lastDurableTime", "dailyCounts");
                assertThat(log.get("largestWritten")).isInstanceOf(Number.class);
                var detail = fixture.get(ordersPath + "?capture=" + capture);
                assertThat(detail.get("appliedThrough")).isInstanceOf(Number.class);
                assertThat(number(detail, "appliedThrough")).isGreaterThanOrEqualTo(number(log, "largestWritten"));
            });

            var acknowledged = fixture.ready(TABLE, capture);
            long generation = number(acknowledged, "generation");
            long keyVersion = number(acknowledged, "keyVersion");
            long revision = number(acknowledged, "configurationRevision");
            assertThatThrownBy(() -> fixture.post(ordersPath + "/rebuild?capture=" + capture,
                    Map.of("expectedKeyVersion", keyVersion, "expectedGeneration", generation + 1,
                            "configurationRevision", revision)))
                    .isInstanceOfSatisfying(RestClientResponseException.class, error ->
                            assertThat(error.getResponseBodyAsString()).contains(IoError.WORKLOAD_CLAIM_FENCED.code()));
            fixture.post(ordersPath + "/rebuild?capture=" + capture,
                    Map.of("expectedKeyVersion", keyVersion, "expectedGeneration", generation,
                            "configurationRevision", revision));

            await().atMost(BOUND).untilAsserted(() -> {
                var rebuilt = fixture.get(ordersPath + "?capture=" + capture);
                assertThat(rebuilt).containsEntry("collection", collection).containsEntry("state", "READY");
                assertThat(number(rebuilt, "generation")).isGreaterThan(generation);
                var placement = fixture.replicaControl(TABLE);
                assertThat(placement).containsEntry("activeJob", originalPlacement.getString("homeJob"));
                assertThat(placement.getString("writer")).isNotBlank().doesNotStartWith("handoff:");
                assertThat(replicas.find(new Document("_id", 1L)).first()).containsEntry("payload", "edited")
                        .doesNotContainKey("obsolete");
            });
            sourceRows.updateOne(new Document("_id", 1L), new Document("$set", new Document("payload", "after-rebuild")));
            await().atMost(BOUND).untilAsserted(() -> {
                assertThat(replicas.find(new Document("_id", 1L)).first()).containsEntry("payload", "after-rebuild");
                var rebuilt = fixture.get(ordersPath + "?capture=" + capture);
                assertThat(rebuilt.get("appliedThrough")).isInstanceOf(Number.class);
                assertThat(number(rebuilt, "appliedThrough")).isGreaterThan(number(acknowledged, "appliedThrough"));
            });
            fixture.updateReplica("returns", capture);
            var added = fixture.ready("returns", capture);
            assertThat(fixture.replicaControl("returns").getString("homeJob"))
                    .isNotBlank().isNotEqualTo(originalPlacement.getString("homeJob"));
            var addedRows = fixture.cache().getCollection((String) added.get("collection"));
            fixture.source("returns").insertOne(row(3, "after-expansion"));
            await().atMost(BOUND).untilAsserted(() -> {
                assertThat(addedRows.find(new Document("_id", 3L)).first()).containsEntry("payload", "after-expansion");
                assertThat(acknowledged(fixture.get(SOURCE_PATH + "/replicas/returns?capture=" + capture)))
                        .isGreaterThan(acknowledged(added));
            });
            assertThat(fixture.get(itemsPath + "?capture=" + capture)).containsEntry("collection", sibling.get("collection"))
                    .containsEntry("generation", sibling.get("generation")).containsEntry("state", "READY");
            assertThat(fixture.replicaControl(OTHER).getString("writer")).isEqualTo(siblingPlacement.getString("writer"));
        });
    }

    @Test
    @Timeout(180)
    void theOriginalPositionSurvivesAPausedSharedToDirectEdit() throws Exception {
        withApp("srs_route", Set.of(TABLE), fixture -> {
            fixture.applyPipeline(true);
            fixture.command("start");
            var target = fixture.target.getCollection(TABLE);
            await().atMost(BOUND).untilAsserted(() ->
                    assertThat(target.find(new Document("_id", 1L)).first()).containsEntry("payload", TABLE));
            fixture.source(TABLE).insertOne(row(2, "confirmed"));
            await().atMost(BOUND).untilAsserted(() ->
                    assertThat(target.find(new Document("_id", 2L)).first()).containsEntry("payload", "confirmed"));
            fixture.command("pause");
            await().atMost(BOUND).untilAsserted(() -> assertThat(fixture.get("/api/pipelines/" + PIPELINE + "/status"))
                    .containsEntry("state", "PAUSED"));

            var generations = SystemCollections.OPERATOR_GENERATIONS.on(fixture.configuration);
            var original = generations.find(new Document("_id", PIPELINE)).first();
            assertThat(original).isNotNull();
            var channel = SystemCollections.DIRECT_CHANNEL_OFFSETS.on(fixture.cache);
            var locator = new Document("_id.scope.pipelineId", PIPELINE);
            assertThat(channel.countDocuments(locator)).isZero();

            fixture.source(TABLE).deleteOne(new Document("_id", 1L));
            fixture.source(TABLE).insertOne(row(3, "while-paused"));
            fixture.applyPipeline(false);
            var boundary = await().atMost(BOUND).until(fixture::provedSharedBoundary, java.util.Objects::nonNull);
            fixture.command("resume");

            await().atMost(BOUND).untilAsserted(() -> {
                assertThat(target.find(new Document("_id", 1L)).first()).isNull();
                assertThat(target.find(new Document("_id", 2L)).first()).containsEntry("payload", "confirmed");
                assertThat(target.find(new Document("_id", 3L)).first()).containsEntry("payload", "while-paused");
                var direct = channel.find(locator).first();
                assertThat(direct).isNotNull();
                assertThat(direct.get("current", Document.class).getLong("settledThrough")).isPositive();
                assertThat(generations.find(new Document("_id", PIPELINE)).first().get("stateGeneration"))
                        .isEqualTo(original.get("stateGeneration")).isNotNull();
            });
            assertThat(fixture.sharedCursor(boundary.chain(), boundary.consumer())).isEqualTo(boundary.cursor());
        });
    }

    @Test
    @Timeout(180)
    void aSelectedKeyMoveUsesTheOriginalRowAndRefusesAnOccupiedKey() throws Exception {
        withApp("srs_selected", Set.of(TABLE), true, Set.of(), fixture -> {
            String capture = (String) fixture.get(SOURCE_PATH).get("capture");
            String path = SOURCE_PATH + "/replicas/" + TABLE + "?capture=" + capture;
            await().atMost(BOUND).ignoreException(HttpClientErrorException.NotFound.class)
                    .untilAsserted(() -> assertThat(fixture.get(path)).containsEntry("state", "EXCLUDED"));
            var input = fixture.source(TABLE);
            input.insertOne(row(2, "occupied"));
            fixture.updateReplica(TABLE, capture, Map.of("enabled", true,
                    "rowKey", Map.of("kind", "SELECTED", "fields", List.of("payload"))));
            var original = fixture.ready(TABLE, capture);
            var replica = fixture.cache().getCollection((String) original.get("collection"));
            assertThat(replica.find(new Document("_id", TABLE)).first()).containsEntry("obsolete", "retire");
            assertThat(replica.find(new Document("_id", "occupied")).first()).isNotNull();

            input.updateOne(new Document("_id", 1L), new Document("$set", new Document("payload", "moved")));
            // The earlier insert can advance the replica after its first READY response.
            var events = SystemCollections.SRS_EVENTS.on(fixture.cache());
            var move = await().atMost(BOUND).until(() -> events.find(new Document("after.payload", "moved")).first(),
                    java.util.Objects::nonNull);
            long sequence = move.get("_id", Document.class).getLong("seq");
            var moved = await().atMost(BOUND).until(() -> fixture.get(path), status ->
                    "READY".equals(status.get("state")) && acknowledged(status) == sequence);
            assertThat(acknowledged(moved)).isGreaterThan(acknowledged(original));
            assertThat(replica.find(new Document("_id", "moved")).first()).containsEntry("obsolete", "retire");
            assertThat(replica.find(new Document("_id", TABLE)).first()).isNull();

            input.updateOne(new Document("_id", 1L), new Document("$set", new Document("payload", "occupied")));
            var failed = await().atMost(BOUND).until(() -> fixture.get(path), status -> "FAILED".equals(status.get("state")));
            assertThat(((Map<?, ?>) failed.get("failure")).get("code"))
                    .isEqualTo(IoError.SRS_REPLICA_PREDECESSOR_UNAVAILABLE.code());
            assertThat(number(failed, "appliedThrough")).isEqualTo(number(moved, "appliedThrough"));
            assertThat(replica.find(new Document("_id", "moved")).first()).containsEntry("obsolete", "retire");
            assertThat(replica.countDocuments()).isEqualTo(2);
        });
    }

    @Test
    @Timeout(180)
    void aProvenUnwrittenBatchKeepsItsAckAndCanRebuildTheSameReplica() throws Exception {
        withApp("srs_no_write", Set.of(TABLE), fixture -> {
            String capture = (String) fixture.get(SOURCE_PATH).get("capture");
            String path = SOURCE_PATH + "/replicas/" + TABLE + "?capture=" + capture;
            await().atMost(BOUND).ignoreException(HttpClientErrorException.NotFound.class)
                    .untilAsserted(() -> assertThat(fixture.get(path)).containsEntry("state", "EXCLUDED"));
            fixture.applyPipeline(true);
            fixture.command("start");
            fixture.updateReplica(TABLE, capture);
            var original = fixture.ready(TABLE, capture);
            String collection = (String) original.get("collection");
            var replica = fixture.cache().getCollection(collection);
            var input = fixture.source(TABLE);
            var target = fixture.target().getCollection(TABLE);
            input.insertOne(row(2, "settled"));
            var settled = await().atMost(BOUND).until(() -> fixture.get(path), status ->
                    "READY".equals(status.get("state")) && acknowledged(status) > acknowledged(original));

            fixture.cache().runCommand(new Document("collMod", collection)
                    .append("validator", new Document("_id", new Document("$ne", 3L))));
            input.insertOne(row(3, "rejected-only-by-replica"));
            var failed = await().atMost(BOUND).until(() -> fixture.get(path), status -> "FAILED".equals(status.get("state")));
            assertThat(acknowledged(failed)).isEqualTo(acknowledged(settled));
            assertThat(fixture.replicaControl(TABLE).get("write")).isNull();
            assertThat(replica.find(new Document("_id", 3L)).first()).isNull();
            await().atMost(BOUND).untilAsserted(() -> assertThat(target.find(new Document("_id", 3L)).first())
                    .containsEntry("payload", "rejected-only-by-replica"));

            fixture.cache().runCommand(new Document("collMod", collection).append("validator", new Document()));
            var beforeRebuild = fixture.get(path);
            assertThat(beforeRebuild).containsEntry("state", "FAILED").containsEntry("generation", failed.get("generation"));
            assertThat(acknowledged(beforeRebuild)).isEqualTo(acknowledged(failed));
            fixture.post(SOURCE_PATH + "/replicas/" + TABLE + "/rebuild?capture=" + capture,
                    Map.of("expectedKeyVersion", beforeRebuild.get("keyVersion"), "expectedGeneration", beforeRebuild.get("generation"),
                            "configurationRevision", beforeRebuild.get("configurationRevision")));
            input.insertOne(row(4, "after-rebuild"));
            await().atMost(BOUND).untilAsserted(() -> {
                var rebuilt = fixture.get(path);
                assertThat(rebuilt).containsEntry("state", "READY").containsEntry("collection", collection);
                assertThat(number(rebuilt, "generation")).isGreaterThan(number(failed, "generation"));
                assertThat(acknowledged(rebuilt)).isGreaterThan(acknowledged(failed));
                assertThat(replica.find().into(new java.util.ArrayList<>()))
                        .containsExactlyInAnyOrderElementsOf(input.find().into(new java.util.ArrayList<>()));
            });
        });
    }

    @Test
    @Timeout(180)
    void aClearedDirectGenerationCanStartOnSharedWithoutBorrowingAnOldAck() throws Exception {
        withApp("srs_cleared_route", Set.of(TABLE), fixture -> {
            await().atMost(BOUND).untilAsserted(() ->
                    assertThat(fixture.get(SOURCE_PATH)).containsEntry("logState", "RUNNING"));
            var sourceCapture = fixture.get(SOURCE_PATH).get("capture");
            fixture.applyPipeline(false);
            fixture.command("start");
            var target = fixture.target().getCollection(TABLE);
            var source = fixture.source(TABLE);
            var generations = SystemCollections.OPERATOR_GENERATIONS.on(fixture.configuration());
            var pipeline = new Document("_id", PIPELINE);
            var channels = SystemCollections.DIRECT_CHANNEL_OFFSETS.on(fixture.cache());
            var route = new Document("_id.scope.pipelineId", PIPELINE);
            await().atMost(BOUND).untilAsserted(() -> assertThat(target.find(new Document("_id", 1L)).first())
                    .containsEntry("payload", TABLE));
            source.insertOne(row(2, "confirmed-direct"));
            await().atMost(BOUND).untilAsserted(() -> {
                assertThat(target.find(new Document("_id", 2L)).first()).containsEntry("payload", "confirmed-direct");
                assertThat(channels.find(route).first().get("cursor", Document.class).get("sinkAcked")).isNotNull();
            });
            assertThat(fixture.get(SOURCE_PATH)).containsEntry("logState", "RUNNING").containsEntry("capture", sourceCapture);
            assertThat(SystemCollections.SRS_CHAINS.on(fixture.cache).countDocuments()).isOne();
            assertThat(SystemCollections.SRS_CONSUMERS.on(fixture.cache).countDocuments()).isZero();
            long original = generations.find(pipeline).first().getLong("stateGeneration");

            fixture.post("/api/pipelines/" + PIPELINE + ":stop", Map.of("purgeState", true));
            await().atMost(BOUND).untilAsserted(() -> assertThat(fixture.get("/api/pipelines/" + PIPELINE + "/status"))
                    .containsEntry("stopState", "CLEARED"));
            long cleared = generations.find(pipeline).first().getLong("stateGeneration");
            assertThat(cleared).isEqualTo(original + 1);
            var clearedRoute = new Document(route).append("_id.scope.stateGeneration", cleared);
            assertThat(channels.find(clearedRoute).first().get("cursor", Document.class).get("sinkAcked")).isNull();
            assertThat(target.find(new Document("_id", 2L)).first()).containsEntry("payload", "confirmed-direct");

            fixture.applyPipeline(true);
            fixture.command("start");
            await().atMost(BOUND).untilAsserted(() -> assertThat(fixture.get("/api/pipelines/" + PIPELINE + "/status"))
                    .containsEntry("state", "RUNNING"));
            source.insertOne(row(3, "confirmed-shared"));
            await().atMost(BOUND).untilAsserted(() -> {
                assertThat(target.find().into(new java.util.ArrayList<>()))
                        .containsExactlyInAnyOrderElementsOf(source.find().into(new java.util.ArrayList<>()));
                assertThat(fixture.provedSharedBoundary()).isNotNull();
                // The route edit after a completed clear starts one clean successor.
                long restarted = generations.find(pipeline).first().getLong("stateGeneration");
                assertThat(restarted).isEqualTo(cleared + 1);
                assertThat(channels.countDocuments(clearedRoute)).isZero();
                assertThat(channels.countDocuments(new Document(route).append("_id.scope.stateGeneration", restarted))).isZero();
            });
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Timeout(180)
    void anAggregateAdmitsItsInputReplicaAndCatchesUpOnResume(boolean override) throws Exception {
        withApp("srs_aggregate", Set.of(TABLE), override, Set.of(), fixture -> {
            String defaultCapture = (String) fixture.get(SOURCE_PATH).get("capture");
            fixture.applyAggregate(override);
            fixture.command("start");
            var totals = fixture.target().getCollection("totals");
            var group = new Document("bucket", "retire");
            await().atMost(BOUND).untilAsserted(() -> assertThat(totals.find(group).first())
                    .containsKey("order_count"));
            var control = await().atMost(BOUND).until(() -> fixture.replicaControl(TABLE), java.util.Objects::nonNull);
            String capture = control.get("_id", Document.class).getString("captureBinding");
            var original = fixture.ready(TABLE, capture);
            assertThat(number(original, "dependents")).isEqualTo(1);
            assertThatThrownBy(() -> fixture.http().post().uri(SOURCE_PATH + "/replicas/" + TABLE + "/rebuild?capture=" + capture)
                    .header(SOURCE_PAGE_PROBE, "true").contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of("expectedKeyVersion", original.get("keyVersion"), "expectedGeneration", original.get("generation"),
                            "configurationRevision", original.get("configurationRevision"))).retrieve().toBodilessEntity())
                    .isInstanceOfSatisfying(RestClientResponseException.class, failure -> {
                        assertThat(failure.getStatusCode().value()).isEqualTo(409);
                        assertThat(failure.getResponseBodyAsString()).contains(IoError.SRS_REPLICA_IN_USE.code(), PIPELINE);
                    });
            assertThat(sourcePageCommands.get().collectionCommands()).containsEntry("insert:audit", 1)
                    .doesNotContainKeys("update:srs_replica_settings", "update:srs_replica_control");
            assertThat(capture).isEqualTo(defaultCapture);
            assertThatThrownBy(() -> fixture.updateReplica(TABLE, capture,
                    Map.of("enabled", false, "expectedKeyVersion", original.get("keyVersion"))))
                    .isInstanceOfSatisfying(RestClientResponseException.class, failure -> {
                        assertThat(failure.getStatusCode().value()).isEqualTo(409);
                        assertThat(failure.getResponseBodyAsString()).contains(IoError.SRS_REPLICA_IN_USE.code());
                    });

            fixture.command("pause");
            await().atMost(BOUND).untilAsserted(() -> assertThat(fixture.get("/api/pipelines/" + PIPELINE + "/status"))
                    .containsEntry("state", "PAUSED"));
            var source = fixture.source(TABLE);
            source.insertOne(row(2, "while-paused"));
            fixture.command("resume");
            var replica = fixture.cache().getCollection((String) original.get("collection"));
            await().atMost(BOUND).untilAsserted(() -> {
                var total = totals.find(group).first();
                assertThat(total).isNotNull();
                assertThat(number(total, "order_count")).isEqualTo(2);
                assertThat(replica.find().into(new java.util.ArrayList<>()))
                        .containsExactlyInAnyOrderElementsOf(source.find().into(new java.util.ArrayList<>()));
                var updated = fixture.get(SOURCE_PATH + "/replicas/" + TABLE + "?capture=" + capture);
                assertThat(updated).containsEntry("generation", original.get("generation"));
                assertThat(acknowledged(updated)).isGreaterThan(acknowledged(original));
            });
        });
    }

    @Test
    @Timeout(180)
    void committedInteriorGapIsPublishedAndVisibleOnlyThroughItsTableBinding() throws Exception {
        withApp("srs_gap_management", Set.of(TABLE), fixture -> {
            String capture = (String) fixture.get(SOURCE_PATH).get("capture");
            await().atMost(BOUND).untilAsserted(() ->
                    assertThat(fixture.get(SOURCE_PATH)).containsEntry("logState", "RUNNING"));
            fixture.source(TABLE).insertMany(List.of(row(501, "first"), row(502, "lost"), row(503, "last")));
            var chains = SystemCollections.SRS_CHAINS.on(fixture.cache());
            var selected = new Document("captureId", capture);
            String ring = SrsRingbuffer.ringName(chains.find(selected).first().getString("_id"), TABLE);
            var events = SystemCollections.SRS_EVENTS.on(fixture.cache());
            var scoped = new Document("_id.ring", ring);
            await().atMost(BOUND).untilAsserted(() -> {
                assertThat(events.countDocuments(scoped)).isGreaterThanOrEqualTo(3);
                var checkpoint = chains.find(selected).first().get("checkpoint", Document.class);
                assertThat(checkpoint.getList("tables", Document.class)).anySatisfy(position -> {
                    assertThat(position.getString("table")).isEqualTo(TABLE);
                    assertThat(position.getLong("sequence")).isGreaterThanOrEqualTo(2);
                });
            });
            // Simulate loss only in this fixture's committed log. The source still has all three rows.
            assertThat(events.deleteOne(new Document(scoped).append("_id.seq", 1L)).getDeletedCount()).isOne();
            assertThat(events.updateOne(new Document(scoped).append("_id.seq", 0L),
                    new Document("$set", new Document("ts", 42L))).getModifiedCount()).isOne();
            String path = SOURCE_PATH + "/logs/" + TABLE + "/gaps?limit=1&capture=";
            await().atMost(BOUND).untilAsserted(() -> {
                var page = fixture.get(path + capture);
                assertThat(page.get("ranges").toString()).contains("first=1", "last=1", "beforeTime=42", "reason=expiry");
                var alerts = SystemCollections.ALERT_INSTANCES.on(fixture.configuration());
                assertThat(alerts.countDocuments(new Document("_id.typeId", "srs.log-gap"))).isOne();
                assertThat(SystemCollections.SRS_LOG_GAPS.on(fixture.cache())
                        .countDocuments(new Document("due", new Document("$exists", true)))).isZero();
            });
            assertThatThrownBy(() -> fixture.get(path + "other")).isInstanceOf(HttpClientErrorException.NotFound.class);
            assertThat(events.countDocuments(new Document(scoped).append("_id.seq", 2L))).isOne();
        });
    }

    @Test
    @Timeout(180)
    void savedSourcesShareOneLogAndReopenItsRetainedHistoryAfterBothStop() throws Exception {
        withApp("srs_shared_owners", Set.of(TABLE), fixture -> {
            String capture = (String) fixture.get(SOURCE_PATH).get("capture");
            String peerPath = "/api/sources/peer/srs";
            fixture.applyLogOwners(true, true);
            var source = fixture.source(TABLE);
            source.insertOne(row(2, "warm-shared-stream"));
            await().atMost(BOUND).untilAsserted(() -> {
                assertThat(fixture.get(SOURCE_PATH)).containsEntry("capture", capture).containsEntry("logState", "RUNNING");
                assertThat(fixture.get(peerPath)).containsEntry("capture", capture).containsEntry("logState", "RUNNING");
            });
            var chains = SystemCollections.SRS_CHAINS.on(fixture.cache());
            var original = chains.find(new Document("captureId", capture)).first();
            assertThat(original).isNotNull();
            var chain = new Document("_id", original.getString("_id"));
            String ring = SrsRingbuffer.ringName(original.getString("_id"), TABLE);
            var events = SystemCollections.SRS_EVENTS.on(fixture.cache());

            fixture.applyLogOwners(false, true);
            await().atMost(BOUND).untilAsserted(() -> assertThat(fixture.get(SOURCE_PATH))
                    .containsEntry("logsEnabled", false).containsEntry("logState", "STOPPED"));
            assertThat(fixture.get(peerPath)).containsEntry("capture", capture).containsEntry("logState", "RUNNING");
            source.insertOne(row(3, "while-only-peer-owns-log"));
            var peerEvent = new Document("_id.ring", ring).append("after.payload", "while-only-peer-owns-log");
            await().atMost(BOUND).untilAsserted(() -> assertThat(events.countDocuments(peerEvent)).isOne());

            fixture.applyLogOwners(false, false);
            await().atMost(BOUND).untilAsserted(() -> {
                assertThat(fixture.get(peerPath)).containsEntry("logState", "STOPPED");
                assertThat(chains.find(chain).first().get("retentionPolicy", Document.class)).containsEntry("trimOnly", true);
            });
            assertThat(events.countDocuments(peerEvent)).isOne();

            fixture.applyLogOwners(true, false);
            source.insertOne(row(4, "after-reopen"));
            var reopened = new Document("_id.ring", ring).append("after.payload", "after-reopen");
            await().atMost(BOUND).untilAsserted(() -> {
                assertThat(fixture.get(SOURCE_PATH)).containsEntry("capture", capture).containsEntry("logState", "RUNNING");
                assertThat(chains.find(chain).first().get("retentionPolicy", Document.class)).containsEntry("trimOnly", false);
                assertThat(events.countDocuments(reopened)).isOne();
            });
            assertThat(events.countDocuments(peerEvent)).isOne();
        });
    }

    @Test
    @Timeout(180)
    void aColdDirectResumeReopensTheOriginalAcknowledgedPosition() throws Exception {
        var position = new AtomicReference<Document>();
        withApp("srs_cold_direct", Set.of(TABLE), false, Set.of(), fixture -> {
            fixture.applyPipeline(false);
            fixture.command("start");
            var target = fixture.target().getCollection(TABLE);
            await().atMost(BOUND).untilAsserted(() -> assertThat(target.find(new Document("_id", 1L)).first())
                    .containsEntry("payload", TABLE));
            fixture.source(TABLE).insertOne(row(2, "before-restart"));
            await().atMost(BOUND).untilAsserted(() -> {
                assertThat(target.find(new Document("_id", 2L)).first()).containsEntry("payload", "before-restart");
                var direct = fixture.directChannel();
                assertThat(direct.get("cursor", Document.class).get("sinkAcked")).isNotNull();
                assertThat(direct.get("current", Document.class).getLong("settledThrough")).isPositive();
            });
            fixture.command("pause");
            await().atMost(BOUND).untilAsserted(() -> assertThat(fixture.get("/api/pipelines/" + PIPELINE + "/status"))
                    .containsEntry("state", "PAUSED"));
            position.set(fixture.directChannel());
            var source = fixture.source(TABLE);
            source.deleteOne(new Document("_id", 1L));
            source.insertOne(row(3, "while-paused"));
        }, cache -> {
            // Pause suspends the job, but empty capture batches can still settle until shutdown.
            var paused = position.get();
            var closed = SystemCollections.DIRECT_CHANNEL_OFFSETS.on(cache)
                    .find(new Document("_id", paused.get("_id"))).first();
            assertThat(closed).isNotNull();
            var before = paused.get("cursor", Document.class);
            var after = closed.get("cursor", Document.class);
            var ack = after.get("sinkAcked", Document.class);
            var pausedAck = before.get("sinkAcked", Document.class);
            assertThat(ack.getLong("epoch")).isEqualTo(pausedAck.getLong("epoch"));
            assertThat(ack.getLong("sequence")).isGreaterThanOrEqualTo(pausedAck.getLong("sequence"));
            if (ack.getLong("sequence").equals(pausedAck.getLong("sequence"))) assertThat(ack).isEqualTo(pausedAck);
            assertThat(after).isEqualTo(new Document(before).append("sinkAcked", ack));
            position.set(closed);
        }, fixture -> {
            var previous = position.get();
            var reopened = fixture.directChannel();
            assertThat(reopened.get("_id")).isEqualTo(previous.get("_id"));
            assertThat(reopened.get("cursor")).isEqualTo(previous.get("cursor"));
            fixture.command("resume");
            awaitColdResume(fixture.target().getCollection(TABLE), fixture.source(TABLE), fixture::directChannel,
                    fixture.cache(), previous, System.out::println);
        });
    }

    private static void awaitColdResume(MongoCollection<Document> target, MongoCollection<Document> source,
            Supplier<Document> directChannel, MongoDatabase cache, Document previous, Consumer<String> output) {
        try {
            await().atMost(BOUND).untilAsserted(() -> {
                assertThat(target.find().into(new java.util.ArrayList<>()))
                        .containsExactlyInAnyOrderElementsOf(source.find().into(new java.util.ArrayList<>()));
                var current = directChannel.get();
                assertThat(current.get("_id")).isEqualTo(previous.get("_id"));
                assertThat(current.get("current", Document.class).getLong("epoch"))
                        .isGreaterThan(previous.get("current", Document.class).getLong("epoch"));
                assertThat(current.get("current", Document.class).getString("anchor"))
                        .withFailMessage("The resume anchor must match the saved ACK").isNotNull()
                        .isEqualTo(previous.getEmbedded(List.of("cursor", "sinkAcked", "token"), String.class));
                assertThat(current.get("cursor", Document.class).get("sinkAcked"))
                        .withFailMessage("The resumed ACK must differ from the saved ACK")
                        .isNotNull().isNotEqualTo(previous.get("cursor", Document.class).get("sinkAcked"));
            });
        } catch (ConditionTimeoutException timeout) {
            reportColdResumeTimeout(cache, previous, output);
            throw timeout;
        }
    }

    // Sample only after the failed poll. The two reads can observe different instants during recovery.
    private static void reportColdResumeTimeout(MongoDatabase cache, Document previous, Consumer<String> output) {
        String checkpoint = "unavailable";
        try {
            var state = SystemCollections.CACHE_PIPELINE_STATE.on(cache).withTimeout(500, TimeUnit.MILLISECONDS)
                    .find(new Document("_id", PIPELINE)).projection(new Document("stateJson", 1)).first();
            checkpoint = state == null ? "missing" : StateJson.parse(state.getString("stateJson")).name();
        } catch (RuntimeException unavailable) {
            // A failed checkpoint read must not hide channel progress or replace the timeout.
        }
        String progress;
        try {
            var channel = SystemCollections.DIRECT_CHANNEL_OFFSETS.on(cache).withTimeout(500, TimeUnit.MILLISECONDS)
                    .find(new Document("_id", previous.get("_id"))).first();
            progress = channel == null ? "channel=missing" : coldResumeProgress(previous, channel);
        } catch (RuntimeException unavailable) {
            progress = "channel=unavailable";
        }
        output.accept("Cold Direct resume after timeout: checkpoint=" + checkpoint + " " + progress);
    }

    private static String coldResumeProgress(Document previous, Document channel) {
        var token = List.of("cursor", "sinkAcked", "token");
        var saved = previous.getEmbedded(token, String.class);
        var window = channel.get("current", Document.class);
        var anchor = window.getString("anchor");
        var ack = channel.getEmbedded(token, String.class);
        return "previousEpoch=" + previous.get("current", Document.class).getLong("epoch")
                + " epoch=" + window.getLong("epoch")
                + " recorded=" + window.getLong("recordedThrough")
                + " settled=" + window.getLong("settledThrough")
                + " anchorMatchesSavedAck=" + (anchor == null ? "missing" : saved.equals(anchor))
                + " ackMatchesSavedAck=" + (ack == null ? "missing" : saved.equals(ack));
    }

    @Test
    @Timeout(180)
    void staleTargetPreservesTheOriginalMinuteTimeoutAndReportsOnlyProgress() {
        var probe = new TimeoutProbe();
        var target = rows(row(1, "orders"), row(2, "before-restart"));
        var source = rows(row(2, "before-restart"), row(3, "while-paused"));
        var state = probe.checkpoint("RUNNING", false);
        var offsets = probe.offsets(probe.channel, false);

        long start = System.nanoTime();
        assertThatThrownBy(() -> awaitColdResume(target, source,
                () -> { throw new AssertionError("Stale rows must fail before the channel check"); },
                probe.cache, probe.previous, probe.output::add))
                .isInstanceOf(ConditionTimeoutException.class)
                .hasMessageContaining("orders").hasMessageContaining("before-restart").hasMessageContaining("while-paused")
                .hasMessageNotContaining("private-");
        assertThat(System.nanoTime() - start).isGreaterThanOrEqualTo(TimeUnit.SECONDS.toNanos(60));
        probe.assertReport(state, offsets, "RUNNING", TimeoutProbe.MATCH);
    }

    // Only the stale target needs to wait. Exercise each independent cache outcome directly.
    @ParameterizedTest
    @CsvSource({
            "stateFailure,   unavailable, match",
            "channelFailure, RUNNING,     channel=unavailable",
            "bothFailures,   unavailable, channel=unavailable",
            "missing,        missing,     channel=missing",
            "changed,        RUNNING,     anchorMatchesSavedAck=false ackMatchesSavedAck=false",
            "noAck,          RUNNING,     anchorMatchesSavedAck=true ackMatchesSavedAck=missing",
            "noAnchor,       RUNNING,     anchorMatchesSavedAck=missing ackMatchesSavedAck=true",
            "invalidState,   unavailable, match"
    })
    void diagnosticReadsAreBoundedAndDoNotDiscloseCacheValues(String mode, String expectedState, String progress) {
        var probe = new TimeoutProbe();
        switch (mode) {
            case "changed" -> {
                probe.window.put("anchor", "private-anchor");
                probe.channel.put("cursor", new Document("sinkAcked", new Document("token", "private-new")));
            }
            case "noAck" -> probe.channel.put("cursor", new Document());
            case "noAnchor" -> probe.window.remove("anchor");
        }
        String value = mode.equals("invalidState") ? "private-invalid" : "RUNNING";
        var state = probe.checkpoint(mode.equals("missing") ? null : value,
                mode.equals("stateFailure") || mode.equals("bothFailures"));
        var offsets = probe.offsets(mode.equals("missing") ? null : probe.channel,
                mode.equals("channelFailure") || mode.equals("bothFailures"));

        reportColdResumeTimeout(probe.cache, probe.previous, probe.output::add);

        String expected = switch (progress) {
            case "match" -> TimeoutProbe.MATCH;
            case "channel=missing", "channel=unavailable" -> progress;
            default -> TimeoutProbe.WINDOW + progress;
        };
        probe.assertReport(state, offsets, expectedState, expected);
    }

    private static MongoCollection<Document> rows(Document... records) {
        MongoCollection<Document> collection = mock(MongoCollection.class);
        FindIterable<Document> query = mock(FindIterable.class);
        when(collection.find()).thenReturn(query);
        doReturn(new ArrayList<>(List.of(records))).when(query).into(any(ArrayList.class));
        return collection;
    }

    private static final class TimeoutProbe {
        private static final String PREFIX = "Cold Direct resume after timeout: checkpoint=";
        private static final String WINDOW = "previousEpoch=1 epoch=2 recorded=1 settled=0 ";
        private static final String MATCH = WINDOW + "anchorMatchesSavedAck=true ackMatchesSavedAck=true";

        private final MongoDatabase cache = mock(MongoDatabase.class);
        private final Document previous = new Document("_id", "private-channel")
                .append("current", new Document("epoch", 1L))
                .append("cursor", new Document("sinkAcked", new Document("token", "private-token")));
        private final Document window = new Document("epoch", 2L).append("recordedThrough", 1L)
                .append("settledThrough", 0L).append("anchor", "private-token");
        private final Document channel = new Document(previous).append("current", window);
        private final List<String> output = new ArrayList<>();

        private Runnable checkpoint(String state, boolean fail) {
            return read(SystemCollections.CACHE_PIPELINE_STATE, "srs_handoff",
                    state == null ? null : new Document("stateJson", state), fail);
        }

        private Runnable offsets(Document result, boolean fail) {
            return read(SystemCollections.DIRECT_CHANNEL_OFFSETS, previous.getString("_id"), result, fail);
        }

        private Runnable read(SystemCollections table, String id, Document result, boolean fail) {
            MongoCollection<Document> raw = mock(MongoCollection.class);
            MongoCollection<Document> bounded = mock(MongoCollection.class);
            FindIterable<Document> query = mock(FindIterable.class, RETURNS_SELF);
            var filter = new Document("_id", id);
            when(cache.getCollection(table.collectionName())).thenReturn(raw);
            when(raw.withTimeout(500, TimeUnit.MILLISECONDS)).thenReturn(bounded);
            when(bounded.find(filter)).thenReturn(query);
            if (fail) when(query.first()).thenThrow(new IllegalStateException("private-exception"));
            else when(query.first()).thenReturn(result);
            return () -> {
                verify(cache).getCollection(table.collectionName());
                verify(raw).withTimeout(500, TimeUnit.MILLISECONDS);
                verify(bounded).find(filter);
                if (table == SystemCollections.CACHE_PIPELINE_STATE) verify(query).projection(new Document("stateJson", 1));
                verify(query).first();
                verifyNoMoreInteractions(raw, bounded, query);
            };
        }

        private void assertReport(Runnable state, Runnable offsets, String checkpoint, String progress) {
            assertThat(output).containsExactly(PREFIX + checkpoint + " " + progress);
            state.run();
            offsets.run();
            verifyNoMoreInteractions(cache);
        }
    }

    private void withApp(String label, Set<String> tables, Verification verification) throws Exception {
        withApp(label, tables, false, Set.of(), verification);
    }

    @Test
    void sourcePagesBatchCaptureAndReplicaEnrichment() throws Exception {
        withApp("srs_source_page_budget", Set.of(TABLE), false, Set.of(), fixture -> {
            var port = fixture.port();
            var source = (io.tapstate.core.model.SourceResource) port.artifacts().get("input").orElseThrow();
            var disabled = new io.tapstate.core.model.Srs(null, "3d", null, null, false);
            var peers = java.util.stream.IntStream.range(0, 200).mapToObj(index ->
                    (io.tapstate.core.model.Resource) new io.tapstate.core.model.SourceResource(
                            "peer-" + index, null, source.connector(), source.config(), source.mode(),
                            source.tables(), disabled, null)).toList();
            port.artifacts().saveAll(peers);
            var management = port.srsManagement();
            await().atMost(BOUND).untilAsserted(() ->
                    assertThat(management.source("input").orElseThrow().logState())
                            .isEqualTo(io.tapstate.spi.store.SrsManagementViews.LogState.RUNNING));
            var small = observeColdSourcePage(fixture, 1, () -> observeSources(management, 1));
            var full = observeColdSourcePage(fixture, 1, () -> observeSources(management, 200));
            assertThat(full.started()).as("a larger page avoids one enrichment per Source")
                    .isLessThanOrEqualTo(small.started() + 12);
        });
    }

    @Test
    void httpSourcePageBatchesScopeReadsForDistinctPreparedCaptures() throws Exception {
        withApp("srs_distinct_capture_page", Set.of(TABLE), false, Set.of(), fixture -> {
            var primary = (io.tapstate.core.model.SourceResource) fixture.port().artifacts().get("input").orElseThrow();
            var sources = new java.util.ArrayList<io.tapstate.core.model.Resource>();
            try (var mongo = MongoClients.create(MONGO.getReplicaSetUrl())) {
                for (int index = 0; index < 5; index++) {
                    String database = fixture.source().getName() + "_p" + index;
                    mongo.getDatabase(database).getCollection(TABLE).insertOne(row(1, TABLE));
                    var settings = new java.util.HashMap<>(primary.config());
                    settings.put("uri", MONGO.getReplicaSetUrl(database));
                    settings.put("database", database);
                    sources.add(new io.tapstate.core.model.SourceResource("page-" + index, null, primary.connector(),
                            settings, primary.mode(), primary.tables(), primary.srs(), null));
                }
            }
            fixture.port().artifacts().saveAll(sources);
            observeSourceHttpPage(fixture.http(), 6); // Wait for every capture to publish a checkpoint.
            var small = observeColdSourcePage(fixture, 6, () -> observeSourceHttpPage(fixture.http(), 1));
            var full = observeColdSourcePage(fixture, 6, () -> observeSourceHttpPage(fixture.http(), 6));
            assertThat(full.collectionCommands().getOrDefault("find:workload_claims", 0))
                    .as("scope and lease proofs do not add claim finds per capture").isZero();
            assertThat(small.collectionCommands()).containsEntry("aggregate:srs_chains", 1);
            assertThat(full.collectionCommands()).containsEntry("aggregate:srs_chains", 1);
            assertThat(full.started()).as("cold page overhead remains bounded as distinct captures are added")
                    .isLessThanOrEqualTo(small.started() + 8);
        });
    }

    private static CloudReadCommandProbe.Observation observeColdSourcePage(Fixture fixture, int captures,
            java.util.function.Supplier<CloudReadCommandProbe.Observation> read) {
        var chains = SystemCollections.SRS_CHAINS.on(fixture.cache());
        var checkpoint = new Document("checkpoint", new Document("$type", "object"));
        // Change only the proof fingerprint. Retry if background maintenance verified it before the page read.
        return await().atMost(Duration.ofSeconds(5)).until(() -> {
            assertThat(chains.updateMany(checkpoint, new Document("$currentDate", new Document("checkpointAt", true)))
                    .getMatchedCount()).isEqualTo(captures);
            return read.get();
        }, observed -> observed.collectionCommands().containsKey("aggregate:srs_chains"));
    }

    private CloudReadCommandProbe.Observation observeSourceHttpPage(RestClient http, int limit) {
        var pageType = new ParameterizedTypeReference<List<SrsManagementViews.Source>>() {};
        await().atMost(BOUND).untilAsserted(() -> {
            var page = http.get().uri("/api/srs/sources?limit=" + limit + "&offset=0")
                    .header(SOURCE_PAGE_PROBE, "true").retrieve().body(pageType);
            assertThat(page).hasSize(limit)
                    .allMatch(source -> source.logState() == SrsManagementViews.LogState.RUNNING);
            assertThat(page).extracting(SrsManagementViews.Source::capture).doesNotHaveDuplicates();
        });
        var commands = sourcePageCommands.get();
        assertThat(commands).isNotNull();
        System.out.println("srs-distinct-http-page limit=" + limit + " commands=" + commands.started()
                + " byCollection=" + commands.collectionCommands());
        return commands;
    }

    private FilterRegistrationBean<OncePerRequestFilter> sourcePageProbe() {
        var registration = new FilterRegistrationBean<OncePerRequestFilter>(new OncePerRequestFilter() {
            @Override protected void doFilterInternal(jakarta.servlet.http.HttpServletRequest request,
                    jakarta.servlet.http.HttpServletResponse response, jakarta.servlet.FilterChain chain)
                    throws jakarta.servlet.ServletException, java.io.IOException {
                if (request.getHeader(SOURCE_PAGE_PROBE) == null) {
                    chain.doFilter(request, response);
                    return;
                }
                try (var probe = new CloudReadCommandProbe()) {
                    chain.doFilter(request, response);
                    sourcePageCommands.set(probe.observation());
                }
            }
        });
        registration.setOrder(Integer.MIN_VALUE);
        return registration;
    }

    private static CloudReadCommandProbe.Observation observeSources(SrsManagementViews management, int limit) {
        try (var probe = new CloudReadCommandProbe()) {
            assertThat(management.sources(0, limit)).hasSize(limit);
            var observed = probe.observation();
            assertThat(observed.started()).isPositive();
            System.out.println("srs-source-page limit=" + limit + " commands=" + observed.started()
                    + " byCollection=" + observed.collectionCommands());
            return observed;
        }
    }

    private void withApp(String label, Set<String> tables, boolean preImage, Set<String> initialReplicas,
            Verification verification) throws Exception {
        withApp(label, tables, preImage, initialReplicas, verification, cache -> {}, null);
    }

    private void withApp(String label, Set<String> tables, boolean preImage, Set<String> initialReplicas,
            Verification verification, java.util.function.Consumer<MongoDatabase> afterClose, Verification afterRestart) throws Exception {
        var binding = NativeAppStorage.createOnPremWithAdmin(MONGO, label, "admin", "fixture-srs-password");
        String publishedJar = System.getProperty("tapstate.pdk.it.mongodb-jar");
        Path original = publishedJar == null ? CloudConnectorTestInputs.seedDirectory().resolve("mongodb-connector.jar")
                : Path.of(publishedJar);
        assertThat(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(original))))
                .isEqualTo(CONNECTOR_SHA256);
        try (MongoClient mongo = MongoClients.create(binding.configurationUri())) {
            var source = mongo.getDatabase(binding.masterDatabase() + "_source");
            for (String table : tables) {
                if (preImage) source.runCommand(new Document("create", table)
                        .append("changeStreamPreAndPostImages", new Document("enabled", true)));
                source.getCollection(table).insertOne(row(1, table));
            }

            String capture;
            try (var app = boot(binding)) {
                var fixture = fixture(app, binding, mongo, source, tables, preImage);
                var child = NativeAppStorage.business(app);
                try (var jar = Files.newInputStream(original)) {
                    child.getBean(LocalConnectorRuntime.class).artifacts().install(jar, Origin.UPLOAD, "mongodb", null);
                }
                fixture.applySources();
                if (initialReplicas.isEmpty()) {
                    verification.run(fixture);
                    if (afterRestart == null) return;
                    capture = null;
                } else {
                    capture = (String) fixture.get(SOURCE_PATH).get("capture");
                    await().atMost(BOUND).ignoreException(HttpClientErrorException.NotFound.class)
                            .untilAsserted(() -> assertThat(fixture.get(SOURCE_PATH + "/replicas/" + TABLE + "?capture=" + capture))
                                    .containsEntry("state", "EXCLUDED"));
                }
            }

            afterClose.accept(mongo.getDatabase(binding.cacheDatabase()));
            if (!initialReplicas.isEmpty()) {
                // Persist both intents before the first replica coordinator is able to place either table.
                var connection = new MongoConnectionSettings(binding.configurationUri(), null, Duration.ofSeconds(5));
                try (var config = MongoConfigurationDomain.openExisting(connection)) {
                    var settings = config.srsReplicaSettings();
                    for (String table : initialReplicas) {
                        var id = new SrsReplicaSettingsStore.Identity("input", capture, source.getName(), "", table);
                        var key = new SrsReplicaSettingsStore.RowKey(SrsReplicaSettingsStore.KeyKind.DISCOVERED, List.of("_id"));
                        assertThat(settings.compareAndSave(id, settings.configurationRevision(), true, key)).isPresent();
                    }
                }
            }
            try (var app = boot(binding)) {
                var reopened = fixture(app, binding, mongo, source, tables, preImage);
                (afterRestart == null ? verification : afterRestart).run(reopened);
            }
        }
    }

    private ConfigurableApplicationContext boot(NativeAppStorage binding) {
        return new SpringApplicationBuilder(Bootstrap.class).environment(CloudFixtureEnvironment.isolated())
                .initializers(context -> context.getBeanFactory().registerSingleton("srsSourcePageProbe", sourcePageProbe()))
                .run(
                "--server.address=127.0.0.1", "--server.port=0", "--logging.level.root=ERROR",
                "--tapstate.store.mongo.uri=" + binding.configurationUri(), "--tapstate.hz.member-port=0",
                "--tapstate.hz.jet.cooperative-thread-count=2", "--tapstate.connectors.seed-dir=" + work.resolve("no-seeds"),
                "--tapstate.connectors.plugins-dir=" + work.resolve("plugins"),
                "--tapstate.connectors.drop-dir=" + work.resolve("no-drops"),
                "--tapstate.control.auth.jwt-secret=srs-module-fixture-signing-key");
    }

    private Fixture fixture(ConfigurableApplicationContext app, NativeAppStorage binding, MongoClient mongo,
            MongoDatabase source, Set<String> tables, boolean preImage) {
        NativeAppStorage.awaitBusiness(app);
        var tokens = NativeAppStorage.business(app).getBean(TokenService.class);
        var token = tokens.create(Scope.WRITE);
        var http = RestClient.builder().baseUrl("http://127.0.0.1:"
                + ((WebServerApplicationContext) app).getWebServer().getPort())
                .defaultHeader("Authorization", "Bearer " + token).build();
        return new Fixture(http, tokens.authenticate(token).orElseThrow().subject(), source, mongo.getDatabase(binding.masterDatabase()), mongo.getDatabase(binding.cacheDatabase()),
                mongo.getDatabase(binding.configurationDatabase()), tables, preImage,
                NativeAppStorage.business(app).getBean(ThreeLayerStorePort.class));
    }

    private static Document row(long id, String value) {
        return new Document("_id", id).append("payload", value).append("obsolete", "retire");
    }

    private static long number(Map<?, ?> value, String field) {
        return ((Number) value.get(field)).longValue();
    }

    private static long acknowledged(Map<?, ?> value) {
        return value.get("appliedThrough") instanceof Number sequence ? sequence.longValue() : -1;
    }

    private interface Verification {
        void run(Fixture fixture) throws Exception;
    }

    private record PausedBoundary(String chain, String consumer, Document cursor) {}

    private record Fixture(RestClient http, String subject, MongoDatabase source, MongoDatabase target, MongoDatabase cache,
            MongoDatabase configuration, Set<String> tables, boolean preImage, ThreeLayerStorePort port) {

        MongoCollection<Document> source(String table) { return source.getCollection(table); }

        Document directChannel() {
            return SystemCollections.DIRECT_CHANNEL_OFFSETS.on(cache)
                    .find(new Document("_id.scope.pipelineId", PIPELINE)).first();
        }

        Document replicaControl(String table) {
            return SystemCollections.SRS_REPLICA_CONTROL.on(cache)
                    .find(new Document("_id.sourceId", "input").append("_id.table", table)).first();
        }

        Map<String, Object> get(String path) {
            return http.get().uri(path).retrieve().body(new ParameterizedTypeReference<>() {});
        }

        void post(String path, Map<String, ?> body) {
            http.post().uri(path).contentType(MediaType.APPLICATION_JSON).body(body).retrieve().toBodilessEntity();
        }

        void updateReplica(String table, String capture) {
            updateReplica(table, capture, Map.of("enabled", true));
        }

        void updateReplica(String table, String capture, Map<String, ?> edit) {
            http.put().uri(SOURCE_PATH + "/replicas/" + table + "?capture=" + capture)
                    .contentType(MediaType.APPLICATION_JSON).body(edit).retrieve().toBodilessEntity();
        }

        Map<?, ?> ready(String table, String capture) {
            String path = SOURCE_PATH + "/replicas/" + table + "?capture=" + capture;
            return await().atMost(BOUND).ignoreException(HttpClientErrorException.NotFound.class)
                    .until(() -> get(path), replica -> "READY".equals(replica.get("state")));
        }

        void command(String command) { post("/api/pipelines/" + PIPELINE + ":" + command, Map.of()); }

        PausedBoundary provedSharedBoundary() {
            var membership = SystemCollections.SRS_CONSUMERS.on(cache)
                    .find(new Document("pipelineId", PIPELINE).append("sourceId", "input").append("detached", false))
                    .first();
            if (membership == null) return null;
            String chain = membership.get("_id", Document.class).getString("chain");
            String consumer = SrsConsumerId.of(PIPELINE, "input").value();
            var cursor = sharedCursor(chain, consumer);
            if (cursor == null) return null;
            var progress = cursor.get("progress", Document.class);
            var acknowledged = progress == null ? null : progress.get("sinkAcked", Document.class);
            if (acknowledged == null || acknowledged.getString("token") == null) return null;
            long sequence = cursor.getList("ringDoneThrough", Document.class, List.of()).stream()
                    .filter(position -> TABLE.equals(position.getString("table")))
                    .mapToLong(position -> position.getLong("sequence")).findFirst().orElse(-1L);
            var indexed = SystemCollections.SRS_BATCH_CHECKPOINTS.on(cache)
                    .find(new Document("chain", chain).append("token", acknowledged.getString("token"))
                            .append("tables", new Document("$elemMatch", new Document("table", TABLE)
                                    .append("sequence", sequence))))
                    .first();
            return indexed == null ? null : new PausedBoundary(chain, consumer, cursor);
        }

        Document sharedCursor(String chain, String consumer) {
            return SystemCollections.CACHE_SRS_CONSUMER_OFFSETS.on(cache)
                    .find(new Document("_id.chain", chain).append("_id.consumer", consumer)).first();
        }

        void applyPipeline(boolean shared) {
            String document = """
                    version: tapstate/v1
                    kind: pipeline
                    id: %s
                    source: [ { id: input, srs: %s } ]
                    settings: { read_mode: snapshot_and_cdc }
                    serve:
                      from: orders
                      sync:
                        - source: srs_output
                          on_full_load: clear
                    """.formatted(PIPELINE, shared);
            applyPipelineDraft(document);
        }

        void applyAggregate(boolean override) {
            String nodeConfig = override ? ", nodeConfig: {preImage: true}" : "";
            applyPipelineDraft("""
                    version: tapstate/v1
                    kind: pipeline
                    id: %s
                    source: [{ id: input, srs: true%s }]
                    settings: { read_mode: snapshot_and_cdc }
                    transforms:
                      - id: totals
                        from: [orders]
                        type: aggregate
                        key: [payload]
                        groupBy: { bucket: $obsolete }
                        fields: { order_count: { count: true } }
                    serve:
                      from: totals
                      sync: [{ source: srs_output, write_mode: upsert, on_full_load: clear }]
                    """.formatted(PIPELINE, nodeConfig));
        }

        private void applyPipelineDraft(String document) {
            var drafts = new java.util.ArrayList<>(sourceDrafts());
            drafts.add(Map.of("source", PIPELINE + ".tap.yml", "content", document));
            post("/api/artifacts:apply", Map.of("drafts", drafts));
        }

        void applyLogOwners(boolean primaryEnabled, boolean peerEnabled) {
            var drafts = sourceDrafts();
            String input = drafts.getFirst().get("content");
            String primary = primaryEnabled ? input : input.replace("enabled: true", "enabled: false");
            String peer = input.replace("id: input", "id: peer");
            if (!peerEnabled) peer = peer.replace("enabled: true", "enabled: false");
            post("/api/artifacts:apply", Map.of("drafts", List.of(
                    Map.of("source", "input.tap.yml", "content", primary),
                    Map.of("source", "peer.tap.yml", "content", peer), drafts.getLast())));
        }

        void applySources() {
            post("/api/artifacts:apply", Map.of("drafts", sourceDrafts()));
            post("/api/connections:discover-schema", Map.of("id", "input", "connectorId", "mongodb",
                    "settings", Map.of("uri", MONGO.getReplicaSetUrl(source.getName()), "database", source.getName(),
                            "preImage", preImage)));
        }

        private List<Map<String, String>> sourceDrafts() {
            String input = """
                    version: tapstate/v1
                    kind: source
                    id: input
                    connector: mongodb
                    config: { uri: "%s", database: "%s", preImage: %s }
                    mode: cdc
                    srs: { enabled: true, retention: 3d }
                    tables: [%s]
                    """.formatted(MONGO.getReplicaSetUrl(source.getName()), source.getName(), preImage,
                            String.join(", ", tables.stream().sorted().toList()));
            String output = """
                    version: tapstate/v1
                    kind: source
                    id: srs_output
                    connector: mongodb
                    config: { uri: "%s", database: "%s" }
                    """.formatted(MONGO.getReplicaSetUrl(target.getName()), target.getName());
            return List.of(Map.of("source", "input.tap.yml", "content", input),
                    Map.of("source", "srs_output.tap.yml", "content", output));
        }
    }
}
