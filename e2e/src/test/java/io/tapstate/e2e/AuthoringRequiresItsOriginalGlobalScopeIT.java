package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.common.JsonReader;
import io.tapstate.testsupport.RequiresDocker;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;

/** Removing a CONFIG scope and inspecting durable rollback have no declarative specification words. */
@RequiresDocker
class AuthoringRequiresItsOriginalGlobalScopeIT {

    @Test
    void missingGlobalScopeKeepsItsDiagnosticAndRollsBackTheWholeHttpBatch(@TempDir Path directory) throws Exception {
        // Keep background CACHE samples from advancing the separate alert write fence.
        try (var storage = PreparedNativeStore.create();
                var config = MongoClients.create(storage.configurationUri());
                var server = InProcessServer.startPrepared(storage, List.of("--tapstate.storage.cache-rtt.enabled=false"))) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID,
                    Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            var source = Workspaces.cdcSourceYaml("scope_input", Files.createDirectory(directory.resolve("source")));
            String target = Workspaces.targetYaml("scope_target", Files.createDirectory(directory.resolve("target")));
            String pipeline = Workspaces.pipelineYaml("scope_flow", "scope_input", "scope_target", "orders");
            var drafts = Map.of("drafts", List.of(Map.of("content", source),
                    Map.of("content", target), Map.of("content", pipeline)));
            var database = config.getDatabase(storage.configurationDatabase());
            var notes = SystemCollections.PDK_NOTE_SCOPES.on(database);
            var global = notes.find(new Document("ownerKind", "GLOBAL")).first();
            assertThat(global).isNotNull();
            var alertNodes = SystemCollections.ALERT_NODE_LIFECYCLES.on(database);
            // Capture the CONFIG snapshot after the background observer registers its node.
            Await.until("the original node alert registration", Duration.ofSeconds(20),
                    () -> alertNodes.find().limit(1).first() != null,
                    () -> "the alert node lifecycle collection is empty");
            var revision = SystemCollections.CONFIGURATION_VERSION.on(database).find().first();
            var mappings = SystemCollections.OPERATOR_GENERATIONS.on(database).find().into(new ArrayList<>());
            var scopes = notes.find().into(new ArrayList<>());
            try (var fault = server.aroundAuthoringWrite(
                    () -> assertThat(notes.deleteOne(new Document("_id", global.get("_id"))).getDeletedCount()).isOne(),
                    () -> notes.insertOne(global))) {
                var refused = control.sourceResponse("POST", "/api/artifacts:apply", drafts, null);
                assertThat(refused.statusCode()).as(refused.body()).isEqualTo(500);
                assertThat(Document.parse(refused.body())).containsEntry("code", "TS0480030");
            }
            assertThat(SystemCollections.SOURCES.on(database).find(new Document("_id", "scope_input")).first()).isNull();
            assertThat(SystemCollections.SOURCES.on(database).find(new Document("_id", "scope_target")).first()).isNull();
            assertThat(SystemCollections.PIPELINES.on(database).find(new Document("_id", "scope_flow")).first()).isNull();
            assertThat(notes.find().into(new ArrayList<>())).containsExactlyInAnyOrderElementsOf(scopes);
            assertThat(SystemCollections.OPERATOR_GENERATIONS.on(database).find().into(new ArrayList<>()))
                    .containsExactlyInAnyOrderElementsOf(mappings);
            assertThat(SystemCollections.CONFIGURATION_VERSION.on(database).find().first()).isEqualTo(revision);

            var accepted = control.sourceRequest("POST", "/api/artifacts:apply", drafts, null, 200);
            assertThat((List<?>) ((Map<?, ?>) JsonReader.parse(accepted.body())).get("outcomes")).hasSize(3);
            assertThat(SystemCollections.SOURCES.on(database).find(new Document("_id", "scope_input")).first()).isNotNull();
            assertThat(SystemCollections.SOURCES.on(database).find(new Document("_id", "scope_target")).first()).isNotNull();
            assertThat(SystemCollections.PIPELINES.on(database).find(new Document("_id", "scope_flow")).first()).isNotNull();
            assertThat(notes.countDocuments()).isGreaterThan(scopes.size());
            assertThat(SystemCollections.CONFIGURATION_VERSION.on(database).find().first().getLong("revision"))
                    .isGreaterThan(revision.getLong("revision"));
        }
    }
}
