package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import io.tapstate.testsupport.DockerGate;
import io.tapstate.adapters.mongostore.SystemCollections;
import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * HTTP discovery reclaims persisted abandoned generations without sweeping active writers.
 * The declarative vocabulary cannot seed unpublished schema generations or inspect writer leases,
 * so this case uses Mongo only for fault-state setup and persistence assertions.
 */
class SchemaReclamationIT {

    private static final String SOURCE_ID = "src_reclamation";

    @TempDir
    private Path connectorJars;

    @TempDir
    private Path sourceDirectory;

    @BeforeAll
    static void requireDocker() {
        DockerGate.require();
    }

    @Test
    void rediscoveryReclaimsAbandonedTablesAndPreservesActiveAndCurrentTables() throws Exception {
        Path connectorJar = E2eConnectorJar.buildInto(connectorJars);
        Files.writeString(sourceDirectory.resolve("orders.csv"), "id,amount\n1,12\n");
        String previous = System.setProperty("tapstate.e2e.connectors-dir", connectorJars.toString());
        try (PreparedNativeStore storage = PreparedNativeStore.create();
             ServerHandle server = Tiers.IN_PROCESS.launch(storage);
             var client = MongoClients.create(storage.cacheUri())) {
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID, Files.readAllBytes(connectorJar));
            control.apply(Map.of("source.tap.yml", """
                    version: tapstate/v1
                    kind: source
                    id: src_reclamation
                    connector: e2e_file
                    config: { uri: "%s" }
                    mode: cdc
                    tables: [ orders ]
                    """.formatted(sourceDirectory)));
            control.discoverSchema(SOURCE_ID, E2eConnectorJar.CONNECTOR_ID,
                    Map.of("uri", sourceDirectory.toString()));

            var schemas = SystemCollections.CACHE_SOURCE_SCHEMAS.on(client.getDatabase(storage.cacheDatabase()));
            var envelope = schemas.find(new Document("_id", SOURCE_ID)).first();
            assertThat(envelope).isNotNull();
            var scope = envelope.get("cacheScope", Document.class);
            assertThat(scope).containsEntry("clusterId", storage.clusterId());
            String original = envelope.getString("generation");
            Document table = schemas.find(new Document("_id", SOURCE_ID + "." + original + ".0")
                    .append("cacheScope", scope)).first();
            assertThat(table).containsEntry("name", "orders").containsEntry("generation", original);
            String abandoned = UUID.randomUUID().toString();
            String active = UUID.randomUUID().toString();
            // Persist the state left after table insertion but before envelope publication. Copy a
            // real discovered table so the fixture retains the product's physical schema payload.
            schemas.insertOne(unpublished(table, abandoned));
            schemas.insertOne(unpublished(table, active));
            schemas.updateOne(new Document("_id", SOURCE_ID).append("cacheScope", scope),
                    new Document("$set", new Document("_writers." + abandoned, new Date(0)))
                            .append("$currentDate", new Document("_writers." + active, true))
                            .append("$inc", new Document("_revision", 1L)));
            assertInventory(schemas, scope, original, abandoned, active);
            assertThat(control.connectionSchemaTables(SOURCE_ID)).containsExactly("orders");

            control.discoverSchema(SOURCE_ID, E2eConnectorJar.CONNECTOR_ID,
                    Map.of("uri", sourceDirectory.toString()));

            assertThat(control.connectionSchemaTables(SOURCE_ID)).containsExactly("orders");
            assertThat(control.sourceSchemaTables(SOURCE_ID)).containsExactly("orders");
            String current = schemas.find(new Document("_id", SOURCE_ID).append("cacheScope", scope))
                    .first().getString("generation");
            assertThat(current).isNotBlank().isNotIn(original, abandoned, active);
            assertInventory(schemas, scope, current, active);
        } finally {
            if (previous == null) {
                System.clearProperty("tapstate.e2e.connectors-dir");
            } else {
                System.setProperty("tapstate.e2e.connectors-dir", previous);
            }
        }
    }

    private static void assertInventory(MongoCollection<Document> schemas, Document scope,
            String current, String... unpublished) {
        var envelope = schemas.find(new Document("_id", SOURCE_ID).append("cacheScope", scope)).first();
        assertThat(envelope).containsEntry("generation", current).containsEntry("tableCount", 1);
        var directory = schemas.find(new Document("_id", new Document("discoverySource", SOURCE_ID))
                .append("cacheScope", scope)).first();
        assertThat(directory).containsEntry("generation", current);
        var tableKeys = new Document("$gte", SOURCE_ID + ".").append("$lt", SOURCE_ID + "/");
        var tables = schemas.find(new Document("_id", tableKeys).append("cacheScope", scope))
                .into(new ArrayList<>());
        var generations = new ArrayList<>(List.of(unpublished));
        generations.add(current);
        assertThat(tables).extracting(row -> row.getString("generation"))
                .containsExactlyInAnyOrderElementsOf(generations);
        assertThat(tables).allSatisfy(row -> assertThat(row).containsEntry("name", "orders")
                .containsEntry("order", 0).containsEntry("_id", SOURCE_ID + "." + row.getString("generation") + ".0"));
    }

    private static Document unpublished(Document table, String generation) {
        return new Document(table)
                .append("_id", SOURCE_ID + "." + generation + "." + table.getInteger("order"))
                .append("generation", generation);
    }
}
