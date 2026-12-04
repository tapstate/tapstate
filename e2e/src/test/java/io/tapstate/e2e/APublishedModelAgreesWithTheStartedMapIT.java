package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.dsl.NodeColumns;
import io.tapstate.core.dsl.NodeModelDerivation;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** The specification matchers do not expose schema history, model comparisons, or start pins. */
@RequiresDocker
class APublishedModelAgreesWithTheStartedMapIT {
    private static final String PIPELINE = "shared_model";

    @Test
    void mapRenameHasOneModelAtPublicationQueryAndStart(@TempDir Path directory) throws Exception {
        Path source = Files.createDirectory(directory.resolve("source"));
        Path target = Files.createDirectory(directory.resolve("target"));
        Files.writeString(source.resolve("orders.csv"), "id,amount\n7,70\n");
        Path jar = E2eConnectorJar.buildInto(directory);
        try (PreparedNativeStore storage = PreparedNativeStore.create();
                ServerHandle server = InProcessServer.startPrepared(storage);
                var client = MongoClients.create(storage.cacheUri())) {
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID, Files.readAllBytes(jar));
            control.discoverSchema("src", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
            String pipelineText = Examples.read(Examples.ROOT.resolve("a-map-renames-an-order-key/pipeline.tap.yml"));
            control.apply(Map.of("source.tap.yml", connection("src", source, true),
                    "target.tap.yml", connection("target", target, false), "pipeline.tap.yml", pipelineText));
            var rows = SystemCollections.CACHE_DERIVED_SCHEMAS.on(client.getDatabase(storage.cacheDatabase()));
            Document published = rows.find(new Document("_id", PIPELINE + ".mapped")).first();
            assertThat(published).isNotNull();
            List<Document> versions = published.getList("versions", Document.class);
            assertThat(versions).hasSize(1);
            Map<String, String> expected = columns(versions.getFirst());
            assertThat(expected).containsKeys("order_no", "amount").doesNotContainKey("id");
            assertThat(published).doesNotContainKey("pin");
            Document sourceModel = rows.find(new Document("_id", PIPELINE + ".src.orders")).first();
            assertThat(sourceModel).isNotNull();
            NodeColumns captured = NodeColumns.known(columns(sourceModel.getList("versions", Document.class).getFirst()));
            var editorModel = NodeModelDerivation.derive((PipelineResource) new DslParser().parse(pipelineText),
                    List.of(new NodeModelDerivation.SourceNode("src", "src", "src", "orders", "orders", captured)),
                    Set.of("src"), Map.of(), false);
            assertThat(editorModel.models().get("mapped").columns()).isEqualTo(expected);

            assertThat(queryColumns(control)).isEqualTo(expected);
            assertThat(rows.find(new Document("_id", PIPELINE + ".mapped")).first()).isEqualTo(published);

            control.lifecycle(PIPELINE, LifecycleVerb.START);
            Path written = target.resolve("orders.csv");
            Map<String, String> expectedRow = Map.of("order_no", "7", "amount", "70");
            Await.until("renamed row to reach its target", Duration.ofSeconds(90),
                    () -> expectedRow.equals(csvRow(contents(written))),
                    () -> "target=" + contents(written) + ", state=" + control.state(PIPELINE) + ", logs=" + control.logs(PIPELINE));
            Document started = rows.find(new Document("_id", PIPELINE + ".mapped")).first();
            assertThat(started).isNotNull();
            assertThat(started.getList("versions", Document.class)).hasSize(1);
            assertThat(columns(started.getList("versions", Document.class).getFirst())).isEqualTo(expected);
            assertThat(started.getLong("pin")).isEqualTo(0L);
            assertThat(queryColumns(control)).isEqualTo(expected);
        }
    }

    private static Map<String, String> queryColumns(ControlPlane control) {
        Map<?, ?> mapped = control.derivedSchemas(PIPELINE).stream().filter(Map.class::isInstance).map(Map.class::cast)
                .filter(report -> "mapped".equals(report.get("step"))).findFirst().orElseThrow();
        Map<String, String> result = new LinkedHashMap<>();
        for (Object raw : (List<?>) mapped.get("columns")) {
            Map<?, ?> column = (Map<?, ?>) raw;
            assertThat(column.get("recorded")).isEqualTo(column.get("derived"));
            result.put((String) column.get("column"), (String) column.get("derived"));
        }
        return result;
    }

    private static Map<String, String> columns(Document version) {
        Map<String, String> result = new LinkedHashMap<>();
        for (Document field : version.getList("columns", Document.class)) result.put(field.getString("name"), field.getString("type"));
        return result;
    }

    private static String connection(String id, Path directory, boolean capture) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: e2e_file
                config: { uri: "%s" }
                %s
                """.formatted(id, directory, capture ? "mode: cdc\ntables: [orders]" : "");
    }

    private static Map<String, String> csvRow(String csv) {
        List<String> lines = csv.lines().toList();
        if (lines.size() != 2) return Map.of();
        // This fixture's headers are plain identifiers and its row contains only unquoted numbers.
        String[] headers = lines.getFirst().split(",", -1);
        String[] cells = lines.getLast().split(",", -1);
        if (headers.length != cells.length) return Map.of();
        Map<String, String> row = new LinkedHashMap<>();
        for (int i = 0; i < headers.length; i++) {
            if (row.put(headers[i], cells[i]) != null) return Map.of();
        }
        return row;
    }

    private static String contents(Path file) {
        try {
            return Files.exists(file) ? Files.readString(file) : "";
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }
}
