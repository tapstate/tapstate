package io.tapstate.e2e;

import io.tapstate.testsupport.RequiresCloudReleaseInputs;

import com.mongodb.client.MongoClients;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.testsupport.RequiresDocker;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;

/** A cold target connector is first opened by Views, without a preceding pipeline run warming it. */
@RequiresDocker
@RequiresCloudReleaseInputs
class ColdViewsConnectorLoadingIT {
    @Test
    @Timeout(120)
    void coldAtlasTargetRetainsLiveStatisticsWithoutPrivateDependencyParentMisses(@TempDir Path temporary) throws Exception {
        try (var storage = PreparedNativeStore.createCloud();
             var runtime = new AtlasRuntime(storage);
             var server = runtime.launch(Tiers.IN_PROCESS, List.of());
             var data = MongoClients.create(storage.masterUri())) {
            var database = data.getDatabase(storage.masterDatabase());
            for (String table : List.of("orders", "lines", "customers"))
                database.getCollection(table).insertOne(new Document("_id", "one").append("order_id", "one"));
            var control = runtime.control(server, true);
            var settings = Map.<String, Object>of("isUri", true, "uri", storage.masterUri());
            control.apply(Map.of("input.tap.yml", source("input", "mongodb", settings, "mode: cdc\ntables: [orders, lines, customers]\n"),
                    "target.tap.yml", source("target", "mongodb-atlas", settings, ""),
                    "pipeline.tap.yml", """
                            version: tapstate/v1
                            kind: pipeline
                            id: cold-nest
                            source: input
                            transforms:
                              - id: assembled
                                type: nest
                                from: {r: orders, l: lines, c: customers}
                                root:
                                  from: r
                                  key: [_id]
                                  embed:
                                    - {from: l, on: {order_id: _id}, as: array, path: lines, arrayKey: [_id]}
                                    - {from: c, on: {order_id: _id}, as: object, path: customer}
                            serve: {from: assembled, sync: [{source: target}]}
                            """));
            control.discoverSchema("input", "mongodb", settings);
            Path events = temporary.resolve("cold-target.jfr");
            try (var recording = new Recording()) {
                recording.enable("jdk.JavaExceptionThrow").withoutStackTrace();
                recording.start();
                assertStatistics(control, storage, 1L);
                recording.stop();
                recording.dump(events);
            }
            var rejectedPrivateTypes = RecordingFile.readAllEvents(events).stream()
                    .filter(event -> ClassNotFoundException.class.getName().equals(event.getClass("thrownClass").getName()))
                    .map(event -> event.getString("message")).filter("org.bson.Document"::equals).toList();
            assertThat(rejectedPrivateTypes).as("the cold connector loads its bundled BSON dependency directly").isEmpty();
            database.getCollection("orders").insertOne(new Document("_id", "two"));
            assertStatistics(control, storage, 2L);
        }
    }

    private static String source(String id, String connector, Map<String, Object> settings, String selection) {
        return "version: tapstate/v1\nkind: source\nid: " + id + "\nconnector: " + connector
                + "\nconfig: " + JsonWriter.write(settings) + "\n" + selection;
    }

    private static void assertStatistics(ControlPlane control, PreparedNativeStore storage, long documents) {
        var response = control.sourceResponse("GET", "/api/views", null, null, Duration.ofSeconds(30));
        assertThat(response.statusCode()).isEqualTo(200);
        var body = (Map<?, ?>) JsonReader.parse(response.body());
        assertThat((List<?>) body.get("unresolved")).isEmpty();
        assertThat((List<?>) body.get("items")).singleElement().satisfies(value -> {
            var item = (Map<?, ?>) value;
            assertThat(((Number) item.get("documents")).longValue()).isEqualTo(documents);
            assertThat(((Number) item.get("sizeBytes")).longValue()).isNotNegative();
            assertThat(item.get("location")).isEqualTo(Map.of("storeId", "target",
                    "database", storage.masterDatabase(), "collection", "orders"));
        });
    }
}
