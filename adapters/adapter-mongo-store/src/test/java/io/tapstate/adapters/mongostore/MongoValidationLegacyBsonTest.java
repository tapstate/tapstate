package io.tapstate.adapters.mongostore;

import io.tapstate.core.validation.ValidationKey;
import io.tapstate.core.validation.ValidationMethod;
import io.tapstate.core.validation.ValidationMode;
import org.bson.Document;
import org.bson.RawBsonDocument;
import org.bson.codecs.DocumentCodec;
import org.bson.types.Binary;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Properties;
import java.util.zip.GZIPInputStream;

import static org.assertj.core.api.Assertions.assertThat;

class MongoValidationLegacyBsonTest {
    @Test
    void readsBoundV1WithExactWideNumberAndBinarySample() throws Exception {
        var roots = verify("v1", false, 1);
        assertThat(roots).singleElement().satisfies(row -> {
            assertThat(finding(row)).isEqualTo("mapping:7:TARGET_VALUE:amount");
            var sample = row.get("payload", Document.class).getList("samples", Document.class).getFirst()
                    .get("source", Document.class);
            var values = sample.get("row", Document.class).getList("entries", Document.class);
            assertThat(values).containsExactly(
                    new Document("name", "binary").append("value", new Document("kind", "BINARY")
                            .append("subtype", 128).append("value", new Binary(new byte[]{0, 1, -1}))),
                    new Document("name", "number").append("value", new Document("kind", "LONG")
                            .append("value", 9007199254740993L)));
        });
    }

    @Test
    void readsDeferredV2WithFirstAndLastTableFindings() throws Exception {
        var roots = verify("v2", true, 20);
        assertThat(roots).extracting(MongoValidationLegacyBsonTest::finding).containsExactlyInAnyOrder(
                "copy_01:1:TARGET_VALUE:label", "copy_01:2:TARGET_MISSING:",
                "copy_20:32:TARGET_VALUE:units", "copy_20:999:TARGET_EXTRA:");
    }

    private static List<Document> verify(String version, boolean deferred, int mappings) throws Exception {
        var expected = new Properties();
        try (var stream = MongoValidationLegacyBsonTest.class.getResourceAsStream(
                "/validation-legacy/" + version + "/expected.properties")) {
            expected.load(stream);
        }
        var task = documents(version, "validation_tasks", expected).getFirst();
        var saved = MongoValidationTaskCodec.snapshot(task, expected.getProperty("cluster"));
        var report = documents(version, "validation_reports", expected).getFirst();
        var run = documents(version, "validation_runs", expected).getFirst();
        var start = MongoValidationAdmissionStore.decodeIdentity(report.get("admission", Document.class));
        var specification = MongoValidationTaskCodec.run(report.get("specSnapshot", Document.class));
        assertThat(saved.task()).isEqualTo(start.task());
        assertThat(start.task().generation().toString()).isEqualTo(expected.getProperty("generation"));
        assertThat(start.run().runId()).isEqualTo(expected.getProperty("run"));
        assertThat(start.run().specHash()).isEqualTo(expected.getProperty("spec"));
        assertThat(start.sequence()).isEqualTo(Long.parseLong(expected.getProperty("sequence")));
        assertThat(specification.fingerprint()).isEqualTo(expected.getProperty("spec"));
        assertThat(saved.comparison().fingerprint()).isEqualTo(expected.getProperty("comparison"));
        assertThat(saved.comparison()).isEqualTo(specification.task());
        assertThat(specification.mode()).isEqualTo(ValidationMode.FULL);
        assertThat(specification.method()).isEqualTo(ValidationMethod.FULL_COLUMN);
        assertThat(specification.task().mappings()).hasSize(mappings).allSatisfy(mapping -> {
            assertThat(mapping.keys().deferred()).isEqualTo(deferred);
            var keyPath = List.of(List.of(deferred ? "_id" : "id"));
            assertThat(mapping.keys().sourcePaths()).isEqualTo(keyPath);
            assertThat(mapping.keys().targetPaths()).isEqualTo(keyPath);
        });
        assertThat(MongoValidationTaskCodec.definition(saved.comparison(), saved.settings()))
                .isEqualTo(task.get("definition", Document.class));
        assertThat(MongoValidationTaskCodec.run(specification)).isEqualTo(report.get("specSnapshot", Document.class));
        assertThat(MongoValidationTaskCodec.run(run.get("specSnapshot", Document.class))).isEqualTo(specification);
        assertThat(run.get("admission")).isEqualTo(report.get("admission"));
        assertThat(run.getString("state")).isEqualTo(expected.getProperty("terminal"));
        assertThat(run.getBoolean("retired")).isTrue();
        assertThat(report.getBoolean("closed")).isTrue();
        var roots = documents(version, "validation_differences", expected);
        assertThat(report.getLong("rootCount")).isEqualTo((long) roots.size());
        for (var row : roots) {
            var id = row.get("_id", Document.class);
            var payload = row.get("payload", Document.class);
            var root = row.get("root", Document.class);
            assertThat(id.get("report")).isEqualTo(report.get("_id"));
            assertThat(row.getInteger("formatVersion")).isEqualTo(1);
            assertThat(row.getLong("openVersion")).isEqualTo(start.sequence());
            assertThat(row.getLong("bytes")).isEqualTo((long) MongoValidationTaskCodec.bsonBytes(row));
            assertThat(((Binary) id.get("rootHash")).getData()).isEqualTo(
                    MessageDigest.getInstance("SHA-256").digest(encode(root)));
            var decoded = MongoValidationStoredObservation.validate(root, payload, specification);
            assertThat(decoded.rootKey()).isEqualTo(new ValidationKey(List.of(ValidationKey.Part.number(
                    new BigDecimal(root.getList("key", Document.class).getFirst()
                            .get("value", Document.class).getString("unscaled"))))));
            assertThat(decoded.mappingId()).isEqualTo(root.getString("mappingId"));
        }
        return roots;
    }

    private static String finding(Document row) {
        var root = row.get("root", Document.class);
        var key = root.getList("key", Document.class).getFirst().get("value", Document.class).getString("unscaled");
        var finding = row.get("payload", Document.class).getList("findings", Document.class).getFirst();
        return String.join(":", root.getString("mappingId"), key, finding.getString("kind"),
                String.join(".", finding.get("location", Document.class).getList("fieldPath", String.class)));
    }

    private static List<Document> documents(String version, String collection, Properties expected) throws Exception {
        var file = collection + ".bson";
        byte[] bytes = fixtureBytes(version, collection);
        assertThat(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)))
                .isEqualTo(expected.getProperty(file));
        var input = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        var result = new ArrayList<Document>();
        while (input.hasRemaining()) {
            int start = input.position();
            int length = input.getInt(start);
            result.add(new RawBsonDocument(bytes, start, length).decode(new DocumentCodec()));
            input.position(start + length);
        }
        return result;
    }

    static byte[] fixtureBytes(String version, String collection) throws IOException {
        try (var stream = MongoValidationLegacyBsonTest.class.getResourceAsStream(
                "/validation-legacy/" + version + "/" + collection + ".bson.gz.base64");
             var gzip = new GZIPInputStream(new ByteArrayInputStream(Base64.getMimeDecoder().decode(stream.readAllBytes())))) {
            return gzip.readAllBytes();
        }
    }

    private static byte[] encode(Document row) {
        var buffer = new RawBsonDocument(row, new DocumentCodec()).getByteBuffer().asNIO();
        var bytes = new byte[buffer.remaining()];
        buffer.get(bytes);
        return bytes;
    }
}
