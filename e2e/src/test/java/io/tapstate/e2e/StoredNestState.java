package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import io.tapstate.core.common.NestDeleteReceiptKey;
import io.tapstate.runtime.engine.nest.NestColdStateReader;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import org.bson.Document;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;
import org.bson.types.Binary;

/** Reads state from a row already selected by the witness's placement scope. */
final class StoredNestState {
    private static final JsonWriterSettings EXACT = JsonWriterSettings.builder().outputMode(JsonMode.EXTENDED).build();
    private static final String RECEIPT_PREFIX = Base64.getUrlEncoder().withoutPadding()
            .encodeToString(NestDeleteReceiptKey.PREFIX.getBytes(StandardCharsets.UTF_16BE));

    private StoredNestState() {}

    static Object read(Document row) {
        var key = row.get("_id", Document.class).getString("key");
        if (key.startsWith(RECEIPT_PREFIX)) {
            assertThat(row).as("Nest deletion receipt %s", key).containsEntry("formatVersion", 2);
            assertThat(row.get("state")).isInstanceOf(Binary.class);
            return null;
        }
        assertThat(row).as("Nest state row %s", key).containsEntry("formatVersion", 5);
        assertThat(row.get("state")).isInstanceOf(Document.class);
        var state = row.get("state", Document.class);
        return NestColdStateReader.decode(key, state.toJson(EXACT).getBytes(StandardCharsets.UTF_8));
    }
}
