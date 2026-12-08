package io.tapstate.adapters.mongostore;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import org.bson.Document;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MongoDraftModelStoreTest {

    @Test
    void keyDocumentRejectsMalformedModelIdentifiersWithDocumentUnreadable() {
        var valid = new Document("_id", new Document("kind", "editModel").append("pipeline", "orders").append("id", "abc"));
        assertThat(MongoDraftModelStore.keyDocument(valid).getString("pipeline")).isEqualTo("orders");

        for (Document malformed : List.of(
                new Document(),
                new Document("_id", "not-a-document"),
                new Document("_id", new Document("pipeline", "orders")),
                new Document("_id", new Document("id", "abc")),
                new Document("_id", new Document("pipeline", 123).append("id", "abc")))) {
            assertThatThrownBy(() -> MongoDraftModelStore.keyDocument(malformed))
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
        }
    }

    @Test
    void readModelHeaderHandlesMissingAndValidAndRejectsCorruptEditModels() {
        assertThat(MongoDraftModelStore.readModelHeader(new Document("editModelType", "missing"), "orders")).isNull();

        var valid = new Document("editModelType", "object")
                .append("editModel", new Document("node", "target").append("table", "archive").append("stream", "orders")
                        .append("input", "a".repeat(64)));
        var header = MongoDraftModelStore.readModelHeader(valid, "orders");
        assertThat(header).isNotNull();
        assertThat(header.output().node()).isEqualTo("target");
        assertThat(header.input()).isEqualTo("a".repeat(64));

        for (Document corrupt : List.of(
                new Document("editModelType", "string").append("editModel", "not-a-document"),
                new Document("editModelType", "array").append("editModel", List.of("bad")),
                new Document("editModelType", "object").append("editModel", "wrong-runtime-type"),
                new Document("editModelType", "object").append("editModel", new Document("table", "archive").append("input", "a".repeat(64))),
                new Document("editModelType", "object").append("editModel", new Document("node", "target").append("table", "archive")),
                new Document("editModelType", "object").append("editModel", new Document("node", "target").append("input", " ")),
                new Document("editModelType", "object").append("editModel", new Document("node", 123).append("input", "a".repeat(64))))) {
            assertThatThrownBy(() -> MongoDraftModelStore.readModelHeader(corrupt, "broken"))
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
        }
    }
}
