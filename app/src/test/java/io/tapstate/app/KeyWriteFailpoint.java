package io.tapstate.app;

import com.mongodb.client.MongoDatabase;
import io.tapstate.adapters.mongostore.KeyWriteAttempts;
import io.tapstate.adapters.mongostore.MongoConnection;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import java.util.List;
import org.bson.Document;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Only arm when the fixture has no unrelated CONFIG writers. */
final class KeyWriteFailpoint {
    private KeyWriteFailpoint() {}

    static void verifyRejectedKeyWrites(MongoConnectionSettings settings, MongoDatabase admin, String name) {
        try (var connection = MongoConnection.forConfiguration(settings)) {
            connection.verifyConnectivity();
            for (String operation : List.of("update", "findAndModify")) {
                long before = armKeyWrites(admin, name);
                try (var attempts = new KeyWriteAttempts()) {
                    assertThatThrownBy(() -> KeyWriteAttempts.exercise(connection, operation))
                            .isInstanceOfSatisfying(com.mongodb.MongoException.class, failure -> assertThat(failure.getCode()).isEqualTo(13));
                    assertThatThrownBy(attempts::assertNoWrites).isInstanceOf(AssertionError.class).hasMessageContaining(operation);
                } finally {
                    assertThat(keyWritesOff(admin)).isEqualTo(before + 1);
                }
            }
        }
    }

    static long armKeyWrites(MongoDatabase admin,String database) {
        return ((Number)admin.runCommand(new Document("configureFailPoint","failCommand").append("mode",new Document("times",1))
                .append("data",new Document("namespace",database+".cluster_keys").append("failCommands",List.of("update","findAndModify","insert","delete"))
                        .append("errorCode",13))).get("count")).longValue();
    }
    static long keyWritesOff(MongoDatabase admin) {
        return ((Number)admin.runCommand(new Document("configureFailPoint","failCommand").append("mode","off")).get("count")).longValue();
    }
}
