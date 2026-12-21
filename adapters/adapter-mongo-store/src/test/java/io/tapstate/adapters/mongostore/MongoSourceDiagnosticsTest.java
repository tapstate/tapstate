package io.tapstate.adapters.mongostore;

import com.mongodb.MongoCommandException;
import com.mongodb.ServerAddress;
import org.bson.BsonDocument;
import org.junit.jupiter.api.Test;

import java.net.URL;
import java.net.URLClassLoader;

import static org.assertj.core.api.Assertions.assertThat;

class MongoSourceDiagnosticsTest {
    private static final String HISTORY_LOST = "{\"ok\":0,\"code\":286,\"codeName\":\"ChangeStreamHistoryLost\"}";
    private static final String OTHER_FAILURE = "{\"ok\":0,\"code\":13,\"codeName\":\"Unauthorized\"}";

    @Test
    void recognizesOnlyTheSourceWindowErrorFromTheHostDriver() {
        assertThat(MongoSourceDiagnostics.changeStreamHistoryLost(command(HISTORY_LOST))).isTrue();
        assertThat(MongoSourceDiagnostics.changeStreamHistoryLost(command(OTHER_FAILURE))).isFalse();
        assertThat(MongoSourceDiagnostics.changeStreamHistoryLost(new IllegalStateException(HISTORY_LOST))).isFalse();
    }

    @Test
    void recognizesTheSameCommandErrorThroughTheConnectorClassLoader() throws Exception {
        URL[] urls = {MongoCommandException.class.getProtectionDomain().getCodeSource().getLocation(),
                BsonDocument.class.getProtectionDomain().getCodeSource().getLocation()};
        try (var loader = new URLClassLoader(urls, ClassLoader.getPlatformClassLoader())) {
            var exception = loader.loadClass(MongoCommandException.class.getName());
            var document = loader.loadClass(BsonDocument.class.getName());
            var address = loader.loadClass(ServerAddress.class.getName());
            var constructor = exception.getConstructor(document, address);
            var parse = document.getMethod("parse", String.class);
            var server = address.getConstructor().newInstance();
            var expired = (Throwable) constructor.newInstance(parse.invoke(null, HISTORY_LOST), server);
            var other = (Throwable) constructor.newInstance(parse.invoke(null, OTHER_FAILURE), server);

            assertThat(expired).isNotInstanceOf(MongoCommandException.class);
            assertThat(MongoSourceDiagnostics.changeStreamHistoryLost(expired)).isTrue();
            assertThat(MongoSourceDiagnostics.changeStreamHistoryLost(other)).isFalse();
        }
    }

    private static MongoCommandException command(String response) {
        return new MongoCommandException(BsonDocument.parse(response), new ServerAddress());
    }
}
