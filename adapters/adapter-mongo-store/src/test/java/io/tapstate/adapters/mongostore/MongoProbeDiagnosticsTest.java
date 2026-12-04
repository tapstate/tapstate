package io.tapstate.adapters.mongostore;

import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.MongoCommandException;
import com.mongodb.MongoException;
import com.mongodb.MongoSecurityException;
import com.mongodb.MongoCredential;
import com.mongodb.MongoTimeoutException;
import com.mongodb.ServerAddress;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.StorageProbeFailure;
import java.util.Map;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.junit.jupiter.api.Test;

class MongoProbeDiagnosticsTest {
    private static MongoCommandException command(int code) {
        return new MongoCommandException(new BsonDocument("ok", new BsonInt32(0)).append("code", new BsonInt32(code))
                .append("errmsg", new BsonString("credential-secret-sentinel")), new ServerAddress());
    }

    @Test void retainsAuthenticationIdentityWithoutTransportingDriverTextOrCredentials() {
        var original = new MongoSecurityException(MongoCredential.createCredential("secret-user", "admin", "secret-password".toCharArray()),
                "mongodb://secret-uri", command(18));
        var classified = new TapstateException(StoreError.DATABASE_ACCESS_FAILED, Map.of("database", "cache"), null);
        var captured = MongoProbeDiagnostics.capture(classified, StorageProbeFailure.Step.CONNECT, original);
        assertThat(captured.code()).isSameAs(classified.code());
        assertThat(captured.args()).isEqualTo(classified.args());
        assertThat(captured.evidence()).contains("step=CONNECT", "driver_type=SECURITY", "cause_type=COMMAND", "cause_code=18")
                .doesNotContain("secret", "mongodb://");
        assertThat(captured.getCause()).isNull();
    }

    @Test void retainsPermissionAndTimeoutEvidenceAndBoundsUnknownDriverCategories() {
        var classified = new TapstateException(StoreError.DATABASE_ACCESS_FAILED, Map.of(), null);
        var denied = MongoProbeDiagnostics.capture(classified, StorageProbeFailure.Step.TRANSACTIONAL_PERMISSIONS, command(13));
        assertThat(denied.evidence()).contains("step=TRANSACTIONAL_PERMISSIONS", "driver_type=COMMAND", "driver_code=13", "cause_type=NONE");
        var timeout = MongoProbeDiagnostics.capture(classified, StorageProbeFailure.Step.CONNECT, new MongoTimeoutException("secret-host"));
        assertThat(timeout.evidence()).contains("driver_type=TIMEOUT").doesNotContain("secret-host");
        var unknown = MongoProbeDiagnostics.capture(classified, StorageProbeFailure.Step.LIST_COLLECTIONS,
                new MongoException(42, "secret", new IllegalStateException("secret-cause")));
        assertThat(unknown.evidence()).contains("driver_type=OTHER", "driver_code=42", "cause_type=OTHER", "cause_code=-1").doesNotContain("secret");
    }
    @Test void authenticationClassificationRequiresAnExplicitServerAuthenticationResult() {
        var credential = MongoCredential.createCredential("user", "admin", "secret".toCharArray());
        for (int code : new int[]{18, 8000}) {
            var failed = MongoConnection.connectionFailure(new MongoSecurityException(credential, "secret", command(code)), "safe-host");
            assertThat(failed.code()).isEqualTo(io.tapstate.spi.store.IoError.STORE_UNAUTHORIZED);
            assertThat(((StorageProbeFailure) failed).evidence()).contains("cause_code=" + code);
        }
        var unsupported = MongoConnection.connectionFailure(new MongoSecurityException(credential, "secret", command(334)), "safe-host");
        assertThat(unsupported.code()).isEqualTo(StoreError.STORAGE_CONNECTION_UNSUPPORTED);
        for (MongoException network : new MongoException[]{new MongoTimeoutException("secret-host"),
                new MongoSecurityException(credential, "secret", new IllegalStateException("secret-socket")),
                new MongoSecurityException(credential, "secret", command(13))}) {
            var failed = MongoConnection.connectionFailure(network, "safe-host");
            assertThat(failed.code()).isEqualTo(StoreError.UNREACHABLE);
            assertThat(failed.getMessage()).doesNotContain("secret");
            assertThat(failed.getCause()).isNull();
        }
    }

    @Test void collectionListingDistinguishesMissingPrivilegeFromOtherStoreFailures() {
        var denied = MongoProbeDiagnostics.listCollectionsFailure(command(13), "cache");
        assertThat(denied.code()).isEqualTo(StoreError.CACHE_LIST_COLLECTIONS_DENIED);
        assertThat(denied.args()).containsEntry("database", "cache");
        assertThat(denied.evidence()).contains("step=LIST_COLLECTIONS", "driver_code=13");
        var unavailable = MongoProbeDiagnostics.listCollectionsFailure(new MongoTimeoutException("secret-host"), "cache");
        assertThat(unavailable.code()).isEqualTo(io.tapstate.spi.store.IoError.STORE_UNAVAILABLE);
        assertThat(unavailable.evidence()).contains("step=LIST_COLLECTIONS", "driver_type=TIMEOUT").doesNotContain("secret-host");
        assertThat(unavailable.getCause()).isNull();
    }

}
