package io.tapstate.adapters.mongostore;

import com.mongodb.MongoWriteException;
import com.mongodb.ServerAddress;
import com.mongodb.WriteError;
import com.mongodb.client.MongoCollection;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.CloudSessionIdentity;
import io.tapstate.spi.store.CloudSessionContext;
import io.tapstate.spi.store.CloudSessionRecord;
import io.tapstate.spi.store.IoError;
import org.bson.BsonDocument;
import org.bson.Document;
import org.bson.types.Binary;
import org.junit.jupiter.api.Test;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MongoCloudSessionStoreTest {

    private static final Instant CREATED = Instant.parse("2026-09-28T10:00:00Z");
    private static final CloudSessionIdentity IDENTITY =
            new CloudSessionIdentity("https://cloud.example", "org-one", "cluster-one");

    @Test
    void egressContextRoundTripsAndPreEgressSessionDocumentsRemainReadable() {
        var context = new CloudSessionContext("org-one", "cluster-one", "Organization", "Cluster", "us-east-1",
                "203.0.113.42", "STABLE", "user@example.test");
        var session = new CloudSessionRecord(IDENTITY, "jwt-one", "cookie-hash", "user-one", "workload:read",
                false, CREATED, CREATED, CREATED.plusSeconds(1800), context);
        Document document = MongoCloudSessionStore.toDocument(session);
        assertThat(MongoCloudSessionStore.toRecord(document)).contains(session);
        Document storedContext = document.get("clusterContext", Document.class);
        assertThat(storedContext.getString("userEmail")).isEqualTo("user@example.test");
        storedContext.remove("userEmail");
        storedContext.remove("ec2PublicIp");
        storedContext.remove("egressAddressStatus");
        var legacy = MongoCloudSessionStore.toRecord(document).orElseThrow();
        assertThat(legacy.clusterContext().userEmail()).isNull();
        assertThat(legacy.clusterContext().ec2PublicIp()).isNull();
        assertThat(legacy.clusterContext().egressAddressStatus()).isNull();
        assertThat(legacy.clusterContext().clusterId()).isEqualTo("cluster-one");
        assertThat(legacy.secretHash()).isEqualTo(session.secretHash());

        storedContext.put("userEmail", "   ");
        storedContext.put("ec2PublicIp", "");
        storedContext.put("egressAddressStatus", "   ");
        var blankOptionalFields = MongoCloudSessionStore.toRecord(document).orElseThrow();
        assertThat(blankOptionalFields.clusterContext().userEmail()).isNull();
        assertThat(blankOptionalFields.clusterContext().ec2PublicIp()).isNull();
        assertThat(blankOptionalFields.clusterContext().egressAddressStatus()).isNull();
    }

    @Test
    void loginWithoutContextStoresNoEmailOrRawCredentials() {
        CloudSessionRecord record = record();
        Document raw = MongoCloudSessionStore.toDocument(record);

        assertThat(raw.keySet()).containsExactlyInAnyOrder("_id", "origin", "issuer", "organizationId",
                "clusterId", "jwtId", "secretHash", "userId", "scope", "revoked", "createdAt",
                "lastUsedAt", "idleExpiresAt");
        assertThat(raw.get("_id")).isInstanceOf(Binary.class);
        assertThat(raw.getString("origin")).isEqualTo("cloud");
        assertThat(raw.toJson()).doesNotContain("raw-jwt-sentinel", "raw-cookie-secret-sentinel",
                "password", "email", "absoluteExpiresAt");
        assertThat(MongoCloudSessionStore.toRecord(raw)).contains(record);
    }

    @Test
    void binaryKeysAreDeterministicAndLengthFramingSeparatesAmbiguousConcatenations() {
        Binary key = MongoCloudSessionStore.sessionKey(IDENTITY, "jwt-one");
        assertThat(key.getData()).hasSize(32);
        assertThat(key).isEqualTo(MongoCloudSessionStore.sessionKey(IDENTITY, "jwt-one"));
        assertThat(key).isNotEqualTo(MongoCloudSessionStore.sessionKey(IDENTITY, "jwt-two"));
        assertThat(MongoCloudSessionStore.sessionKey(new CloudSessionIdentity("a", "bc", "d"), "e"))
                .isNotEqualTo(MongoCloudSessionStore.sessionKey(new CloudSessionIdentity("ab", "c", "d"), "e"));
        String rawKey = "0123456789abcdef0123456789abcdef";
        assertThat(MongoCloudSessionStore.sessionKey(IDENTITY, rawKey).getData())
                .isNotEqualTo(rawKey.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void aRevocationOnlyMarkerIsNeverReconstructedAsALogin() {
        Document marker = MongoCloudSessionStore.toDocument(record());
        for (String field : List.of("secretHash", "userId", "scope", "createdAt", "lastUsedAt", "idleExpiresAt")) {
            marker.remove(field);
        }
        marker.put("revoked", true);

        assertThat(MongoCloudSessionStore.toRecord(marker)).isEmpty();
        marker.put("userId", "partial-login");
        assertUnreadableWithoutValues(marker);
    }

    @Test
    void malformedSecurityFieldsAndWrongContextFailClosedWithoutEchoingStoredValues() {
        for (String field : List.of("origin", "issuer", "organizationId", "clusterId", "jwtId",
                "secretHash", "userId", "scope", "revoked", "createdAt", "lastUsedAt", "idleExpiresAt")) {
            Document raw = MongoCloudSessionStore.toDocument(record());
            raw.put(field, new Document("untrusted", "stored-secret-sentinel"));
            assertUnreadableWithoutValues(raw);
        }
        Document changedContext = MongoCloudSessionStore.toDocument(record());
        changedContext.put("clusterId", "another-cluster");
        assertUnreadableWithoutValues(changedContext);
        Document changedId = MongoCloudSessionStore.toDocument(record());
        changedId.put("_id", "stored-secret-sentinel");
        assertUnreadableWithoutValues(changedId);
    }

    @Test
    void onlyADuplicateKeyIsConvertedToAnInsertRefusal() {
        MongoWriteException duplicate = writeFailure(11000);
        assertThat(new MongoCloudSessionStore(failingInsert(duplicate)).create(record())).isFalse();

        MongoWriteException other = writeFailure(13);
        assertThatThrownBy(() -> new MongoCloudSessionStore(failingInsert(other)).create(record()))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.STORE_UNAVAILABLE);
                    assertThat(failure.args().toString()).doesNotContain("driver-secret-sentinel");
                    assertThat(failure.getCause()).isNull();
                });
    }

    @Test
    void programmerFailuresAreNotHiddenAsDuplicateOrIoRefusals() {
        IllegalStateException defect = new IllegalStateException("broken insert invariant");
        assertThatThrownBy(() -> new MongoCloudSessionStore(failingInsert(defect)).create(record()))
                .isSameAs(defect);
    }

    @Test
    void nonPositiveAbsoluteWindowFailsClosedWithoutTouchingMongo() {
        MongoCloudSessionStore store = new MongoCloudSessionStore(failingInsert(new IllegalStateException("unexpected call")));
        assertThat(store.authenticate(IDENTITY, "jwt-one", "sha256-cookie-fixture",
                CREATED, CREATED.plusSeconds(60), CREATED)).isEmpty();
        assertThat(store.authenticate(IDENTITY, "jwt-one", "sha256-cookie-fixture",
                CREATED, CREATED.plusSeconds(60), CREATED.plusSeconds(1))).isEmpty();
    }

    private static void assertUnreadableWithoutValues(Document document) {
        assertThatThrownBy(() -> MongoCloudSessionStore.toRecord(document))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(failure.args()).containsEntry("id", "cloud-session");
                    assertThat(failure.getCause()).isNull();
                    StringWriter stack = new StringWriter();
                    failure.printStackTrace(new PrintWriter(stack));
                    assertThat(stack.toString()).doesNotContain("stored-secret-sentinel", record().secretHash());
                });
    }

    private static CloudSessionRecord record() {
        return new CloudSessionRecord(IDENTITY, "jwt-one", "sha256-cookie-fixture", "verified-user-one",
                "workload:read workload:write", false, CREATED, CREATED, CREATED.plusSeconds(30 * 60));
    }

    private static MongoWriteException writeFailure(int code) {
        return new MongoWriteException(new WriteError(code, "driver-secret-sentinel", new BsonDocument()),
                new ServerAddress(), Set.of());
    }

    @SuppressWarnings("unchecked")
    private static MongoCollection<Document> failingInsert(RuntimeException failure) {
        return (MongoCollection<Document>) Proxy.newProxyInstance(MongoCollection.class.getClassLoader(),
                new Class<?>[] {MongoCollection.class}, (proxy, method, arguments) -> {
                    if (method.getName().equals("insertOne")) {
                        throw failure;
                    }
                    throw new AssertionError("Unexpected driver operation: " + method.getName());
                });
    }
}
