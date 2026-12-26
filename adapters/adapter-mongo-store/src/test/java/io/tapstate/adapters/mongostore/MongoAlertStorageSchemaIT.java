package io.tapstate.adapters.mongostore;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoWriteException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import io.tapstate.core.alerting.AlarmKey;
import io.tapstate.core.alerting.AlertRule;
import io.tapstate.core.alerting.AlertConfiguration;
import io.tapstate.core.alerting.BuiltinAlarmTypes;
import io.tapstate.core.alerting.AlertSnapshot;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import io.tapstate.testsupport.RequiresDocker;
import java.time.Duration;
import java.util.ArrayList;
import java.util.UUID;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;
import static org.assertj.core.api.Assertions.*;

@RequiresDocker
class MongoAlertStorageSchemaIT {
    @Container static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
            .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");

    @Test void boundedAuthorityReadPreservesFullValidationAndOversizedMarkerFallback() {
        withConfiguration(false, f -> {
            var commands = new ArrayList<String>();
            MongoCommandObservation.COLLECTIONS.set((name, collection) -> commands.add(name + ":" + collection));
            try {
                assertThat(f.domain().alertAuthorityVersion(new MongoReadBudget(Duration.ofSeconds(5))))
                        .isEqualTo(MongoAlertStorageSchema.VERSION);
                assertThat(commands).containsExactly("find:cluster_keys", "aggregate:cluster_identity", "commitTransaction:");
                var schemas = SystemCollections.SCHEMA_MIGRATIONS.on(f.database());
                var config = new Document("_id", "config");
                schemas.updateOne(config, new Document("$set", new Document("padding", "x".repeat(70_000))));
                commands.clear();
                assertThat(f.domain().alertAuthorityVersion(new MongoReadBudget(Duration.ofSeconds(5))))
                        .isEqualTo(MongoAlertStorageSchema.VERSION);
                assertThat(commands).contains("find:schema_migrations", "find:configuration_version");
                schemas.updateOne(config, new Document("$unset", new Document("padding", ""))
                        .append("$set", new Document("alerting.clusterId", "other")));
                assertUnreadable(() -> f.domain().alertAuthorityVersion(new MongoReadBudget(Duration.ofSeconds(5))));
            } finally {
                MongoCommandObservation.COLLECTIONS.remove();
            }
        });
    }

    @Test void structureListingUsesNoFilterAndConsumesEveryBatchWithinItsBudget() {
        withConfiguration(false, f -> {
            var commands = new java.util.concurrent.CopyOnWriteArrayList<org.bson.BsonDocument>();
            var returnedMetadata = new java.util.concurrent.atomic.AtomicInteger();
            var failedGetMore = new java.util.concurrent.atomic.AtomicInteger();
            var listener = new com.mongodb.event.CommandListener() {
                @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                    commands.add(event.getCommand().clone());
                }
                @Override public void commandSucceeded(com.mongodb.event.CommandSucceededEvent event) {
                    var cursor = event.getResponse().getDocument("cursor", null);
                    if (cursor == null || !cursor.getString("ns").getValue().endsWith(".$cmd.listCollections")) return;
                    returnedMetadata.addAndGet(cursor.containsKey("firstBatch") ? cursor.getArray("firstBatch").size()
                            : cursor.getArray("nextBatch").size());
                }
                @Override public void commandFailed(com.mongodb.event.CommandFailedEvent event) {
                    if (event.getCommandName().equals("getMore")) failedGetMore.incrementAndGet();
                }
            };
            String appName = "alert-metadata-" + UUID.randomUUID();
            try (var client = MongoClients.create(com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(MONGO.getReplicaSetUrl()))
                    .applicationName(appName).addCommandListener(listener).build())) {
                client.getDatabase("admin").runCommand(new Document("ping", 1));
                String keyId = schema(f).get("alerting", Document.class).getString("keyId");
                var reader = new MongoAlertStorageSchema(client, smallMetadataBatches(client.getDatabase(f.database().getName())),
                        "cluster-a", keyId, () -> {});
                var originalSchema = schema(f);var originalCounter = versions(f).find().first();
                int created = 0;
                for (int unrelated : List.of(0, 1, 125)) {
                    while (created < unrelated) f.database().createCollection("unrelated_" + created++);
                    commands.clear();returnedMetadata.set(0);
                    assertThat(reader.load(new MongoReadBudget(Duration.ofSeconds(5)))).isEqualTo(MongoAlertStorageSchema.VERSION);
                    var listings = commands.stream().filter(c -> c.containsKey("listCollections")).toList();
                    assertThat(listings).hasSize(1).allSatisfy(c -> {
                        assertThat(c).doesNotContainKey("filter");
                        assertThat(c.getBoolean("nameOnly", org.bson.BsonBoolean.FALSE).getValue()).isFalse();
                    });
                    assertThat(commands.stream().filter(c -> c.containsKey("listIndexes"))).hasSize(MongoAlertStorageSchema.COLLECTIONS.size());
                    long pages = commands.stream().filter(c -> c.containsKey("getMore")).count();
                    assertThat(commands).hasSize(6 + MongoAlertStorageSchema.COLLECTIONS.size() + (int) pages);
                    assertThat(returnedMetadata).hasValue(names(f).size());
                    if (unrelated == 125) assertThat(pages).isPositive();
                }
                f.client().getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand")
                        .append("mode", "alwaysOn").append("data", new Document("failCommands", List.of("getMore"))
                                .append("appName", appName).append("blockConnection", true).append("blockTimeMS", 1500)));
                long began = System.nanoTime();
                try {
                    assertThatThrownBy(() -> reader.load(new MongoReadBudget(Duration.ofMillis(700))))
                            .isInstanceOfSatisfying(TapstateException.class, e -> assertThat(e.code()).isEqualTo(IoError.STORE_UNAVAILABLE));
                    assertThat(failedGetMore).hasValue(1);
                    assertThat(Duration.ofNanos(System.nanoTime() - began)).isLessThan(Duration.ofSeconds(3));
                } finally { clearFailPoint(f); }
                assertThat(reader.load(new MongoReadBudget(Duration.ofSeconds(5)))).isEqualTo(MongoAlertStorageSchema.VERSION);
                assertThat(schema(f)).isEqualTo(originalSchema);assertThat(versions(f).find().first()).isEqualTo(originalCounter);
            }
        });
    }

    @Test void aViewCannotReplaceARequiredAlertCollection() {
        withConfiguration(false, f -> {
            var marker = schema(f);var counter = versions(f).find().first();
            String name = SystemCollections.ALERT_EPISODES.collectionName();
            SystemCollections.ALERT_EPISODES.on(f.database()).drop();
            f.database().createView(name, SystemCollections.ALERT_RULES.collectionName(), List.of());
            assertUnreadable(f.domain()::alertSchemaVersion);
            assertUnreadable(() -> f.domain().prepareAlertStorage("cannot-repair-view"));
            try (var reopened = MongoConfigurationDomain.open(f.settings(), "cluster-a")) {
                assertUnreadable(reopened::alertSchemaVersion);
            }
            assertThat(f.database().listCollections().filter(new Document("name", name)).first().getString("type")).isEqualTo("view");
            assertThat(schema(f)).isEqualTo(marker);assertThat(versions(f).find().first()).isEqualTo(counter);
        });
    }

    @Test void componentPreparationReusesOnlyTheCurrentInvocationsVerifiedStructures() {
        withConfiguration(false, f -> {
            SystemCollections.ALERT_NODE_LIFECYCLES.on(f.database()).drop();
            var original = schema(f).get("alerting", Document.class);
            original.put("installedVersion", 4);
            var query = original.get("queryPreparation", Document.class);
            query.put("indexContractVersion", 1);
            query.put("nextIndex", 5);
            SystemCollections.SCHEMA_MIGRATIONS.on(f.database()).updateOne(new Document("_id", "config"),
                    new Document("$set", new Document("alerting", original)));
            var commands = new java.util.ArrayList<String>();
            var listener = new com.mongodb.event.CommandListener() {
                @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                    commands.add(event.getCommandName());
                }
            };
            try (var observed = MongoClients.create(com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(MONGO.getReplicaSetUrl()))
                    .addCommandListener(listener).build())) {
                observed.getDatabase("admin").runCommand(new Document("ping", 1));
                var preparation = new MongoAlertStorageSchema(observed, observed.getDatabase(f.database().getName()),
                        "cluster-a", original.getString("keyId"), () -> {});
                commands.clear();
                assertThat(preparation.prepare("same-controlled-preparation", new MongoReadBudget(Duration.ofSeconds(30))))
                        .isEqualTo(MongoAlertStorageSchema.VERSION);
                assertThat(commands).hasSize(73);
                assertThat(commands.stream().filter("listCollections"::equals)).hasSize(3);
                assertThat(commands.stream().filter("listIndexes"::equals)).hasSize(2 * MongoAlertStorageSchema.COLLECTIONS.size() - 1);
                var completed = schema(f).get("alerting", Document.class);
                assertThat(completed.getString("operationId")).isEqualTo(original.getString("operationId"));
                commands.clear();
                assertThat(preparation.prepare("completed-operation-remains-original", new MongoReadBudget(Duration.ofSeconds(30))))
                        .isEqualTo(MongoAlertStorageSchema.VERSION);
                assertThat(commands).hasSize(6 + MongoAlertStorageSchema.COLLECTIONS.size());
                assertThat(commands.stream().filter("listCollections"::equals)).hasSize(1);
                assertThat(commands.stream().filter("listIndexes"::equals)).hasSize(MongoAlertStorageSchema.COLLECTIONS.size());
                assertThat(schema(f).get("alerting", Document.class)).isEqualTo(completed);
                SystemCollections.ALERT_NODE_LIFECYCLES.on(f.database()).drop();
                assertUnreadable(() -> preparation.prepare("cannot-reuse-across-invocations", new MongoReadBudget(Duration.ofSeconds(30))));
            }
        });
    }

    @Test void alertInventoryUsesTheAtlasSupportedNameFilter() {
        withConfiguration(false, f -> {
            f.database().createCollection("alert_rules_unrelated");
            var filters = new CopyOnWriteArrayList<String>();
            var settings = MongoClientSettings.builder()
                    .applyConnectionString(new ConnectionString(f.settings().uri()))
                    .addCommandListener(new CommandListener() {
                        @Override public void commandStarted(CommandStartedEvent event) {
                            if ("listCollections".equals(event.getCommandName()))
                                filters.add(event.getCommand().getDocument("filter", new org.bson.BsonDocument()).toJson());
                        }
                    }).build();
            var key = SystemCollections.CLUSTER_KEYS.on(f.database()).find().first();
            try (var observer = MongoClients.create(settings)) {
                var schema = new MongoAlertStorageSchema(observer, observer.getDatabase(f.database().getName()),
                        "cluster-a", key.getString("keyId"), () -> {});
                assertThat(schema.load(new MongoReadBudget(Duration.ofSeconds(5))))
                        .isEqualTo(MongoAlertStorageSchema.VERSION);
            }
            // Atlas Free rejects listCollections with a document-valued $in name filter.
            assertThat(filters).singleElement().satisfies(filter -> assertThat(filter).doesNotContain("$in"));
        });
    }

    @Test void operationalVersionFourNeedsExplicitNodeAndDomainPreparationWithOriginalFactsPreserved() {
        withConfiguration(false,f->{
            SystemCollections.ALERT_NODE_LIFECYCLES.on(f.database()).drop();
            var marker=schema(f).get("alerting",Document.class);marker.put("installedVersion",4);
            var query=marker.get("queryPreparation",Document.class);query.put("indexContractVersion",1);query.put("nextIndex",5);
            SystemCollections.SCHEMA_MIGRATIONS.on(f.database()).updateOne(new Document("_id","config"),new Document("$set",new Document("alerting",marker)));
            var counter=versions(f).find().first();var source=schema(f).get(MongoSourceIdentitySchema.FIELD);
            assertThat(f.domain().alertSchemaVersion()).isEqualTo(4);
            try(var reopen=MongoConfigurationDomain.open(f.settings(),"cluster-a")){assertThat(reopen.alertSchemaVersion()).isEqualTo(4);}
            assertThat(names(f)).doesNotContain("alert_node_lifecycles");
            assertThat(f.domain().prepareAlertStorage("separate-maintenance-invocation")).isEqualTo(MongoAlertStorageSchema.VERSION);
            var after=schema(f).get("alerting",Document.class);
            assertThat(after.getString("operationId")).isEqualTo(marker.getString("operationId"));
            assertThat(after.get("queryPreparation",Document.class)).isEqualTo(new Document(query).append("indexContractVersion",2).append("nextIndex",6));
            assertThat(versions(f).find().first()).isEqualTo(counter);assertThat(schema(f).get(MongoSourceIdentitySchema.FIELD)).isEqualTo(source);
            assertThat(SystemCollections.ALERT_NODE_LIFECYCLES.on(f.database()).countDocuments()).isZero();assertAllTables(f);
        });
    }

    @Test void cloudBootstrapResumesOnlyTheOriginalIncompleteAlertPreparation() {
        withConfiguration(false, f -> {
            SystemCollections.ALERT_NODE_LIFECYCLES.on(f.database()).drop();
            var schemas = SystemCollections.SCHEMA_MIGRATIONS.on(f.database());
            schemas.updateOne(new Document("_id", "config"), new Document("$set",
                    new Document("alerting.installedVersion", 4)
                            .append("alerting.queryPreparation.indexContractVersion", 1)
                            .append("alerting.queryPreparation.nextIndex", 5)));
            var retained = schema(f);
            var key = SystemCollections.CLUSTER_KEYS.on(f.database()).find().first();
            var setup = SystemCollections.STORAGE_SETUP.on(f.database()).find().first();

            f.domain().resumeInitialAlertStorage("unrelated-setup");
            assertThat(schema(f)).isEqualTo(retained);
            assertThat(names(f)).doesNotContain("alert_node_lifecycles");

            for (String field : List.of("alerting.authorityPreparationOperationId", "alerting.queryPreparation.operationId")) {
                var config = new Document("_id", "config");
                schemas.updateOne(config, new Document("$set", new Document(field, "separate-maintenance")));
                var beforeResume = schema(f);
                f.domain().resumeInitialAlertStorage("setup-a");
                assertThat(schema(f)).isEqualTo(beforeResume);
                assertThat(names(f)).doesNotContain("alert_node_lifecycles");
                schemas.updateOne(config, new Document("$set", new Document(field, "setup-a")));
            }

            f.client().getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand")
                    .append("mode", new Document("times", 1))
                    .append("data", new Document("failCommands", List.of("createIndexes")).append("errorCode", 8)));
            try {
                assertThatThrownBy(() -> f.domain().resumeInitialAlertStorage("setup-a"))
                        .isInstanceOfSatisfying(TapstateException.class,
                                failure -> assertThat(failure.code()).isEqualTo(IoError.STORE_UNAVAILABLE));
            } finally {
                clearFailPoint(f);
            }
            assertThat(f.domain().alertQueryPreparation().orElseThrow().phase())
                    .isEqualTo(io.tapstate.spi.store.AlertQueryPreparation.Phase.PREPARING);

            f.domain().resumeInitialAlertStorage("setup-a");
            assertThat(f.domain().alertSchemaVersion()).isEqualTo(MongoAlertStorageSchema.VERSION);
            var completed = schema(f);
            assertThat(completed.get("alerting", Document.class).getString("operationId")).isEqualTo("setup-a");
            f.domain().resumeInitialAlertStorage("setup-a");
            assertThat(schema(f)).isEqualTo(completed);
            assertThat(SystemCollections.CLUSTER_KEYS.on(f.database()).find().first()).isEqualTo(key);
            assertThat(SystemCollections.STORAGE_SETUP.on(f.database()).find().first()).isEqualTo(setup);
        });
    }

    @Test void interruptedNodeIndexPreparationIsCodedAndRetainsItsOriginalProgress() {
        withConfiguration(false,f->{
            SystemCollections.ALERT_NODE_LIFECYCLES.on(f.database()).drop();
            var marker=schema(f).get("alerting",Document.class);marker.put("installedVersion",4);
            var query=marker.get("queryPreparation",Document.class);query.put("indexContractVersion",1);query.put("nextIndex",5);
            SystemCollections.SCHEMA_MIGRATIONS.on(f.database()).updateOne(new Document("_id","config"),new Document("$set",new Document("alerting",marker)));
            var admin=f.client().getDatabase("admin");
            admin.runCommand(new Document("configureFailPoint","failCommand").append("mode",new Document("times",1))
                    .append("data",new Document("failCommands",List.of("createIndexes")).append("errorCode",8)));
            try {assertThatThrownBy(()->f.domain().prepareAlertStorage("node-maintenance"))
                    .isInstanceOfSatisfying(TapstateException.class,e->assertThat(e.code()).isEqualTo(IoError.STORE_UNAVAILABLE));}
            finally{admin.runCommand(new Document("configureFailPoint","failCommand").append("mode","off"));}
            var progress=f.domain().alertQueryPreparation().orElseThrow();
            assertThat(progress.installedVersion()).isEqualTo(4);assertThat(progress.indexContractVersion()).isEqualTo(2);
            assertThat(progress.phase()).isEqualTo(io.tapstate.spi.store.AlertQueryPreparation.Phase.PREPARING);
            assertThat(progress.nextIndex()).isEqualTo(5);assertThat(progress.operationId()).isEqualTo(query.getString("operationId"));
            assertThat(f.domain().prepareAlertStorage("retry-node-maintenance")).isEqualTo(MongoAlertStorageSchema.VERSION);
            assertThat(f.domain().alertQueryPreparation().orElseThrow().operationId()).isEqualTo(progress.operationId());
        });
    }

    @Test void schemaVerificationChecksKeyMaterialAndBindingFromOneRead() {
        withConfiguration(false, fixture -> {
            var calls = new ArrayList<String>();
            MongoCommandObservation.COLLECTIONS.set((command, collection) -> calls.add(command + ":" + collection));
            try { assertThat(fixture.domain().alertSchemaVersion()).isEqualTo(MongoAlertStorageSchema.VERSION); }
            finally { MongoCommandObservation.COLLECTIONS.remove(); }
            assertThat(calls).containsOnlyOnce("find:cluster_keys");

            var keys = SystemCollections.CLUSTER_KEYS.on(fixture.database());
            keys.updateOne(new Document("_id", "cluster"), new Document("$set", new Document("material", "bad-token")));
            assertThatThrownBy(() -> fixture.domain().alertSchemaVersion())
                    .isInstanceOfSatisfying(TapstateException.class,
                            invalid -> assertThat(invalid.code()).isEqualTo(StoreError.SOURCE_CONFIG_KEYRING_INVALID));
        });
    }

    @Test void firstInstallationPublishesTheWholeFeatureWithoutChangingTheGlobalConfigVersion() {
        withConfiguration(false, fixture -> {
            assertThat(fixture.domain().schemaVersion()).isEqualTo(MongoAiConversationSchema.VERSION);
            assertThat(fixture.domain().alertSchemaVersion()).isEqualTo(MongoAlertStorageSchema.VERSION);
            var configSchema = schema(fixture);
            assertThat(configSchema.getInteger("installedVersion")).isEqualTo(MongoAiConversationSchema.VERSION);
            assertThat(configSchema.getInteger(MongoAiConversationSchema.BASE)).isEqualTo(5);
            assertThat(configSchema.getInteger("componentVersion")).isEqualTo(2);
            assertThat(configSchema.get(MongoAlertStorageSchema.FIELD, Document.class).getString("operationId"))
                    .isEqualTo("setup-a");
            assertAllTables(fixture);
        });
    }

    @Test void ordinaryLegacyOpenIsLoadOnlyAndExplicitPreparationPreservesOtherFeatureFactsAndKeys() {
        withConfiguration(true, fixture -> {
            var schemas = SystemCollections.SCHEMA_MIGRATIONS.on(fixture.database());
            schemas.updateOne(new Document("_id", "config"), new Document("$set",
                    new Document("anotherFeature", new Document("installedVersion", 7))));
            Document before = schema(fixture);
            String keyId = SystemCollections.CLUSTER_KEYS.on(fixture.database()).find().first().getString("keyId");
            assertThat(fixture.domain().alertSchemaVersion()).isZero();
            fixture.domain().resumeInitialAlertStorage("setup-a");
            assertThat(schema(fixture)).isEqualTo(before);
            assertNoAlertTables(fixture);
            assertThat(fixture.domain().prepareAlertStorage("alert-upgrade-a")).isEqualTo(MongoAlertStorageSchema.VERSION);
            assertThat(schema(fixture).get("installedVersion")).isEqualTo(before.get("installedVersion"));
            assertThat(schema(fixture).get("anotherFeature")).isEqualTo(before.get("anotherFeature"));
            assertThat(SystemCollections.CLUSTER_KEYS.on(fixture.database()).find().first().getString("keyId")).isEqualTo(keyId);
            assertThat(fixture.domain().prepareAlertStorage("another-operation-does-not-replace-the-winner"))
                    .isEqualTo(MongoAlertStorageSchema.VERSION);
            assertThat(schema(fixture).get(MongoAlertStorageSchema.FIELD, Document.class).getString("operationId"))
                    .isEqualTo("alert-upgrade-a");
            try (var reopened = MongoConfigurationDomain.open(fixture.settings(), "cluster-a")) {
                assertThat(reopened.alertSchemaVersion()).isEqualTo(MongoAlertStorageSchema.VERSION);
            }
            assertAllTables(fixture);
        });
    }

    @Test void ordinaryAlertAuthorityRefreshDefersCatalogDriftToInspection() {
        withConfiguration(false, fixture -> {
            SystemCollections.ALERT_EPISODES.on(fixture.database()).dropIndex("alert_cleanup");
            try (var diagnostics = MongoHttpDiagnosticsScope.open()) {
                assertThat(fixture.domain().alertAuthorityVersion(new MongoReadBudget(Duration.ofSeconds(5))))
                        .isEqualTo(MongoAlertStorageSchema.VERSION);
                var snapshot = diagnostics.snapshot();
                assertThat(snapshot).containsEntry("complete", true);
                assertThat((List<?>) snapshot.get("mongo_groups")).noneSatisfy(group ->
                        assertThat(((java.util.Map<?, ?>) group).get("command")).isIn("listCollections", "listIndexes"));
            }
            assertThat(fixture.domain().inspectStructure(new MongoReadBudget(Duration.ofSeconds(5))))
                    .anySatisfy(issue -> {
                        assertThat(issue.collection()).isEqualTo(SystemCollections.ALERT_EPISODES.collectionName());
                        assertThat(issue.index()).isEqualTo("alert_cleanup");
                        assertThat(issue.problem()).isEqualTo(MongoStructureInspection.Problem.INDEX_MISSING);
                    });
        });
    }

    @Test void missingUsedCollectionIsRefusedByReopenAndByPreparationWithoutRecreatingIt() {
        withConfiguration(false, fixture -> {
            SystemCollections.ALERT_EPISODES.on(fixture.database()).drop();
            assertUnreadable(fixture.domain()::alertSchemaVersion);
            assertUnreadable(() -> fixture.domain().prepareAlertStorage("cannot-repair-loss"));
            try (var reopened = MongoConfigurationDomain.open(fixture.settings(), "cluster-a")) {
                assertUnreadable(reopened::alertSchemaVersion);
            }
            assertThat(names(fixture)).doesNotContain(SystemCollections.ALERT_EPISODES.collectionName());
        });
    }

    @Test void missingIndexAndUnapprovedExpiryRemainVisibleAndAreNeverRepairedOnLoad() {
        withConfiguration(false, fixture -> {
            var episodes = SystemCollections.ALERT_EPISODES.on(fixture.database());
            episodes.dropIndex("alert_cleanup");
            assertUnreadable(fixture.domain()::alertSchemaVersion);
            assertUnreadable(() -> fixture.domain().prepareAlertStorage("cannot-repair-index"));
            assertThat(episodes.listIndexes().into(new ArrayList<>())).extracting(row -> row.getString("name"))
                    .doesNotContain("alert_cleanup");
        });
        withConfiguration(false, fixture -> {
            var episodes = SystemCollections.ALERT_EPISODES.on(fixture.database());
            episodes.createIndex(new Document("createdAt", 1), new IndexOptions().name("unexpected_expiry")
                    .expireAfter(1L, TimeUnit.SECONDS));
            assertUnreadable(fixture.domain()::alertSchemaVersion);
            assertThat(episodes.listIndexes().into(new ArrayList<>())).extracting(row -> row.getString("name"))
                    .contains("unexpected_expiry");
        });
    }

    @Test void unmarkedPartialStructuresAreNotAdoptedAndDoNotResetTheGlobalSchema() {
        withConfiguration(true, fixture -> {
            Document before = schema(fixture);
            try (var session = fixture.client().startSession()) {
                session.startTransaction();
                SystemCollections.ALERT_RULES.prepareCollectionOn(fixture.database(), session);
                session.commitTransaction();
            }
            assertUnreadable(fixture.domain()::alertSchemaVersion);
            assertUnreadable(() -> fixture.domain().prepareAlertStorage("cannot-adopt-partial"));
            assertThat(schema(fixture)).doesNotContainKey(MongoAlertStorageSchema.FIELD);
            assertThat(schema(fixture)).isEqualTo(before);
            assertThat(names(fixture)).contains("alert_rules").doesNotContain("alert_instances");
        });
    }

    @Test void unknownFeatureVersionIsNeverReinterpretedOrOverwritten() {
        withConfiguration(false, fixture -> {
            SystemCollections.SCHEMA_MIGRATIONS.on(fixture.database()).updateOne(new Document("_id", "config"),
                    new Document("$set", new Document(MongoAlertStorageSchema.FIELD + ".installedVersion", 99)));
            assertUnreadable(fixture.domain()::alertSchemaVersion);
            assertUnreadable(() -> fixture.domain().prepareAlertStorage("cannot-downgrade"));
            assertThat(schema(fixture).get(MongoAlertStorageSchema.FIELD, Document.class).getInteger("installedVersion"))
                    .isEqualTo(99);
        });
    }

    @Test void unexpectedUniqueIndexMustBeRejectedBeforeItCanConflateIndependentAlarms() {
        withConfiguration(false, fixture -> {
            var heads = SystemCollections.ALERT_INSTANCES.on(fixture.database());
            heads.createIndex(new Document("_id.clusterId", 1), new IndexOptions().unique(true).name("unexpected_cluster_unique"));
            heads.insertOne(initialHead("orders-a"));
            assertThatThrownBy(() -> heads.insertOne(initialHead("orders-b")))
                    .isInstanceOfSatisfying(MongoWriteException.class,
                            failure -> assertThat(failure.getError().getCode()).isEqualTo(11000));
            assertUnreadable(fixture.domain()::alertSchemaVersion);
            assertUnreadable(() -> fixture.domain().prepareAlertStorage("cannot-adopt-extra-constraint"));
            assertThat(heads.listIndexes().into(new ArrayList<>())).extracting(row -> row.getString("name"))
                    .contains("unexpected_cluster_unique");
        });
    }

    @Test void keyRefreshSharesTheSchemaOperationDeadline() {
        for (boolean prepare : new boolean[] {false, true}) {
            withConfiguration(false, fixture -> {
                var admin = fixture.client().getDatabase("admin");
                admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", new Document("times", 1))
                        .append("data", new Document("failCommands", java.util.List.of("find"))
                                .append("blockConnection", true).append("blockTimeMS", 8000)));
                long started = System.nanoTime();
                try {
                    assertThatThrownBy(() -> {
                        if (prepare) { fixture.domain().prepareAlertStorage("bounded-preparation"); }
                        else { fixture.domain().alertSchemaVersion(); }
                    }).isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(IoError.STORE_UNAVAILABLE));
                    assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(7));
                } finally { admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off")); }
            });
        }
    }

    @Test void failureDuringIndexCreationRollsBackTheMarkerAndEveryCreatedCollection() {
        withConfiguration(true, fixture -> {
            var admin = fixture.client().getDatabase("admin");
            admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", new Document("times", 1))
                    .append("data", new Document("failCommands", java.util.List.of("createIndexes")).append("errorCode", 8)));
            try {
                assertThatThrownBy(() -> fixture.domain().prepareAlertStorage("failed-preparation"))
                        .isInstanceOfSatisfying(TapstateException.class,
                                failure -> assertThat(failure.code()).isEqualTo(IoError.STORE_UNAVAILABLE));
            } finally { admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off")); }
            assertThat(schema(fixture)).doesNotContainKey(MongoAlertStorageSchema.FIELD);
            assertNoAlertTables(fixture);
            assertThat(fixture.domain().alertSchemaVersion()).isZero();
            assertThat(fixture.domain().prepareAlertStorage("original-retry"))
                    .isEqualTo(MongoAlertStorageSchema.VERSION);
            assertAllTables(fixture);
        });
    }

    @Test void supportedVersionOneIsLoadOnlyUntilExplicitAuthorityPreparation() {
        withConfiguration(false, f -> {
            versionOne(f);
            Document before = schema(f);
            Document source = before.get(MongoSourceIdentitySchema.FIELD, Document.class);
            assertThat(f.domain().alertSchemaVersion()).isEqualTo(1);
            try (var reopened = MongoConfigurationDomain.open(f.settings(), "cluster-a")) {
                assertThat(reopened.alertSchemaVersion()).isEqualTo(1);
            }
            f.domain().resumeInitialAlertStorage("setup-a");
            assertThat(schema(f)).isEqualTo(before);
            assertThat(versions(f).find().first()).doesNotContainKey(ConfigurationVersion.ALERT_FENCE);
            assertThat(f.domain().prepareAlertStorage("authority-upgrade-a")).isEqualTo(MongoAlertStorageSchema.VERSION);
            Document after = schema(f);
            assertThat(after.getInteger("installedVersion")).isEqualTo(before.getInteger("installedVersion"));
            assertThat(after.get(MongoSourceIdentitySchema.FIELD, Document.class)).isEqualTo(source);
            Document marker = after.get(MongoAlertStorageSchema.FIELD, Document.class);
            assertThat(marker.getString("operationId")).isEqualTo("setup-a");
            assertThat(marker.getString("authorityPreparationOperationId")).isEqualTo("authority-upgrade-a");
            assertThat(MongoAlertConfigurationCodec.size(marker)).isLessThanOrEqualTo(2048);
            assertThat(f.domain().prepareAlertStorage("different-retry-does-not-replace-operation")).isEqualTo(MongoAlertStorageSchema.VERSION);
            assertThat(schema(f)).isEqualTo(after);
            assertThat(versions(f).find().first().getLong(ConfigurationVersion.ALERT_FENCE)).isZero();
        });
    }

    @Test void preparedCounterLossOrCorruptionRefusesOrdinaryReopenAndPreparationWithoutReset() {
        for (Object bad : java.util.Arrays.asList(null, 0, -1L, Double.POSITIVE_INFINITY, Long.MAX_VALUE)) {
            withConfiguration(false, f -> {
                if (bad == null) { versions(f).updateOne(new Document(), new Document("$unset", new Document(ConfigurationVersion.ALERT_FENCE, ""))); }
                else { versions(f).updateOne(new Document(), new Document("$set", new Document(ConfigurationVersion.ALERT_FENCE, bad))); }
                Document before = versions(f).find().first();
                assertUnreadable(f.domain()::alertSchemaVersion);
                assertUnreadable(() -> f.domain().prepareAlertStorage("must-not-reset"));
                assertUnreadable(() -> { try (var ignored = MongoConfigurationDomain.open(f.settings(), "cluster-a")) { fail("corrupt capability opened"); } });
                assertThat(versions(f).find().first()).isEqualTo(before);
                assertThat(schema(f).get(MongoAlertStorageSchema.FIELD, Document.class).getString("operationId")).isEqualTo("setup-a");
            });
        }
    }

    @Test void partialVersionOneEnrollmentIsNotAdopted() {
        withConfiguration(false, f -> {
            versionOne(f);
            versions(f).updateOne(new Document(), new Document("$set", new Document(ConfigurationVersion.ALERT_FENCE, 7L)));
            Document before = schema(f);
            assertUnreadable(f.domain()::alertSchemaVersion);
            assertUnreadable(() -> f.domain().prepareAlertStorage("partial-not-approved"));
            assertThat(schema(f)).isEqualTo(before);
            assertThat(versions(f).find().first().getLong(ConfigurationVersion.ALERT_FENCE)).isEqualTo(7L);
        });
    }

    @Test void failedUpgradeRollsBackBothCounterAndMarkerAndKeepsOriginalSourcePreparation() {
        withConfiguration(false, f -> {
            versionOne(f); Document before = schema(f);
            failCommit(f, new Document("errorCode", 8));
            try { assertThatThrownBy(() -> f.domain().prepareAlertStorage("failed-authority-upgrade")).isInstanceOf(TapstateException.class); }
            finally { clearFailPoint(f); }
            assertThat(schema(f)).isEqualTo(before);
            assertThat(versions(f).find().first()).doesNotContainKey(ConfigurationVersion.ALERT_FENCE);
            assertThat(f.domain().prepareAlertStorage("failed-authority-upgrade")).isEqualTo(MongoAlertStorageSchema.VERSION);
            assertThat(schema(f).get(MongoSourceIdentitySchema.FIELD)).isEqualTo(before.get(MongoSourceIdentitySchema.FIELD));
        });
    }

    @Test void unknownUpgradeCommitAndRepeatedOpenKeepTheOriginalOperationAndCounter() {
        withConfiguration(false, f -> {
            versionOne(f);
            failCommit(f, new Document("writeConcernError", new Document("code", 64).append("errmsg", "test commit reply lost"))
                    .append("errorLabels", List.of("UnknownTransactionCommitResult")));
            try { assertThat(f.domain().prepareAlertStorage("original-authority-operation")).isEqualTo(MongoAlertStorageSchema.VERSION); }
            finally { clearFailPoint(f); }
            transaction(f, s -> ConfigurationVersion.advanceAlert(s, versions(f)));
            Document committed = schema(f);
            assertThat(f.domain().prepareAlertStorage("original-authority-operation")).isEqualTo(MongoAlertStorageSchema.VERSION);
            assertThat(schema(f)).isEqualTo(committed);
            assertThat(versions(f).find().first().getLong(ConfigurationVersion.ALERT_FENCE)).isEqualTo(1L);
        });
    }

    @Test void pureAlertTransactionsLeaveTheImportRevisionUnchangedAndRollBackWithTheirFacts() {
        withConfiguration(false, f -> {
            f.domain().tokens().save(new io.tapstate.spi.store.TokenRecord("actor-a", "admin", "secret-hash", false, java.time.Instant.EPOCH));
            long original = f.domain().configurationRevision();
            for (int i = 0; i < 100; i++) { transaction(f, s -> ConfigurationVersion.advanceAlert(s, versions(f))); }
            assertThat(f.domain().configurationRevision()).isEqualTo(original);
            assertThat(versions(f).find().first().getLong(ConfigurationVersion.ALERT_FENCE)).isEqualTo(100L);
            var store = new MongoAlertConfigurationStore(f.database(), AlertConfigurationFixtures.SCOPE,
                    io.tapstate.core.alerting.BuiltinAlarmTypes.catalog(), () -> {});
            assertThatThrownBy(() -> transaction(f, s -> {
                ConfigurationVersion.advanceAlert(s, versions(f));
                store.stage(s, null, AlertConfigurationFixtures.silence());
                throw new AbortProbe();
            })).isInstanceOf(AbortProbe.class);
            assertThat(SystemCollections.ALERT_SILENCES.on(f.database()).countDocuments()).isZero();
            assertThat(versions(f).find().first().getLong(ConfigurationVersion.ALERT_FENCE)).isEqualTo(100L);
            assertThat(MongoAlertConfigurationCodec.size(versions(f).find().first())).isLessThanOrEqualTo(256);
        });
    }

    @Test void tokenRevocationBeforePermissionForcesTheOldSnapshotToRetryAndReject() {
        withConfiguration(false, f -> {
            f.domain().tokens().save(new io.tapstate.spi.store.TokenRecord("actor-a", "admin", "secret-hash", false, java.time.Instant.EPOCH));
            CountDownLatch read = new CountDownLatch(1), revoked = new CountDownLatch(1);
            AtomicBoolean first = new AtomicBoolean(true);
            try (var executor = Executors.newSingleThreadExecutor()) {
                var permission = executor.submit(() -> transaction(f, s -> {
                    Document actor = SystemCollections.TOKENS.on(f.database()).find(s, new Document("_id", "actor-a")).first();
                    if (first.compareAndSet(true, false)) { read.countDown(); await(revoked); }
                    if (Boolean.TRUE.equals(actor.get("revoked"))) { return false; }
                    ConfigurationVersion.advanceAlert(s, versions(f)); return true;
                }));
                await(read); f.domain().tokens().revoke("actor-a"); revoked.countDown();
                assertThat(permission.get(15, TimeUnit.SECONDS)).isFalse();
                assertThat(versions(f).find().first().getLong(ConfigurationVersion.ALERT_FENCE)).isZero();
                assertThat(f.domain().configurationRevision()).isEqualTo(2L);
            } catch (Exception failure) { throw new AssertionError(failure); }
            finally { revoked.countDown(); }
        });
    }

    @Test void aNewSilenceAfterTheSnapshotCannotBeMissedByAPermissionTransaction() {
        withConfiguration(false, f -> {
            CountDownLatch read = new CountDownLatch(1), changed = new CountDownLatch(1);
            AtomicBoolean first = new AtomicBoolean(true);
            try (var executor = Executors.newSingleThreadExecutor()) {
                var permission = executor.submit(() -> transaction(f, s -> {
                    long silences = SystemCollections.ALERT_SILENCES.on(f.database()).countDocuments(s);
                    if (first.compareAndSet(true, false)) { read.countDown(); await(changed); }
                    if (silences != 0) { return false; }
                    ConfigurationVersion.advanceAlert(s, versions(f)); return true;
                }));
                await(read);
                var store = new MongoAlertConfigurationStore(f.database(), AlertConfigurationFixtures.SCOPE,
                        io.tapstate.core.alerting.BuiltinAlarmTypes.catalog(), () -> {});
                transaction(f, s -> {
                    ConfigurationVersion.advance(s, versions(f), f.database());
                    return store.stage(s, null, AlertConfigurationFixtures.silence());
                });
                changed.countDown(); assertThat(permission.get(15, TimeUnit.SECONDS)).isFalse();
                assertThat(versions(f).find().first().getLong(ConfigurationVersion.ALERT_FENCE)).isZero();
                assertThat(f.domain().configurationRevision()).isEqualTo(1L);
            } catch (Exception failure) { throw new AssertionError(failure); }
            finally { changed.countDown(); }
        });
    }

    @Test void exhaustedCounterCannotCommitAProtectedMutation() {
        withConfiguration(false, f -> {
            versions(f).updateOne(new Document(), new Document("$set", new Document(ConfigurationVersion.ALERT_FENCE, Long.MAX_VALUE - 1)));
            assertUnreadable(() -> transaction(f, s -> ConfigurationVersion.advanceAlert(s, versions(f))));
            assertThat(versions(f).find().first().getLong(ConfigurationVersion.ALERT_FENCE)).isEqualTo(Long.MAX_VALUE - 1);
            assertThat(f.domain().configurationRevision()).isZero();
        });
    }

    @Test void ordinaryReopenReadsOneCommittedMarkerCounterPairWhileExplicitUpgradeCommits() {
        withConfiguration(false, f -> {
            versionOne(f);
            CountDownLatch schemaRead = new CountDownLatch(1), upgraded = new CountDownLatch(1);
            AtomicBoolean pause = new AtomicBoolean(false);
            var listener = new com.mongodb.event.CommandListener() {
                private volatile int schemaRequest;
                @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                    if ("find".equals(event.getCommandName()) && "schema_migrations".equals(event.getCommand().getString("find").getValue())) {
                        schemaRequest = event.getRequestId();
                    }
                }
                @Override public void commandSucceeded(com.mongodb.event.CommandSucceededEvent event) {
                    if (event.getRequestId() == schemaRequest && pause.compareAndSet(false, true)) {
                        schemaRead.countDown(); await(upgraded);
                    }
                }
            };
            try (var client = MongoClients.create(com.mongodb.MongoClientSettings.builder()
                    .applyConnectionString(new com.mongodb.ConnectionString(MONGO.getReplicaSetUrl(f.database().getName())))
                    .addCommandListener(listener).build()); var executor = Executors.newSingleThreadExecutor()) {
                var reopening = executor.submit(() -> {
                    var facts = MongoConfigurationDomain.openingFacts(client, client.getDatabase(f.database().getName()));
                    return MongoAlertStorageSchema.verifyAuthorityState(facts.schema(), facts.version(), "cluster-a", facts.key().getString("keyId"));
                });
                await(schemaRead);
                assertThat(f.domain().prepareAlertStorage("racing-authority-upgrade")).isEqualTo(MongoAlertStorageSchema.VERSION);
                upgraded.countDown();
                assertThat(reopening.get(15, TimeUnit.SECONDS).getInteger("installedVersion")).isEqualTo(1);
                try (var reopened = MongoConfigurationDomain.open(f.settings(), "cluster-a")) { assertThat(reopened.alertSchemaVersion()).isEqualTo(MongoAlertStorageSchema.VERSION); }
            } catch (Exception failure) { throw new AssertionError(failure); }
            finally { upgraded.countDown(); }
        });
    }

    @Test void firstLegacySemanticCasReconcilesAnUnknownCommitUsingItsOriginalBinding(){
        withConfiguration(false,f->{
            var legacy=AlertConfigurationFixtures.legacyRule();
            var rows=SystemCollections.ALERT_RULES.on(f.database());rows.insertOne(MongoAlertConfigurationCodec.write(legacy,0));
            var values=new java.util.HashMap<>(legacy.parameters());values.put("trigger-for",java.math.BigDecimal.ONE);
            var changed=new AlertConfiguration.Rule(legacy.header().next(AlertConfigurationFixtures.AT.plusSeconds(1),"actor"),legacy.name(),legacy.typeId(),1,legacy.resources(),values,null,true,null);
            var store=new MongoAlertConfigurationStore(f.database(),AlertConfigurationFixtures.SCOPE,BuiltinAlarmTypes.catalog(),()->{});
            failCommit(f,new Document("writeConcernError",new Document("code",64).append("errmsg","original rule CAS receipt lost")).append("errorLabels",List.of("UnknownTransactionCommitResult")));
            try{transaction(f,session->store.stage(session,legacy,changed));}finally{clearFailPoint(f);}
            MongoAlertConfigurationStore.Stage replay=transaction(f,session->store.stage(session,legacy,changed));assertThat(replay).isEqualTo(MongoAlertConfigurationStore.Stage.UNCHANGED);
            MongoAlertConfigurationCodec.Stored saved=transaction(f,session->store.load(session,AlertConfiguration.Kind.RULE,legacy.header().identity().id()).orElseThrow());
            assertThat(((AlertConfiguration.Rule)saved.definition()).bindingRevision()).isEqualTo(2);
            assertThat(saved.writeFence()).isEqualTo(1);assertThat(rows.countDocuments()).isOne();
        });
    }

    @Test void capabilitySixRequiresExplicitRulePreparationWithoutRewritingOriginalRowsOrCounters(){
        withConfiguration(false,f->{
            SystemCollections.SCHEMA_MIGRATIONS.on(f.database()).updateOne(new Document("_id","config"),new Document("$set",new Document("alerting.installedVersion",6)));
            var before=schema(f);var counter=versions(f).find().first();
            var rules=SystemCollections.ALERT_RULES.on(f.database());var original=new Document("_id","opaque-rule").append("body","never-rewrite");rules.insertOne(original);
            assertThat(f.domain().alertSchemaVersion()).isEqualTo(6);assertThat(schema(f)).isEqualTo(before);
            failCommit(f,new Document("writeConcernError",new Document("code",64).append("errmsg","original rule preparation receipt lost")).append("errorLabels",List.of("UnknownTransactionCommitResult")));
            try{assertThat(f.domain().prepareAlertStorage("explicit-rule-preparation")).isEqualTo(7);}finally{clearFailPoint(f);}
            var expected=new Document(before);expected.get("alerting",Document.class).put("installedVersion",7);
            assertThat(schema(f)).isEqualTo(expected);assertThat(versions(f).find().first()).isEqualTo(counter);assertThat(rules.find().first()).isEqualTo(original);
            assertThat(f.domain().prepareAlertStorage("idempotent-rule-preparation")).isEqualTo(7);
            assertThat(MongoAlertConfigurationCodec.size(schema(f).get("alerting",Document.class))).isLessThanOrEqualTo(2048);
        });
    }

    @Test void populatedVersionTwoBuildsQueryIndexesWithoutRewritingRowsCountersOrSourceFacts() {
        withConfiguration(false, f -> {
            versionTwo(f);
            versions(f).updateOne(new Document(), new Document("$set", new Document("revision", 20L).append(ConfigurationVersion.ALERT_FENCE, 100L)));
            for (var collection : MongoAlertStorageSchema.QUERY_INDEXES.stream().map(MongoAlertStorageSchema.QueryIndex::collection).filter(collection->collection!=SystemCollections.ALERT_NODE_LIFECYCLES).distinct().toList()) {
                // Structure preparation must not decode, reinterpret or repair an existing record body.
                collection.on(f.database()).insertOne(new Document("_id", "original-record").append("legacyPayload", "unchanged"));
            }
            Document before = schema(f); Document counters = versions(f).find().first();
            assertThat(f.domain().alertSchemaVersion()).isEqualTo(2);
            assertThat(f.domain().alertQueryPreparation()).isEmpty();
            assertThat(f.domain().prepareAlertStorage("query-upgrade-a")).isEqualTo(MongoAlertStorageSchema.VERSION);
            assertThat(versions(f).find().first()).isEqualTo(counters);
            assertThat(schema(f).get(MongoSourceIdentitySchema.FIELD)).isEqualTo(before.get(MongoSourceIdentitySchema.FIELD));
            Document marker = schema(f).get("alerting", Document.class);
            assertThat(marker.getString("operationId")).isEqualTo("setup-a");
            assertThat(marker.getString("authorityPreparationOperationId")).isEqualTo("setup-a");
            assertThat(marker.get("queryPreparation", Document.class)).isEqualTo(new Document("operationId", "query-upgrade-a")
                    .append("phase", "READY").append("nextIndex", 6).append("indexContractVersion", 2));
            for (var index : MongoAlertStorageSchema.QUERY_INDEXES) {
                if(index.collection()==SystemCollections.ALERT_NODE_LIFECYCLES)assertThat(index.collection().on(f.database()).countDocuments()).isZero();
                else assertThat(index.collection().on(f.database()).find().first()).isEqualTo(new Document("_id", "original-record").append("legacyPayload", "unchanged"));
                assertThat(IndexEnsure.existing(index.collection().on(f.database()), index.index())).isNotNull();
            }
            assertThat(MongoAlertConfigurationCodec.size(marker)).isLessThanOrEqualTo(2048);
        });
    }

    @Test void interruptedOutsideTransactionBuildRetainsItsOperationAndReconcilesABuiltIndexBeforeCursorCommit() {
        withConfiguration(false, f -> {
            versionTwo(f); Document before = schema(f); Document counters = versions(f).find().first();
            var admin = f.client().getDatabase("admin");
            admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", new Document("times", 1))
                    .append("data", new Document("failCommands", List.of("createIndexes")).append("errorCode", 8)));
            try { assertThatThrownBy(() -> f.domain().prepareAlertStorage("original-query-operation")).isInstanceOf(TapstateException.class); }
            finally { clearFailPoint(f); }
            assertThat(f.domain().alertSchemaVersion()).isEqualTo(2);
            Document progress = schema(f).get("alerting", Document.class).get("queryPreparation", Document.class);
            assertThat(f.domain().alertQueryPreparation().orElseThrow().phase()).isEqualTo(io.tapstate.spi.store.AlertQueryPreparation.Phase.PREPARING);
            assertThat(progress.getString("phase")).isEqualTo("PREPARING");
            assertThat(progress.getInteger("nextIndex")).isZero();
            assertUnreadable(() -> f.domain().prepareAlertStorage("cannot-take-over-query-operation"));
            var first = MongoAlertStorageSchema.QUERY_INDEXES.getFirst();
            MongoAlertStateStore.prepareQueryIndex(f.database(), first.collection(), first.index());
            // This is the crash boundary after successful DDL and before its progress acknowledgement.
            assertThat(schema(f).get("alerting", Document.class).get("queryPreparation", Document.class)).isEqualTo(progress);
            assertThat(f.domain().prepareAlertStorage("original-query-operation")).isEqualTo(MongoAlertStorageSchema.VERSION);
            assertThat(f.domain().alertQueryPreparation().orElseThrow().nextIndex()).isEqualTo(6);
            assertThat(versions(f).find().first()).isEqualTo(counters);
            assertThat(schema(f).get(MongoSourceIdentitySchema.FIELD)).isEqualTo(before.get(MongoSourceIdentitySchema.FIELD));
            Document completed = schema(f);
            assertThat(f.domain().prepareAlertStorage("retry-after-completion-keeps-original-operation")).isEqualTo(MongoAlertStorageSchema.VERSION);
            assertThat(schema(f)).isEqualTo(completed);
        });
    }

    @Test void unknownQueryEnrollmentCommitKeepsItsOriginalOperationAndExistingCounter() {
        withConfiguration(false, f -> {
            versionTwo(f); versions(f).updateOne(new Document(), new Document("$set", new Document(ConfigurationVersion.ALERT_FENCE, 100L)));
            failCommit(f, new Document("writeConcernError", new Document("code", 64).append("errmsg", "test commit reply lost"))
                    .append("errorLabels", List.of("UnknownTransactionCommitResult")));
            try { assertThat(f.domain().prepareAlertStorage("unknown-query-operation")).isEqualTo(MongoAlertStorageSchema.VERSION); }
            finally { clearFailPoint(f); }
            assertThat(versions(f).find().first().getLong(ConfigurationVersion.ALERT_FENCE)).isEqualTo(100L);
            assertThat(schema(f).get("alerting", Document.class).get("queryPreparation", Document.class).getString("operationId"))
                    .isEqualTo("unknown-query-operation");
        });
    }

    @Test void readyQueryCapabilityNeverRepairsADroppedIndexAndUnmarkedExtraQueryIndexesAreNotAdopted() {
        withConfiguration(false, f -> {
            var index = MongoAlertStorageSchema.QUERY_INDEXES.getLast();
            index.collection().on(f.database()).dropIndex(index.index().indexName());
            assertUnreadable(f.domain()::alertSchemaVersion);
            assertUnreadable(() -> f.domain().prepareAlertStorage("cannot-repair-query-loss"));
            assertThat(IndexEnsure.existing(index.collection().on(f.database()), index.index())).isNull();
        });
        withConfiguration(false, f -> {
            versionTwo(f); var index = MongoAlertStorageSchema.QUERY_INDEXES.getFirst();
            MongoAlertStateStore.prepareQueryIndex(f.database(), index.collection(), index.index());
            assertUnreadable(f.domain()::alertSchemaVersion);
            assertUnreadable(() -> f.domain().prepareAlertStorage("cannot-adopt-unmarked-query-index"));
            assertThat(schema(f).get("alerting", Document.class)).doesNotContainKey("queryPreparation");
        });
    }

    @Test void malformedQueryPreparationCannotBecomeACompletedCapabilityOrBeOverwritten() {
        for (Document bad : List.of(new Document("operationId", "op").append("phase", "PREPARING").append("nextIndex", 6).append("indexContractVersion", 1),
                new Document("operationId", "op").append("phase", "PREPARING").append("nextIndex", 0L).append("indexContractVersion", 1),
                new Document("operationId", "op").append("phase", "READY").append("nextIndex", 5).append("indexContractVersion", 1),
                new Document("operationId", "op").append("phase", "PREPARING").append("nextIndex", 0).append("indexContractVersion", 2))) {
            withConfiguration(false, f -> {
                versionTwo(f);
                SystemCollections.SCHEMA_MIGRATIONS.on(f.database()).updateOne(new Document("_id", "config"),
                        new Document("$set", new Document("alerting.queryPreparation", bad)));
                Document original = schema(f);
                assertUnreadable(f.domain()::alertSchemaVersion);
                assertUnreadable(() -> f.domain().prepareAlertStorage("op"));
                assertThat(schema(f)).isEqualTo(original);
            });
        }
    }

    @Test void concurrentPreparersOfTheSameOperationKeepOneCursorAndNeverResetTheExistingFence() {
        withConfiguration(false, f -> {
            versionTwo(f); versions(f).updateOne(new Document(), new Document("$set", new Document(ConfigurationVersion.ALERT_FENCE, 100L)));
            CountDownLatch start = new CountDownLatch(1);
            try (var executor = Executors.newFixedThreadPool(2)) {
                var first = executor.submit(() -> { await(start); return f.domain().prepareAlertStorage("concurrent-query-operation"); });
                var second = executor.submit(() -> { await(start); return f.domain().prepareAlertStorage("concurrent-query-operation"); });
                start.countDown();
                assertThat(first.get(20, TimeUnit.SECONDS)).isEqualTo(MongoAlertStorageSchema.VERSION);
                assertThat(second.get(20, TimeUnit.SECONDS)).isEqualTo(MongoAlertStorageSchema.VERSION);
                assertThat(f.domain().alertQueryPreparation().orElseThrow()).isEqualTo(new io.tapstate.spi.store.AlertQueryPreparation(MongoAlertStorageSchema.VERSION,
                        "concurrent-query-operation", io.tapstate.spi.store.AlertQueryPreparation.Phase.READY, 6, 2));
                assertThat(versions(f).find().first().getLong(ConfigurationVersion.ALERT_FENCE)).isEqualTo(100L);
            } catch (Exception failure) { throw new AssertionError(failure); }
            finally { start.countDown(); }
        });
    }

    private static com.mongodb.client.MongoCollection<Document> versions(Fixture f) { return SystemCollections.CONFIGURATION_VERSION.on(f.database()); }
    private static void versionOne(Fixture f) {
        dropQueryIndexes(f);
        SystemCollections.SCHEMA_MIGRATIONS.on(f.database()).updateOne(new Document("_id", "config"),
                new Document("$set", new Document("alerting.installedVersion", 1))
                        .append("$unset", new Document("alerting.authorityPreparationOperationId", "").append("alerting.queryPreparation", "")));
        versions(f).updateOne(new Document(), new Document("$unset", new Document(ConfigurationVersion.ALERT_FENCE, "")));
    }
    private static void versionTwo(Fixture f) {
        dropQueryIndexes(f);
        SystemCollections.SCHEMA_MIGRATIONS.on(f.database()).updateOne(new Document("_id", "config"),
                new Document("$set", new Document("alerting.installedVersion", 2)).append("$unset", new Document("alerting.queryPreparation", "")));
    }
    private static void dropQueryIndexes(Fixture f) {
        for (var index : MongoAlertStorageSchema.QUERY_INDEXES) { index.collection().on(f.database()).dropIndex(index.index().indexName()); }
        SystemCollections.ALERT_NODE_LIFECYCLES.on(f.database()).drop();
    }
    private static <T> T transaction(Fixture f, java.util.function.Function<com.mongodb.client.ClientSession, T> body) {
        return new MongoReadBudget(Duration.ofSeconds(30)).transaction(f.client(), body);
    }
    private static void failCommit(Fixture f, Document failure) {
        f.client().getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", new Document("times", 1))
                .append("data", new Document(failure).append("failCommands", List.of("commitTransaction"))));
    }
    private static void clearFailPoint(Fixture f) { f.client().getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off")); }
    private static void await(CountDownLatch latch) {
        try { if (!latch.await(10, TimeUnit.SECONDS)) { throw new AssertionError("transaction barrier timed out"); } }
        catch (InterruptedException failure) { Thread.currentThread().interrupt(); throw new AssertionError(failure); }
    }
    private static final class AbortProbe extends RuntimeException { }

    private static MongoDatabase smallMetadataBatches(MongoDatabase original) {
        return (MongoDatabase) java.lang.reflect.Proxy.newProxyInstance(MongoDatabase.class.getClassLoader(),
                new Class<?>[]{MongoDatabase.class}, (proxy, method, args) -> {
                    try {
                        Object value = method.invoke(original, args);
                        if (value instanceof MongoDatabase database) return smallMetadataBatches(database);
                        if (method.getName().equals("listCollections")
                                && value instanceof com.mongodb.client.ListCollectionsIterable<?> listing) return listing.batchSize(4);
                        return value;
                    } catch (java.lang.reflect.InvocationTargetException failure) { throw failure.getCause(); }
                });
    }

    private record Fixture(MongoClient client, MongoDatabase database, MongoConfigurationDomain domain,
            MongoConnectionSettings settings) { }
    private static void withConfiguration(boolean legacy, Consumer<Fixture> scenario) {
        try (var client = MongoClients.create(MONGO.getReplicaSetUrl())) {
            var database = client.getDatabase("alert_schema_" + UUID.randomUUID().toString().replace("-", ""));
            var settings = new MongoConnectionSettings(MONGO.getReplicaSetUrl(database.getName()), null, Duration.ofSeconds(5));
            try {
                try (var first = MongoConfigurationBootstrap.prepare(settings, "cluster-a", "installation-a", "setup-a", 1)) {
                    assertThat(first.clusterId()).isEqualTo("cluster-a");
                }
                if (legacy) {
                    // This fixture is exactly the pre-feature shape: original schema/key facts, no feature marker or tables.
                    SystemCollections.SCHEMA_MIGRATIONS.on(database).updateOne(new Document("_id", "config"),
                            new Document("$unset", new Document(MongoAlertStorageSchema.FIELD, "")));
                    SystemCollections.CONFIGURATION_VERSION.on(database).updateOne(new Document("_id", ConfigurationVersion.ID),
                            new Document("$unset", new Document(ConfigurationVersion.ALERT_FENCE, "")));
                    for (SystemCollections collection : MongoAlertStorageSchema.COLLECTIONS) { collection.on(database).drop(); }
                }
                try (var domain = MongoConfigurationDomain.open(settings, "cluster-a")) {
                    scenario.accept(new Fixture(client, database, domain, settings));
                }
            } finally { database.drop(); }
        }
    }
    private static Document schema(Fixture fixture) {
        return SystemCollections.SCHEMA_MIGRATIONS.on(fixture.database()).find(new Document("_id", "config")).first();
    }
    private static java.util.List<String> names(Fixture fixture) {
        return fixture.database().listCollectionNames().into(new ArrayList<>());
    }
    private static void assertAllTables(Fixture fixture) {
        assertThat(names(fixture)).containsAll(MongoAlertStorageSchema.COLLECTIONS.stream().map(SystemCollections::collectionName).toList());
    }
    private static void assertNoAlertTables(Fixture fixture) {
        assertThat(names(fixture)).doesNotContainAnyElementsOf(
                MongoAlertStorageSchema.COLLECTIONS.stream().map(SystemCollections::collectionName).toList());
    }
    private static void assertUnreadable(org.assertj.core.api.ThrowableAssert.ThrowingCallable action) {
        assertThatThrownBy(action).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
    }

    private static Document initialHead(String resourceId) {
        var key = new AlarmKey(new AlarmKey.Scope("org-a", "cluster-a"),
                new AlarmKey.Resource("pipeline", resourceId, "resource-1"), "pipeline.failed", "rule-a");
        var rule = new AlertRule(key, 1, 1, "producer-1", Duration.ZERO, Duration.ZERO,
                Duration.ofSeconds(15), Duration.ofSeconds(10));
        return MongoAlertStateCodec.head(AlertSnapshot.initial(rule), 1);
    }
}
