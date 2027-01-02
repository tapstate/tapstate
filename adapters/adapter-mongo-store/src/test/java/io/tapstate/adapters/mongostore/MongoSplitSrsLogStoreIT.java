package io.tapstate.adapters.mongostore;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import com.mongodb.event.CommandSucceededEvent;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Bytes;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.CdcEventCapability;
import io.tapstate.core.event.Op;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceTable;
import io.tapstate.spi.store.SrsCdcCapabilityRange;
import io.tapstate.spi.store.SrsModelKey;
import io.tapstate.spi.store.SrsLogBounds;
import io.tapstate.spi.store.SrsLogRecord;
import io.tapstate.spi.store.WorkloadClaim;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Events, bounds and the original claim proof commit together across independent cache collections. */
@RequiresDocker
class MongoSplitSrsLogStoreIT {

    @Test void aSingleTrimReachesTheRequestedCutAcrossPages() {
        withCache(f -> {
            var record = new SrsLogRecord("position", Op.INSERT, 1, null, Map.of("id", 1), 3, f.fence(), 7);
            f.log().storeAll(RING, 0, java.util.Collections.nCopies(1100, record));
            f.log().trim(RING, 1024, f.fence());
            assertThat(f.log().bounds(RING).trimmedThrough()).isEqualTo(1024);
            assertThat(f.log().load(RING, 1025)).isPresent();
        });
    }

    @Test
    void aRevokedCaptureCannotContinueTrimmingTheSecondPage() {
        withCache(f -> {
            f.log().storeAll(RING, 0, java.util.Collections.nCopies(513, record(1, f.fence())));
            var revoked = new java.util.concurrent.atomic.AtomicBoolean();
            var listener = new com.mongodb.event.CommandListener() {
                @Override public void commandSucceeded(com.mongodb.event.CommandSucceededEvent event) {
                    if (event.getCommandName().equals("commitTransaction") && !revoked.get()) {
                        var claims = new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()));
                        revoked.set(claims.release(f.claim()));
                    }
                }
            };
            try (var observed = MongoClients.create(MongoClientSettings.builder()
                    .applyConnectionString(new ConnectionString(MONGO.getReplicaSetUrl())).addCommandListener(listener).build())) {
                var store = log(observed, observed.getDatabase(f.database().getName()));
                assertThatThrownBy(() -> store.trim(RING, 512, f.fence()))
                        .isInstanceOfSatisfying(TapstateException.class, failure ->
                                assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
            }
            assertThat(revoked).isTrue();
            assertThat(f.log().bounds(RING).trimmedThrough()).isEqualTo(511);
            assertThat(f.log().load(RING, 512)).isPresent();
        });
    }

    @Container private static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
            .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");
    private static final String RING = "srs.chain-a.orders";
    private static final String OTHER = "srs.chain-a.customers";

    @Test
    void malformedCarriersStopSharedReplayBeforeDelivery() {
        withCache(f -> {
            var store = f.log();
            var unknown = new ConvertedValue(25L, null, "FutureInteger", null, null);
            var time = "{\"seconds\":0,\"nano\":0,\"origin\":0,\"fraction\":0}";
            var min = java.math.BigInteger.valueOf(Long.MIN_VALUE);
            var max = java.math.BigInteger.valueOf(Long.MAX_VALUE);
            var below = new ConvertedValue(min.subtract(java.math.BigInteger.ONE), null, "WideInteger", null, null);
            var above = new ConvertedValue(max.add(java.math.BigInteger.ONE), null, "WideInteger", null, null);
            var kinds = List.of(unknown, below, above,
                    new ConvertedValue(min, null, "WideInteger", null, null),
                    new ConvertedValue(max, null, "WideInteger", null, null),
                    new ConvertedValue(2147483648L, null, "Int32", null, null),
                    new ConvertedValue(0.1d, null, "Float32", null, null),
                    new ConvertedValue("private-row", null, "ExactNumber", null, null),
                    new ConvertedValue("private-row", null, "RawNumber", null, null),
                    new ConvertedValue(java.time.LocalDate.EPOCH.atStartOfDay(), null, "LocalDateTime", "1970-01-02T00:00", null),
                    new ConvertedValue(java.time.LocalDate.EPOCH, null, "LocalDate", "1970-01-02", null),
                    new ConvertedValue(java.time.LocalTime.NOON, null, "LocalTime", "[\"12:00:00.001\",\"{}\"]", null),
                    new ConvertedValue(25L, null, "ExactNumber", "{private-row", null),
                    new ConvertedValue(25L, null, "RawNumber", "{private-row", null),
                    new ConvertedValue(25L, null, "ExactNumber", null, time),
                    new ConvertedValue(25L, null, "RawNumber", null, time),
                    new ConvertedValue(25L, null, "Int32", null, time),
                    new ConvertedValue(java.time.Instant.EPOCH, null, "RawZonedDateTime", "UTC", time),
                    new ConvertedValue(java.time.Instant.EPOCH, null, "RawZonedDateTime", "[\"Asia/Kathmandu\",\"{}\"]", null),
                    new ConvertedValue(java.time.Instant.EPOCH, null, "RawOffsetDateTime", "[\"+05:45\",\"{}\"]", null),
                    new ConvertedValue(java.time.LocalDate.EPOCH, null, "LocalDate", "[12345678901234567890e+]", null),
                    new ConvertedValue("private-row", null, "OffsetTime", null, null),
                    new ConvertedValue(java.time.LocalDate.EPOCH, null, "LocalDate", "private-row", null),
                    new ConvertedValue(java.time.LocalTime.NOON, null, "LocalTime", "private-row", null),
                    new ConvertedValue(java.time.LocalDate.EPOCH.atStartOfDay(), null, "LocalDateTime", "private-row", null));
            for (int index = 0; index < kinds.size(); index++) {
                long seq = index;
                var row = Map.<String, Object>of("items", List.of(Map.of("amount", kinds.get(index))));
                var record = new SrsLogRecord("position", Op.INSERT, 1, null, row, 3, f.fence(), 7);
                store.storeAll(RING, seq, List.of(record));
                if (index == 0 || kinds.get(index) == below || kinds.get(index) == above) {
                    assertThat(store.load(RING, seq)).contains(record);
                    continue;
                }
                var bounds = store.bounds(RING);
                assertThatThrownBy(() -> store.load(RING, seq)).isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(failure.args()).containsOnly(Map.entry("id", "srs-log"),
                            Map.entry("field", "event"));
                    assertThat(org.assertj.core.util.Throwables.getStackTrace(failure))
                            .doesNotContain("private-row", "12345678901234567890");
                });
                assertThat(store.bounds(RING)).isEqualTo(bounds);
            }
        });
    }

    @Test
    void eventsAndBoundsStaySeparateAndRetainPortableRowsAfterRestartAndFullTrim() {
        withCache(f -> {
            var row = Map.<String, Object>of("amount", new ConvertedValue(new BigDecimal("123.4500"), "DECIMAL128"),
                    "bytes", new Bytes((byte) 0, new byte[]{1, 2, 3}),
                    "qty", new ConvertedValue(25L, null, "Int32", null, null));
            var record = new SrsLogRecord("offset-1", Op.INSERT, 1, null, row, 3, f.fence(), 7);
            f.log().storeAll(RING, 10, List.of(record, record));
            assertThat(f.log().load(RING, 10)).contains(record);
            assertThat(SystemCollections.SRS_EVENTS.on(f.database()).countDocuments()).isEqualTo(2);
            assertThat(SystemCollections.SRS_EVENTS.on(f.database()).find().into(new ArrayList<>()))
                    .allSatisfy(event -> {
                        assertThat(event.get("_id")).isInstanceOf(Document.class);
                        assertThat(event.get("after", Document.class).get("qty", Document.class))
                                .doesNotContainKeys("__tapstate_typeDescription", "__tapstate_temporalDescription");
                    });
            assertThat(SystemCollections.SRS_LOG_BOUNDS.on(f.database()).find().first().get("_id")).isInstanceOf(String.class);
            f.log().trim(RING, 100, f.fence());
            assertThat(SystemCollections.SRS_EVENTS.on(f.database()).countDocuments()).isZero();
            try (var reopened = client()) {
                var log = log(reopened, reopened.getDatabase(f.database().getName()));
                assertThat(log.bounds(RING)).isEqualTo(new SrsLogBounds(11, 11, 1, false));
                log.store(RING, 12, record);
                assertThat(log.readBatch(RING, 10, 5).records().keySet()).containsExactly(12L);
                assertThat(log.bounds(RING)).isEqualTo(new SrsLogBounds(12, 11, 1, false));
            }
            assertThat(f.database().listCollectionNames().into(new ArrayList<>()))
                    .containsExactlyInAnyOrder("srs_events", "srs_log_bounds", "workload_claims");
        });
    }

    @Test
    void onlyAttestedImagesKeepTheCompleteMarkerAcrossReopen() {
        withCache(f -> {
            var before = Map.<String, Object>of("id", 7, "name", "old");
            var after = Map.<String, Object>of("id", 7, "name", "new");
            var records = List.of(false, true).stream().map(complete ->
                    new SrsLogRecord("offset", Op.UPDATE, 1, before, after, 3, f.fence(), 7,
                            new io.tapstate.core.event.RowDelta("id", List.of("name"), List.of(), complete))).toList();
            f.log().storeAll(RING, 0, records);
            var events = SystemCollections.SRS_EVENTS.on(f.database());
            assertThat(events.find(new Document("_id.seq", 0L)).first().get("rowDelta", Document.class))
                    .doesNotContainKey("completeImages");
            try (var reopened = client()) {
                var log = log(reopened, reopened.getDatabase(f.database().getName()));
                assertThat(log.load(RING, 0)).contains(records.getFirst());
                assertThat(log.load(RING, 1)).contains(records.getLast());
                events.updateOne(new Document("_id.seq", 1L), new Document("$unset", new Document("after.name", 1)));
                assertThatThrownBy(() -> log.load(RING, 1)).isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            }
        });
    }

    @Test
    void aBoundsWriteFailureRollsBackTheWholeEventBatchAndItsClaimProof() {
        withCache(f -> {
            SystemCollections.SRS_LOG_BOUNDS.on(f.database()).insertOne(MongoSrsLogBounds.headKey(OTHER).append("largestSequence", 2L));
            SystemCollections.SRS_LOG_BOUNDS.on(f.database()).createIndex(new Document("largestSequence", 1), new IndexOptions().unique(true));
            Document claim = claim(f.database());
            assertThatThrownBy(() -> f.log().storeAll(RING, 1, List.of(record(1, f.fence()), record(2, f.fence())))).isInstanceOf(TapstateException.class);
            assertThat(SystemCollections.SRS_EVENTS.on(f.database()).countDocuments()).isZero();
            assertThat(f.log().bounds(RING)).isEqualTo(new SrsLogBounds(-1, -1));
            assertThat(claim(f.database())).isEqualTo(claim);
        });
    }

    @Test
    void aFailureInsideTheEventBatchLeavesNoPartialRunOrBounds() {
        withCache(f -> {
            SystemCollections.SRS_EVENTS.on(f.database()).createIndex(new Document("ts", 1), new IndexOptions().unique(true));
            Document claim = claim(f.database());
            assertThatThrownBy(() -> f.log().storeAll(RING, 1, List.of(record(1, f.fence()), record(1, f.fence()))))
                    .isInstanceOf(TapstateException.class);
            assertThat(SystemCollections.SRS_EVENTS.on(f.database()).countDocuments()).isZero();
            assertThat(SystemCollections.SRS_LOG_BOUNDS.on(f.database()).countDocuments()).isZero();
            assertThat(claim(f.database())).isEqualTo(claim);
        });
    }

    @Test
    void aLateDuplicateRollsTheInsertBackAndTheUpsertRedoLeavesTheLogComplete() {
        withCache(f -> {
            var batch = List.of(record(1, f.fence()), record(2, f.fence()), record(3, f.fence()), record(4, f.fence()));
            // Only the batch's last sequence is stored, so the direct insert fails on its final document.
            f.log().store(RING, 3, batch.getLast());
            String events = SystemCollections.SRS_EVENTS.on(f.database()).getNamespace().getCollectionName();
            var names = new ConcurrentHashMap<Integer, String>();
            var started = new ConcurrentLinkedQueue<String>();
            var succeeded = new ConcurrentLinkedQueue<Map.Entry<String, BsonDocument>>();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) {
                    String name = event.getCommandName();
                    boolean onEvents = event.getCommand().get(name) instanceof BsonString target && target.getValue().equals(events);
                    if (onEvents) started.add(name + ":" + event.getCommand().getArray(name.equals("insert") ? "documents" : "updates").size());
                    if (onEvents || name.equals("commitTransaction")) names.put(event.getRequestId(), name);
                }
                @Override public void commandSucceeded(CommandSucceededEvent event) {
                    String name = names.remove(event.getRequestId());
                    if (name != null) succeeded.add(Map.entry(name, event.getResponse()));
                }
            };
            try (var observed = MongoClients.create(MongoClientSettings.builder()
                    .applyConnectionString(new ConnectionString(MONGO.getReplicaSetUrl())).addCommandListener(listener).build())) {
                log(observed, observed.getDatabase(f.database().getName())).storeAll(RING, 0, batch);
            }
            assertThat(started).containsExactly("insert:4", "update:4");
            assertThat(succeeded).extracting(Map.Entry::getKey).filteredOn(name -> !name.equals("insert"))
                    .containsExactly("update", "commitTransaction");
            var redo = succeeded.stream().filter(reply -> reply.getKey().equals("update")).findFirst().orElseThrow().getValue();
            // Had the insert's first three documents survived, the redo would match them instead of inserting them.
            assertThat(redo.getArray("upserted")).extracting(row -> row.asDocument().getInt32("index").getValue())
                    .containsExactly(0, 1, 2);
            assertThat(redo.getInt32("n").getValue()).isEqualTo(4);
            assertThat(redo.getInt32("nModified").getValue()).isZero();
            for (int sequence = 0; sequence < batch.size(); sequence++) {
                assertThat(f.log().load(RING, sequence)).contains(batch.get(sequence));
            }
            assertThat(SystemCollections.SRS_EVENTS.on(f.database()).countDocuments()).isEqualTo(batch.size());
            assertThat(f.log().bounds(RING)).isEqualTo(new SrsLogBounds(3, -1));
        });
    }

    @Test
    void anUnclaimedSplitTrimCannotRetireAnyConfirmedRows() {
        withCache(f -> {
            f.log().storeAll(RING, 1, List.of(record(1, f.fence()), record(2, f.fence())));
            Document original = claim(f.database());
            assertThatThrownBy(() -> f.log().trim(RING, 1)).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
            assertThat(f.log().bounds(RING)).isEqualTo(new SrsLogBounds(2, -1));
            assertThat(f.log().readBatch(RING, 1, 2).records()).hasSize(2);
            assertThat(claim(f.database())).isEqualTo(original);
        });
    }

    @Test
    void failedTrimRollsBackTheBoundaryAndDoesNotRetireAnyRows() {
        withCache(f -> {
            f.log().storeAll(RING, 1, List.of(record(1, f.fence()), record(2, f.fence())));
            Document beforeClaim = claim(f.database());
            var admin = f.client().getDatabase("admin");
            admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", new Document("times", 1))
                    .append("data", new Document("failCommands", List.of("delete")).append("errorCode", 121)));
            try { assertThatThrownBy(() -> f.log().trim(RING, 1, f.fence())).isInstanceOf(TapstateException.class); }
            finally { admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off")); }
            assertThat(f.log().bounds(RING)).isEqualTo(new SrsLogBounds(2, -1));
            assertThat(f.log().readBatch(RING, 1, 2).records().keySet()).containsExactly(1L, 2L);
            assertThat(claim(f.database())).isEqualTo(beforeClaim);
        });
    }

    @Test
    void missingBoundsAreNotRebuiltFromRetainedEventsByAnyOrdinaryOperation() {
        withCache(f -> {
            f.log().store(RING, 1, record(1, f.fence()));
            SystemCollections.SRS_LOG_BOUNDS.on(f.database()).deleteMany(new Document());
            assertThatThrownBy(() -> f.log().bounds(RING)).satisfies(MongoSplitSrsLogStoreIT::unreadable);
            assertThatThrownBy(() -> f.log().load(RING, 1)).satisfies(MongoSplitSrsLogStoreIT::unreadable);
            assertThatThrownBy(() -> f.log().readBatch(RING, 1, 2)).satisfies(MongoSplitSrsLogStoreIT::unreadable);
            assertThatThrownBy(() -> f.log().store(RING, 2, record(2, f.fence()))).satisfies(MongoSplitSrsLogStoreIT::unreadable);
            assertThatThrownBy(() -> f.log().trim(RING, 1, f.fence())).satisfies(MongoSplitSrsLogStoreIT::unreadable);
            assertThat(SystemCollections.SRS_EVENTS.on(f.database()).countDocuments()).isOne();
            assertThat(SystemCollections.SRS_LOG_BOUNDS.on(f.database()).countDocuments()).isZero();
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aRingWithOnlyOneOfItsBoundsDocumentsIsUnreadable(boolean keepHead) {
        withCache(f -> {
            f.log().storeAll(RING, 1, List.of(record(1, f.fence()), record(2, f.fence())));
            var bounds = SystemCollections.SRS_LOG_BOUNDS.on(f.database());
            bounds.deleteOne(keepHead ? MongoSrsLogBounds.tailKey(RING) : MongoSrsLogBounds.headKey(RING));
            assertThatThrownBy(() -> f.log().bounds(RING)).satisfies(MongoSplitSrsLogStoreIT::unreadable);
            assertThatThrownBy(() -> f.log().store(RING, 3, record(3, f.fence()))).satisfies(MongoSplitSrsLogStoreIT::unreadable);
            assertThatThrownBy(() -> f.log().trim(RING, 1, f.fence())).satisfies(MongoSplitSrsLogStoreIT::unreadable);
            assertThat(SystemCollections.SRS_EVENTS.on(f.database()).countDocuments()).isEqualTo(2);
            assertThat(bounds.countDocuments()).isOne();
        });
    }

    @Test
    void anAppendAndATrimOfOneRingWriteDisjointBoundsDocuments() {
        withCache(f -> {
            f.log().storeAll(RING, 0, List.of(record(1, f.fence()), record(2, f.fence())));
            var bounds = SystemCollections.SRS_LOG_BOUNDS.on(f.database());
            assertThat(bounds.find().map(row -> row.getString("_id")))
                    .containsExactlyInAnyOrder(MongoSrsLogBounds.headId(RING), MongoSrsLogBounds.tailId(RING));
            var written = new ConcurrentLinkedQueue<String>();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) {
                    var command = event.getCommand();
                    if (!(command.get(event.getCommandName()) instanceof BsonString target)
                            || !target.getValue().equals(bounds.getNamespace().getCollectionName())) return;
                    switch (event.getCommandName()) {
                        case "update", "delete" -> command.getArray(event.getCommandName() + "s").forEach(statement ->
                                written.add(statement.asDocument().getDocument("q").getString("_id").getValue()));
                        case "insert" -> command.getArray("documents").forEach(row ->
                                written.add(row.asDocument().getString("_id").getValue()));
                        default -> { }
                    }
                }
            };
            try (var observed = MongoClients.create(MongoClientSettings.builder()
                    .applyConnectionString(new ConnectionString(MONGO.getReplicaSetUrl())).addCommandListener(listener).build())) {
                var store = log(observed, observed.getDatabase(f.database().getName()));
                store.store(RING, 2, record(3, f.fence()));
                assertThat(written).containsOnly(MongoSrsLogBounds.headId(RING));
                written.clear();
                store.trim(RING, 1, f.fence());
                assertThat(written).containsOnly(MongoSrsLogBounds.tailId(RING));
            }
            assertThat(f.log().bounds(RING)).isEqualTo(new SrsLogBounds(2, 1, 2, true));
        });
    }

    @Test
    void supersededCaptureCannotChangeEitherTheLogOrItsHighWaterMark() {
        withCache(f -> {
            f.log().store(RING, 1, record(1, f.fence()));
            var claims = new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()));
            assertThat(claims.release(f.claim())).isTrue();
            var next = claims.acquire(f.claim().key(), new WorkloadOwner("node-b", "boot-b"), 8, Duration.ofSeconds(30)).claim();
            assertThatThrownBy(() -> f.log().store(RING, 2, record(2, f.fence()))).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
            assertThatThrownBy(() -> f.log().trim(RING, 1, f.fence())).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
            assertThat(f.log().bounds(RING)).isEqualTo(new SrsLogBounds(1, -1));
            assertThat(f.log().load(RING, 2)).isEmpty();
            f.log().store(RING, 2, record(2, WorkloadClaimFence.from(next)));
            assertThat(f.log().bounds(RING)).isEqualTo(new SrsLogBounds(2, -1));
        });
    }

    @Test
    void anAppendAlreadyAtMongoCannotOutliveItsOriginalCaptureOwner() {
        withCache(f -> {
            f.log().store(RING, 1, record(1, f.fence()));
            String appName = "held-append-" + UUID.randomUUID();
            var sent = new java.util.concurrent.atomic.AtomicReference<org.bson.BsonDocument>();
            var witness = new com.mongodb.event.CommandListener() {
                @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                    if (event.getCommandName().equals("update") && event.getCommand().getString("update").getValue().equals("workload_claims"))
                        sent.compareAndSet(null, event.getCommand().clone());
                }
            };
            try (var delayed = MongoClients.create(MongoClientSettings.builder()
                    .applyConnectionString(new ConnectionString(MONGO.getReplicaSetUrl())).applicationName(appName).addCommandListener(witness).build());
                 var executor = Executors.newSingleThreadExecutor()) {
                var oldLog = log(delayed, delayed.getDatabase(f.database().getName()));
                var admin = f.client().getDatabase("admin");
                long entered = ((Number) admin.runCommand(new Document("configureFailPoint", "failCommand")
                        .append("mode", new Document("times", 1)).append("data", new Document("failCommands", List.of("update"))
                                .append("namespace", f.database().getName() + ".workload_claims").append("appName", appName)
                                .append("blockConnection", true).append("blockTimeMS", 8000))).get("count")).longValue();
                try {
                    var append = executor.submit(() -> {
                        try { oldLog.store(RING, 3, record(3, f.fence())); return null; }
                        catch (TapstateException refused) { return refused.code(); }
                    });
                    admin.runCommand(new Document("waitForFailPoint", "failCommand")
                            .append("timesEntered", entered + 1).append("maxTimeMS", 5000));
                    var held = admin.runCommand(new Document("currentOp", 1).append("$all", true))
                            .getList("inprog", Document.class).stream().filter(op -> appName.equals(op.getString("appName")))
                            .filter(op -> op.get("command") instanceof Document command && "workload_claims".equals(command.getString("update")))
                            .findFirst().orElseThrow();
                    var command = held.get("command", Document.class);
                    // Mongo's pre-execution currentOp omits the update document sequence. Bind the
                    // actual driver's full command to the held server transaction before reading it.
                    assertThat(sent.get()).isNotNull();
                    assertThat(command).containsEntry("autocommit", false);
                    assertThat(command.toBsonDocument(Document.class, MongoClientSettings.getDefaultCodecRegistry()))
                            .containsEntry("txnNumber", sent.get().get("txnNumber")).containsEntry("lsid", sent.get().get("lsid"));
                    assertThat(sent.get().getArray("updates").getFirst().asDocument().getDocument("q"))
                            .isEqualTo(WorkloadClaimDocuments.live(f.fence()).toBsonDocument(Document.class, MongoClientSettings.getDefaultCodecRegistry()));
                    assertThat(append.isDone()).isFalse();
                    var claims = new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()));
                    assertThat(claims.release(f.claim())).isTrue();
                    var successor = claims.acquire(f.claim().key(), new WorkloadOwner("node-b", "boot-b"), 8, Duration.ofSeconds(30)).claim();
                    assertThat(successor.claimGeneration()).isGreaterThan(f.claim().claimGeneration());
                    var next = record(2, WorkloadClaimFence.from(successor));
                    f.log().store(RING, 2, next);
                    var successorDocument = claim(f.database());
                    assertThat(append.isDone()).isFalse();
                    assertThat(admin.runCommand(new Document("currentOp", 1).append("$all", true)).getList("inprog", Document.class))
                            .anySatisfy(op -> assertThat(op).containsEntry("opid", held.get("opid")));
                    assertThat(append.get(15, TimeUnit.SECONDS)).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED);
                    assertThat(claim(f.database())).isEqualTo(successorDocument);
                    assertThat(f.log().bounds(RING)).isEqualTo(new SrsLogBounds(2, -1));
                    assertThat(f.log().readBatch(RING, 1, 4).records()).containsOnlyKeys(1L, 2L).containsEntry(2L, next);
                    assertThat(f.log().load(RING, 3)).isEmpty();
                } finally { admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off")); }
            }
        });
    }

    @Test
    void aReleaseAlreadyAtMongoCannotExpireTheReplacementCapture() {
        withCache(f -> {
            String appName = "held-release-" + UUID.randomUUID();
            try (var delayed = MongoClients.create(MongoClientSettings.builder()
                    .applyConnectionString(new ConnectionString(MONGO.getReplicaSetUrl())).applicationName(appName).build());
                 var executor = Executors.newSingleThreadExecutor()) {
                var oldClaims = new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(delayed.getDatabase(f.database().getName())));
                var admin = f.client().getDatabase("admin");
                long entered = ((Number) admin.runCommand(new Document("configureFailPoint", "failCommand")
                        .append("mode", new Document("times", 1)).append("data", new Document("failCommands", List.of("findAndModify"))
                                .append("namespace", f.database().getName() + ".workload_claims").append("appName", appName)
                                .append("blockConnection", true).append("blockTimeMS", 8000))).get("count")).longValue();
                try {
                    var release = executor.submit(() -> oldClaims.release(f.claim()));
                    admin.runCommand(new Document("waitForFailPoint", "failCommand")
                            .append("timesEntered", entered + 1).append("maxTimeMS", 5000));
                    var held = admin.runCommand(new Document("currentOp", 1).append("$all", true)).getList("inprog", Document.class)
                            .stream().filter(op -> appName.equals(op.getString("appName")))
                            .filter(op -> op.get("command") instanceof Document command && "workload_claims".equals(command.getString("findAndModify")))
                            .findFirst().orElseThrow();
                    assertThat(held.get("command", Document.class).get("query", Document.class))
                            .containsEntry("ownerNodeId", f.claim().owner().nodeId()).containsEntry("ownerBootId", f.claim().owner().bootId())
                            .containsEntry("claimGeneration", f.claim().claimGeneration()).containsEntry("executionGeneration", f.claim().executionGeneration());
                    var claims = new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()));
                    assertThat(claims.release(f.claim())).isTrue();
                    var successor = claims.acquire(f.claim().key(), new WorkloadOwner("node-b", "boot-b"), 8, Duration.ofSeconds(30)).claim();
                    assertThat(successor.claimGeneration()).isGreaterThan(f.claim().claimGeneration());
                    assertThat(claims.renew(successor, Duration.ofSeconds(30))).isPresent();
                    var successorDocument = claim(f.database());
                    assertThat(release.isDone()).isFalse();
                    assertThat(admin.runCommand(new Document("currentOp", 1).append("$all", true)).getList("inprog", Document.class))
                            .anySatisfy(op -> assertThat(op).containsEntry("opid", held.get("opid")));
                    assertThat(release.get(15, TimeUnit.SECONDS)).isFalse();
                    assertThat(claim(f.database())).isEqualTo(successorDocument);
                    assertThat(claims.read(successor.key()).orElseThrow().leased()).isTrue();
                } finally { admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off")); }
            }
        });
    }

    @Test
    void concurrentOriginalOwnerAppendsKeepEveryRowAndTheMaximumBoundary() {
        withCache(f -> {
            try (var other = client(); var executor = Executors.newFixedThreadPool(2)) {
                var ready = new CountDownLatch(2); var start = new CountDownLatch(1);
                var a = executor.submit(() -> { ready.countDown(); assertThat(start.await(10, TimeUnit.SECONDS)).isTrue(); f.log().store(RING, 1, record(1, f.fence())); return true; });
                var b = executor.submit(() -> { ready.countDown(); assertThat(start.await(10, TimeUnit.SECONDS)).isTrue();
                    log(other, other.getDatabase(f.database().getName())).store(RING, 2, record(2, f.fence())); return true; });
                assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue(); start.countDown();
                assertThat(a.get(20, TimeUnit.SECONDS)).isTrue(); assertThat(b.get(20, TimeUnit.SECONDS)).isTrue();
            }
            assertThat(f.log().readBatch(RING, 1, 3).records().keySet()).containsExactly(1L, 2L);
            assertThat(f.log().bounds(RING)).isEqualTo(new SrsLogBounds(2, -1));
        });
    }

    @Test
    void boundedReadsAndTrimPreserveGapsAndOtherRings() {
        withCache(f -> {
            f.log().storeAll(RING, 10, List.of(record(1, f.fence()), record(2, f.fence()), record(3, f.fence())));
            f.log().store(OTHER, 11, record(4, f.fence()));
            SystemCollections.SRS_EVENTS.on(f.database()).deleteOne(new Document("_id", new Document("ring", RING).append("seq", 11L)));
            assertThat(f.log().readBatch(RING, 10, 3).records().keySet()).containsExactly(10L, 12L);
            f.log().trim(RING, 10, f.fence());
            assertThat(f.log().load(OTHER, 11)).isPresent();
            assertThat(f.log().bounds(RING)).isEqualTo(new SrsLogBounds(12, 10, 1, false));
        });
    }

    @Test
    void fullTrimKeepsCompleteTimeEvidenceAcrossReopeningEvenWhenEventTimesRegress() {
        withCache(f -> {
            f.log().storeAll(RING, 0, List.of(record(200, f.fence()), record(800, f.fence()), record(600, f.fence())));
            f.log().trim(RING, 2, f.fence());
            try (var reopened = client()) {
                var log = log(reopened, reopened.getDatabase(f.database().getName()));
                assertThat(log.bounds(RING)).isEqualTo(new SrsLogBounds(2, 2, 800, true));
                assertThat(log.readBatch(RING, 0, 3).records()).isEmpty();
            }
        });
    }

    @Test
    void aNoFenceBatchAlsoRollsBackEveryEventAndBoundaryOnAnEventWriteFailure() {
        withCache(f -> {
            SystemCollections.SRS_EVENTS.on(f.database()).createIndex(new Document("ts", 1), new IndexOptions().unique(true));
            Document claim = claim(f.database());
            var noFence = new SrsLogRecord("offset", Op.INSERT, 1, null, Map.of("id", 1), 3, 7);
            assertThatThrownBy(() -> f.log().storeAll(RING, 1, List.of(noFence, noFence))).isInstanceOf(TapstateException.class);
            assertThat(SystemCollections.SRS_EVENTS.on(f.database()).countDocuments()).isZero();
            assertThat(SystemCollections.SRS_LOG_BOUNDS.on(f.database()).countDocuments()).isZero();
            assertThat(claim(f.database())).isEqualTo(claim);
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"claimGeneration", "executionGeneration", "topologyRevision"})
    void aCorruptFenceCounterCannotBeRoundedIntoAnotherCaptureIdentity(String field) {
        withCache(f -> {
            f.log().store(RING, 1, record(1, f.fence()));
            SystemCollections.SRS_EVENTS.on(f.database()).updateOne(new Document(),
                    new Document("$set", new Document("captureFence." + field, 1.5)));
            assertThatThrownBy(() -> f.log().load(RING, 1)).satisfies(MongoSplitSrsLogStoreIT::unreadable);
            assertThatThrownBy(() -> f.log().readBatch(RING, 1, 1)).satisfies(MongoSplitSrsLogStoreIT::unreadable);
        });
    }

    @Test
    void corruptionFailsClosedWithoutLeakingStoredEventOrBoundValues() {
        withCache(f -> {
            f.log().store(RING, 1, record(1, f.fence()));
            SystemCollections.SRS_LOG_BOUNDS.on(f.database()).updateOne(MongoSrsLogBounds.headKey(RING), new Document("$set", new Document("largestSequence", "raw-secret-sentinel")));
            assertThatThrownBy(() -> f.log().bounds(RING)).satisfies(MongoSplitSrsLogStoreIT::unreadable);
            SystemCollections.SRS_LOG_BOUNDS.on(f.database()).updateOne(MongoSrsLogBounds.headKey(RING), new Document("$set", new Document("largestSequence", 1L)));
            SystemCollections.SRS_LOG_BOUNDS.on(f.database()).updateOne(MongoSrsLogBounds.tailKey(RING), new Document("$set", new Document("trimmedThrough", "raw-secret-sentinel")));
            assertThatThrownBy(() -> f.log().bounds(RING)).satisfies(MongoSplitSrsLogStoreIT::unreadable);
            assertThatThrownBy(() -> f.log().trimmedThrough(RING)).satisfies(MongoSplitSrsLogStoreIT::unreadable);
            SystemCollections.SRS_LOG_BOUNDS.on(f.database()).updateOne(MongoSrsLogBounds.tailKey(RING), new Document("$set", new Document("trimmedThrough", -1L)));
            SystemCollections.SRS_EVENTS.on(f.database()).updateOne(new Document(), new Document("$set", new Document("op", "raw-secret-sentinel")));
            assertThatThrownBy(() -> f.log().readBatch(RING, 1, 1)).satisfies(MongoSplitSrsLogStoreIT::unreadable);
        });
    }

    @Test
    void openingACaptureWithoutOptionalStorageKeepsTheLogAndSkipsCatalogCommands() {
        withCapabilityCache(f -> {
            SystemCollections.SRS_CDC_CAPABILITIES.on(f.database()).drop();
            f.commands().clear();
            f.log().declareCdcCapabilities(RING, 7, f.fence(), fullEvidence());
            var record = capabilityRecord(1, f.fence());
            f.log().store(RING, 0, record);
            assertThat(f.log().load(RING, 0)).contains(record);
            assertThat(f.commands()).noneMatch(command -> command.containsKey("listCollections")
                    || command.containsKey("listIndexes") || command.containsKey("createIndexes") || command.containsKey("create"));
            assertThat(f.database().listCollectionNames()).doesNotContain(SystemCollections.SRS_CDC_CAPABILITIES.collectionName());
            assertThat(f.log().cdcCapabilityRanges(RING, 0, 0)).isEmpty();
            assertThat(f.log().activeCdcCapabilities(RING, 7)).isEmpty();
        });
    }

    @Test
    void preparingARetainedCacheIsIdempotentAndEnablesOnlyLaterCoverage() {
        withCapabilityCache(f -> {
            var table = SystemCollections.SRS_CDC_CAPABILITIES;
            table.on(f.database()).drop();
            f.log().store(RING, 0, capabilityRecord(1, f.fence()));
            var structure = new MongoCacheMetadataStructure(f.database(), java.time.Duration.ofDays(15));
            structure.prepareSrsCapabilityStorage(f.client(), CAPABILITY_SCOPE, () -> {});
            f.commands().clear();
            structure.prepareSrsCapabilityStorage(f.client(), CAPABILITY_SCOPE, () -> {});
            assertThat(f.commands()).noneMatch(command -> command.containsKey("create") || command.containsKey("createIndexes"));
            f.log().declareCdcCapabilities(RING, 7, f.fence(), fullEvidence());
            f.log().store(RING, 1, capabilityRecord(2, f.fence()));
            assertThat(f.log().cdcCapabilityRanges(RING, 0, 1)).containsExactly(coverage(1, 1, f.fence(), fullEvidence()));
        });
    }

    @Test
    void preparingAnExistingEvidenceCollectionRestoresTheIndexAndPreservesCoverage() {
        withCapabilityCache(f -> {
            f.log().declareCdcCapabilities(RING, 7, f.fence(), fullEvidence());
            f.log().store(RING, 0, capabilityRecord(1, f.fence()));
            var table = SystemCollections.SRS_CDC_CAPABILITIES;
            var collection = table.on(f.database());
            var grant = collection.find().first();
            collection.dropIndex(table.indexes().getFirst().indexName());
            assertThat(f.log().cdcCapabilityRanges(RING, 0, 0)).isEmpty();

            var structure = new MongoCacheMetadataStructure(f.database(), java.time.Duration.ofDays(15));
            structure.prepareSrsCapabilityStorage(f.client(), CAPABILITY_SCOPE, () -> {});
            assertThat(f.log().cdcCapabilityRanges(RING, 0, 0)).containsExactly(coverage(0, 0, f.fence(), fullEvidence()));
            assertThat(collection.find()).containsExactly(grant);
        });
    }

    @Test
    void aReplacedEvidenceCollectionCannotReceiveTheOriginalIndexBuild() {
        withCapabilityCache(f -> {
            var table = SystemCollections.SRS_CDC_CAPABILITIES;
            var collection = table.on(f.database());
            collection.dropIndex(table.indexes().getFirst().indexName());
            var replaced = new java.util.concurrent.atomic.AtomicBoolean();
            var structure = new MongoCacheMetadataStructure(f.database(), java.time.Duration.ofDays(15));
            Runnable replaceAfterInspection = () -> {
                if (replaced.compareAndSet(false, true)) {
                    collection.drop();
                    f.database().createCollection(table.collectionName());
                }
            };
            assertThatThrownBy(() -> structure.prepareSrsCapabilityStorage(f.client(), CAPABILITY_SCOPE, replaceAfterInspection))
                    .isInstanceOf(TapstateException.class);
            assertThat(collection.listIndexes()).extracting(index -> index.getString("name")).containsExactly("_id_");
        });
    }

    @Test
    void declaredCoverageSurvivesRestartAndIntersectsTheDurableTrimBoundary() {
        withCapabilityCache(f -> {
            f.log().declareCdcCapabilities(RING, 7, f.fence(), fullEvidence());
            assertThat(f.log().activeCdcCapabilities(RING, 7)).isEqualTo(fullEvidence());
            assertThat(f.log().activeCdcCapabilities(RING, 8)).isEmpty();
            var first = capabilityRecord(1, f.fence());
            var second = capabilityRecord(2, f.fence());
            f.log().storeAll(RING, 0, List.of(first, second));
            assertThat(f.log().cdcCapabilityRanges(RING, 0, 9))
                    .containsExactly(coverage(0, 1, f.fence(), fullEvidence()));
            try (var reopened = client()) {
                var log = capabilityLog(reopened, reopened.getDatabase(f.database().getName()));
                assertThat(log.cdcCapabilityRanges(RING, 0, 9))
                        .containsExactly(coverage(0, 1, f.fence(), fullEvidence()));
                assertThat(log.load(RING, 1)).contains(second);
                assertThat(log.activeCdcCapabilities(RING, 7)).isEqualTo(fullEvidence());
                log.declareCdcCapabilities(RING, 7, f.fence(), Map.of());
                assertThat(log.activeCdcCapabilities(RING, 7)).isEmpty();
                new MongoSrsChainStore(f.client(), f.database(), CAPABILITY_SCOPE)
                        .setRetentionPolicy("chain-a", 0, Map.of("orders", 7), false, f.fence()).orElseThrow();
                log.trim(RING, 0, f.fence());
                assertThat(log.cdcCapabilityRanges(RING, 0, 9))
                        .containsExactly(coverage(1, 1, f.fence(), fullEvidence()));
                log.trim(RING, 9, f.fence());
                assertThat(log.bounds(RING)).isEqualTo(new SrsLogBounds(1, 1, 2, true));
                assertThat(log.cdcCapabilityRanges(RING, 0, 9)).isEmpty();
            }
        });
    }

    @Test
    void selectedCapabilityReadWorkIsIndependentOfUnrelatedPayloadHistory() {
        withCapabilityCache(f -> {
            f.log().declareCdcCapabilities(RING, 7, f.fence(), fullEvidence());
            f.log().storeAll(RING, 0, List.of(capabilityRecord(1, f.fence()), capabilityRecord(2, f.fence())));
            var before = queryCapabilityWindow(f);
            f.log().declareCdcCapabilities(OTHER, 7, f.fence(), fullEvidence());
            var unrelated = java.util.stream.LongStream.range(1, 257)
                    .mapToObj(value -> capabilityRecord(value, f.fence())).toList();
            f.log().storeAll(OTHER, 0, unrelated);
            assertThat(queryCapabilityWindow(f)).isEqualTo(before);
        });
    }

    private static List<Integer> queryCapabilityWindow(CapabilityFixture fixture) {
        fixture.commands().clear();
        assertThat(fixture.log().cdcCapabilityRanges(RING, 1, 1))
                .containsExactly(coverage(1, 1, fixture.fence(), fullEvidence()));
        var find = fixture.commands().stream().filter(command -> command.containsKey("find")).toList();
        assertThat(find).noneMatch(command -> command.getString("find").getValue()
                .equals(SystemCollections.SRS_EVENTS.collectionName()));
        var selected = find.stream()
                .filter(command -> command.getString("find").getValue().equals(SystemCollections.SRS_CDC_CAPABILITIES.collectionName()))
                .toList();
        assertThat(selected).hasSize(1);
        var captured = Document.parse(selected.getFirst().toJson());
        var query = new Document("find", captured.getString("find")).append("filter", captured.get("filter"))
                .append("collation", captured.get("collation")).append("hint", captured.get("hint"));
        var stats = fixture.database().runCommand(new Document("explain", query).append("verbosity", "executionStats"))
                .get("executionStats", Document.class);
        return List.of(find.size(), stats.getInteger("totalKeysExamined"), stats.getInteger("totalDocsExamined"));
    }

    @Test
    void anExactRetryKeepsCoverageButAReplacementCreatesOnlyItsOwnUnknownGap() {
        withCapabilityCache(f -> {
            f.log().declareCdcCapabilities(RING, 7, f.fence(), fullEvidence());
            var original = List.of(capabilityRecord(1, f.fence()), capabilityRecord(2, f.fence()),
                    capabilityRecord(3, f.fence()));
            f.log().storeAll(RING, 0, original);
            f.log().storeAll(RING, 0, original);
            assertThat(f.log().cdcCapabilityRanges(RING, 0, 9))
                    .containsExactly(coverage(0, 2, f.fence(), fullEvidence()));
            var replacement = capabilityRecord(99, f.fence());
            f.log().store(RING, 1, replacement);
            assertThat(f.log().load(RING, 1)).contains(replacement);
            assertThat(f.log().cdcCapabilityRanges(RING, 0, 9)).containsExactly(
                    coverage(0, 0, f.fence(), fullEvidence()), coverage(2, 2, f.fence(), fullEvidence()));
            f.log().store(RING, 3, capabilityRecord(4, f.fence()));
            assertThat(f.log().cdcCapabilityRanges(RING, 3, 3)).isEmpty();
            assertThat(f.log().cdcCapabilityRanges(RING, 0, 2)).hasSize(2);
        });
    }

    @Test
    void aCollationMatchCannotProveEvidenceFromAnotherPhysicalRing() {
        withCapabilityCache(f -> {
            f.log().store(RING, 0, capabilityRecord(1, f.fence()));
            var table = SystemCollections.SRS_CDC_CAPABILITIES;
            table.on(f.database()).drop();
            f.database().createCollection(table.collectionName(), new com.mongodb.client.model.CreateCollectionOptions()
                    .collation(com.mongodb.client.model.Collation.builder().locale("en")
                            .collationStrength(com.mongodb.client.model.CollationStrength.SECONDARY).build()));
            var evidence = table.on(f.database());
            IndexEnsure.createIfAbsent(evidence, table.indexes().getFirst());
            evidence.insertOne(new Document("_id", new Document("cacheIncarnation",
                    CAPABILITY_SCOPE.cacheIncarnation().toUpperCase(java.util.Locale.ROOT))
                    .append("ring", RING.toUpperCase(java.util.Locale.ROOT)).append("epoch", 7L)
                    .append("fence", WorkloadClaimDocuments.stored(f.fence())))
                    .append("formatVersion", 1).append("enabled", false).append("through", 0L)
                    .append("ranges", List.of(new Document("first", 0L).append("last", 0L)))
                    .append("capabilities", new Document("u", new Document("emission", "SUPPORTED").append("before", "FULL"))));
            assertThat(f.log().load(RING, 0)).isPresent();
            assertThat(f.log().cdcCapabilityRanges(RING, 0, 0)).isEmpty();
        });
    }

    @Test
    void anUnknownReprobeUnderTheSameWriterIdentityFreezesItsEarlierCoverage() {
        withCapabilityCache(f -> {
            f.log().declareCdcCapabilities(RING, 7, f.fence(), fullEvidence());
            f.log().store(RING, 0, capabilityRecord(1, f.fence()));
            f.log().declareCdcCapabilities(RING, 7, f.fence(), Map.of());
            f.log().store(RING, 1, capabilityRecord(2, f.fence()));
            assertThat(f.log().cdcCapabilityRanges(RING, 0, 9))
                    .containsExactly(coverage(0, 0, f.fence(), fullEvidence()));
            assertThat(f.log().load(RING, 1)).isPresent();
        });
    }

    @Test
    void aNewReaderCannotInheritAStillEnabledRemoteDeclarationAfterAnUnknownReprobe() {
        withCapabilityCache(f -> {
            f.log().declareCdcCapabilities(RING, 7, f.fence(), fullEvidence());
            f.log().store(RING, 0, capabilityRecord(1, f.fence()));
            f.database().runCommand(new Document("collMod", SystemCollections.SRS_CDC_CAPABILITIES.collectionName())
                    .append("validator", new Document("enabled", true)).append("validationLevel", "strict"));
            assertThatThrownBy(() -> f.log().declareCdcCapabilities(RING, 7, f.fence(), Map.of()))
                    .isInstanceOf(TapstateException.class);
            assertThat(f.log().cdcCapabilityRanges(RING, 0, 9))
                    .containsExactly(coverage(0, 0, f.fence(), fullEvidence()));
            assertThat(f.log().load(RING, 1)).isEmpty();
        });
    }

    @Test
    void anEvidenceRejectionRollsBackThenRetriesOnlyTheUncommittedRingWithoutEvidence() {
        withCapabilityCache(f -> {
            f.log().declareCdcCapabilities(RING, 7, f.fence(), fullEvidence());
            f.log().declareCdcCapabilities(OTHER, 7, f.fence(), fullEvidence());
            f.log().store(RING, 0, capabilityRecord(1, f.fence()));
            f.database().runCommand(new Document("collMod", SystemCollections.SRS_CDC_CAPABILITIES.collectionName())
                    .append("validator", new Document("enabled", false)).append("validationLevel", "strict"));
            var before = claim(f.database());
            f.commands().clear();
            f.log().store(OTHER, 0, capabilityRecord(2, f.fence()));
            var appendCommands = List.copyOf(f.commands());
            var abort = appendCommands.stream().filter(command -> command.containsKey("abortTransaction")).toList();
            var commits = appendCommands.stream().filter(command -> command.containsKey("commitTransaction")).toList();
            assertThat(abort).hasSize(1);
            assertThat(commits).hasSize(1);
            assertThat(abort.getFirst().getNumber("txnNumber").longValue())
                    .isLessThan(commits.getFirst().getNumber("txnNumber").longValue());
            assertThat(claim(f.database()).getLong("fencedAppends") - before.getLong("fencedAppends"))
                    .as("the aborted append does not publish its claim write").isOne();
            assertThat(f.log().load(RING, 0)).contains(capabilityRecord(1, f.fence()));
            assertThat(f.log().load(OTHER, 0)).contains(capabilityRecord(2, f.fence()));
            assertThat(f.log().cdcCapabilityRanges(RING, 0, 9))
                    .containsExactly(coverage(0, 0, f.fence(), fullEvidence()));
            assertThat(f.log().cdcCapabilityRanges(OTHER, 0, 9)).isEmpty();
            try (var reopened = client()) {
                var remoteLog = capabilityLog(reopened, reopened.getDatabase(f.database().getName()));
                remoteLog.store(RING, 1, capabilityRecord(3, f.fence()));
                assertThat(remoteLog.cdcCapabilityRanges(RING, 0, 9))
                        .containsExactly(coverage(0, 0, f.fence(), fullEvidence()));
            }
        });
    }

    @Test
    void aRemoteReaderRemainsOnTheOriginalFailurePathWhenDisableCannotBePublished() {
        withCapabilityCache(f -> {
            f.log().declareCdcCapabilities(RING, 7, f.fence(), fullEvidence());
            f.log().store(RING, 0, capabilityRecord(1, f.fence()));
            f.database().runCommand(new Document("collMod", SystemCollections.SRS_CDC_CAPABILITIES.collectionName())
                    .append("validator", new Document("formatVersion", 2)).append("validationLevel", "strict"));
            f.commands().clear();
            assertThatThrownBy(() -> f.log().store(RING, 1, capabilityRecord(2, f.fence())))
                    .isInstanceOf(TapstateException.class);
            assertThat(f.commands()).noneMatch(command -> command.containsKey("commitTransaction"));
            assertThat(f.log().bounds(RING).largestSequence()).isZero();
            assertThat(f.log().load(RING, 1)).isEmpty();
            assertThat(f.log().cdcCapabilityRanges(RING, 0, 9))
                    .containsExactly(coverage(0, 0, f.fence(), fullEvidence()));
        });
    }

    @Test
    void anUnknownCommitReplyRetriesTheCommitAndRetainsTheAlreadyCommittedEvidence() {
        withCapabilityCache(f -> {
            f.log().declareCdcCapabilities(RING, 7, f.fence(), fullEvidence());
            var admin = f.client().getDatabase("admin");
            f.commands().clear();
            admin.runCommand(new Document("configureFailPoint", "failCommand")
                    .append("mode", new Document("times", 1)).append("data", new Document("failCommands", List.of("commitTransaction"))
                            .append("writeConcernError", new Document("code", 64).append("errmsg", "test commit reply lost"))
                            .append("errorLabels", List.of("UnknownTransactionCommitResult"))));
            try { f.log().store(RING, 0, capabilityRecord(1, f.fence())); }
            finally { admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off")); }
            var appendCommands = List.copyOf(f.commands());
            var commits = appendCommands.stream().filter(command -> command.containsKey("commitTransaction")).toList();
            assertThat(commits).hasSize(2).allSatisfy(command -> {
                assertThat(command.get("lsid")).isEqualTo(commits.getFirst().get("lsid"));
                assertThat(command.get("txnNumber")).isEqualTo(commits.getFirst().get("txnNumber"));
            });
            assertThat(appendCommands.stream().filter(command -> command.containsKey("abortTransaction"))).isEmpty();
            assertThat(appendCommands.stream().filter(command -> command.containsKey("update")
                    && command.getString("update").getValue().equals(SystemCollections.SRS_CDC_CAPABILITIES.collectionName())))
                    .as("the same durable append is not re-executed after the lost reply").hasSize(1);
            try (var reopened = client()) {
                var log = capabilityLog(reopened, reopened.getDatabase(f.database().getName()));
                assertThat(log.load(RING, 0)).contains(capabilityRecord(1, f.fence()));
                assertThat(log.bounds(RING)).isEqualTo(new SrsLogBounds(0, -1));
                assertThat(log.cdcCapabilityRanges(RING, 0, 9))
                        .containsExactly(coverage(0, 0, f.fence(), fullEvidence()));
            }
        });
    }

    private static final CacheBusinessScope CAPABILITY_SCOPE = new CacheBusinessScope("cluster-a", 1, "incarnation-a");

    private static Map<Op, CdcEventCapability> fullEvidence() {
        var full = new CdcEventCapability(CdcEventCapability.Emission.SUPPORTED, CdcEventCapability.BeforeImage.FULL);
        return Map.of(Op.UPDATE, full, Op.DELETE, full);
    }

    private static SrsCdcCapabilityRange coverage(long first, long last, WorkloadClaimFence fence,
            Map<Op, CdcEventCapability> evidence) {
        return new SrsCdcCapabilityRange(first, last, 7, fence, evidence);
    }

    private static SrsLogRecord capabilityRecord(long timestamp, WorkloadClaimFence fence) {
        return new SrsLogRecord("offset-" + timestamp, Op.INSERT, timestamp, null, Map.of("id", timestamp), 0, fence, 7);
    }

    private static MongoSrsLogStore capabilityLog(MongoClient client, MongoDatabase database) {
        return new MongoSrsLogStore(client, SystemCollections.SRS_EVENTS.on(database), SystemCollections.SRS_LOG_BOUNDS.on(database),
                SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database), new MongoSrsModelStore(client, database, CAPABILITY_SCOPE));
    }

    /** Explicit known-fresh adapter facts exercise append transactions without a production CONFIG setup. */
    private static void withCapabilityCache(CapabilityScenario scenario) {
        var commands = new java.util.concurrent.CopyOnWriteArrayList<org.bson.BsonDocument>();
        var receipts = new MongoStructureFailureScope.CommandObserver();
        var listener = new com.mongodb.event.CommandListener() {
            @Override public void commandStarted(com.mongodb.event.CommandStartedEvent event) {
                if (event.getCommand().containsKey("txnNumber") || List.of("find", "listCollections", "listIndexes",
                        "createIndexes", "create").contains(event.getCommandName())) {
                    commands.add(event.getCommand().clone());
                }
            }
        };
        try (var client = MongoClients.create(MongoClientSettings.builder()
                .applyConnectionString(new ConnectionString(MONGO.getReplicaSetUrl()))
                .addCommandListener(receipts).addCommandListener(listener).build())) {
            receipts.bind(client);
            var database = client.getDatabase("srs_capabilities_" + UUID.randomUUID().toString().replace("-", ""));
            try {
                try (var session = client.startSession()) {
                    for (var table : List.of(SystemCollections.CACHE_IDENTITY, SystemCollections.CACHE_SCHEMA_MIGRATIONS,
                            SystemCollections.SRS_CHAINS, SystemCollections.SRS_MODELS, SystemCollections.SRS_MODEL_CONTEXTS,
                            SystemCollections.SRS_EVENTS, SystemCollections.SRS_LOG_BOUNDS, SystemCollections.SRS_CDC_CAPABILITIES, SystemCollections.CACHE_WORKLOAD_CLAIMS,
                            SystemCollections.SRS_CONSUMERS, SystemCollections.CACHE_SRS_CONSUMER_OFFSETS)) {
                        table.prepareCollectionOn(database, session);
                        for (var index : table.indexes()) IndexEnsure.createInTransaction(session, table.on(database), index);
                    }
                }
                SystemCollections.CACHE_IDENTITY.on(database).insertOne(new Document("_id", "cluster")
                        .append("clusterId", CAPABILITY_SCOPE.clusterId()).append("layoutId", MongoConfigurationDomain.LAYOUT)
                        .append("bindingVersion", 1L).append("cacheIncarnation", CAPABILITY_SCOPE.cacheIncarnation())
                        .append("businessPhase", "READY").append("businessPreparationId", "business-a")
                        .append("authGeneration", 1L).append("claimAdmissionFence", 0L));
                SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(database).insertOne(new Document("_id", "business")
                        .append("installedVersion", 1).append("phase", "READY").append("epoch", 1L).append("operationId", "business-a"));
                var claim = new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database)).acquire(
                        new WorkloadClaimKey("cluster-a", WorkloadClaimType.CAPTURE, "capture-a"),
                        new WorkloadOwner("node-a", "boot-a"), 1, Duration.ofMinutes(2)).claim();
                var fence = WorkloadClaimFence.from(claim);
                SystemCollections.SRS_CHAINS.on(database).insertOne(new Document("_id", "chain-a")
                        .append("formatVersion", 1).append("epoch", 7L).append("cacheIncarnation", CAPABILITY_SCOPE.cacheIncarnation())
                        .append("captureId", "capture-a").append("captureFence", WorkloadClaimDocuments.stored(fence)).append("retention", null)
                        .append("requestedTables", List.of("customers", "orders")).append("servingTables", List.of("customers", "orders"))
                        .append("modelContextHeads", List.of()).append("modelWriteFence", 0L).append("checkpointRevision", 0L)
                        .append("checkpoint", null).append("checkpointAt", null).append("consumerCount", 0L)
                        .append("consumerRevision", 0L).append("resumeOverride", null));
                var models = new MongoSrsModelStore(client, database, CAPABILITY_SCOPE);
                for (String table : List.of("orders", "customers")) {
                    models.publishInitial(new SrsModelKey("chain-a", table, CAPABILITY_SCOPE.cacheIncarnation(), 7, 0),
                            "srs.chain-a." + table, new SourceTable(table, List.of(new SourceField("id", "integer")),
                                    List.of("id"), List.of()), fence);
                }
                scenario.run(new CapabilityFixture(client, database, capabilityLog(client, database), fence, commands));
            } catch (Exception failure) { throw new AssertionError(failure); }
            finally { database.drop(); }
        }
    }

    private record CapabilityFixture(MongoClient client, MongoDatabase database, MongoSrsLogStore log,
                                     WorkloadClaimFence fence, List<org.bson.BsonDocument> commands) {}

    @FunctionalInterface private interface CapabilityScenario { void run(CapabilityFixture fixture) throws Exception; }

    private static SrsLogRecord record(long ts, WorkloadClaimFence fence) { return new SrsLogRecord("offset-" + ts, Op.INSERT, ts, null, Map.of("id", ts), 3, fence, 7); }
    private static Document claim(MongoDatabase database) { return SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database).find().first(); }
    private static MongoClient client() { return MongoClients.create(MongoClientSettings.builder().applyConnectionString(new ConnectionString(MONGO.getReplicaSetUrl()))
            .applyToConnectionPoolSettings(pool -> pool.maxSize(1)).build()); }
    private static MongoSrsLogStore log(MongoClient client, MongoDatabase database) { return new MongoSrsLogStore(client,
            SystemCollections.SRS_EVENTS.on(database), SystemCollections.SRS_LOG_BOUNDS.on(database), SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database)); }
    private static void unreadable(Throwable failure) { assertThat(failure).isInstanceOfSatisfying(TapstateException.class, error -> {
        assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE); assertThat(error.getCause()).isNull();
        assertThat(error.getMessage()).doesNotContain("raw-secret-sentinel");
    }); }
    private static void withCache(Scenario scenario) {
        try (var client = client()) {
            var database = client.getDatabase("split_srs_" + UUID.randomUUID().toString().replace("-", ""));
            try {
                try (var session = client.startSession()) {
                    for (var table : List.of(SystemCollections.SRS_EVENTS, SystemCollections.SRS_LOG_BOUNDS, SystemCollections.CACHE_WORKLOAD_CLAIMS)) table.prepareCollectionOn(database, session);
                }
                var claim = new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database))
                        .acquire(new WorkloadClaimKey("cluster-a", WorkloadClaimType.CAPTURE, "capture-a"), new WorkloadOwner("node-a", "boot-a"), 7, Duration.ofSeconds(30)).claim();
                scenario.run(new Fixture(client, database, log(client, database), claim));
            } catch (Exception failure) { throw new AssertionError(failure); }
            finally { database.drop(); }
        }
    }
    private record Fixture(MongoClient client, MongoDatabase database, MongoSrsLogStore log, WorkloadClaim claim) {
        WorkloadClaimFence fence() { return WorkloadClaimFence.from(claim); }
    }
    @FunctionalInterface private interface Scenario { void run(Fixture fixture) throws Exception; }
}
