package io.tapstate.adapters.mongostore;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Collation;
import com.mongodb.client.model.CollationStrength;
import com.mongodb.client.model.CreateCollectionOptions;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceTable;
import io.tapstate.spi.store.SrsCaptureCheckpoint;
import io.tapstate.spi.store.SrsLogBatch;
import io.tapstate.spi.store.SrsLogBounds;
import io.tapstate.spi.store.SrsLogRecord;
import io.tapstate.spi.store.SrsModel;
import io.tapstate.spi.store.SrsModelKey;
import io.tapstate.spi.store.SrsTableCheckpoint;
import io.tapstate.spi.store.WorkloadClaim;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import io.tapstate.testsupport.RequiresDocker;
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
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.BiConsumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Witnesses the durable change log against a real Mongo: a change round-trips by (ring, sequence), a run
 * of changes lands at consecutive sequences in one act, the largest sequence a ring has reached is
 * reported back, a trim drops the front of one ring only, and none of it reaches across ring names.
 *
 * <p>The cross-ring assertions are the ones that matter most here. Every key of one ring is a run of the
 * same index the other rings live in, so a bound that is off by one ring boundary reads or deletes
 * another table's changes -- and both failures look like ordinary success from inside the ring that
 * asked. Where Docker is absent this aborts on a developer machine and fails in CI, where a skip would
 * be a green build that ran nothing.
 */
@RequiresDocker
class MongoSrsLogStoreIT {

    private static final DockerImageName MONGO_IMAGE = DockerImageName.parse("mongo:7.0");
    private static final String RING = "srs.mc-1.orders";
    private static final String OTHER = "srs.mc-1.customers";

    /** The application name a case gives the client whose writes it holds on the server. */
    private static final String HELD_CLIENT = "held-old-owner";

    private static final CacheBusinessScope SCOPE = new CacheBusinessScope("cluster-a", 1, "incarnation-a");
    private static final String CHAIN = "mc-1";
    /** The application name of the model-backed reader whose commit a case fails once. */
    private static final String MODEL_READER = "model-reader";
    private static final String COMMIT = "commitTransaction:";

    /** Test commands on, so a case can hold one client's write on the server and pin an interleaving. */
    @Container
    private static final MongoDBContainer REPLICA_SET = new MongoDBContainer(MONGO_IMAGE)
            .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");

    @Test
    void storeThenLoadRoundTripsAChange() {
        withStore(store -> {
            store.store(RING, 100L, new SrsLogRecord("bin.4:91827", Op.UPDATE, 42L,
                    Map.of("id", 1, "amount", "10.00"), Map.of("id", 1, "amount", "12.50"), 3L));

            SrsLogRecord read = store.load(RING, 100L).orElseThrow();
            assertThat(read.srcToken()).isEqualTo("bin.4:91827");
            assertThat(read.op()).isEqualTo(Op.UPDATE);
            assertThat(read.ts()).isEqualTo(42L);
            assertThat(read.before()).containsEntry("amount", "10.00");
            assertThat(read.after()).containsEntry("amount", "12.50");
            assertThat(read.schemaVer()).isEqualTo(3L);
        });
    }

    @Test
    void replacingARecordDoesNotKeepImagesOrGenerationThatTheReplacementLacks() {
        withStoreCollection((store, collection) -> {
            store.store(RING, 40L, new SrsLogRecord("first", Op.UPDATE, 1L,
                    Map.of("id", 1, "priority", "Low"), Map.of("id", 1, "priority", "High"), 0L, 7L));
            store.store(RING, 40L, new SrsLogRecord("replacement", Op.INSERT, 2L,
                    null, Map.of("id", 2), 0L));

            SrsLogRecord replaced = store.load(RING, 40L).orElseThrow();
            assertThat(replaced.before()).isNull();
            assertThat(replaced.after()).containsExactlyEntriesOf(Map.of("id", 2));
            assertThat(replaced.epoch()).isZero();
            Document stored = collection.find(new Document("_id", new Document("ring", RING).append("seq", 40L)))
                    .first();
            assertThat(stored).doesNotContainKeys("before", "epoch");
        });
    }

    @Test
    void aChangeTheSourceStatedNoPositionAtReadsBackWithNone() {
        withStore(store -> {
            store.store(RING, 7L, new SrsLogRecord(null, Op.INSERT, 1L, null, Map.of("id", 1), 0L));

            SrsLogRecord read = store.load(RING, 7L).orElseThrow();
            assertThat(read.srcToken())
                    .as("the absence of a position is the record's meaning, so it must not come back as "
                            + "an empty string that a reader would treat as a position")
                    .isNull();
            assertThat(read.before()).isNull();
        });
    }

    @Test
    void loadOfASequenceTheLogNeverSawIsEmpty() {
        withStore(store -> assertThat(store.load(RING, 5L)).isEmpty());
    }

    @Test
    void storeAllLandsARunAtConsecutiveSequences() {
        withStore(store -> {
            store.storeAll(RING, 10L, List.of(
                    new SrsLogRecord("a", Op.INSERT, 1L, null, Map.of("id", 1), 0L),
                    new SrsLogRecord("b", Op.INSERT, 2L, null, Map.of("id", 2), 0L),
                    new SrsLogRecord("c", Op.INSERT, 3L, null, Map.of("id", 3), 0L)));

            assertThat(store.load(RING, 10L).orElseThrow().srcToken()).isEqualTo("a");
            assertThat(store.load(RING, 11L).orElseThrow().srcToken()).isEqualTo("b");
            assertThat(store.load(RING, 12L).orElseThrow().srcToken()).isEqualTo("c");
        });
    }

    @Test
    void storeAllOfAnEmptyRunWritesNothing() {
        withStore(store -> {
            store.storeAll(RING, 10L, List.of());

            assertThat(store.largestSequence(RING)).isEqualTo(-1L);
        });
    }

    @Test
    void largestSequenceIsMinusOneForARingTheLogHasNeverSeen() {
        withStore(store -> assertThat(store.largestSequence("srs.mc-1.unseen")).isEqualTo(-1L));
    }

    @Test
    void largestSequenceIsTheHighestThisRingReached() {
        withStore(store -> {
            store.storeAll(RING, 98L, List.of(
                    new SrsLogRecord("a", Op.INSERT, 1L, null, Map.of("id", 1), 0L),
                    new SrsLogRecord("b", Op.INSERT, 2L, null, Map.of("id", 2), 0L)));

            assertThat(store.largestSequence(RING))
                    .as("a rebuilt ring resumes numbering above this, so a sequence keeps naming the same "
                            + "change across a restart")
                    .isEqualTo(99L);
        });
    }

    @Test
    void largestSequenceReadsOnlyItsOwnRing() {
        withStore(store -> {
            store.store(OTHER, 500L, new SrsLogRecord("x", Op.INSERT, 1L, null, Map.of("id", 9), 0L));
            store.store(RING, 3L, new SrsLogRecord("a", Op.INSERT, 1L, null, Map.of("id", 1), 0L));

            assertThat(store.largestSequence(RING))
                    .as("every ring lives in the same index, so a bound that runs past this ring reports a "
                            + "sequence from another table -- and a rebuilt ring would then skip that far")
                    .isEqualTo(3L);
        });
    }

    @Test
    void trimDropsTheFrontOfOneRingAndLeavesTheRest() {
        withStore(store -> {
            store.storeAll(RING, 1L, List.of(
                    new SrsLogRecord("a", Op.INSERT, 1L, null, Map.of("id", 1), 0L),
                    new SrsLogRecord("b", Op.INSERT, 2L, null, Map.of("id", 2), 0L),
                    new SrsLogRecord("c", Op.INSERT, 3L, null, Map.of("id", 3), 0L)));
            store.store(OTHER, 1L, new SrsLogRecord("x", Op.INSERT, 1L, null, Map.of("id", 9), 0L));

            store.trim(RING, 2L);

            assertThat(store.load(RING, 1L)).isEmpty();
            assertThat(store.load(RING, 2L)).isEmpty();
            assertThat(store.load(RING, 3L).orElseThrow().srcToken()).isEqualTo("c");
            assertThat(store.load(OTHER, 1L))
                    .as("a trim cuts the ring it names; reaching into the ring beside it would drop changes "
                            + "another table's consumers have not read")
                    .isPresent();
        });
    }

    @Test
    void aCompletelyTrimmedLogKeepsItsSequenceIdentityAfterTheClientRestarts() {
        String databaseName = "tapstate_log_restart_" + System.nanoTime();
        try (MongoClient client = MongoClients.create(REPLICA_SET.getConnectionString())) {
            MongoSrsLogStore store = new MongoSrsLogStore(client.getDatabase(databaseName).getCollection("srs_log"));
            store.storeAll(RING, 10L, List.of(
                    new SrsLogRecord("low", Op.UPDATE, 1L, null, Map.of("priority", "Low"), 0L, 7L),
                    new SrsLogRecord("high", Op.UPDATE, 2L, null, Map.of("priority", "High"), 0L, 7L)));
            store.trim(RING, 11L);

            assertThat(store.readBatch(RING, 10L, 10).records()).isEmpty();
        }

        try (MongoClient client = MongoClients.create(REPLICA_SET.getConnectionString())) {
            MongoSrsLogStore recovered = new MongoSrsLogStore(client.getDatabase(databaseName).getCollection("srs_log"));

            assertThat(recovered.bounds(RING)).isEqualTo(new SrsLogBounds(11L, 11L));
            assertThat(recovered.largestSequence(RING)).isEqualTo(11L);
            recovered.store(RING, recovered.largestSequence(RING) + 1L,
                    new SrsLogRecord("next", Op.UPDATE, 3L, null, Map.of("priority", "Medium"), 0L, 8L));
            assertThat(recovered.readBatch(RING, 12L, 10).records().keySet()).containsExactly(12L);
            assertThat(recovered.bounds(RING)).isEqualTo(new SrsLogBounds(12L, 11L));
        }
    }

    @Test
    void aBatchedReadKeepsAnActualGapAndDoesNotReachIntoTheNextRing() {
        withStoreCollection((store, collection) -> {
            store.storeAll(RING, 10L, List.of(
                    new SrsLogRecord("low", Op.UPDATE, 1L, null, Map.of("priority", "Low"), 0L, 7L),
                    new SrsLogRecord("high", Op.UPDATE, 2L, null, Map.of("priority", "High"), 0L, 7L),
                    new SrsLogRecord("mail", Op.INSERT, 3L, null, Map.of("id", 3), 0L, 7L)));
            store.store(OTHER, 11L, new SrsLogRecord("other", Op.INSERT, 3L, null, Map.of("id", 9), 0L, 7L));
            // This models an isolated damaged log, not a permitted retirement of the consumer's history.
            collection.deleteOne(new Document("_id", new Document("ring", RING).append("seq", 11L)));

            SrsLogBatch batch = store.readBatch(RING, 10L, 3);

            assertThat(batch.bounds()).isEqualTo(new SrsLogBounds(12L, -1L));
            assertThat(batch.records().keySet()).containsExactly(10L, 12L);
            assertThat(batch.records().get(12L).srcToken()).isEqualTo("mail");
            assertThat(store.readBatch(RING, 10L, 2).records().keySet()).containsExactly(10L);
        });
    }

    @Test
    void aLegacyRecordKeepsAnUnknownGenerationAndCanStillBeReadExactly() {
        try (MongoClient client = MongoClients.create(REPLICA_SET.getConnectionString())) {
            MongoCollection<Document> collection = client.getDatabase("tapstate_log_legacy_" + System.nanoTime())
                    .getCollection("srs_log");
            collection.insertOne(new Document("_id", new Document("ring", RING).append("seq", 9L))
                    .append("op", "u").append("ts", 1L).append("schemaVer", 0L)
                    .append("after", new Document("priority", "High")));
            MongoSrsLogStore store = new MongoSrsLogStore(collection);

            assertThat(store.bounds(RING)).isEqualTo(new SrsLogBounds(9L, -1L));
            assertThat(store.readBatch(RING, 9L, 1).records().get(9L).epoch()).isZero();
            store.trim(RING, 9L);
            assertThat(store.bounds(RING)).isEqualTo(new SrsLogBounds(9L, 9L));
        }
    }

    @Test
    void theOriginalGenerationSurvivesAClientRestart() {
        String databaseName = "tapstate_log_epoch_" + System.nanoTime();
        try (MongoClient client = MongoClients.create(REPLICA_SET.getConnectionString())) {
            new MongoSrsLogStore(client.getDatabase(databaseName).getCollection("srs_log"))
                    .store(RING, 40L,
                            new SrsLogRecord("high", Op.UPDATE, 2L, null, Map.of("priority", "High"), 0L, 7L));
        }

        try (MongoClient client = MongoClients.create(REPLICA_SET.getConnectionString())) {
            MongoSrsLogStore recovered = new MongoSrsLogStore(client.getDatabase(databaseName).getCollection("srs_log"));

            assertThat(recovered.readBatch(RING, 40L, 1).records().get(40L).epoch()).isEqualTo(7L);
        }
    }

    @Test
    void aFailedFencedBatchPublishesNeitherItsPrefixNorItsBounds() {
        try (MongoClient client = MongoClients.create(REPLICA_SET.getReplicaSetUrl())) {
            var database = client.getDatabase("tapstate_log_atomic_" + System.nanoTime());
            var claimsCollection = database.getCollection("workload_claims");
            MongoWorkloadClaimStore claims = new MongoWorkloadClaimStore(claimsCollection);
            WorkloadClaim claim = claims.acquire(
                    new WorkloadClaimKey("cluster-a", WorkloadClaimType.CAPTURE, "capture-orders"),
                    new WorkloadOwner("node-a", "boot-a"), 7, Duration.ofSeconds(30)).claim();
            WorkloadClaimFence fence = WorkloadClaimFence.from(claim);
            MongoSrsLogStore store = new MongoSrsLogStore(client, database.getCollection("srs_log"), claimsCollection);
            store.store(RING, 0L, new SrsLogRecord("baseline", Op.INSERT, 0L, null, Map.of("id", 0), 0L, fence, 7L));
            database.runCommand(new Document("collMod", "srs_log")
                    .append("validator", new Document("after.id", new Document("$ne", 2))));

            assertThatThrownBy(() -> store.storeAll(RING, 1L, List.of(
                            new SrsLogRecord("one", Op.INSERT, 1L, null, Map.of("id", 1), 0L, fence, 7L),
                            new SrsLogRecord("two", Op.INSERT, 2L, null, Map.of("id", 2), 0L, fence, 7L))))
                    .isInstanceOf(TapstateException.class);

            assertThat(store.load(RING, 1L)).isEmpty();
            assertThat(store.load(RING, 2L)).isEmpty();
            assertThat(store.bounds(RING)).isEqualTo(new SrsLogBounds(0L, -1L));
        }
    }

    @Test
    void oneFencedCaptureBatchWritesItsBoundsInTheSameBulkAndTransaction() {
        CommandCounts counts = new CommandCounts();
        try (MongoClient client = MongoClients.create(MongoClientSettings.builder()
                .applyConnectionString(new ConnectionString(REPLICA_SET.getReplicaSetUrl()))
                .addCommandListener(counts).build())) {
            var database = client.getDatabase("tapstate_log_batch_" + System.nanoTime());
            var claimsCollection = database.getCollection("workload_claims");
            WorkloadClaim claim = new MongoWorkloadClaimStore(claimsCollection).acquire(
                    new WorkloadClaimKey("cluster-a", WorkloadClaimType.CAPTURE, "capture-orders"),
                    new WorkloadOwner("node-a", "boot-a"), 7, Duration.ofSeconds(30)).claim();
            WorkloadClaimFence fence = WorkloadClaimFence.from(claim);
            MongoSrsLogStore store = new MongoSrsLogStore(client, database.getCollection("srs_log"), claimsCollection);
            List<SrsLogRecord> records = java.util.stream.IntStream.range(0, 128)
                    .mapToObj(i -> new SrsLogRecord("p" + i, Op.INSERT, i, null, Map.of("id", i), 0L, fence, 7L))
                    .toList();
            counts.reset();

            store.storeAll(RING, 0L, records);

            assertThat(counts.transactionCommits.get()).isEqualTo(1);
            assertThat(counts.updateCommands.get()).isEqualTo(2);
            assertThat(counts.largestUpdateBatch.get()).isEqualTo(129);
            assertThat(store.bounds(RING)).isEqualTo(new SrsLogBounds(127L, -1L));
        }
    }

    @Test
    void aChangeWhoseValuesTheConnectorConvertedRoundTrips() {
        withStore(store -> {
            store.store(RING, 200L, new SrsLogRecord("bin.4:91827", Op.UPDATE, 42L, null,
                    Map.of("_id", new ConvertedValue("650f1a2b3c4d5e6f70819200", "OBJECT_ID"),
                            "amount", "12.50"),
                    3L));

            SrsLogRecord read = store.load(RING, 200L).orElseThrow();
            assertThat(read.after())
                    .as("a source whose key the connector converts carries one of these on every change, "
                            + "so a log that cannot store one stores nothing at all -- and the server has "
                            + "to accept the field names the encoding uses, which only a real one says")
                    .containsEntry("_id", new ConvertedValue("650f1a2b3c4d5e6f70819200", "OBJECT_ID"))
                    .containsEntry("amount", "12.50");
        });
    }

    @Test
    void malformedCarriersStopSharedReplayBeforeDelivery() {
        withStore(store -> {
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
                var record = new SrsLogRecord("position", Op.INSERT, 1, null, row, 3);
                store.store(RING, seq, record);
                if (index == 0 || kinds.get(index) == below || kinds.get(index) == above) {
                    assertThat(store.load(RING, seq)).contains(record);
                    continue;
                }
                var bounds = store.bounds(RING);
                assertThatThrownBy(() -> store.load(RING, seq)).isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(failure.args()).containsOnly(Map.entry("id", MongoSrsLogStore.key(RING, seq).toString()),
                            Map.entry("field", "record"));
                    assertThat(org.assertj.core.util.Throwables.getStackTrace(failure))
                            .doesNotContain("private-row", "12345678901234567890");
                });
                assertThat(store.bounds(RING)).isEqualTo(bounds);
            }
        });
    }

    @Test
    void retainedIntegerWidthsAndLegacyLongsSurviveAClientRestart() {
        String database = "tapstate_log_width_" + System.nanoTime();
        var narrow = new ConvertedValue(25L, null, "Int32", null, null);
        var before = Map.<String, Object>of("qty", 25L);
        var after = Map.<String, Object>of("qty", narrow, "items", List.of(25L, Map.of("qty", narrow)));
        var change = new SrsLogRecord("position", Op.UPDATE, 1L, before, after, 0L);
        try (var client = MongoClients.create(REPLICA_SET.getConnectionString())) {
            var collection = client.getDatabase(database).getCollection("srs_log");
            new MongoSrsLogStore(collection).store(RING, 1L, change);
        }
        try (var client = MongoClients.create(REPLICA_SET.getConnectionString())) {
            var recovered = new MongoSrsLogStore(client.getDatabase(database).getCollection("srs_log"));
            assertThat(recovered.load(RING, 1L)).contains(change);
        }
    }

    @Test
    void anExactDecimalReloadsAsThePortableValueTheChangeCarried() {
        withStore(store -> {
            BigDecimal exact = new BigDecimal("1234567890.123456789012345678901234");
            store.store(RING, 201L, new SrsLogRecord("bin.4:91828", Op.INSERT, 43L, null,
                    Map.of("amount", new ConvertedValue(exact, "DECIMAL128")), 3L));

            Object amount = ((ConvertedValue) store.load(RING, 201L)
                    .orElseThrow()
                    .after()
                    .get("amount"))
                    .value();
            assertThat(amount)
                    .as("a durable reload must not replace the portable decimal with a Mongo driver value")
                    .isEqualTo(exact)
                    .isInstanceOf(BigDecimal.class);
        });
    }

    @Test
    void aSupersededCaptureGenerationCannotAppendEvenWhenTheOldProcessStillRuns() {
        try (MongoClient client = MongoClients.create(REPLICA_SET.getReplicaSetUrl())) {
            var database = client.getDatabase("tapstate_fence_" + System.nanoTime());
            var claimsCollection = database.getCollection("workload_claims");
            var logCollection = database.getCollection("srs_log");
            MongoWorkloadClaimStore claims = new MongoWorkloadClaimStore(claimsCollection);
            MongoSrsLogStore log = new MongoSrsLogStore(client, logCollection, claimsCollection);
            WorkloadClaimKey key =
                    new WorkloadClaimKey("cluster-a", WorkloadClaimType.CAPTURE, "capture-orders");

            WorkloadClaim first = claims.acquire(
                    key, new WorkloadOwner("node-a", "boot-a"), 7, Duration.ofSeconds(30)).claim();
            WorkloadClaimFence stale = WorkloadClaimFence.from(first);
            SrsLogRecord firstRecord = new SrsLogRecord(
                    "p1", Op.INSERT, 1L, null, Map.of("id", 1), 0L, stale);
            log.storeAll(RING, 1L, List.of(firstRecord));

            assertThat(claims.release(first)).isTrue();
            WorkloadClaim second = claims.acquire(
                    key, new WorkloadOwner("node-b", "boot-b"), 8, Duration.ofSeconds(30)).claim();
            assertThat(second.claimGeneration()).isEqualTo(first.claimGeneration() + 1);
            assertThat(second.owner()).isEqualTo(new WorkloadOwner("node-b", "boot-b"));

            assertThatThrownBy(() -> log.storeAll(RING, 2L, List.of(new SrsLogRecord(
                            "p2-stale", Op.INSERT, 2L, null, Map.of("id", 2), 0L, stale))))
                    .isInstanceOfSatisfying(TapstateException.class,
                            coded -> assertThat(coded.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
            assertThat(log.load(RING, 2L)).isEmpty();

            WorkloadClaimFence current = WorkloadClaimFence.from(second);
            log.storeAll(RING, 2L, List.of(new SrsLogRecord(
                    "p2", Op.INSERT, 2L, null, Map.of("id", 2), 0L, current)));
            assertThat(log.load(RING, 2L).orElseThrow().captureFence()).isEqualTo(current);
        }
    }

    /**
     * A takeover committed while an old owner's append is in flight leaves that append unable to land after
     * it -- the promise a capture fence makes.
     *
     * <p>The append used to prove its claim with a read, and under snapshot isolation a read conflicts with
     * no write: the old owner read its claim while it was live, the lease ran out, the new owner took the
     * claim over, and the old owner's append then committed after the takeover all the same. The
     * interleaving is pinned rather than raced for: the old owner's next write is held on the server for
     * longer than its lease has left, and the claim is taken over inside that pause.
     */
    @Test
    void anAppendInFlightWhenTheClaimIsTakenOverCannotLandAfterTheTakeover() throws Exception {
        String url = REPLICA_SET.getReplicaSetUrl();
        try (MongoClient admin = MongoClients.create(url);
             MongoClient oldOwner = MongoClients.create(MongoClientSettings.builder()
                     .applyConnectionString(new ConnectionString(url))
                     .applicationName(HELD_CLIENT)
                     .build())) {
            String databaseName = "tapstate_takeover_" + System.nanoTime();
            MongoWorkloadClaimStore claims =
                    new MongoWorkloadClaimStore(admin.getDatabase(databaseName).getCollection("workload_claims"));
            MongoSrsLogStore oldOwnersLog = new MongoSrsLogStore(oldOwner,
                    oldOwner.getDatabase(databaseName).getCollection("srs_log"),
                    oldOwner.getDatabase(databaseName).getCollection("workload_claims"));
            WorkloadClaimKey key = new WorkloadClaimKey("cluster-a", WorkloadClaimType.CAPTURE, "capture-orders");
            long leaseTakenAt = System.nanoTime();
            WorkloadClaim first = claims.acquire(
                    key, new WorkloadOwner("node-a", "boot-a"), 7, Duration.ofSeconds(1)).claim();
            WorkloadClaimFence stale = WorkloadClaimFence.from(first);
            holdNextWrite(admin, Duration.ofSeconds(4));
            ExecutorService threads = Executors.newFixedThreadPool(2);
            try {
                Future<Long> append = threads.submit(() -> {
                    oldOwnersLog.storeAll(RING, 1L, List.of(
                            new SrsLogRecord("p1", Op.INSERT, 1L, null, Map.of("id", 1), 0L, stale)));
                    return System.nanoTime();
                });
                // Past the old lease, with the old owner's append still held on the server.
                long pastTheLease = Duration.ofMillis(1500).toNanos() - (System.nanoTime() - leaseTakenAt);
                Thread.sleep(Math.max(0L, Duration.ofNanos(pastTheLease).toMillis()));
                Future<Long> takeover = threads.submit(() -> {
                    assertThat(claims.acquire(key, new WorkloadOwner("node-b", "boot-b"), 8, Duration.ofSeconds(30))
                            .acquired()).isTrue();
                    return System.nanoTime();
                });

                Throwable appendFailure = null;
                long appendReturnedAt = 0L;
                try {
                    appendReturnedAt = append.get(30, TimeUnit.SECONDS);
                } catch (ExecutionException ended) {
                    appendFailure = ended.getCause();
                }
                long takenOverAt = takeover.get(30, TimeUnit.SECONDS);

                if (appendFailure != null) {
                    assertThat(appendFailure).isInstanceOfSatisfying(TapstateException.class,
                            coded -> assertThat(coded.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
                    assertThat(new MongoSrsLogStore(admin.getDatabase(databaseName).getCollection("srs_log"))
                            .load(RING, 1L)).isEmpty();
                } else {
                    assertThat(Duration.ofNanos(appendReturnedAt - takenOverAt))
                            .as("an append by the superseded owner committed after the takeover had")
                            .isLessThan(Duration.ofMillis(500));
                }
            } finally {
                threads.shutdownNow();
                releaseHeldWrites(admin);
            }
        }
    }

    @Test
    void oneLoadAndOneBatchReadProveTheirRingAndModelOnceEach() {
        withModels(f -> {
            f.models().publish(model(0, 0), f.fence());
            f.log().storeAll(RING, 0, List.of(event(7, 0, f), event(7, 0, f), event(7, 0, f)));

            var load = commands("load", () -> assertThat(f.log().load(RING, 1)).isPresent());
            var batch = commands("readBatch", () -> assertThat(f.log().readBatch(RING, 0, 3).records()).hasSize(3));

            var committed = readAttempt(1);
            committed.add(COMMIT);
            assertThat(load).hasSize(8).containsExactlyElementsOf(committed);
            assertThat(batch).containsExactlyElementsOf(committed);
        });
    }

    @Test
    void aRetriedReadProvesItsRingAndModelAgainInTheNewSnapshot() {
        withModels(f -> {
            f.models().publish(model(0, 0), f.fence());
            f.log().store(RING, 0, event(7, 0, f));
            f.client().getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand")
                    .append("mode", new Document("times", 1))
                    .append("data", new Document("failCommands", List.of("commitTransaction")).append("appName", MODEL_READER)
                            .append("errorCode", 251).append("errorLabels", List.of("TransientTransactionError"))));
            List<String> load;
            try {
                load = commands("retried load", () -> assertThat(f.log().load(RING, 0)).isPresent());
            } finally {
                f.client().getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
            }

            var twice = readAttempt(1);
            twice.addAll(readAttempt(1));
            assertThat(load).filteredOn(command -> command.startsWith("find:") || command.startsWith("aggregate:"))
                    .containsExactlyElementsOf(twice);
            assertThat(load).filteredOn(COMMIT::equals).hasSize(2);
        });
    }

    @Test
    void aBatchProvesEachDistinctModelIdentityOnce() {
        withModels(f -> {
            twoModelVersions(f);

            var batch = commands("two-model readBatch", () -> assertThat(f.log().readBatch(RING, 0, 6).records()).hasSize(6));

            var committed = readAttempt(2);
            committed.add(COMMIT);
            assertThat(batch).containsExactlyElementsOf(committed);
        });
    }

    @Test
    void aBatchChecksEverySequenceAgainstTheRangeOfItsAlreadyProvenModel() {
        withModels(f -> {
            twoModelVersions(f);
            // Version 1 starts at sequence 3, so a version-0 event at 4 lies outside the range version 0 was proved for.
            SystemCollections.SRS_EVENTS.on(f.database()).updateOne(new Document("_id", MongoSrsLogStore.key(RING, 4)),
                    new Document("$set", new Document("schemaVer", 0L)));

            assertThat(f.log().readBatch(RING, 0, 3).records()).hasSize(3);
            assertThatThrownBy(() -> f.log().readBatch(RING, 0, 6)).satisfies(MongoSrsLogStoreIT::eventUnavailable);
            assertThatThrownBy(() -> f.log().load(RING, 4)).satisfies(MongoSrsLogStoreIT::eventUnavailable);
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"head", "tail", "both", "alias"})
    void boundsTheReadFactsCannotTakeInOneQueryAreDecidedByTheStrictPairRead(String damage) {
        withModels(damage.equals("alias"), f -> {
            f.models().publish(model(0, 0), f.fence());
            f.log().storeAll(RING, 0, List.of(event(7, 0, f), event(7, 0, f), event(7, 0, f)));
            var bounds = SystemCollections.SRS_LOG_BOUNDS.on(f.database());
            var pair = new Document("_id", new Document("$in", MongoSrsLogBounds.ids(List.of(RING))));
            switch (damage) {
                case "head" -> assertThat(bounds.deleteOne(MongoSrsLogBounds.headKey(RING)).getDeletedCount()).isOne();
                case "tail" -> assertThat(bounds.deleteOne(MongoSrsLogBounds.tailKey(RING)).getDeletedCount()).isOne();
                case "both" -> assertThat(bounds.deleteMany(pair).getDeletedCount()).isEqualTo(2);
                default -> {
                    // Under the collection's case-insensitive collation, the ring's exact ids find the alias's documents.
                    String alias = RING.toUpperCase(Locale.ROOT);
                    var head = bounds.find(MongoSrsLogBounds.headKey(RING)).first();
                    var tail = bounds.find(MongoSrsLogBounds.tailKey(RING)).first();
                    assertThat(bounds.deleteMany(pair).getDeletedCount()).isEqualTo(2);
                    head.put("_id", MongoSrsLogBounds.headId(alias));
                    tail.put("_id", MongoSrsLogBounds.tailId(alias));
                    bounds.insertMany(List.of(head, tail));
                    assertThat(bounds.countDocuments(pair)).isEqualTo(2);
                }
            }
            var expected = damage.equals("both") ? IoError.SRS_EVENT_MODEL_UNAVAILABLE : IoError.DOCUMENT_UNREADABLE;
            assertThatThrownBy(() -> f.log().load(RING, 1)).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(expected));
            assertThatThrownBy(() -> f.log().readBatch(RING, 0, 3)).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(expected));
        });
    }

    @Test
    void anEventOfAProvenModelUnderAnotherCaptureFenceIsFenced() {
        withModels(f -> {
            f.models().publish(model(0, 0), f.fence());
            f.log().storeAll(RING, 0, List.of(event(7, 0, f), event(7, 0, f), event(7, 0, f)));
            // Same epoch and model version as its neighbours, but written under another owner of the capture claim.
            SystemCollections.SRS_EVENTS.on(f.database()).updateOne(new Document("_id", MongoSrsLogStore.key(RING, 1)),
                    new Document("$set", new Document("captureFence.ownerBootId", "boot-b")));

            assertThat(f.log().load(RING, 0)).isPresent();
            assertThatThrownBy(() -> f.log().readBatch(RING, 0, 3)).satisfies(MongoSrsLogStoreIT::claimFenced);
            assertThatThrownBy(() -> f.log().load(RING, 1)).satisfies(MongoSrsLogStoreIT::claimFenced);
        });
    }

    @Test
    void aBatchAcrossTwoEpochsReadsTheSecondContextOnce() {
        withModels(f -> {
            var chains = new MongoSrsChainStore(f.client(), f.database(), SCOPE);
            chains.requestTables(CHAIN, Set.of("orders"), f.fence());
            for (long epoch : List.of(7L, 8L)) {
                var key = new SrsModelKey(CHAIN, "orders", SCOPE.cacheIncarnation(), epoch, 0);
                f.models().publishInitial(key, RING, model(0, 0).table(), f.fence());
                assertThat(chains.publishServingTables(CHAIN, epoch, Set.of("orders"), f.fence())).isTrue();
                long first = 3 * (epoch - 7);
                f.log().storeAll(RING, first, List.of(event(epoch, 0, f), event(epoch, 0, f), event(epoch, 0, f)));
                if (epoch == 8) continue;
                var at = new ChainPosition(new SourceOrder(epoch, first + 2), "offset");
                chains.checkpoint(CHAIN, 0, new SrsCaptureCheckpoint(at, Map.of("orders", new SrsTableCheckpoint(key, first + 2))),
                        f.fence()).orElseThrow();
                chains.openEpoch(CHAIN, epoch, f.fence()).orElseThrow();
            }
            assertThat(SystemCollections.SRS_MODEL_CONTEXTS.on(f.database()).countDocuments(
                    new Document("nextContext", new Document("$ne", null)))).as("the epoch 7 context is closed").isOne();

            var records = new TreeMap<Long, SrsLogRecord>();
            var batch = commands("cross-epoch readBatch", () -> records.putAll(f.log().readBatch(RING, 0, 6).records()));

            assertThat(records.keySet()).containsExactly(0L, 1L, 2L, 3L, 4L, 5L);
            assertThat(records.values()).extracting(SrsLogRecord::epoch).containsExactly(7L, 7L, 7L, 8L, 8L, 8L);
            // The ring's context read returns either context first; the other one is read once, before or after the events.
            String context = find(SystemCollections.SRS_MODEL_CONTEXTS);
            var expected = readAttempt(2);
            expected.add(context);
            expected.add(COMMIT);
            assertThat(batch).containsExactlyInAnyOrderElementsOf(expected);
            assertThat(batch).filteredOn(command -> !command.equals(context)).containsExactlyElementsOf(
                    expected.stream().filter(command -> !command.equals(context)).toList());
            assertThat(batch.subList(0, 2)).containsExactly("aggregate:" + SystemCollections.CACHE_IDENTITY.collectionName(), context);
        });
    }

    /** Holds the held client's next write on the server for {@code hold} before it runs. */
    private static void holdNextWrite(MongoClient admin, Duration hold) {
        admin.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand")
                .append("mode", new Document("times", 1))
                .append("data", new Document("failCommands", List.of("update"))
                        .append("blockConnection", true)
                        .append("blockTimeMS", hold.toMillis())
                        .append("appName", HELD_CLIENT)));
    }

    private static void releaseHeldWrites(MongoClient admin) {
        admin.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand")
                .append("mode", "off"));
    }

    private static void withStore(Consumer<MongoSrsLogStore> body) {
        withStoreCollection((store, collection) -> body.accept(store));
    }

    /** Versions 0 and 1 of one model, with three events each: version 0 covers sequences 0 to 2. */
    private static void twoModelVersions(ModelFixture f) {
        f.models().publish(model(0, 0), f.fence());
        f.models().publish(model(1, 3), f.fence());
        f.log().storeAll(RING, 0, List.of(event(7, 0, f), event(7, 0, f), event(7, 0, f)));
        f.log().storeAll(RING, 3, List.of(event(7, 1, f), event(7, 1, f), event(7, 1, f)));
    }

    /**
     * The reads of one attempt with one current context: business identity, ring context, chain, retained model,
     * bounds and events, then one model lookup per distinct version of that context's model.
     */
    private static List<String> readAttempt(int identities) {
        var commands = new ArrayList<>(List.of("aggregate:" + SystemCollections.CACHE_IDENTITY.collectionName(),
                find(SystemCollections.SRS_MODEL_CONTEXTS), find(SystemCollections.SRS_CHAINS), find(SystemCollections.SRS_MODELS),
                find(SystemCollections.SRS_LOG_BOUNDS), find(SystemCollections.SRS_EVENTS)));
        for (int i = 0; i < identities; i++) commands.add(find(SystemCollections.SRS_MODELS));
        return commands;
    }

    private static String find(SystemCollections table) { return "find:" + table.collectionName(); }

    /** The {@code command:collection} pairs {@code read} sends on this thread, printed so that a run can be quoted. */
    private static List<String> commands(String label, Runnable read) {
        var commands = new ArrayList<String>();
        MongoCommandObservation.COLLECTIONS.set((command, collection) -> commands.add(command + ":" + collection));
        try {
            read.run();
        } finally {
            MongoCommandObservation.COLLECTIONS.remove();
            System.out.println(label + " sent " + commands.size() + " commands: " + commands);
        }
        return commands;
    }

    private static SrsModel model(long version, long ddlSequence) {
        return new SrsModel(new SrsModelKey(CHAIN, "orders", SCOPE.cacheIncarnation(), 7, version), RING,
                new SourceTable("orders", List.of(new SourceField("id", "integer")), List.of("id"), List.of()), ddlSequence);
    }

    private static SrsLogRecord event(long epoch, long version, ModelFixture f) {
        return new SrsLogRecord("offset", Op.INSERT, 1L, null, Map.of("id", 1), version, f.fence(), epoch);
    }

    private static void claimFenced(Throwable failure) {
        assertThat(failure).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
    }

    private static void eventUnavailable(Throwable failure) {
        assertThat(failure).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.code()).isEqualTo(IoError.SRS_EVENT_MODEL_UNAVAILABLE));
    }

    /** A ready business cache with one capture chain at epoch 7, read through its models. */
    private static void withModels(Consumer<ModelFixture> body) {
        withModels(false, body);
    }

    /** As above; {@code collatedBounds} creates srs_log_bounds with a case-insensitive default collation. */
    private static void withModels(boolean collatedBounds, Consumer<ModelFixture> body) {
        try (MongoClient client = MongoClients.create(MongoClientSettings.builder()
                .applyConnectionString(new ConnectionString(REPLICA_SET.getReplicaSetUrl())).applicationName(MODEL_READER)
                .addCommandListener(MongoCommandObservation.LISTENER).build())) {
            MongoDatabase database = client.getDatabase("tapstate_log_models_" + System.nanoTime());
            try {
                try (var session = client.startSession()) {
                    for (var table : List.of(SystemCollections.CACHE_IDENTITY, SystemCollections.CACHE_SCHEMA_MIGRATIONS,
                            SystemCollections.SRS_CHAINS, SystemCollections.SRS_MODELS, SystemCollections.SRS_MODEL_CONTEXTS,
                            SystemCollections.SRS_EVENTS, SystemCollections.SRS_LOG_BOUNDS, SystemCollections.CACHE_WORKLOAD_CLAIMS,
                            SystemCollections.SRS_CONSUMERS, SystemCollections.CACHE_SRS_CONSUMER_OFFSETS)) {
                        if (collatedBounds && table == SystemCollections.SRS_LOG_BOUNDS) {
                            database.createCollection(session, table.collectionName(), new CreateCollectionOptions().collation(
                                    Collation.builder().locale("en").collationStrength(CollationStrength.SECONDARY).build()));
                        } else table.prepareCollectionOn(database, session);
                        for (var index : table.indexes()) IndexEnsure.createInTransaction(session, table.on(database), index);
                    }
                }
                SystemCollections.CACHE_IDENTITY.on(database).insertOne(new Document("_id", "cluster").append("clusterId", SCOPE.clusterId())
                        .append("layoutId", MongoConfigurationDomain.LAYOUT).append("bindingVersion", 1L)
                        .append("cacheIncarnation", SCOPE.cacheIncarnation()).append("businessPhase", "READY")
                        .append("businessPreparationId", "business-a").append("authGeneration", 1L).append("claimAdmissionFence", 0L));
                SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(database).insertOne(new Document("_id", "business")
                        .append("installedVersion", 1).append("phase", "READY").append("epoch", 1L).append("operationId", "business-a"));
                WorkloadClaim claim = new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database)).acquire(
                        new WorkloadClaimKey(SCOPE.clusterId(), WorkloadClaimType.CAPTURE, "capture-a"),
                        new WorkloadOwner("node-a", "boot-a"), 1, Duration.ofSeconds(30)).claim();
                SystemCollections.SRS_CHAINS.on(database).insertOne(new Document("_id", CHAIN).append("formatVersion", 1).append("epoch", 7L)
                        .append("cacheIncarnation", SCOPE.cacheIncarnation()).append("captureId", "capture-a")
                        .append("captureFence", WorkloadClaimDocuments.stored(WorkloadClaimFence.from(claim))).append("retention", null)
                        .append("requestedTables", List.of()).append("servingTables", List.of()).append("modelContextHeads", List.of())
                        .append("modelWriteFence", 0L).append("checkpointRevision", 0L).append("checkpoint", null)
                        .append("checkpointAt", null).append("consumerCount", 0L).append("consumerRevision", 0L)
                        .append("resumeOverride", null));
                var models = new MongoSrsModelStore(client, database, SCOPE);
                var log = new MongoSrsLogStore(client, SystemCollections.SRS_EVENTS.on(database),
                        SystemCollections.SRS_LOG_BOUNDS.on(database), SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database), models);
                body.accept(new ModelFixture(client, database, models, log, WorkloadClaimFence.from(claim)));
            } finally {
                database.drop();
            }
        }
    }

    private record ModelFixture(MongoClient client, MongoDatabase database, MongoSrsModelStore models, MongoSrsLogStore log,
                                WorkloadClaimFence fence) {}

    private static void withStoreCollection(BiConsumer<MongoSrsLogStore, MongoCollection<Document>> body) {
        try (MongoClient client = MongoClients.create(REPLICA_SET.getConnectionString())) {
            MongoCollection<Document> collection = client
                    .getDatabase("tapstate_test")
                    .getCollection("srs_log_" + System.nanoTime());
            body.accept(new MongoSrsLogStore(collection), collection);
        }
    }

    private static final class CommandCounts implements CommandListener {
        private final AtomicInteger transactionCommits = new AtomicInteger();
        private final AtomicInteger updateCommands = new AtomicInteger();
        private final AtomicInteger largestUpdateBatch = new AtomicInteger();

        @Override
        public void commandStarted(CommandStartedEvent event) {
            if (event.getCommandName().equals("commitTransaction")) {
                transactionCommits.incrementAndGet();
            } else if (event.getCommandName().equals("update")) {
                updateCommands.incrementAndGet();
                largestUpdateBatch.accumulateAndGet(event.getCommand().getArray("updates").size(), Math::max);
            }
        }

        private void reset() {
            transactionCommits.set(0);
            updateCommands.set(0);
            largestUpdateBatch.set(0);
        }
    }
}
