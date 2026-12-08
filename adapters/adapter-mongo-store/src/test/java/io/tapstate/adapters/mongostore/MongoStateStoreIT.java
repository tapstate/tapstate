package io.tapstate.adapters.mongostore;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.MongoClientSettings;
import com.mongodb.ConnectionString;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import io.tapstate.core.lifecycle.CasOutcome;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.lifecycle.EpochCas;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.time.Instant;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Witnesses the state store's epoch-fencing compare-and-swap against a real Mongo replica-set: a seed
 * lands at epoch 0, a matching-epoch swap applies and bumps the epoch, a stale-epoch swap is fenced
 * and does not overwrite, the epoch advances monotonically, a re-seed is refused (insert-only, so the
 * fencing epoch is never reset), a swap on an unseeded pipeline is an ordering error, and two writers
 * racing the same transition yield exactly one winner and one fenced. Where Docker is absent this
 * aborts on a developer machine and fails in CI, where a skip would be a green build that ran nothing.
 */
@RequiresDocker
class MongoStateStoreIT {

    private static final Instant T0 = Instant.parse("2026-07-01T00:00:00Z");
    private static final String PIPELINE = "orders-sync";

    @RegisterExtension
    private static final SharedMongoCase REPLICA_SET =
            SharedMongoCase.forSuite(MongoStateStoreIT.class);

    @Test
    void createSeedsEpochZeroAndReadReturnsIt() {
        withStore(store -> {
            store.create(PIPELINE, "{\"state\":\"NEW\"}", T0);

            CheckpointDoc seeded = store.read(PIPELINE).orElseThrow();
            assertThat(seeded.pipelineId()).isEqualTo(PIPELINE);
            assertThat(seeded.epoch()).isZero();
            assertThat(seeded.stateJson()).isEqualTo("{\"state\":\"NEW\"}");
            assertThat(seeded.touchTime()).isEqualTo(T0);
        });
    }

    @Test
    void readReturnsEmptyForAnUnseededPipeline() {
        withStore(store -> assertThat(store.read("never-seeded")).isEmpty());
    }

    @Test
    void createIsInsertOnlyAndDoesNotResetAnExistingCheckpoint() {
        withStore(store -> {
            store.create(PIPELINE, "{\"state\":\"NEW\"}", T0);
            store.compareAndSwap(PIPELINE, 0, "{\"state\":\"RUNNING\"}", T0.plusSeconds(1)); // epoch -> 1

            // a second seed must be refused: overwriting would reset the fencing epoch back to 0. The
            // collision is a caller ordering error, surfaced bare like the unseeded-swap ordering error.
            assertThatThrownBy(() -> store.create(PIPELINE, "{\"state\":\"RESET\"}", T0.plusSeconds(2)))
                    .isInstanceOf(IllegalStateException.class);

            CheckpointDoc stored = store.read(PIPELINE).orElseThrow();
            assertThat(stored.epoch()).isEqualTo(1L);
            assertThat(stored.stateJson()).isEqualTo("{\"state\":\"RUNNING\"}");
        });
    }

    @Test
    void compareAndSwapWithTheMatchingEpochAppliesAndBumpsTheEpoch() {
        withStore(store -> {
            store.create(PIPELINE, "{\"state\":\"NEW\"}", T0);

            CasOutcome outcome = store.compareAndSwap(PIPELINE, 0, "{\"state\":\"RUNNING\"}", T0.plusSeconds(1));

            assertThat(outcome).isInstanceOf(CasOutcome.Applied.class);
            CheckpointDoc next = ((CasOutcome.Applied) outcome).next();
            assertThat(next.epoch()).isEqualTo(1L);
            assertThat(next.stateJson()).isEqualTo("{\"state\":\"RUNNING\"}");
            assertThat(next.touchTime()).isEqualTo(T0.plusSeconds(1));
            assertThat(store.read(PIPELINE)).contains(next);
        });
    }

    @Test
    void stopAdmissionsSurviveReopenAndAnOrdinaryTransitionConsumesTheReceipt() {
        String uri = REPLICA_SET.getReplicaSetUrl();
        String db = REPLICA_SET.database("tapstate");
        try (var originalClient = MongoClients.create(uri); var successorClient = MongoClients.create(uri)) {
            var rows = originalClient.getDatabase(db).getCollection("checkpoints");
            rows.drop();
            var original = new MongoStateStore(rows);
            var successor = new MongoStateStore(successorClient.getDatabase(db).getCollection("checkpoints"));
            original.create(PIPELINE, "RUNNING", T0);
            var legacy = original.readForStopAdmission(PIPELINE).orElseThrow();
            assertThat(legacy.firstAdmissionEpoch()).isNull();

            assertThat(original.admitStop(legacy, T0.plusSeconds(1))).isInstanceOf(CasOutcome.Applied.class);
            var admitted = successor.readForStopAdmission(PIPELINE).orElseThrow();
            assertThat(admitted.checkpoint().epoch()).isEqualTo(1L);
            assertThat(admitted.checkpoint().stateJson()).isEqualTo("RUNNING");
            assertThat(admitted.firstAdmissionEpoch()).isZero();
            assertThat(successor.admitStop(legacy, T0.plusSeconds(2))).isEqualTo(new CasOutcome.Fenced(1L));
            assertThat(successor.admitStop(admitted, T0.plusSeconds(2))).isInstanceOf(CasOutcome.Applied.class);

            var retried = original.readForStopAdmission(PIPELINE).orElseThrow();
            assertThat(retried.checkpoint().epoch()).isEqualTo(2L);
            assertThat(retried.firstAdmissionEpoch()).isZero();
            assertThat(retried.covers(0L)).isTrue();
            assertThat(retried.covers(1L)).isTrue();
            assertThat(retried.covers(2L)).isFalse();
            assertThat(original.compareAndSwap(PIPELINE, 2, "RUNNING", T0.plusSeconds(3)))
                    .isInstanceOf(CasOutcome.Applied.class);
            var consumed = successor.readForStopAdmission(PIPELINE).orElseThrow();
            assertThat(consumed.checkpoint().epoch()).isEqualTo(3L);
            assertThat(consumed.firstAdmissionEpoch()).isNull();
            assertThat(rows.find(new Document("_id", PIPELINE)).first()).doesNotContainKey("unscopedStopAdmission");
        }
    }

    @Test
    void anOlderWriterAdvancingTheEpochInvalidatesARetainedAdmission() {
        try (var client = MongoClients.create(REPLICA_SET.getReplicaSetUrl())) {
            var rows = client.getDatabase(REPLICA_SET.database("tapstate")).getCollection("checkpoints");
            rows.drop();
            var store = new MongoStateStore(rows);
            store.create(PIPELINE, "RUNNING", T0);
            assertThat(store.admitStop(store.readForStopAdmission(PIPELINE).orElseThrow(), T0.plusSeconds(1)))
                    .isInstanceOf(CasOutcome.Applied.class);

            assertThat(rows.updateOne(new Document("_id", PIPELINE).append("epoch", 1L),
                    new Document("$inc", new Document("epoch", 1L))).getModifiedCount()).isOne();
            var advanced = store.readForStopAdmission(PIPELINE).orElseThrow();
            assertThat(advanced.checkpoint().epoch()).isEqualTo(2L);
            assertThat(advanced.firstAdmissionEpoch()).isNull();

            assertThat(store.admitStop(advanced, T0.plusSeconds(3))).isInstanceOf(CasOutcome.Applied.class);
            var admitted = store.readForStopAdmission(PIPELINE).orElseThrow();
            assertThat(admitted.checkpoint().epoch()).isEqualTo(3L);
            assertThat(admitted.firstAdmissionEpoch()).isEqualTo(2L);
            assertThat(admitted.covers(0L)).isFalse();
        }
    }

    @Test
    void compareAndSwapWithAStaleEpochIsFencedAndDoesNotOverwrite() {
        withStore(store -> {
            store.create(PIPELINE, "{\"state\":\"NEW\"}", T0);
            store.compareAndSwap(PIPELINE, 0, "{\"state\":\"RUNNING\"}", T0.plusSeconds(1)); // epoch -> 1

            // a writer that still believes the epoch is 0 is fenced by the stored epoch 1.
            CasOutcome stale = store.compareAndSwap(PIPELINE, 0, "{\"state\":\"STOPPED\"}", T0.plusSeconds(2));

            assertThat(stale).isInstanceOf(CasOutcome.Fenced.class);
            assertThat(((CasOutcome.Fenced) stale).currentEpoch()).isEqualTo(1L);
            CheckpointDoc stored = store.read(PIPELINE).orElseThrow();
            assertThat(stored.epoch()).isEqualTo(1L);
            assertThat(stored.stateJson()).isEqualTo("{\"state\":\"RUNNING\"}");
        });
    }

    @Test
    void theEpochAdvancesMonotonicallyAcrossASequenceOfSwaps() {
        withStore(store -> {
            store.create(PIPELINE, "{\"n\":0}", T0);

            long epoch = 0;
            for (int i = 1; i <= 5; i++) {
                CasOutcome outcome = store.compareAndSwap(PIPELINE, epoch, "{\"n\":" + i + "}", T0.plusSeconds(i));
                assertThat(outcome).as("swap %d applies", i).isInstanceOf(CasOutcome.Applied.class);
                long next = ((CasOutcome.Applied) outcome).next().epoch();
                assertThat(next).isEqualTo(epoch + 1);
                epoch = next;
            }
            assertThat(store.read(PIPELINE).orElseThrow().epoch()).isEqualTo(5L);
        });
    }

    @Test
    void theProductionSwapMatchesTheEpochCasContract() {
        // The store's real conditional update must equal the pure fencing contract, value for value, so
        // the two cannot drift: a matching swap applies to the same next doc, a stale swap fences on the
        // same stored epoch.
        withStore(store -> {
            store.create(PIPELINE, "{\"state\":\"NEW\"}", T0);

            CheckpointDoc current = store.read(PIPELINE).orElseThrow();
            // a sub-second touch, so the real-Mongo Applied round-trip witnesses millisecond fidelity end to end
            Instant appliedTouch = T0.plusSeconds(1).plusMillis(123);
            CasOutcome pureApplied = EpochCas.swap(current, 0, "{\"state\":\"RUNNING\"}", appliedTouch);
            CasOutcome realApplied = store.compareAndSwap(PIPELINE, 0, "{\"state\":\"RUNNING\"}", appliedTouch);
            assertThat(realApplied).isEqualTo(pureApplied);

            CheckpointDoc afterApply = store.read(PIPELINE).orElseThrow();
            CasOutcome pureFenced = EpochCas.swap(afterApply, 0, "{\"state\":\"STOPPED\"}", T0.plusSeconds(2));
            CasOutcome realFenced = store.compareAndSwap(PIPELINE, 0, "{\"state\":\"STOPPED\"}", T0.plusSeconds(2));
            assertThat(realFenced).isEqualTo(pureFenced);
        });
    }

    @Test
    void compareAndSwapOnAnUnseededPipelineIsAnOrderingError() {
        // The CAS cannot bootstrap from an absent checkpoint; seeding is create's job. Swapping an
        // unseeded pipeline is a caller ordering error, not a fenced outcome.
        withStore(store -> assertThatThrownBy(() -> store.compareAndSwap("never-seeded", 0, "{}", T0))
                .isInstanceOf(IllegalStateException.class));
    }

    @Test
    void twoWritersRacingTheSameTransitionYieldOneWinnerAndOneFenced() {
        withStore(store -> {
            store.create(PIPELINE, "{\"state\":\"NEW\"}", T0);

            ExecutorService pool = Executors.newFixedThreadPool(2);
            try {
                CountDownLatch startLine = new CountDownLatch(1);
                Future<CasOutcome> writerA = pool.submit(racingSwap(store, startLine, "{\"state\":\"A\"}"));
                Future<CasOutcome> writerB = pool.submit(racingSwap(store, startLine, "{\"state\":\"B\"}"));
                startLine.countDown();

                List<CasOutcome> outcomes = List.of(
                        writerA.get(10, TimeUnit.SECONDS), writerB.get(10, TimeUnit.SECONDS));

                assertThat(outcomes).filteredOn(o -> o instanceof CasOutcome.Applied).hasSize(1);
                assertThat(outcomes).filteredOn(o -> o instanceof CasOutcome.Fenced).hasSize(1);

                CasOutcome.Applied applied = outcomes.stream()
                        .filter(o -> o instanceof CasOutcome.Applied).map(CasOutcome.Applied.class::cast)
                        .findFirst().orElseThrow();
                CasOutcome.Fenced fenced = outcomes.stream()
                        .filter(o -> o instanceof CasOutcome.Fenced).map(CasOutcome.Fenced.class::cast)
                        .findFirst().orElseThrow();
                assertThat(applied.next().epoch()).isEqualTo(1L);
                assertThat(fenced.currentEpoch()).isEqualTo(1L);

                CheckpointDoc stored = store.read(PIPELINE).orElseThrow();
                assertThat(stored.epoch()).isEqualTo(1L);
                assertThat(stored.stateJson()).isEqualTo(applied.next().stateJson());
            } finally {
                pool.shutdownNow();
            }
        });
    }

    @Test
    void deletingACheckpointTakesTheFencingEpochWithItSoTheIdStartsCleanIfReused() {
        withStore(store -> {
            store.create(PIPELINE, "{\"state\":\"NEW\"}", T0);
            store.compareAndSwap(PIPELINE, 0, "{\"state\":\"RUNNING\"}", T0.plusSeconds(1));
            store.compareAndSwap(PIPELINE, 1, "{\"state\":\"STOPPED\"}", T0.plusSeconds(2));

            store.delete(PIPELINE);

            assertThat(store.read(PIPELINE)).isEmpty();
            // A later pipeline applied under the same id must not inherit an epoch — or a state — that a
            // different pipeline accumulated. Reseeding proves the history really left with the document.
            store.create(PIPELINE, "{\"state\":\"NEW\"}", T0.plusSeconds(3));
            CheckpointDoc reseeded = store.read(PIPELINE).orElseThrow();
            assertThat(reseeded.epoch()).isZero();
            assertThat(reseeded.stateJson()).isEqualTo("{\"state\":\"NEW\"}");
        });
    }

    @Test
    void deletingAnUnseededPipelineIsANoOp() {
        withStore(store -> {
            store.delete(PIPELINE);
            store.create(PIPELINE, "{\"state\":\"NEW\"}", T0);
            store.delete(PIPELINE);
            store.delete(PIPELINE);

            assertThat(store.read(PIPELINE)).isEmpty();
        });
    }

    @Test
    void anOldExecutionCannotCompleteTheUnchangedCheckpointOfItsReplacement() {
        try (MongoClient client = MongoClients.create(REPLICA_SET.getReplicaSetUrl())) {
            var database = client.getDatabase(REPLICA_SET.database("fenced_completion"));
            database.drop();
            var claimsCollection = database.getCollection("claims");
            var claims = new MongoWorkloadClaimStore(claimsCollection);
            var state = new MongoStateStore(client, database.getCollection("states"), claimsCollection);
            var key = new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, PIPELINE);
            var acquired = claims.acquire(key, new WorkloadOwner("node", "boot"), 1L, Duration.ofMinutes(1)).claim();
            var first = claims.advanceExecution(acquired, 1L, Set.of("node")).orElseThrow();
            state.create(PIPELINE, "RUNNING", T0);
            var second = claims.advanceExecution(first, 1L, Set.of("node")).orElseThrow();

            assertThat(state.compareAndSwap(PIPELINE, 0L, "COMPLETED", T0, WorkloadClaimFence.from(first)))
                    .isInstanceOf(CasOutcome.Fenced.class);
            assertThat(state.read(PIPELINE).orElseThrow().epoch()).isZero();
            assertThat(state.read(PIPELINE).orElseThrow().stateJson()).isEqualTo("RUNNING");
            assertThat(state.compareAndSwap(PIPELINE, 0L, "COMPLETED", T0, WorkloadClaimFence.from(second)))
                    .isInstanceOf(CasOutcome.Applied.class);
            assertThat(claims.release(second)).isTrue();
            assertThat(state.compareAndSwap(PIPELINE, 1L, "RUNNING", T0, WorkloadClaimFence.from(second)))
                    .as("an expired lease is not authority even with matching generations and epoch")
                    .isInstanceOf(CasOutcome.Fenced.class);
        }
    }

    @Test
    void provingTheClaimAndWritingCompletionCannotBeSeparatedByAReplacement() throws Exception {
        CountDownLatch beforeCheckpoint = new CountDownLatch(1);
        CountDownLatch releaseCheckpoint = new CountDownLatch(1);
        AtomicBoolean held = new AtomicBoolean();
        CommandListener gate = new CommandListener() {
            @Override
            public void commandStarted(CommandStartedEvent event) {
                if (event.getCommandName().equals("findAndModify")
                        && event.getCommand().getString("findAndModify").getValue().equals("states")
                        && held.compareAndSet(false, true)) {
                    beforeCheckpoint.countDown();
                    try {
                        if (!releaseCheckpoint.await(10, TimeUnit.SECONDS)) {
                            throw new AssertionError("checkpoint write was never released");
                        }
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(interrupted);
                    }
                }
            }
        };
        String databaseName = REPLICA_SET.database("atomic_completion");
        var settings = MongoClientSettings.builder().applyConnectionString(
                new ConnectionString(REPLICA_SET.getReplicaSetUrl())).addCommandListener(gate).build();
        try (MongoClient completingClient = MongoClients.create(settings);
                MongoClient replacingClient = MongoClients.create(REPLICA_SET.getReplicaSetUrl());
                ExecutorService pool = Executors.newFixedThreadPool(2)) {
            var database = completingClient.getDatabase(databaseName);
            database.drop();
            var claims = new MongoWorkloadClaimStore(replacingClient.getDatabase(databaseName).getCollection("claims"));
            var state = new MongoStateStore(completingClient, database.getCollection("states"), database.getCollection("claims"));
            var key = new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, PIPELINE);
            var acquired = claims.acquire(key, new WorkloadOwner("node", "boot"), 1L, Duration.ofMinutes(1)).claim();
            var first = claims.advanceExecution(acquired, 1L, Set.of("node")).orElseThrow();
            state.create(PIPELINE, "RUNNING", T0);
            Future<CasOutcome> completion = pool.submit(() -> state.compareAndSwap(
                    PIPELINE, 0L, "COMPLETED", T0, WorkloadClaimFence.from(first)));
            try {
                assertThat(beforeCheckpoint.await(10, TimeUnit.SECONDS)).isTrue();
                CountDownLatch replacing = new CountDownLatch(1);
                var replacement = pool.submit(() -> {
                    replacing.countDown();
                    return claims.advanceExecution(first, 1L, Set.of("node"));
                });
                assertThat(replacing.await(10, TimeUnit.SECONDS)).isTrue();
                assertThatThrownBy(() -> replacement.get(300, TimeUnit.MILLISECONDS))
                        .as("the claim remains locked until its checkpoint transaction commits")
                        .isInstanceOf(java.util.concurrent.TimeoutException.class);
                releaseCheckpoint.countDown();
                assertThat(completion.get(10, TimeUnit.SECONDS)).isInstanceOf(CasOutcome.Applied.class);
                assertThat(replacement.get(10, TimeUnit.SECONDS)).isPresent();
                assertThat(state.compareAndSwap(PIPELINE, 1L, "COMPLETED", T0, WorkloadClaimFence.from(first)))
                        .isInstanceOf(CasOutcome.Fenced.class);
            } finally {
                releaseCheckpoint.countDown();
            }
        }
    }

    private static Callable<CasOutcome> racingSwap(MongoStateStore store, CountDownLatch startLine, String next) {
        return () -> {
            startLine.await();
            return store.compareAndSwap(PIPELINE, 0, next, T0.plusSeconds(1));
        };
    }

    private interface StoreTest {
        void run(MongoStateStore store) throws Exception;
    }

    /** Runs a test body against a fresh state store over a clean checkpoints collection on the replica-set. */
    private static void withStore(StoreTest test) {
        try (MongoClient client = MongoClients.create(REPLICA_SET.getReplicaSetUrl())) {
            MongoCollection<Document> collection = client.getDatabase(REPLICA_SET.database("tapstate")).getCollection("checkpoints");
            collection.drop();
            test.run(new MongoStateStore(collection));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
