package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.runtime.srs.SrsRingbuffer;
import io.tapstate.spi.store.SrsConsumerId;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.testsupport.DockerGate;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.regex.Pattern;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.slf4j.LoggerFactory;

/**
 * A new CDC-only consumer chooses its own ring cursor without replacing the shared source checkpoint.
 *
 * <p>Clearing the only consumer retires its original membership and cursor while preserving the Mongo
 * capture's shared checkpoint. A new ring-latest consumer can receive the source backlog appended after
 * its cursor was chosen. Keeping a consumer also retains its private progress: the newcomer carries a
 * row written while the owner was stopped, but excludes an older row behind the observed checkpoint.
 * The original retained consumer must then resume and deliver its own stopped-period change.
 *
 * <p>The two sources deliberately have different artifact ids and table selections but identical physical
 * Mongo coordinates. Mining-chain identity excludes the table subset, so they meet in the one persisted
 * chain whose source-qualified consumer progress is under test. The observed real connector places the
 * writes on known sides of stream teardown and startup; the result is read independently from the target.
 */
class ACdcOnlyPipelineDoesNotBorrowAnotherPipelinesSnapshotSeamIT {

    private enum CaptureCase { RETAINED_CONSUMER, CLEARED_CONSUMER, FRESH_CAPTURE_AFTER_CLEAR }

    private static final Duration TIMEOUT = Duration.ofSeconds(90);
    private static final String FIRST_SOURCE = "seam_owner_source";
    private static final String SECOND_SOURCE = "cdc_only_source";
    private static final String FIRST_TARGET = "seam_owner_target";
    private static final String SECOND_TARGET = "cdc_only_target";
    private static final String FIRST_PIPELINE = "seam_owner_pipeline";
    private static final String SECOND_PIPELINE = "cdc_only_pipeline";
    private static final String FIRST_COLLECTION = "seam_owner_orders";
    private static final String SECOND_COLLECTION = "cdc_only_orders";
    // The observer has its own implementation identity, so source-model comparison stays strict.
    // Keep marker widths fixed while this case tests the capture boundaries.
    private static final String SNAPSHOT_ROW = fixedWidthMarker("snapshot-row");
    private static final String PASSED_BY_THE_CHAIN = fixedWidthMarker("written-before-the-chain-moved-on");
    private static final String MOVES_THE_CHAIN_ON = fixedWidthMarker("moves-the-chain-on");
    private static final String WHILE_STOPPED = fixedWidthMarker("written-while-the-seam-owner-was-stopped");
    private static final String BEFORE_START = fixedWidthMarker("written-before-cdc-only-start");
    private static final String BEFORE_START_AFTER_RESUME = fixedWidthMarker("written-after-resume-while-held");
    private static final String AFTER_START = fixedWidthMarker("written-after-cdc-only-start");

    @BeforeAll
    static void requireDockerAndTheRealConnector() {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
    }

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void clearingAPipelineConsumerKeepsTheSharedCheckpointForANewCdcOnlyConsumer(
            Tiers tier, @TempDir Path temporary) throws Exception {
        run(tier, temporary, CaptureCase.CLEARED_CONSUMER);
    }

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void theNewCaptureAfterClearingStartsAtItsOwnPresent(Tiers tier, @TempDir Path temporary) throws Exception {
        run(tier, temporary, CaptureCase.FRESH_CAPTURE_AFTER_CLEAR);
    }

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void aCdcOnlyPipelineOnAHeldSourceCarriesOnFromTheCheckpointAndNotTheSeam(
            Tiers tier, @TempDir Path temporary) throws Exception {
        run(tier, temporary, CaptureCase.RETAINED_CONSUMER);
    }

    private static void run(Tiers tier, Path temporary, CaptureCase scenario) throws Exception {
        boolean clearState = scenario != CaptureCase.RETAINED_CONSUMER;
        boolean freshCapture = scenario == CaptureCase.FRESH_CAPTURE_AFTER_CLEAR;
        boolean cleared = clearState && !freshCapture;
        String suffix = scenario.name().toLowerCase(Locale.ROOT) + "_" + tier.name().toLowerCase(Locale.ROOT);
        String sourceDatabase = "cdc_own_start_source_" + suffix;
        String sourceUri = SharedMongo.replicaSetUrl(sourceDatabase);
        String targetUri = SharedMongo.replicaSetUrl("cdc_own_start_target_" + suffix);
        Path witness = temporary.resolve("mongo-writes");
        Path tail = temporary.resolve("mongo-writes.tail");
        Path gateJournal = temporary.resolve("mongo-writes.newcomer-gate");
        Path delegateJournal = temporary.resolve("mongo-writes.delegate-calls");
        Path oldReopenHold = temporary.resolve("mongo-writes.hold-old-only-reopen");
        Files.createFile(delegateJournal);
        byte[] connector = ObservedMongoConnectorJar.build(ConnectorJars.bytesFor("mongodb"), witness);

        try (PreparedNativeStore storage = PreparedNativeStore.create(); MongoClient source = MongoClients.create(sourceUri);
                MongoEndpoints mongo = new MongoEndpoints();
                ServerHandle server = tier.launch(storage);
                StoreDocuments documents = StoreDocuments.nativeSrsAt(storage.cacheUri());
                var cache = freshCapture ? null : MongoClients.create(storage.cacheUri());
                var jobs = new FixtureJobLog(server);
                AutoCloseable releaseOldReopen = () -> Files.deleteIfExists(oldReopenHold)) {
            seed(source, sourceDatabase, FIRST_COLLECTION, SNAPSHOT_ROW);
            ControlPlane control = connected(server, storage, connector);

            control.apply(workspace(
                    FIRST_SOURCE, FIRST_TARGET, FIRST_PIPELINE, FIRST_COLLECTION,
                    "snapshot_and_cdc", sourceUri, targetUri));
            control.discoverSchema(
                    FIRST_SOURCE, "mongodb", Map.of("uri", sourceUri, "database", sourceDatabase));
            control.lifecycle(FIRST_PIPELINE, LifecycleVerb.START);

            EndpointAddress target = EndpointAddress.uri(targetUri);
            Await.until("the seam-owning pipeline to land its snapshot", TIMEOUT,
                    () -> names(mongo, target, FIRST_COLLECTION).contains(SNAPSHOT_ROW),
                    () -> names(mongo, target, FIRST_COLLECTION).toString());
            if (!clearState) {
                Await.until("the seam-owning pipeline's tail to open", TIMEOUT,
                        () -> tailLines(tail).size() == 1 && tailLines(tail).getFirst().startsWith("START "),
                        () -> tailLines(tail).toString());
            }

            String chain = Await.answered("the seam owner's source-qualified mining chain", TIMEOUT, () -> {
                List<String> candidates = documents.miningChainIds().stream()
                        .filter(id -> ownerConsumer(documents, id) != null).toList();
                return candidates.size() == 1 ? Optional.of(candidates.getFirst()) : Optional.empty();
            });
            if (!clearState) {
                seed(source, sourceDatabase, SECOND_COLLECTION, PASSED_BY_THE_CHAIN);
                Checkpoint beforeChange = Await.answered("the durable capture checkpoint before the owner's change",
                        TIMEOUT, () -> checkpoint(documents.chain(chain)));
                insert(source, sourceDatabase, FIRST_COLLECTION, 2, MOVES_THE_CHAIN_ON);
                Await.until("the seam owner to land its change after the older newcomer row", TIMEOUT,
                        () -> names(mongo, target, FIRST_COLLECTION).contains(MOVES_THE_CHAIN_ON),
                        () -> names(mongo, target, FIRST_COLLECTION).toString());
                Await.until("the seam owner's source-qualified table confirmation", TIMEOUT,
                        () -> hasOwnedCdcConfirmation(documents, chain),
                        () -> String.valueOf(ownerConsumer(documents, chain)));
                // Compare this capture's batch checkpoints, not the table confirmation's ring sequence.
                // The confirmed change can itself advance the checkpoint; no later heartbeat is required.
                Await.until("the delivered owner's change to have an advanced capture checkpoint", TIMEOUT,
                        () -> checkpoint(documents.chain(chain))
                                .filter(next -> next.epoch() == beforeChange.epoch()
                                        && next.sequence() > beforeChange.sequence()).isPresent(),
                        () -> String.valueOf(documents.chain(chain)));
            }

            var originalScope = NativePipelineScopes.current(storage, FIRST_PIPELINE);
            Checkpoint beforeStop = clearState ? null : checkpoint(documents.chain(chain)).orElseThrow();
            RetainedStopWitness retained = clearState ? null : new RetainedStopWitness(
                    Await.answered("the seam owner's exact pipeline execution", TIMEOUT,
                            () -> activePipelineExecution(jobs.lines())),
                    ownerAck(documents, chain));
            OldTail oldTail = clearState
                    ? Await.answered("the original Source delegate and its physical execution", TIMEOUT,
                            () -> originalTail(chain, documents.chain(chain), jobs.lines(), tailLines(delegateJournal)))
                    : null;
            if (clearState && !freshCapture) {
                // Preserve the cleared fixture's shared checkpoint until its newcomer table is subscribed.
                Files.writeString(oldReopenHold, FIRST_COLLECTION);
            }
            Instant stopRequestedAt = Instant.now();
            control.stop(FIRST_PIPELINE, clearState);
            long stoppedAt = 0L;
            if (oldTail != null) {
                StopObservation stopped = Await.answered("the first STOPPED observation for the cleared owner", TIMEOUT,
                        () -> control.state(FIRST_PIPELINE).filter(PipelineState.STOPPED::equals)
                                .map(state -> new StopObservation(Instant.now().plus(TIMEOUT),
                                        System.nanoTime() + TIMEOUT.toNanos())));
                long remaining = stopped.deadlineNanos() - System.nanoTime();
                assertThat(remaining).as("the original 90-second tail return observation").isPositive();
                Await.until("the original physical Source delegate to exit", Duration.ofNanos(remaining),
                        () -> observedBy(stopped.deadlineNanos(), System::nanoTime,
                                () -> oldTailReturned(oldTail, tailLines(delegateJournal), jobs.lines(),
                                        stopRequestedAt, stopped.deadline())),
                        () -> "old=" + oldTail + ", calls=" + tailLines(delegateJournal));
            } else {
                stoppedAt = Await.answered("the first STOPPED observation for the retained owner", TIMEOUT,
                        () -> control.state(FIRST_PIPELINE).filter(PipelineState.STOPPED::equals)
                                .map(state -> System.nanoTime()));
            }

            long beforeStartSecond = 0;
            var events = cache == null ? null : cache.getDatabase(storage.cacheDatabase()).getCollection("srs_events");
            var ownerMarker = new AtomicReference<Document>();
            if (clearState) {
                NativePipelineScopes.awaitCleared(control, storage, originalScope, TIMEOUT);
                String originalConsumer = SrsConsumerId.of(FIRST_PIPELINE, FIRST_SOURCE).value();
                Await.until("clearing the sole consumer to retire its original membership and cursor", TIMEOUT,
                        () -> {
                            Document membership = documents.consumerMembership(chain, originalConsumer);
                            Document root = documents.chain(chain);
                            return (membership == null || Boolean.TRUE.equals(membership.getBoolean("detached")))
                                    && documents.consumerOffset(chain, originalConsumer) == null
                                    && (root == null || root.get("consumerCount", Number.class).longValue() == 0L);
                        },
                        () -> "membership=" + documents.consumerMembership(chain, originalConsumer)
                                + ", cursor=" + documents.consumerOffset(chain, originalConsumer)
                                + ", chain=" + documents.chain(chain));
                if (freshCapture) {
                    beforeStartSecond = seed(source, sourceDatabase, SECOND_COLLECTION, BEFORE_START);
                } else {
                    var database = source.getDatabase(sourceDatabase);
                    database.getCollection(SECOND_COLLECTION).drop();
                    database.createCollection(SECOND_COLLECTION);
                }
            } else {
                assertThat(documents.chain(chain)).as("keeping state retains the shared checkpoint").isNotNull();
                assertThat(ownerConsumer(documents, chain)).as("keeping state retains the source's own consumer")
                        .isNotNull();
                assertThat(documents.chain(chain).getList("servingTables", String.class)).containsExactly(FIRST_COLLECTION);
                BsonTimestamp early = insertAt(source, sourceDatabase, SECOND_COLLECTION, 2, BEFORE_START);
                BsonTimestamp later = insertAt(source, sourceDatabase, FIRST_COLLECTION, 3, WHILE_STOPPED);
                assertThat(early).as("the unsubscribed row precedes the old table's captured row").isLessThan(later);
                var marker = new Document("_id.ring", SrsRingbuffer.ringName(chain, FIRST_COLLECTION))
                        .append("op", "i").append("after.oid", 3L).append("after.name", WHILE_STOPPED);
                long deadline = stoppedAt + TIMEOUT.toNanos();
                long remaining = deadline - System.nanoTime();
                assertThat(remaining).as("the original 90-second stop observation after both writes").isPositive();
                Await.until("the original pipeline Job to exit and the enabled Source to mine the stopped-period row",
                        Duration.ofNanos(remaining), () -> observedBy(deadline, System::nanoTime, () -> {
                            var mined = events.find(marker).first();
                            var oldChain = documents.chain(chain);
                            if (!stoppedPipelineAndLiveSource(retained.execution(), jobs.lines(),
                                    markerConfirmed(mined, beforeStop, checkpoint(oldChain).orElse(null)))
                                    || !checkpointCovers(oldChain, FIRST_COLLECTION, mined)) return false;
                            ownerMarker.set(mined);
                            return true;
                        }),
                        () -> "execution=" + retained.execution() + ", chain=" + chain);
                assertRetainedConsumerStopped(control, storage, originalScope, documents, chain, retained, mongo, target);
                assertThat(System.nanoTime() - deadline).as("all stop observations use the original deadline")
                        .isLessThanOrEqualTo(0L);
            }
            var newcomer = workspace(
                    SECOND_SOURCE, SECOND_TARGET, SECOND_PIPELINE, SECOND_COLLECTION,
                    "cdc_only", sourceUri, targetUri);
            if (freshCapture) {
                // Clearing retires private state. A new key asks for a fresh capture on the same database.
                newcomer.compute(SECOND_SOURCE + ".tap.yml", (file, yaml) -> yaml + "srs: { key: fresh_after_clear }\n");
            }
            Path newcomerHold = witness.resolveSibling(witness.getFileName() + ".hold-newcomer-tail");
            long preStartSourceSecond = beforeStartSecond;
            if (freshCapture) {
                // Source apply can itself launch the fresh log. Establish the cut before either entry point.
                Await.until("the present request to be in a later second than the source write", TIMEOUT,
                        () -> Instant.now().getEpochSecond() > preStartSourceSecond,
                        () -> "source second=" + preStartSourceSecond);
                Files.createFile(witness.resolveSibling(witness.getFileName() + ".fresh-start"));
            }
            Files.writeString(newcomerHold, SECOND_COLLECTION);
            HeldDelivery delivery = null;
            ClearedNewTail newTail;
            String priorClearedToken = cleared
                    ? sealedClearedToken(documents.chain(chain)).orElseThrow(
                            () -> new AssertionError("the original shared checkpoint is missing before expansion"))
                    : null;
            try {
                control.apply(newcomer);
                control.discoverSchema(
                        SECOND_SOURCE, "mongodb", Map.of("uri", sourceUri, "database", sourceDatabase));
                HeldTail held = null;
                Long heldEpoch = null;
                if (!freshCapture) {
                    held = Await.answered("the Source expansion to hold its physical resume position", TIMEOUT,
                            () -> heldInvocation(tailLines(gateJournal), SECOND_COLLECTION));
                    var expanded = documents.chain(chain);
                    assertThat(cleared ? pinnedClearedResume(held, expanded, oldTail.epoch(), priorClearedToken)
                            : pinnedExpansion(held, expanded, ownerMarker.get()))
                            .as("the expanded tail uses the sealed checkpoint before the pre-start write")
                            .isTrue();
                    heldEpoch = expanded.getLong("epoch");
                    assertThat(documents.consumerMembership(chain, SrsConsumerId.of(SECOND_PIPELINE, SECOND_SOURCE).value()))
                            .as("the newcomer has not registered before its pre-start row").isNull();
                    if (cleared) {
                        var writtenAt = insertAt(source, sourceDatabase, SECOND_COLLECTION, 1, BEFORE_START);
                        System.out.printf("Cleared pre-start write after sealed resume: call=%s epoch=%d operationTime=%s%n",
                                held.call(), heldEpoch, writtenAt);
                    } else {
                        insert(source, sourceDatabase, SECOND_COLLECTION, 4, BEFORE_START_AFTER_RESUME);
                    }
                    assertThat(heldInvocation(tailLines(gateJournal), SECOND_COLLECTION)).contains(held);
                }
                control.lifecycle(SECOND_PIPELINE, LifecycleVerb.START);
                awaitState(control, SECOND_PIPELINE, PipelineState.RUNNING);
                var newcomerScope = NativePipelineScopes.current(storage, SECOND_PIPELINE);
                String newcomerChain = Await.answered("the newcomer's own cursor before source replay", TIMEOUT,
                        () -> {
                            var candidates = documents.miningChainIds().stream()
                                    .filter(id -> hasInitialCursor(documents, id, newcomerScope)).toList();
                            if (candidates.size() != 1) return Optional.empty();
                            return candidates.stream().findFirst();
                        });
                if (freshCapture) assertThat(newcomerChain).isNotEqualTo(chain);
                else assertThat(newcomerChain).isEqualTo(chain);
                newTail = Await.answered("the held newcomer delegate and its physical execution", TIMEOUT, () ->
                        heldInvocation(tailLines(gateJournal), SECOND_COLLECTION).flatMap(opening ->
                                currentLogExecution(jobs.lines(), newcomerChain).map(execution ->
                                        new ClearedNewTail(newcomerChain, documents.chain(newcomerChain).getLong("epoch"),
                                                execution, opening))));
                if (oldTail != null) {
                    assertThat(newTail.execution()).isNotEqualTo(oldTail.execution());
                    assertThat(newTail.held().call()).isNotEqualTo(oldTail.call());
                }
                if (freshCapture) {
                    assertThat(documents.chain(newcomerChain).getList("servingTables", String.class))
                            .containsExactly(SECOND_COLLECTION);
                    assertThat(newTail.held().startSecond()).as("the fresh connector's own start second")
                            .isNotNull().isGreaterThan(preStartSourceSecond);
                }
                if (!freshCapture) {
                    assertThat(newcomerChain).isEqualTo(chain);
                    String consumer = SrsConsumerId.of(SECOND_PIPELINE, SECOND_SOURCE).value();
                    var membership = documents.consumerMembership(chain, consumer);
                    var cursor = documents.consumerOffset(chain, consumer);
                    assertThat(hasInitialCursor(membership, cursor, chain, newcomerScope))
                            .as("the membership and initial cursor still identify the same newcomer state").isTrue();
                    var expanded = documents.chain(chain);
                    assertThat(cleared ? pinnedClearedResume(held, expanded, oldTail.epoch(), priorClearedToken)
                            : pinnedExpansion(held, expanded, ownerMarker.get()))
                            .as("the captured resume position still belongs to the live expansion").isTrue();
                    assertThat(expanded.getLong("epoch")).isEqualTo(heldEpoch);
                    assertThat(newTail.held()).isEqualTo(held);
                    delivery = new HeldDelivery(held, heldEpoch, membership.get("_id", Document.class),
                            newcomerScope, membership.getLong("revision"),
                            cursor.getList("ringDoneThrough", Document.class).getFirst().getLong("sequence"));
                    assertThat(events.find(newcomerInsert(chain, cleared ? 1 : 4,
                            cleared ? BEFORE_START : BEFORE_START_AFTER_RESUME)).first())
                            .as("the post-resume pre-start row must still be upstream of the held tail").isNull();
                    assertThat(heldInvocation(tailLines(gateJournal), SECOND_COLLECTION))
                            .as("the same resume call is still held after the same-chain cursor is installed")
                            .contains(held);
                }
            } finally {
                Files.deleteIfExists(newcomerHold);
            }
            insert(source, sourceDatabase, SECOND_COLLECTION, clearState ? 2 : 3, AFTER_START);
            var actual = newTail;
            if (freshCapture) {
                Await.until("the selected newcomer delegate to enter and deliver the post-start change", TIMEOUT,
                        () -> releasedInvocation(tailLines(gateJournal), SECOND_COLLECTION, actual.held())
                                && enteredInExecution(tailLines(delegateJournal), jobs.lines(), actual.held().call(),
                                        SECOND_COLLECTION, actual.chain(), actual.execution())
                                && sameCaptureEpoch(documents.chain(actual.chain()), actual.epoch())
                                && currentLogExecution(jobs.lines(), actual.chain()).filter(actual.execution()::equals).isPresent()
                                && names(mongo, target, SECOND_COLLECTION).contains(AFTER_START),
                        () -> "rows=" + names(mongo, target, SECOND_COLLECTION)
                                + ", state=" + control.state(SECOND_PIPELINE)
                                + ", logs=" + control.logs(SECOND_PIPELINE));
            } else {
                awaitNewcomerDelivery(storage, documents, events, chain, delivery, gateJournal, mongo, target,
                        cleared, () -> {
                            var calls = tailLines(delegateJournal);
                            var jobLines = jobs.lines();
                            return enteredInExecution(calls, jobLines, actual.held().call(),
                                    SECOND_COLLECTION, actual.chain(), actual.execution())
                                    && currentLogExecution(jobLines, actual.chain()).filter(actual.execution()::equals).isPresent()
                                    && (cleared || onlyNewcomerEntered(calls, actual.held().call(), SECOND_COLLECTION));
                        });
            }

            if (freshCapture) {
                assertThat(names(mongo, target, SECOND_COLLECTION)).containsExactly(AFTER_START);
            } else if (clearState) {
                assertThat(names(mongo, target, SECOND_COLLECTION))
                        .as("clearing private consumer state preserves the shared capture's source checkpoint")
                        .containsExactly(AFTER_START, BEFORE_START);
            } else {
                assertThat(names(mongo, target, SECOND_COLLECTION))
                        .as("the held chain replays the post-resume insert but excludes both older newcomer rows")
                        .containsExactly(AFTER_START, BEFORE_START_AFTER_RESUME);
                assertThat(stoppedPipelineAndLiveSource(retained.execution(), jobs.lines(), true))
                        .as("no replacement owner Job has been started before the explicit restart").isTrue();
                assertRetainedConsumerStopped(control, storage, originalScope, documents, chain, retained, mongo, target);
                control.lifecycle(FIRST_PIPELINE, LifecycleVerb.START);
                awaitState(control, FIRST_PIPELINE, PipelineState.RUNNING);
                Await.until("the retained consumer to deliver its stopped-period change", TIMEOUT,
                        () -> names(mongo, target, FIRST_COLLECTION).contains(WHILE_STOPPED),
                        () -> "rows=" + names(mongo, target, FIRST_COLLECTION)
                                + ", state=" + control.state(FIRST_PIPELINE)
                                + ", logs=" + control.logs(FIRST_PIPELINE));
                assertThat(names(mongo, target, FIRST_COLLECTION))
                        .containsExactly(MOVES_THE_CHAIN_ON, SNAPSHOT_ROW, WHILE_STOPPED);
                assertThat(control.errorCount(FIRST_PIPELINE)).contains(0L);
            }
            assertThat(control.errorCount(SECOND_PIPELINE)).contains(0L);
        }
    }

    private static BsonTimestamp insertAt(MongoClient client, String database, String table, int id, String name) {
        try (var session = client.startSession()) {
            client.getDatabase(database).getCollection(table).insertOne(session, row(id, name));
            return Objects.requireNonNull(session.getOperationTime(), "Mongo insert operation time");
        }
    }

    private static Document newcomerInsert(String chain, long id, String name) {
        return new Document("_id.ring", SrsRingbuffer.ringName(chain, SECOND_COLLECTION))
                .append("op", "i").append("after.oid", id).append("after.name", name);
    }

    static boolean checkpointCovers(Document chain, String table, Document event) {
        if (chain == null || event == null) return false;
        var checkpoint = chain.get("checkpoint", Document.class);
        if (checkpoint == null) return false;
        long sequence = event.get("_id", Document.class).getLong("seq");
        return checkpoint.getList("tables", Document.class, List.of()).stream()
                .anyMatch(row -> table.equals(row.getString("table"))
                        && row.get("sequence") instanceof Number covered && covered.longValue() >= sequence);
    }

    static boolean pinnedExpansion(HeldTail held, Document chain, Document marker) {
        if (chain == null || marker == null || "-".equals(held.token())) return false;
        var checkpoint = chain.get("checkpoint", Document.class);
        return checkpoint != null && held.token().equals(checkpoint.getString("token"))
                && chain.getLong("epoch") > marker.getLong("epoch")
                && chain.getList("servingTables", String.class).containsAll(List.of(FIRST_COLLECTION, SECOND_COLLECTION))
                && checkpointCovers(chain, FIRST_COLLECTION, marker);
    }

    private static Optional<String> sealedClearedToken(Document chain) {
        if (chain == null || chain.get("resumeOverride") != null) return Optional.empty();
        var checkpoint = chain.get("checkpoint", Document.class);
        if (checkpoint == null || !(checkpoint.get("epoch") instanceof Long savedEpoch)
                || !(chain.get("epoch") instanceof Long activeEpoch) || savedEpoch < 1 || savedEpoch > activeEpoch) {
            return Optional.empty();
        }
        return Optional.ofNullable(checkpoint.getString("token")).filter(token -> !token.isBlank() && !"-".equals(token));
    }

    static boolean pinnedClearedResume(HeldTail held, Document chain, long oldEpoch, String priorToken) {
        if (chain == null || priorToken == null || "-".equals(held.token()) || !held.token().equals(priorToken)) return false;
        var checkpoint = chain.get("checkpoint", Document.class);
        return checkpoint != null && held.token().equals(checkpoint.getString("token"))
                && chain.get("epoch") instanceof Long epoch && epoch > oldEpoch
                && checkpoint.get("epoch") instanceof Long checkpointEpoch
                // Capture start can republish the sealed token in the new epoch before entering the delegate.
                && (checkpointEpoch < epoch || checkpointEpoch.equals(epoch)
                        && Long.valueOf(io.tapstate.core.event.SourceOrder.SNAPSHOT_SEQ).equals(checkpoint.get("sequence")))
                && chain.getList("servingTables", String.class, List.of()).containsAll(List.of(FIRST_COLLECTION, SECOND_COLLECTION));
    }

    record HeldDelivery(HeldTail tail, long epoch, Document consumerKey, PipelineIntentScope scope,
                        long membershipRevision, long cursor) { }

    private static void awaitNewcomerDelivery(PreparedNativeStore storage, StoreDocuments documents,
            MongoCollection<Document> events, String chain,
            HeldDelivery original, Path gateJournal, MongoEndpoints mongo, EndpointAddress target,
            boolean cleared, BooleanSupplier physicalEntered) {
        String consumer = SrsConsumerId.of(SECOND_PIPELINE, SECOND_SOURCE).value();
        var pre = new AtomicReference<Document>();
        var post = new AtomicReference<Document>();
        String preName = cleared ? BEFORE_START : BEFORE_START_AFTER_RESUME;
        var preQuery = newcomerInsert(chain, cleared ? 1 : 4, preName).append("epoch", original.epoch());
        var postQuery = newcomerInsert(chain, cleared ? 2 : 3, AFTER_START).append("epoch", original.epoch());
        Await.until("the held call to release and both rows to be acknowledged by the original newcomer",
                TIMEOUT, () -> {
                    if (pre.get() == null) pre.set(events.find(preQuery).first());
                    if (post.get() == null) post.set(events.find(postQuery).first());
                    var membership = documents.consumerMembership(chain, consumer);
                    var offset = documents.consumerOffset(chain, consumer);
                    var expanded = documents.chain(chain);
                    var progress = offset == null ? null : offset.get("progress", Document.class);
                    var ack = progress == null ? null : progress.getList("sinkAckedByTable", Document.class, List.of())
                            .stream().filter(row -> SECOND_COLLECTION.equals(row.getString("table")))
                            .map(row -> row.get("position", Document.class)).findFirst().orElse(null);
                    boolean delivered = releasedInvocation(tailLines(gateJournal), SECOND_COLLECTION, original.tail())
                            && physicalEntered.getAsBoolean()
                            && sameDelivery(original, expanded, membership, offset,
                                    NativePipelineScopes.current(storage, SECOND_PIPELINE))
                            && ackedAfter(pre.get(), original.cursor(), original.epoch(), ack)
                            && ackedAfter(post.get(), original.cursor(), original.epoch(), ack)
                            && ringSequence(pre.get()) < ringSequence(post.get())
                            && names(mongo, target, SECOND_COLLECTION).containsAll(List.of(preName, AFTER_START))
                            && physicalEntered.getAsBoolean();
                    if (cleared && delivered) {
                        System.out.printf("Cleared rows acknowledged: call=%s epoch=%d membershipRevision=%d stateGeneration=%d cursor=%d preSeq=%d postSeq=%d ackSeq=%d%n",
                                original.tail().call(), original.epoch(), original.membershipRevision(),
                                original.scope().stateGeneration(), original.cursor(), ringSequence(pre.get()),
                                ringSequence(post.get()), ack.get("sequence", Number.class).longValue());
                    }
                    return delivered;
                }, () -> "chain=" + chain + ", call=" + original.tail().call() + ", epoch=" + original.epoch()
                        + ", membership revision=" + original.membershipRevision() + ", initial cursor=" + original.cursor()
                        + ", pre=" + pre.get() + ", post=" + post.get());
    }

    static boolean sameDelivery(HeldDelivery original, Document expanded, Document membership, Document cursor,
            PipelineIntentScope currentScope) {
        return expanded != null && membership != null && cursor != null && original.scope().equals(currentScope)
                && Long.valueOf(original.epoch()).equals(expanded.get("epoch"))
                && original.consumerKey().equals(membership.get("_id")) && original.consumerKey().equals(cursor.get("_id"))
                && Boolean.FALSE.equals(membership.getBoolean("detached"))
                && Long.valueOf(original.scope().stateGeneration()).equals(membership.get("stateGeneration"))
                && Long.valueOf(original.scope().stateGeneration()).equals(cursor.get("stateGeneration"))
                && Long.valueOf(original.membershipRevision()).equals(membership.get("revision"))
                && Long.valueOf(original.membershipRevision()).equals(cursor.get("membershipRevision"));
    }

    static boolean ackedAfter(Document event, long cursor, long epoch, Document ack) {
        if (event == null || ack == null || !Long.valueOf(epoch).equals(event.get("epoch"))
                || !Long.valueOf(epoch).equals(ack.get("epoch"))) return false;
        long sequence = ringSequence(event);
        return sequence > cursor && ack.get("sequence") instanceof Number confirmed && confirmed.longValue() >= sequence;
    }

    private static long ringSequence(Document event) {
        return event.get("_id", Document.class).getLong("seq");
    }

    private record RetainedStopWitness(String execution, List<Document> ack) { }

    private static void assertRetainedConsumerStopped(ControlPlane control, PreparedNativeStore storage,
            PipelineIntentScope scope, StoreDocuments documents, String chain, RetainedStopWitness original,
            MongoEndpoints mongo, EndpointAddress target) {
        assertThat(control.state(FIRST_PIPELINE)).contains(PipelineState.STOPPED);
        assertThat(NativePipelineScopes.current(storage, FIRST_PIPELINE)).isEqualTo(scope);
        assertThat(ownerAck(documents, chain)).isEqualTo(original.ack());
        assertThat(names(mongo, target, FIRST_COLLECTION)).containsExactly(MOVES_THE_CHAIN_ON, SNAPSHOT_ROW);
    }

    private static List<Document> ownerAck(StoreDocuments documents, String chain) {
        var cursor = ownerConsumer(documents, chain);
        assertThat(cursor).as("the retained owner's original cursor").isNotNull();
        var ack = cursor.get("progress", Document.class).getList("sinkAckedByTable", Document.class).stream()
                .filter(row -> FIRST_COLLECTION.equals(row.getString("table"))).toList();
        assertThat(ack).as("the retained owner's prior acknowledgement").hasSize(1);
        return ack;
    }

    static boolean markerConfirmed(Document event, Checkpoint original, Checkpoint current) {
        return event != null && original != null && current != null
                && event.get("epoch", Number.class) != null
                && event.get("epoch", Number.class).longValue() == original.epoch()
                && current.epoch() == original.epoch() && current.sequence() > original.sequence();
    }

    private static final String PIPELINE_START = "Start execution of job '" + FIRST_PIPELINE + "', execution ";
    private static final String PIPELINE_END = "Execution of job '" + FIRST_PIPELINE + "', execution ";
    private static final String STOP_CAUSE = " got terminated, reason=com.hazelcast.jet.impl.exception.CancellationByUserException";

    private static List<String> executions(List<String> lines) {
        var start = Pattern.compile(Pattern.quote(PIPELINE_START) + "([a-zA-Z0-9-]+) from coordinator");
        return lines.stream().map(start::matcher).filter(java.util.regex.Matcher::find)
                .map(match -> match.group(1)).distinct().toList();
    }

    static Optional<String> activePipelineExecution(List<String> lines) {
        var ids = executions(lines);
        return ids.size() == 1 && lines.stream().noneMatch(line -> line.contains(PIPELINE_END + ids.getFirst() + " "))
                ? Optional.of(ids.getFirst()) : Optional.empty();
    }

    static boolean stoppedPipelineAndLiveSource(String execution, List<String> lines, boolean markerCaptured) {
        return markerCaptured && executions(lines).equals(List.of(execution))
                && lines.stream().anyMatch(line -> line.contains(PIPELINE_END + execution + STOP_CAUSE));
    }

    static boolean observedBy(long deadline, LongSupplier now, BooleanSupplier observation) {
        return now.getAsLong() - deadline <= 0 && observation.getAsBoolean() && now.getAsLong() - deadline <= 0;
    }

    record HeldTail(String call, String token, Long startSecond) {
        HeldTail(String call, String token) { this(call, token, null); }
    }

    static Optional<HeldTail> heldInvocation(List<String> events, String table) {
        var starts = events.stream().map(line -> line.split(" ", 5))
                .filter(fields -> fields.length >= 4 && fields[0].equals("HELD") && fields[2].equals(table))
                .map(fields -> new HeldTail(fields[1], fields[3], fields.length == 5 ? Long.valueOf(fields[4]) : null)).toList();
        if (starts.size() != 1) return Optional.empty();
        HeldTail held = starts.getFirst();
        return events.contains("RELEASED " + held.call()) || events.contains("ABORTED " + held.call())
                ? Optional.empty() : Optional.of(held);
    }

    static boolean releasedInvocation(List<String> events, String table, HeldTail original) {
        String released = "RELEASED " + original.call();
        int releaseIndex = events.indexOf(released);
        if (releaseIndex < 0 || releaseIndex != events.lastIndexOf(released)
                || events.contains("ABORTED " + original.call())) return false;
        return heldInvocation(events.subList(0, releaseIndex), table).filter(original::equals).isPresent()
                && events.subList(releaseIndex + 1, events.size()).stream().noneMatch(line -> {
                    var fields = line.split(" ", 4);
                    return fields.length == 4 && fields[0].equals("HELD") && fields[2].equals(table);
                });
    }

    private record StopObservation(Instant deadline, long deadlineNanos) { }

    record OldTail(String chain, long epoch, String execution, String call, Instant entered) { }

    private record ClearedNewTail(String chain, long epoch, String execution, HeldTail held) { }

    private static Optional<OldTail> originalTail(String chain, Document state, List<String> jobs, List<String> calls) {
        if (state == null || !state.getList("servingTables", String.class).equals(List.of(FIRST_COLLECTION))) {
            return Optional.empty();
        }
        var entered = calls.stream().map(line -> line.split(" ", 4))
                .filter(row -> row.length == 4 && row[0].equals("ENTER") && row[3].equals(FIRST_COLLECTION)).toList();
        if (entered.size() != 1 || logExecutions(jobs, chain).size() != 1
                || !delegateExits(calls, entered.getFirst()[1]).isEmpty()) return Optional.empty();
        var entry = entered.getFirst();
        Instant enteredAt = Instant.parse(entry[2]);
        return currentLogExecution(jobs, chain)
                .filter(execution -> logTime(jobs, logStart(chain) + execution + " from coordinator")
                        .filter(at -> !at.isAfter(enteredAt)).isPresent())
                .map(execution -> new OldTail(chain, state.getLong("epoch"), execution, entry[1], enteredAt));
    }

    private static Optional<Instant> delegateEntry(List<String> calls, String call, String table) {
        var entries = calls.stream().map(line -> line.split(" ", 4))
                .filter(row -> row.length == 4 && row[0].equals("ENTER") && row[1].equals(call)).toList();
        if (entries.size() != 1 || !List.of(entries.getFirst()[3].split(",")).contains(table)) return Optional.empty();
        return Optional.of(Instant.parse(entries.getFirst()[2]));
    }

    static boolean onlyNewcomerEntered(List<String> calls, String expectedCall, String table) {
        var entries = calls.stream().map(line -> line.split(" ", 4))
                .filter(row -> row.length == 4 && row[0].equals("ENTER") && List.of(row[3].split(",")).contains(table))
                .map(row -> row[1]).toList();
        return entries.equals(List.of(expectedCall));
    }

    static boolean enteredInExecution(List<String> calls, List<String> jobs, String call, String table,
            String chain, String execution) {
        return delegateEntry(calls, call, table)
                .filter(entered -> logTime(jobs, logStart(chain) + execution + " from coordinator")
                        .filter(started -> !started.isAfter(entered)).isPresent())
                .isPresent();
    }

    private static List<Instant> delegateExits(List<String> calls, String id) {
        String prefix = "EXIT " + id + " ";
        return calls.stream().filter(line -> line.startsWith(prefix))
                .map(line -> Instant.parse(line.substring(prefix.length()))).toList();
    }

    static boolean oldTailReturned(OldTail old, List<String> calls, List<String> jobs, Instant requested, Instant deadline) {
        if (!old.entered().isBefore(requested) || delegateEntry(calls, old.call(), FIRST_COLLECTION).filter(old.entered()::equals).isEmpty()
                || !calls.contains("ENTER " + old.call() + " " + old.entered() + " " + FIRST_COLLECTION)) return false;
        var exits = delegateExits(calls, old.call());
        if (exits.size() != 1 || exits.getFirst().isBefore(requested) || exits.getFirst().isAfter(deadline)) return false;
        return logTime(jobs, logEnd(old.chain(), old.execution()))
                .filter(at -> !at.isBefore(exits.getFirst().truncatedTo(ChronoUnit.MILLIS))).isPresent();
    }

    static boolean sameCaptureEpoch(Document chain, long epoch) {
        return chain != null && Long.valueOf(epoch).equals(chain.get("epoch"));
    }

    static Optional<String> currentLogExecution(List<String> lines, String chain) {
        var active = logExecutions(lines, chain).stream().filter(id -> !terminatedLog(lines, chain, id)).toList();
        return active.size() == 1 ? Optional.of(active.getFirst()) : Optional.empty();
    }

    private static List<String> logExecutions(List<String> lines, String chain) {
        var start = Pattern.compile(Pattern.quote(logStart(chain))
                + "([a-zA-Z0-9-]+) from coordinator");
        return lines.stream().map(start::matcher).filter(java.util.regex.Matcher::find)
                .map(match -> match.group(1)).distinct().toList();
    }

    private static boolean terminatedLog(List<String> lines, String chain, String id) {
        return lines.stream().anyMatch(line -> line.contains(logEnd(chain, id)));
    }

    private static String logStart(String chain) {
        return "Start execution of job 'tapstate.srs.log." + chain + "', execution ";
    }

    private static String logEnd(String chain, String id) {
        return "Execution of job 'tapstate.srs.log." + chain + "', execution " + id + " got terminated";
    }

    private static Optional<Instant> logTime(List<String> lines, String message) {
        var matching = lines.stream().filter(line -> line.contains(message)).distinct().toList();
        if (matching.size() != 1) return Optional.empty();
        String line = matching.getFirst();
        int end = line.indexOf(' ');
        if (end < 0) return Optional.empty();
        try {
            return Optional.of(Instant.parse(line.substring(0, end)));
        } catch (java.time.format.DateTimeParseException missingTimestamp) {
            return Optional.empty();
        }
    }

    private static final class FixtureJobLog implements AutoCloseable {
        private final ServerHandle server;
        private final Logger logger;
        private final ConcurrentLinkedQueue<String> lines = new ConcurrentLinkedQueue<>();
        private final AppenderBase<ILoggingEvent> observer = new AppenderBase<>() {
            @Override protected void append(ILoggingEvent event) {
                var line = event.getFormattedMessage();
                if (line.contains(PIPELINE_START) || line.contains(PIPELINE_END) || line.contains("tapstate.srs.log.")) {
                    lines.add(event.getInstant() + " " + line);
                }
            }
        };

        FixtureJobLog(ServerHandle server) {
            this.server = server;
            logger = server instanceof InProcessServer
                    ? (Logger) LoggerFactory.getLogger("com.hazelcast.jet.impl") : null;
            if (logger != null) {
                observer.start();
                logger.addAppender(observer);
            }
        }

        List<String> lines() {
            return server instanceof RealProcessServer process ? tailLines(process.output()) : List.copyOf(lines);
        }

        @Override public void close() {
            if (logger != null) {
                logger.detachAppender(observer);
                observer.stop();
            }
        }
    }

    private static String fixedWidthMarker(String role) {
        return "%-80s".formatted(role);
    }

    record Checkpoint(String token, long epoch, long sequence) { }

    private static Optional<Checkpoint> checkpoint(Document chain) {
        Document checkpoint = chain == null ? null : chain.get("checkpoint", Document.class);
        if (checkpoint == null || !(checkpoint.get("token") instanceof String token) || token.isBlank()
                || !(checkpoint.get("epoch") instanceof Number epoch) || epoch.longValue() < 1L
                || !(chain.get("epoch") instanceof Number active) || active.longValue() != epoch.longValue()
                || !(checkpoint.get("sequence") instanceof Number sequence)) {
            return Optional.empty();
        }
        return Optional.of(new Checkpoint(token, epoch.longValue(), sequence.longValue()));
    }

    private static Document ownerConsumer(StoreDocuments documents, String chain) {
        String id = SrsConsumerId.of(FIRST_PIPELINE, FIRST_SOURCE).value();
        Document consumer = documents.consumerOffset(chain, id);
        Document membership = documents.consumerMembership(chain, id);
        if (consumer == null || membership == null || !FIRST_PIPELINE.equals(membership.getString("pipelineId"))
                || !FIRST_SOURCE.equals(membership.getString("sourceId"))) {
            return null;
        }
        return consumer;
    }

    private static boolean hasInitialCursor(StoreDocuments documents, String chain, PipelineIntentScope scope) {
        String id = SrsConsumerId.of(SECOND_PIPELINE, SECOND_SOURCE).value();
        Document membership = documents.consumerMembership(chain, id);
        Document cursor = documents.consumerOffset(chain, id);
        return hasInitialCursor(membership, cursor, chain, scope);
    }

    private static boolean hasInitialCursor(Document membership, Document cursor, String chain, PipelineIntentScope scope) {
        String id = SrsConsumerId.of(SECOND_PIPELINE, SECOND_SOURCE).value();
        var key = new Document("cacheIncarnation", scope.cacheIncarnation()).append("chain", chain).append("consumer", id);
        if (membership == null || cursor == null || !key.equals(membership.get("_id")) || !key.equals(cursor.get("_id"))
                || !SECOND_PIPELINE.equals(membership.getString("pipelineId"))
                || !SECOND_SOURCE.equals(membership.getString("sourceId"))
                || !Boolean.FALSE.equals(membership.getBoolean("detached"))
                || !Long.valueOf(scope.stateGeneration()).equals(membership.get("stateGeneration"))
                || !Long.valueOf(scope.stateGeneration()).equals(cursor.get("stateGeneration"))
                || !(membership.get("revision") instanceof Long revision) || revision < 1
                || !revision.equals(cursor.get("membershipRevision"))) return false;
        var starts = cursor.getList("ringDoneThrough", Document.class);
        return starts != null && starts.size() == 1 && SECOND_COLLECTION.equals(starts.getFirst().getString("table"))
                && starts.getFirst().get("sequence") instanceof Long sequence && sequence >= -1;
    }

    private static boolean hasOwnedCdcConfirmation(StoreDocuments documents, String chain) {
        Document consumer = ownerConsumer(documents, chain);
        if (consumer == null) return false;
        var tables = consumer.get("progress", Document.class).getList("sinkAckedByTable", Document.class);
        return tables.stream().filter(table -> FIRST_COLLECTION.equals(table.getString("table")))
                .map(table -> table.get("position", Document.class)).anyMatch(confirmed -> confirmed != null
                        && confirmed.get("epoch") instanceof Number epoch && epoch.longValue() > 0L
                        && confirmed.get("sequence") instanceof Number sequence && sequence.longValue() >= 0L
                        && confirmed.get("token") instanceof String token && !token.isBlank());
    }

    private static ControlPlane connected(ServerHandle server, PreparedNativeStore storage, byte[] connector) {
        ControlPlane control = new ControlPlane(server.baseUrl());
        storage.loginAndAwaitBusiness(control);
        control.registerConnector("mongodb", connector);
        return control;
    }

    private static Map<String, String> workspace(
            String sourceId,
            String targetId,
            String pipelineId,
            String collection,
            String readMode,
            String sourceUri,
            String targetUri) {
        Map<String, String> resources = new LinkedHashMap<>();
        resources.put(sourceId + ".tap.yml", sourceYaml(sourceId, collection, sourceUri));
        resources.put(targetId + ".tap.yml", targetYaml(targetId, targetUri));
        resources.put(pipelineId + ".tap.yml",
                pipelineYaml(pipelineId, sourceId, targetId, collection, readMode));
        return resources;
    }

    private static String sourceYaml(String sourceId, String collection, String sourceUri) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: mongodb
                config: { uri: "%s" }
                mode: cdc
                tables: [ %s ]
                """.formatted(sourceId, sourceUri, collection);
    }

    private static String targetYaml(String targetId, String targetUri) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: mongodb
                config: { uri: "%s" }
                """.formatted(targetId, targetUri);
    }

    // Only real CDC inserts can satisfy the newcomer's backlog assertion; snapshot reads are excluded.
    private static String pipelineYaml(
            String pipelineId, String sourceId, String targetId, String collection, String readMode) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: %s
                settings: { read_mode: %s }
                transforms:
                  - { id: all_rows, from: [%s], type: filter, expr: "%s" }
                serve:
                  from: all_rows
                  sync:
                    - source: %s
                """.formatted(pipelineId, sourceId, readMode, collection,
                        pipelineId.equals(SECOND_PIPELINE) ? "op == 'i'" : "true", targetId);
    }

    private static long seed(
            MongoClient source, String database, String collection, String name) {
        var rows = source.getDatabase(database).getCollection(collection);
        rows.drop();
        try (var session = source.startSession()) {
            rows.insertOne(session, row(1, name));
            return Integer.toUnsignedLong(session.getOperationTime().getTime());
        }
    }

    private static void insert(
            MongoClient source, String database, String collection, int id, String name) {
        source.getDatabase(database).getCollection(collection).insertOne(row(id, name));
    }

    private static Document row(int id, String name) {
        return new Document("_id", id).append("oid", id).append("name", name);
    }

    private static List<String> names(
            MongoEndpoints mongo, EndpointAddress target, String collection) {
        return mongo.documents(target, collection).stream()
                .map(document -> document.getString("name"))
                .sorted()
                .toList();
    }

    private static List<String> tailLines(Path tail) {
        try {
            return Files.exists(tail) ? Files.readAllLines(tail) : List.of();
        } catch (java.io.IOException failure) {
            throw new java.io.UncheckedIOException(failure);
        }
    }

    private static void awaitState(
            ControlPlane control, String pipelineId, PipelineState expected) {
        Await.until(pipelineId + " to reach " + expected, TIMEOUT,
                () -> control.state(pipelineId).filter(expected::equals).isPresent(),
                () -> String.valueOf(control.state(pipelineId)));
    }
}
