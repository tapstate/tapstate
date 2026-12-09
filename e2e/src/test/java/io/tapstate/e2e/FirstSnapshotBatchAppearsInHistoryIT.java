package io.tapstate.e2e;

import com.hazelcast.core.Hazelcast;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.MongoRateHistoryStore;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.lifecycle.CdcDeliveryTotals;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.RateSample;
import io.tapstate.runtime.engine.Engine;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.testsupport.DockerGate;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class FirstSnapshotBatchAppearsInHistoryIT {
    private static final String PIPELINE = "startup_history";
    private static final String TABLE = "orders";
    private static final long ROWS = 4;
    private static final Duration SAMPLE_INTERVAL = Duration.ofSeconds(10);
    private static final Duration WAIT = Duration.ofSeconds(90);

    @Test
    void recoveringAHistorySampleFromAClaimConflictAuditsTheCatalogOnce(@TempDir Path directory) throws Exception {
        try (var mongoServer = NetworkedMongo.startWithTestCommands();
                var storage = PreparedNativeStore.createOn(mongoServer);
                var server = InProcessServer.startPrepared(storage);
                var config = MongoConfigurationDomain.openExisting(
                        new MongoConnectionSettings(storage.configurationUri(), null, Duration.ofSeconds(5)));
                var cache = MongoCacheDomain.connect(config.bindings().load().orElseThrow().cache(),
                        Duration.ofSeconds(5), "history-retry-fixture");
                var mongo = MongoClients.create(storage.cacheUri())) {
            var running = RunningPipeline.started(server, directory, storage);
            assertThat(server.stopPublishingObservationsAndAwaitWorkers()).isEqualTo(1);
            server.awaitObservationWorkersIdle();

            var pipeline = running.pipelineId();
            var scope = config.intents().load(pipeline).orElseThrow().scope();
            var claims = cache.workloadClaims(config.bindings().cachePreparation().orElseThrow().businessScope());
            var lease = claims.readPipeline(scope).orElseThrow();
            assertThat(lease.leased()).isTrue();
            var claim = WorkloadClaimFence.from(lease.claim());
            var database = mongo.getDatabase(storage.cacheDatabase());
            var admin = mongo.getDatabase("admin");
            var history = SystemCollections.CACHE_PIPELINE_RATE_HISTORY;
            var claimTable = SystemCollections.CACHE_WORKLOAD_CLAIMS;
            var indexes = new Document("command.listIndexes", history.collectionName());
            var sample = new RateSample(pipeline, Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MILLIS),
                    Map.of("records.out", ROWS), Map.of(), null);
            var row = new Document("pipelineId", pipeline).append("observedAt", Date.from(sample.observedAt()));

            database.runCommand(new Document("profile", 1).append("filter", indexes));
            try {
                var fault = new Document("configureFailPoint", "failCommand")
                        .append("mode", new Document("times", 1))
                        .append("data", new Document("failCommands", List.of("update"))
                                .append("namespace", database.getName() + "." + claimTable.collectionName())
                                .append("errorCode", 112).append("errorLabels", List.of("TransientTransactionError")));
                var armed = admin.runCommand(fault);
                Document cleared;
                try {
                    server.offerInitialLoadSample(scope, claim, sample);
                    server.awaitObservationWorkersIdle();
                } finally {
                    cleared = admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
                }
                assertThat(((Number) cleared.get("count")).longValue())
                        .as("the fenced sample encountered the injected conflict")
                        .isEqualTo(((Number) armed.get("count")).longValue() + 1);
                assertThat(history.on(database).countDocuments(row)).as("the retried sample was retained once").isEqualTo(1);
                assertThat(database.getCollection("system.profile").countDocuments(indexes))
                        .as("a rejected claim attempt must not audit the history catalog")
                        .isEqualTo(1);
            } finally {
                database.runCommand(new Document("profile", 0).append("filter", "unset"));
            }
        }
    }

    @Test
    void stopReleasesActuationAfterARejectedInitialLoadSample(@TempDir Path directory) throws Exception {
        DockerGate.require();
        try (var storage = PreparedNativeStore.create(); var server = InProcessServer.startPrepared(storage);
                var config = MongoConfigurationDomain.openExisting(
                        new MongoConnectionSettings(storage.configurationUri(), null, Duration.ofSeconds(5)));
                var cache = MongoCacheDomain.connect(config.bindings().load().orElseThrow().cache(),
                        Duration.ofSeconds(5), "stop-history-fixture")) {
            var running = RunningPipeline.started(server, directory, storage);
            String pipeline = running.pipelineId();
            var control = running.control();
            assertThat(server.stopPublishingObservations()).isEqualTo(1);
            server.awaitObservationWorkersIdle();

            var scope = config.intents().load(pipeline).orElseThrow().scope();
            var claims = cache.workloadClaims(config.bindings().cachePreparation().orElseThrow().businessScope());
            var runningClaim = claims.readPipeline(scope).orElseThrow();
            assertThat(runningClaim.leased()).isTrue();
            var claim = WorkloadClaimFence.from(runningClaim.claim());
            var checkingSample = new CountDownLatch(1);
            var rejectSample = new CountDownLatch(1);
            server.rejectInitialLoadSample(scope, claim, () -> {
                checkingSample.countDown();
                try {
                    assertThat(rejectSample.await(20, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(interrupted);
                }
            });
            try {
                assertThat(checkingSample.await(5, TimeUnit.SECONDS)).isTrue();
                control.stop(pipeline, false);
                Await.until("Stop to publish while initial-load history is held", Duration.ofSeconds(15), () -> {
                    assertThat(server.publishObservationsOnce()).isEqualTo(1);
                    server.awaitStopWorkerIdle(pipeline);
                    return control.state(pipeline).filter(PipelineState.STOPPED::equals).isPresent();
                }, () -> control.logs(pipeline));
                assertThat(claims.read(claim.key()).orElseThrow().leased()).isTrue();
            } finally {
                rejectSample.countDown();
            }
            server.awaitObservationWorkersIdle();

            // The next eligible pass can release directly from the original terminal publication.
            Await.until("the Stop claim to release before a full terminal recheck", Duration.ofSeconds(8), () -> {
                assertThat(server.publishObservationsOnce()).isEqualTo(1);
                server.awaitStopWorkerIdle(pipeline);
                return !claims.read(claim.key()).orElseThrow().leased();
            }, () -> "claim=" + claims.read(claim.key()));
        }
    }

    @Test
    void theFirstConfirmedSnapshotBatchAppearsWhenTheFirstPositiveSampleIsStopped(@TempDir Path directory) throws Exception {
        DockerGate.require();
        Path source = Files.createDirectory(directory.resolve("source"));
        Path target = Files.createDirectory(directory.resolve("target"));
        Path hold = Files.createDirectory(directory.resolve("hold")).resolve("read-" + TABLE);
        Files.createFile(hold);
        Files.createFile(hold.resolveSibling("read-still_loading"));
        var existingMembers = Hazelcast.getAllHazelcastInstances();
        // Two intervals cover acknowledgement, Stop and the final write without crossing a history gap.
        var interval = Duration.ofMinutes(2);

        try (var endpoints = new FileEndpoints(); var storage = PreparedNativeStore.create("e2e", "e2e-password");
                var mongo = MongoClients.create(storage.cacheUri());
                var server = InProcessServer.startPrepared(storage, List.of(
                        "--tapstate.metrics.history.sample-interval=" + interval.toSeconds() + "s"));
                var client = HttpClient.newHttpClient()) {
            endpoints.seed(EndpointAddress.uri(source.toString()), TABLE, SeedRows.generated(ROWS));
            endpoints.seed(EndpointAddress.uri(source.toString()), "still_loading", SeedRows.generated(1));
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            configure(control, directory, source, target, hold.getParent(), List.of(TABLE, "still_loading"), null);
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            var history = SystemCollections.CACHE_PIPELINE_RATE_HISTORY.on(mongo.getDatabase(storage.cacheDatabase()));
            var filter = new Document("pipelineId", PIPELINE);
            var zeroFilter = new Document(filter).append("startupEvidence.zeroAt", new Document("$exists", true))
                    .append("countingSince", new Document("$exists", false));
            // A pre-execution observation can consume the first sampling slot.
            Await.answered("the retained zero before the held snapshot", interval.plus(WAIT),
                    () -> Optional.ofNullable(history.find(zeroFilter).first()));
            assertThat(server.stopPublishingObservations()).isEqualTo(1);
            server.awaitObservationWorkersIdle();
            // An identity-only observation may be newer than the verified zero.
            var previous = history.find(zeroFilter).sort(new Document("observedAt", -1)).first();
            assertThat(previous).as("the verified zero retained before Stop").isNotNull();
            var counters = previous.get("counters", Document.class);
            assertThat(counters.getLong("records.out")).isZero();
            assertThat(counters.getLong("bytes.out")).isZero();
            assertThat(previous.get("startupEvidence", Document.class)).isNotNull();

            Files.delete(hold);
            var member = Hazelcast.getAllHazelcastInstances().stream()
                    .filter(candidate -> !existingMembers.contains(candidate) && candidate.getJet().getJob(PIPELINE) != null)
                    .findFirst().orElseThrow();
            var engine = new Engine(member);
            var confirmed = Await.answered("the native target acknowledgement without a new history sample", WAIT,
                    () -> engine.captureRun(PIPELINE).flatMap(Engine.Run::metrics).map(Engine.RunMetrics::delivered)
                            .filter(delivered -> delivered.rowsByTableAndOp().values().stream()
                                    .flatMap(table -> table.values().stream()).mapToLong(Long::longValue).sum() == ROWS)
                            .filter(delivered -> delivered.bytesByTable().values().stream().anyMatch(bytes -> bytes > 0)));
            assertThat(endpoints.count(EndpointAddress.uri(target.toString()), TABLE)).isEqualTo(ROWS);
            assertThat(endpoints.count(EndpointAddress.uri(target.toString()), "still_loading")).isZero();
            var positive = new Document(filter).append("countingSince", new Document("$exists", true));
            assertThat(history.countDocuments(positive)).isZero();

            control.stop(PIPELINE, false);
            Await.until("STOPPED is published", WAIT, () -> {
                assertThat(server.publishObservationsOnce()).isEqualTo(1);
                return control.state(PIPELINE).filter(PipelineState.STOPPED::equals).isPresent();
            }, () -> control.logs(PIPELINE));
            server.awaitObservationWorkersIdle();
            var stopped = history.find(positive).first();
            assertThat(stopped).as("the STOPPED history sample holds the first confirmed batch").isNotNull();
            assertThat(stopped.get("startupEvidence", Document.class)).isEqualTo(previous.get("startupEvidence", Document.class));
            var from = previous.getDate("observedAt").toInstant();
            var end = stopped.getDate("observedAt").toInstant();
            assertThat(Duration.between(from, end)).isLessThan(interval.multipliedBy(2));
            long bytes = confirmed.bytesByTable().values().stream().mapToLong(Long::longValue).sum();
            for (String resolution : List.of("raw", "PT5M")) {
                var response = history(client, server.baseUrl(), control.credential(), from, end.plusMillis(1), resolution);
                assertThat((List<?>) response.get("gaps")).isEmpty();
                assertThat(points(response)).noneMatch(point -> point.containsKey("cdcDelivery"));
                assertRates(points(response), resolution, "recordsOut", BigDecimal.valueOf(ROWS));
                assertRates(points(response), resolution, "bytesOut", BigDecimal.valueOf(bytes));
            }

            assertStartupProofRequired(client, server.baseUrl(), control.credential(), history, previous, from, end);
            assertRetainedCounterHistory(client, server.baseUrl(), control.credential(), history, filter, stopped, from);
        }
    }

    private static void assertStartupProofRequired(HttpClient client, URI base, String token,
            MongoCollection<Document> history, Document previous, Instant from, Instant end) throws Exception {
        var previousId = new Document("_id", previous.get("_id"));
        var otherExecution = new Document(previous.get("startupEvidence", Document.class));
        otherExecution.append("executionId", otherExecution.getLong("executionId") ^ 1L);
        for (var update : List.of(new Document("$unset", new Document("startupEvidence", 1)),
                new Document("$set", new Document("startupEvidence", otherExecution)))) {
            assertThat(history.updateOne(previousId, update).getModifiedCount()).isEqualTo(1);
            for (String resolution : List.of("raw", "PT5M")) {
                var response = history(client, base, token, from, end.plusMillis(1), resolution);
                assertThat((List<?>) response.get("gaps")).isEmpty();
                assertThat(((List<?>) response.get("segments")).stream().map(Map.class::cast)
                        .map(segment -> segment.get("startReason")))
                        .as("%s segment reasons without matching startup evidence", resolution)
                        .containsExactly("WINDOW_START");
                // RAW can also return the measured idle interval that ends at the selected baseline.
                var startupPoints = points(response).stream()
                        .filter(point -> Instant.parse(point.get("intervalEnd").toString()).isAfter(from)).toList();
                assertThat(startupPoints).isNotEmpty().allSatisfy(point -> {
                    assertThat(point.get("recordsOut")).as("%s records rate without matching proof", resolution).isNull();
                    assertThat(point.get("bytesOut")).as("%s bytes rate without matching proof", resolution).isNull();
                });
            }
        }
    }

    private static void assertRetainedCounterHistory(HttpClient client, URI base, String token,
            MongoCollection<Document> history, Document filter, Document stopped, Instant from) throws Exception {
        // Replay retained samples in the same pipeline scope, before the live startup observations.
        Instant replayBucket = Instant.ofEpochSecond(Math.floorDiv(from.getEpochSecond(), 300) * 300 - 600);
        // The verified reset interval straddles the next five-minute bucket boundary.
        Instant replay = replayBucket.plusSeconds(195);
        Instant resumed = replay.plusSeconds(120);
        var scope = stopped.get("scope", Document.class);
        history.insertMany(List.of(
                new RateSample(PIPELINE, replay, Map.of("records.out", 100L, "bytes.out", 1_000L), Map.of(), replay),
                new RateSample(PIPELINE, replay.plusSeconds(60), Map.of("recordCount", 0L), Map.of(), null),
                new RateSample(PIPELINE, resumed, Map.of("records.out", 10L, "bytes.out", 100L), Map.of(), resumed),
                new RateSample(PIPELINE, resumed.plusSeconds(60),
                        Map.of("records.out", 20L, "bytes.out", 200L), Map.of(), resumed))
                .stream().map(sample -> MongoRateHistoryStore.toDocument(sample).append("scope", scope)).toList());
        for (String resolution : List.of("raw", "PT5M")) {
            var response = history(client, base, token, replay, resumed.plusSeconds(61), resolution);
            assertThat((List<?>) response.get("gaps")).isEmpty();
            assertThat(((List<?>) response.get("segments")).stream().map(Map.class::cast)
                    .map(segment -> segment.get("startReason")))
                    .as("%s segment reasons after the counter restarts", resolution)
                    .containsExactly("WINDOW_START", "COUNTER_RESET");
            assertRates(points(response), resolution, "recordsOut", BigDecimal.TEN);
            assertRates(points(response), resolution, "bytesOut", BigDecimal.valueOf(100));
        }

        Instant restartOrigin = resumed.minusSeconds(30);
        var restartIdentity = new Document("jobId", 1L).append("executionId", 2L);
        assertThat(history.updateOne(new Document(filter).append("observedAt", Date.from(replay.plusSeconds(60))),
                new Document("$set", new Document("startupEvidence", restartIdentity))).getModifiedCount()).isOne();
        var restartEvidence = new Document(restartIdentity).append("zeroAt", Date.from(restartOrigin));
        assertThat(history.updateOne(new Document(filter).append("observedAt", Date.from(resumed)),
                new Document("$set", new Document("startupEvidence", restartEvidence))).getModifiedCount()).isOne();
        for (String resolution : List.of("raw", "PT5M")) {
            var response = history(client, base, token, replay, resumed.plusSeconds(61), resolution);
            assertThat((List<?>) response.get("gaps")).isEmpty();
            var segments = ((List<?>) response.get("segments")).stream().map(Map.class::cast).toList();
            assertThat(segments).extracting(segment -> segment.get("startReason"))
                    .containsExactly("WINDOW_START", "COUNTER_RESET");
            assertRates(points(response), resolution, "recordsOut", BigDecimal.valueOf(20));
            assertRates(points(response), resolution, "bytesOut", BigDecimal.valueOf(200));
            assertThat(Instant.parse(segments.getLast().get("intervalStart").toString())).isEqualTo(restartOrigin);
        }
        assertHistoryPaginationSurvivesAgedOutStart(client, base, token, history, filter, replay, resumed);
        assertFirstMeasuredStartupInterval(client, base, token, history, scope, stopped, replayBucket);
    }

    private static void assertHistoryPaginationSurvivesAgedOutStart(HttpClient client, URI base, String token,
            MongoCollection<Document> history, Document filter, Instant replay, Instant resumed) throws Exception {
        String aggregatePath = historyPath(replay, resumed.plusSeconds(61), "PT5M");
        var expectedPoints = points(get(client, base, token, aggregatePath));
        assertThat(expectedPoints).hasSize(4);
        var pagedPoints = new ArrayList<Map<?, ?>>();
        var pageReasons = new ArrayList<Object>();
        String aggregateCursor = null;
        String cursorBeforeReset = null;
        for (int page = 0; page < expectedPoints.size(); page++) {
            var response = get(client, base, token, aggregatePath + "&limit=1"
                    + (aggregateCursor == null ? "" : "&cursor=" + aggregateCursor));
            pagedPoints.addAll(points(response));
            ((List<?>) response.get("segments")).forEach(segment ->
                    pageReasons.add(((Map<?, ?>) segment).get("startReason")));
            aggregateCursor = (String) response.get("nextCursor");
            if (page == 1) cursorBeforeReset = aggregateCursor;
        }
        assertThat(aggregateCursor).isNull();
        assertThat(pagedPoints).containsExactlyElementsOf(expectedPoints);
        assertThat(pageReasons).containsExactly("WINDOW_START", "CONTINUATION", "COUNTER_RESET", "CONTINUATION");

        String rawPath = historyPath(replay, resumed.plusSeconds(61), "raw") + "&limit=2";
        var firstPage = get(client, base, token, rawPath);
        String cursor = (String) firstPage.get("nextCursor");
        assertThat(cursor).isNotBlank();
        // Age out the previous known start while retaining the exact page boundary.
        assertThat(history.deleteOne(new Document(filter).append("observedAt", Date.from(replay)))
                .getDeletedCount()).isOne();
        var continued = get(client, base, token, rawPath + "&cursor=" + cursor);
        assertThat(((List<?>) continued.get("segments")).stream().map(Map.class::cast)
                .map(segment -> segment.get("startReason")))
                .containsExactly("COUNTER_RESET");
        assertThat(cursorBeforeReset).isNotBlank();
        var aggregateContinued = get(client, base, token, aggregatePath
                + "&limit=1&cursor=" + cursorBeforeReset);
        assertThat(points(aggregateContinued)).isEqualTo(List.of(expectedPoints.get(2)));
        assertThat(((List<?>) aggregateContinued.get("segments")).stream().map(Map.class::cast)
                .map(segment -> segment.get("startReason")))
                .as("aggregate segment after the earlier known sample has aged out")
                .containsExactly("COUNTER_RESET");
    }

    private static void assertFirstMeasuredStartupInterval(HttpClient client, URI base, String token,
            MongoCollection<Document> history, Document scope, Document stopped, Instant replayBucket) throws Exception {
        Instant unmeasuredAt = replayBucket.minusSeconds(600);
        Instant origin = unmeasuredAt.plusSeconds(60);
        Instant confirmedAt = origin.plusSeconds(60);
        var pendingEvidence = new Document(stopped.get("startupEvidence", Document.class));
        pendingEvidence.remove("zeroAt");
        var confirmedEvidence = new Document(pendingEvidence).append("zeroAt", Date.from(origin));
        history.insertMany(List.of(
                MongoRateHistoryStore.toDocument(
                        new RateSample(PIPELINE, unmeasuredAt, Map.of("recordCount", 0L), Map.of(), null))
                        .append("scope", scope),
                MongoRateHistoryStore.toDocument(
                        new RateSample(PIPELINE, origin, Map.of("recordCount", 0L), Map.of(), null))
                        .append("scope", scope).append("startupEvidence", pendingEvidence),
                MongoRateHistoryStore.toDocument(
                        new RateSample(PIPELINE, confirmedAt, Map.of("records.out", 60L, "bytes.out", 600L),
                                Map.of(), origin))
                        .append("scope", scope).append("startupEvidence", confirmedEvidence)));
        for (String resolution : List.of("raw", "PT5M")) {
            var response = history(client, base, token, unmeasuredAt,
                    confirmedAt.plusSeconds(1), resolution);
            var startupPoints = points(response);
            assertThat(startupPoints.stream().filter(point -> point.containsKey("recordsOut")).toList())
                    .as("%s measured startup interval", resolution)
                    .singleElement().satisfies(point -> {
                        assertThat(Instant.parse(point.get("intervalStart").toString())).isEqualTo(origin);
                        assertThat(Instant.parse(point.get("intervalEnd").toString())).isEqualTo(confirmedAt);
                        assertThat(number(((Map<?, ?>) point.get("recordsOut")).get("averageRate")))
                                .isEqualByComparingTo("1");
                    });
            assertThat(startupPoints.getFirst().get("recordsOut")).isNull();
            assertThat(startupPoints.getFirst().get("bytesOut")).isNull();
        }
        assertFirstBatchAfterRetainedZero(client, base, token, history, scope,
                replayBucket.minusSeconds(1_200));
    }

    private static void assertFirstBatchAfterRetainedZero(HttpClient client, URI base, String token,
            MongoCollection<Document> history, Document scope, Instant first) throws Exception {
        Instant observedZero = first.plusSeconds(120);
        Instant confirmed = first.plusSeconds(180);
        Instant flat = first.plusSeconds(240);
        var pending = new Document("jobId", 1L).append("executionId", 2L);
        var verified = new Document(pending).append("zeroAt", Date.from(first.plusSeconds(90)));
        var totals = Map.of("records.out", 60L, "bytes.out", 600L);
        history.insertMany(List.of(
                MongoRateHistoryStore.toDocument(new RateSample(PIPELINE, first,
                        Map.of("records.out", 100L, "bytes.out", 1_000L), Map.of(), first)),
                MongoRateHistoryStore.toDocument(new RateSample(PIPELINE, first.plusSeconds(60),
                        Map.of("recordCount", 0L), Map.of(), null)).append("startupEvidence", pending),
                MongoRateHistoryStore.toDocument(new RateSample(PIPELINE, observedZero,
                        Map.of("records.out", 0L, "bytes.out", 0L), Map.of(), null)).append("startupEvidence", verified),
                MongoRateHistoryStore.toDocument(new RateSample(PIPELINE, observedZero.plusMillis(10),
                        Map.of("recordCount", 0L), Map.of(), null)).append("startupEvidence", pending),
                MongoRateHistoryStore.toDocument(new RateSample(PIPELINE, confirmed, totals, Map.of(), confirmed))
                        .append("startupEvidence", verified),
                MongoRateHistoryStore.toDocument(new RateSample(PIPELINE, flat, totals, Map.of(), confirmed))
                        .append("startupEvidence", verified))
                .stream().map(document -> document.append("scope", scope)).toList());

        for (String resolution : List.of("raw", "PT5M")) {
            var response = history(client, base, token, first, flat.plusSeconds(1), resolution);
            assertThat((List<?>) response.get("gaps")).isEmpty();
            var segments = ((List<?>) response.get("segments")).stream().map(Map.class::cast).toList();
            assertThat(segments).extracting(segment -> segment.get("startReason"))
                    .containsExactly("WINDOW_START", "COUNTER_RESET");
            assertRates(points(response), resolution, "recordsOut", BigDecimal.valueOf(60));
            assertRates(points(response), resolution, "bytesOut", BigDecimal.valueOf(600));
            assertThat(Instant.parse(segments.getLast().get("intervalStart").toString())).isEqualTo(observedZero);
        }
    }

    @Test
    void theFirstConfirmedSnapshotBatchIsMeasuredAtBothResolutions(@TempDir Path directory) throws Exception {
        DockerGate.require();
        Path source = Files.createDirectory(directory.resolve("source"));
        Path target = Files.createDirectory(directory.resolve("target"));
        Path hold = Files.createDirectory(directory.resolve("hold")).resolve("read-" + TABLE);
        Files.createFile(hold);
        var endpoints = new FileEndpoints();
        endpoints.seed(EndpointAddress.uri(source.toString()), TABLE, SeedRows.generated(ROWS));

        try (var storage = PreparedNativeStore.create("e2e", "e2e-password");
                var mongo = MongoClients.create(storage.cacheUri());
                var server = InProcessServer.startPrepared(storage, List.of(
                        "--tapstate.metrics.history.sample-interval=" + SAMPLE_INTERVAL.toSeconds() + "s"))) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            configure(control, directory, source, target, hold.getParent(), List.of(TABLE), null);
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            var history = SystemCollections.CACHE_PIPELINE_RATE_HISTORY.on(mongo.getDatabase(storage.cacheDatabase()));
            var filter = new Document("pipelineId", PIPELINE);
            var baseline = Await.answered("two retained zero observations while the snapshot is held", WAIT, () -> {
                var samples = history.find(new Document(filter).append("startupEvidence.zeroAt", new Document("$exists", true))
                        .append("countingSince", new Document("$exists", false)))
                        .sort(new Document("observedAt", 1)).limit(2).into(new ArrayList<>());
                return samples.size() == 2 && samples.stream().allMatch(sample -> {
                    var counters = sample.get("counters", Document.class);
                    return Long.valueOf(0).equals(counters.getLong("records.out"))
                            && Long.valueOf(0).equals(counters.getLong("bytes.out"));
                }) ? Optional.of(samples) : Optional.empty();
            });
            assertThat(endpoints.count(EndpointAddress.uri(target.toString()), TABLE)).isZero();
            Instant idleFrom = baseline.getFirst().getDate("observedAt").toInstant();
            Instant idleTo = baseline.getLast().getDate("observedAt").toInstant().plusMillis(1);
            try (var client = HttpClient.newHttpClient()) {
                for (String resolution : List.of("raw", "PT5M")) {
                    var idle = history(client, server.baseUrl(), control.credential(), idleFrom, idleTo, resolution);
                    assertThat((List<?>) idle.get("gaps")).isEmpty();
                    var idlePoints = points(idle);
                    assertThat(idlePoints).noneMatch(point -> point.containsKey("cdcDelivery"));
                    for (String key : List.of("recordsOut", "bytesOut")) {
                        var zeroRates = idlePoints.stream().map(point -> point.get(key)).filter(Map.class::isInstance)
                                .map(rate -> (Map<?, ?>) rate).toList();
                        assertThat(zeroRates).as("%s held snapshot %s", resolution, key).isNotEmpty().allSatisfy(rate -> {
                            assertThat(number(rate.get("delta"))).isZero();
                            assertThat(number(rate.get("averageRate"))).isZero();
                        });
                    }
                    var empty = history(client, server.baseUrl(), control.credential(), idleFrom.minusSeconds(3600),
                            idleFrom.minusSeconds(1800), resolution);
                    assertThat(empty.get("status")).isEqualTo("NO_RETAINED_SAMPLES");
                    assertThat(points(empty)).isEmpty();
                }
            }
            Files.delete(hold);

            var first = new AtomicReference<Document>();
            Await.until("the first retained target acknowledgement", WAIT, () -> {
                first.set(history.find(new Document(filter).append("countingSince", new Document("$exists", true)))
                        .sort(new Document("observedAt", 1)).first());
                return first.get() != null;
            }, () -> control.logs(PIPELINE));
            var confirmed = first.get();
            var previous = history.find(new Document(filter).append("observedAt", new Document("$lt", confirmed.getDate("observedAt"))))
                    .sort(new Document("observedAt", -1)).first();
            assertThat(previous).isNotNull();
            var before = previous.get("startupEvidence", Document.class);
            var after = confirmed.get("startupEvidence", Document.class);
            assertThat(before).isNotNull().isEqualTo(after);
            Instant from = previous.getDate("observedAt").toInstant();
            Instant observedAt = confirmed.getDate("observedAt").toInstant();
            assertThat(Duration.between(from, observedAt)).isLessThan(SAMPLE_INTERVAL.multipliedBy(2));
            assertThat(endpoints.count(EndpointAddress.uri(target.toString()), TABLE)).isEqualTo(ROWS);

            try (var client = HttpClient.newHttpClient()) {
                var metrics = Await.answered("the latest metrics include the same confirmed rows", WAIT, () -> {
                    var reading = (Map<?, ?>) JsonReader.parse(control.metricsJson(PIPELINE));
                    var totals = (Map<?, ?>) reading.get("metrics");
                    return totals != null && totals.get("records.out") instanceof Number out && out.longValue() == ROWS
                            && totals.get("bytes.out") instanceof Number ? Optional.of(totals) : Optional.empty();
                });
                BigDecimal records = number(metrics.get("records.out"));
                BigDecimal bytes = number(metrics.get("bytes.out"));
                assertThat(records).isEqualByComparingTo(BigDecimal.valueOf(ROWS));
                assertThat(bytes).isPositive();
                for (String resolution : List.of("raw", "PT5M")) {
                    var response = history(client, server.baseUrl(), control.credential(), from,
                            observedAt.plusMillis(1), resolution);
                    assertThat((List<?>) response.get("gaps")).isEmpty();
                    var points = points(response);
                    assertThat(points).noneMatch(point -> point.containsKey("cdcDelivery"));
                    assertRates(points, resolution, "recordsOut", records);
                    assertRates(points, resolution, "bytesOut", bytes);
                }
                assertThat(history.updateOne(new Document("_id", baseline.getFirst().get("_id")),
                        new Document("$set", new Document("startupEvidence", "unreadable"))).getModifiedCount()).isEqualTo(1);
                for (String resolution : List.of("raw", "PT5M")) {
                    var failure = getResponse(client, server.baseUrl(), control.credential(), historyPath(idleFrom, idleTo, resolution));
                    assertThat(failure.statusCode()).isEqualTo(500);
                    assertThat(failure.body()).contains(IoError.DOCUMENT_UNREADABLE.code());
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void overlappingSnapshotsReportOneCompletionBetweenCdcSamples(boolean srs, @TempDir Path directory) throws Exception {
        DockerGate.require();
        var source = Files.createDirectory(directory.resolve("source"));
        var betaSource = srs ? source : Files.createDirectory(directory.resolve("beta-source"));
        var target = Files.createDirectory(directory.resolve("target"));
        var hold = new Holds(directory.resolve("hold"));
        hold.read("beta");
        FileEndpoints.replaceTable(source.resolve("alpha.csv"), "id,seq\n10,1\n");
        FileEndpoints.replaceTable(betaSource.resolve("beta.csv"), "id,seq\n20,1\n");
        var input = EndpointAddress.uri(source.toString());
        var output = EndpointAddress.uri(target.toString());

        try (var endpoints = new FileEndpoints(); var storage = PreparedNativeStore.create();
                var mongo = MongoClients.create(storage.cacheUri()); var http = HttpClient.newHttpClient();
                var server = InProcessServer.startPrepared(storage, List.of(
                        "--tapstate.metrics.history.sample-interval=" + SAMPLE_INTERVAL.toSeconds() + "s"))) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            if (srs) {
                configure(control, directory, source, target, hold.directory(), List.of("alpha", "beta"), true);
            } else {
                configureIndependentSources(control, directory, source, betaSource, target, hold.directory());
            }
            Instant started = Instant.now();
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            Await.until("alpha lands with beta's snapshot still held", WAIT,
                    () -> endpoints.count(output, "alpha") == 1 && hold.holderOfRead("beta").isPresent(),
                    () -> control.logs(PIPELINE));
            endpoints.insert(input, "alpha", List.of(Map.of("id", 11L, "seq", 2L)));
            var history = SystemCollections.CACHE_PIPELINE_RATE_HISTORY.on(mongo.getDatabase(storage.cacheDatabase()));
            Await.until("the first CDC row lands while beta is held", SAMPLE_INTERVAL.multipliedBy(2),
                    () -> endpoints.count(output, "alpha") == 2, () -> control.logs(PIPELINE));
            var previous = Await.answered("a regular history sample includes the first CDC row while beta is held",
                    SAMPLE_INTERVAL.multipliedBy(2), () -> outputSample(history, 2));
            assertThat(endpoints.count(output, "beta")).isZero();
            assertThat(counters(previous).getLong(CdcDeliveryTotals.COUNT_METRIC)).isEqualTo(1L);

            hold.releaseRead("beta");
            var completion = Await.answered("one early output sample covers both initial tables", SAMPLE_INTERVAL,
                    () -> outputSample(history, 3));
            assertThat(endpoints.count(output, "beta")).isOne();
            assertThat(completion.getDate("observedAt").toInstant())
                    .isBefore(previous.getDate("observedAt").toInstant().plus(SAMPLE_INTERVAL));
            assertThat(completion.getDate("countingSince")).isEqualTo(previous.getDate("countingSince"));
            assertThat(counters(completion).getLong(CdcDeliveryTotals.COUNT_METRIC)).isEqualTo(1L);
            assertThat(counters(completion).getLong(CdcDeliveryTotals.TOTAL_MILLIS_METRIC))
                    .isEqualTo(counters(previous).getLong(CdcDeliveryTotals.TOTAL_MILLIS_METRIC));

            endpoints.insert(input, "alpha", List.of(Map.of("id", 12L, "seq", 3L)));
            var later = Await.answered("a subsequent regular sample includes both CDC rows", WAIT,
                    () -> outputSample(history, 4));
            assertThat(endpoints.count(output, "alpha")).isEqualTo(3);
            assertThat(counters(later).getLong(CdcDeliveryTotals.COUNT_METRIC)).isEqualTo(2L);
            for (String resolution : List.of("raw", "PT5M")) {
                var to = Instant.now();
                var response = history(http, server.baseUrl(), control.credential(), started, to, resolution);
                try {
                    var points = points(response);
                    assertRates(points, resolution, "recordsOut", BigDecimal.valueOf(4));
                    var latency = points.stream().map(point -> point.get("cdcDelivery")).filter(Map.class::isInstance)
                            .map(reading -> (Map<?, ?>) reading).toList();
                    assertThat(latency.stream().mapToLong(value -> number(value.get("sampleCount")).longValueExact()).sum())
                            .as("%s measured CDC deliveries", resolution).isEqualTo(2L);
                    var totalMillis = latency.stream().map(value -> number(value.get("sampleCount"))
                            .multiply(number(value.get("averageMillis")))).reduce(BigDecimal.ZERO, BigDecimal::add);
                    assertThat(totalMillis).isEqualByComparingTo(
                            BigDecimal.valueOf(counters(later).getLong(CdcDeliveryTotals.TOTAL_MILLIS_METRIC)));
                } catch (AssertionError failure) {
                    var samples = history.find(new Document("pipelineId", PIPELINE))
                            .projection(new Document("observedAt", 1).append("countingSince", 1)
                                    .append("counters", 1).append("startupEvidence", 1))
                            .sort(new Document("observedAt", 1)).into(new ArrayList<>());
                    throw new AssertionError("History window [" + started + ", " + to + ") samples " + samples
                            + ", segments " + response.get("segments") + ", gaps " + response.get("gaps"), failure);
                }
            }
            var beforeNextRegular = new Document("pipelineId", PIPELINE).append("observedAt", new Document("$gt",
                    previous.getDate("observedAt")).append("$lt", Date.from(previous.getDate("observedAt").toInstant().plus(SAMPLE_INTERVAL))));
            assertThat(history.countDocuments(beforeNextRegular)).as("one Pipeline completion write for both tables").isOne();
        }
    }

    private static Optional<Document> outputSample(MongoCollection<Document> history, long count) {
        return history.find(new Document("pipelineId", PIPELINE)).sort(new Document("observedAt", 1))
                .into(new ArrayList<>()).stream().filter(sample -> Long.valueOf(count).equals(counters(sample).getLong("records.out")))
                .findFirst();
    }

    private static Document counters(Document sample) {
        return sample.get("counters", Document.class);
    }

    private static void configureIndependentSources(ControlPlane control, Path directory, Path alpha, Path beta,
            Path target, Path hold) throws Exception {
        control.registerConnector(E2eConnectorJar.CONNECTOR_ID, Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
        var sourceIds = List.of("alpha_source", "beta_source");
        var pipeline = Workspaces.pipelineYaml(PIPELINE,
                sourceIds.stream().map(id -> "{ id: " + id + ", srs: false }").toList(),
                "startup_target", List.of("alpha", "beta"));
        control.apply(Map.of(
                "alpha.tap.yml", Workspaces.cdcSourceYaml("alpha_source", alpha, List.of("alpha"),
                        Map.of("start_after_existing_rows", "true")),
                "beta.tap.yml", Workspaces.cdcSourceYaml("beta_source", beta, List.of("beta"),
                        Map.of("hold", hold.toString(), "start_after_existing_rows", "true")),
                "target.tap.yml", Workspaces.targetYaml("startup_target", target),
                "pipeline.tap.yml", pipeline));
        control.discoverSchema("alpha_source", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", alpha.toString()));
        control.discoverSchema("beta_source", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", beta.toString()));
    }

    private static void configure(ControlPlane control, Path directory, Path source, Path target, Path hold,
            List<String> tables, Boolean srs) throws Exception {
        control.registerConnector(E2eConnectorJar.CONNECTOR_ID, Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
        control.discoverSchema("startup_source", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
        String pipeline = Workspaces.pipelineYaml(PIPELINE, "startup_source", "startup_target", tables);
        if (srs != null) pipeline = pipeline.replace("source: startup_source", "source: [{ id: startup_source, srs: " + srs + " }]");
        control.apply(Map.of(
                "source.tap.yml", Workspaces.cdcSourceYaml("startup_source", source, tables,
                        Map.of("hold", hold.toString(), "start_after_existing_rows", "true")),
                "target.tap.yml", Workspaces.targetYaml("startup_target", target),
                "pipeline.tap.yml", pipeline));
    }

    private static Map<?, ?> history(HttpClient client, URI base, String token, Instant from, Instant to,
            String resolution) throws Exception {
        return get(client, base, token, historyPath(from, to, resolution));
    }

    private static String historyPath(Instant from, Instant to, String resolution) {
        return "/api/pipelines/" + PIPELINE + "/metrics/history?resolution=" + resolution
                + "&from=" + URLEncoder.encode(from.toString(), StandardCharsets.UTF_8)
                + "&to=" + URLEncoder.encode(to.toString(), StandardCharsets.UTF_8);
    }

    private static Map<?, ?> get(HttpClient client, URI base, String token, String path) throws Exception {
        var response = getResponse(client, base, token, path);
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        return (Map<?, ?>) JsonReader.parse(response.body());
    }

    private static HttpResponse<String> getResponse(HttpClient client, URI base, String token, String path) throws Exception {
        var request = HttpRequest.newBuilder(base.resolve(path)).header("Authorization", "Bearer " + token)
                .timeout(Duration.ofSeconds(20)).GET().build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static List<? extends Map<?, ?>> points(Map<?, ?> response) {
        return ((List<?>) response.get("segments")).stream()
                .map(item -> (List<?>) ((Map<?, ?>) item).get("points"))
                .flatMap(List::stream).map(item -> (Map<?, ?>) item).toList();
    }

    private static void assertRates(List<? extends Map<?, ?>> points, String resolution, String key, BigDecimal expected) {
        var rates = points.stream().map(point -> point.get(key)).filter(Map.class::isInstance)
                .map(rate -> (Map<?, ?>) rate).toList();
        assertThat(rates.stream().map(rate -> number(rate.get("delta"))).reduce(BigDecimal.ZERO, BigDecimal::add))
                .as("%s %s delta", resolution, key).isEqualByComparingTo(expected);
        assertThat(rates).as("%s %s throughput", resolution, key).anySatisfy(rate -> {
            assertThat(number(rate.get("averageRate"))).isPositive();
            assertThat(number(rate.get("maxRate"))).isPositive();
        });
    }

    private static BigDecimal number(Object value) {
        assertThat(value).isInstanceOf(Number.class);
        return new BigDecimal(value.toString());
    }
}
