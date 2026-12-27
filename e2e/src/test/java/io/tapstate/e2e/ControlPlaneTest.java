package io.tapstate.e2e;

import com.sun.net.httpserver.HttpServer;
import io.tapstate.control.core.ClusterError;
import io.tapstate.control.core.MonitorError;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.lifecycle.LifecycleError;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.spi.store.IoError;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeout;

/**
 * What the harness is allowed to read into a status answer.
 *
 * <p>"This pipeline has published no observation yet" is the one refusal a wait must sit through; every
 * other refusal has to stay loud. The whole of the wait model rests on telling those apart, so the rule is
 * pinned here directly rather than only through a live server - the answers that must not be confused are
 * the ones a running product is least willing to produce on demand.
 */
class ControlPlaneTest {

    private static final String PIPELINE = "mongo2mongo";

    @Test
    void allSelectedTablesMustReachTheSampleBeforeTheirReadCountsAreUsed() throws Exception {
        try (SnapshotMetrics fixture = new SnapshotMetrics(List.of(
                Map.of(), Map.of("alpha", 2L), Map.of("alpha", 2L, "beta", 3L)))) {
            assertThat(fixture.control.awaitSnapshotRowsRead(
                    PIPELINE, Set.of("alpha", "beta"), Duration.ofSeconds(2)))
                    .containsEntry("alpha", 2L).containsEntry("beta", 3L);
            assertThat(fixture.reads.get()).as("both earlier incomplete observations were read").isEqualTo(3);
        }
    }

    @Test
    void aPermanentlyMissingSelectedTableFailsWithTheLastSample() throws Exception {
        try (SnapshotMetrics fixture = new SnapshotMetrics(List.of(Map.of("alpha", 2L)))) {
            assertThatThrownBy(() -> fixture.control.awaitSnapshotRowsRead(
                    PIPELINE, Set.of("alpha", "beta"), Duration.ofMillis(200)))
                    .isInstanceOf(AssertionError.class).hasMessageContaining("beta").hasMessageContaining("alpha=2");
        }
    }

    @Test
    void nonPositivePublicationBudgetsAreRejectedWithoutReadingMetrics() throws Exception {
        try (SnapshotMetrics fixture = new SnapshotMetrics(List.of(Map.of("alpha", 2L)))) {
            for (Duration invalid : List.of(Duration.ZERO, Duration.ofNanos(-1))) {
                assertThatThrownBy(() -> fixture.control.awaitSnapshotRowsRead(PIPELINE, Set.of("alpha"), invalid))
                        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("positive");
            }
            assertThat(fixture.reads.get()).isZero();
        }
    }

    @Test
    void collidingTableNamesKeepTheirQualifiedKeysAndSeparateCounts() throws Exception {
        try (SnapshotMetrics fixture = new SnapshotMetrics(List.of(
                Map.of("left.orders", 2L), Map.of("left.orders", 2L, "right.orders", 5L)))) {
            assertThat(fixture.control.awaitSnapshotRowsRead(
                    PIPELINE, Set.of("left.orders", "right.orders")))
                    .containsExactlyInAnyOrderEntriesOf(Map.of("left.orders", 2L, "right.orders", 5L));
            assertThat(fixture.reads.get()).isEqualTo(2);
        }
    }

    @Test
    void aCompleteSampleIsReturnedBeforeALaterSampleCanRepairItsWrongCounts() throws Exception {
        try (SnapshotMetrics fixture = new SnapshotMetrics(List.of(
                Map.of("alpha", 2L, "beta", 99L), Map.of("alpha", 2L, "beta", 3L)))) {
            assertThat(fixture.control.awaitSnapshotRowsRead(
                    PIPELINE, Set.of("alpha", "beta"), Duration.ofSeconds(2)))
                    .containsEntry("beta", 99L);
            assertThat(fixture.reads.get()).isEqualTo(1);
        }
    }

    @Test
    void onlyStartupStorageUnavailabilityIsPending() throws Exception {
        try (SnapshotMetrics fixture = new SnapshotMetrics(List.of())) {
            AtomicInteger reads = new AtomicInteger();
            fixture.server.createContext("/api/storage/status", exchange -> {
                int read = reads.incrementAndGet();
                Map<String, String> reply = switch (read) {
                    case 1 -> Map.of("code", "TS0210030");
                    case 2 -> Map.of("code", io.tapstate.spi.store.IoError.NOTE_SCOPE_UNAVAILABLE.code());
                    default -> Map.of("businessPhase", "READY");
                };
                byte[] bytes = JsonWriter.write(reply).getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(read < 3 ? 503 : 200, bytes.length);
                try (var output = exchange.getResponseBody()) { output.write(bytes); }
            });
            assertThat(fixture.control.storageStatusDuringStartup()).isEmpty();
            assertThatThrownBy(fixture.control::storageStatusDuringStartup)
                    .isInstanceOf(AssertionError.class).hasMessageContaining("503");
            assertThat(fixture.control.storageStatusDuringStartup().orElseThrow().get("businessPhase"))
                    .isEqualTo("READY");
        }
    }

    @Test
    void logLifetimeDeletionRetriesTheCurrentClaimFenceForTheSameArtifact() throws Exception {
        try (SnapshotMetrics fixture = new SnapshotMetrics(List.of())) {
            var deletes = new AtomicInteger();
            var reads = new AtomicInteger();
            String hash = "original-hash";
            fixture.server.createContext("/api/artifacts/" + PIPELINE, exchange -> {
                boolean deleting = exchange.getRequestMethod().equals("DELETE");
                if (deleting && deletes.incrementAndGet() > 1) {
                    exchange.sendResponseHeaders(204, -1);
                    exchange.close();
                    return;
                }
                if (!deleting) reads.incrementAndGet();
                String body = deleting ? JsonWriter.write(Map.of("code", IoError.WORKLOAD_CLAIM_FENCED.code(),
                        "params", Map.of(), "message", "rendered"))
                        : JsonWriter.write(Map.of("id", PIPELINE, "kind", "pipeline",
                                "canonicalForm", "fixture", "contentHash", hash));
                byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(deleting ? 500 : 200, bytes.length);
                try (var output = exchange.getResponseBody()) { output.write(bytes); }
            });

            PipelineLogLifetimeIT.deleteAtRest(fixture.control, PIPELINE, hash);
            assertThat(deletes).hasValue(2);
            assertThat(reads).hasValue(2);
        }
    }

    @Test
    void logLifetimeDeletionDoesNotRetryAnUnrelatedErrorMentioningTheClaimFence() throws Exception {
        try (SnapshotMetrics fixture = new SnapshotMetrics(List.of())) {
            var calls = new AtomicInteger();
            fixture.server.createContext("/api/artifacts/" + PIPELINE, exchange -> {
                calls.incrementAndGet();
                byte[] bytes = JsonWriter.write(Map.of("code", IoError.STORE_UNAVAILABLE.code(),
                        "message", "Earlier refusal: io.workload-claim-fenced / " + IoError.WORKLOAD_CLAIM_FENCED.code()))
                        .getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(500, bytes.length);
                try (var output = exchange.getResponseBody()) { output.write(bytes); }
            });
            assertThatThrownBy(() -> PipelineLogLifetimeIT.deleteAtRest(fixture.control, PIPELINE, "original-hash"))
                    .isInstanceOf(AssertionError.class).hasMessageContaining(IoError.STORE_UNAVAILABLE.code());
            assertThat(calls).hasValue(1);
        }
    }

    @Test
    void readsThePublishedState() {
        assertThat(ControlPlane.interpretState(200, status("RUNNING"), PIPELINE)).contains(PipelineState.RUNNING);
    }

    @Test
    void doesNotTreatTheMergedDesiredStateAsARuntimeObservation() {
        String body = JsonWriter.write(Map.of(
                "pipelineId", PIPELINE,
                "state", "RUNNING",
                "desiredState", "RUNNING",
                "hasArtifact", true));

        assertThat(ControlPlane.interpretState(200, body, PIPELINE)).isEmpty();
    }

    @Test
    void readsTheObservedStateFromTheMergedStatusProjection() {
        String body = JsonWriter.write(Map.of(
                "pipelineId", PIPELINE,
                "state", "PAUSED",
                "desiredState", "RUNNING",
                "observedState", "PAUSED",
                "hasArtifact", true));

        assertThat(ControlPlane.interpretState(200, body, PIPELINE)).contains(PipelineState.PAUSED);
    }

    @Test
    void absentObservationTimeAndAgeAreEmptyOnAggregateStatus() {
        String body = JsonWriter.write(Map.of(
                "pipelineId", PIPELINE,
                "state", "NEW",
                "displayState", "STARTING",
                "desiredState", "RUNNING"));

        assertThat(ControlPlane.interpretObservedAt(200, body, PIPELINE)).isEmpty();
        assertThat(ControlPlane.interpretObservedAgeMillis(200, body, PIPELINE)).isEmpty();
    }

    @Test
    void missingAgeRemainsUnknownEvenWhenTheStatusCarriesAnObservationTime() {
        String body = JsonWriter.write(Map.of(
                "pipelineId", PIPELINE,
                "state", "RUNNING",
                "observedAt", "2026-01-01T00:00:00Z"));

        assertThat(ControlPlane.interpretObservedAt(200, body, PIPELINE))
                .contains(java.time.Instant.parse("2026-01-01T00:00:00Z"));
        assertThat(ControlPlane.interpretObservedAgeMillis(200, body, PIPELINE)).isEmpty();
    }

    @Test
    void readsTheProductsOwnNoObservationCodeAsNothingPublishedYet() {
        assertThat(ControlPlane.interpretState(404, coded(MonitorError.NO_OBSERVATION.code()), PIPELINE))
                .isEmpty();
    }

    /**
     * The rule is written on the code and not on the status, so a 404 that means something else stays loud.
     * The status read serves only this one code today, so no live server can produce the answer below - the
     * rule is pinned here against the day another one is added, which is exactly when a status-only reading
     * would start passing a real failure off as a pipeline that is merely slow.
     */
    @Test
    void keepsAnotherCodesNotFoundLoud() {
        // Asserted on the status this reports, not on the code: the message quotes the body back verbatim, so
        // a code the test itself planted there would be echoed by an implementation that never read it.
        assertThatThrownBy(
                        () ->
                                ControlPlane.interpretState(
                                        404, coded(LifecycleError.UNKNOWN_PIPELINE.code()), PIPELINE))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("got 404");
    }

    @Test
    void keepsAServerFailureLoud() {
        assertThatThrownBy(() -> ControlPlane.interpretState(500, "boom", PIPELINE))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("got 500");
    }

    /**
     * A refusal that is not the product's structured body at all - an empty answer, or a proxy's HTML. The
     * caller has to hear the status and the body it actually got; reading the body for a code must not throw
     * a parse error over the top of the diagnostic, which is the one thing this answer is good for.
     */
    @Test
    void keepsARefusalThatCarriesNoStructuredBodyLoud() {
        for (String body : List.of("", "<html><body>Not Found</body></html>", "boom")) {
            assertThatThrownBy(() -> ControlPlane.interpretState(404, body, PIPELINE))
                    .isInstanceOf(AssertionError.class)
                    .hasMessageContaining("got 404")
                    .hasMessageContaining(PIPELINE);
        }
    }

    @Test
    void refusesAnAnswerThatCarriesNoState() {
        assertThatThrownBy(
                        () ->
                                ControlPlane.interpretState(
                                        200, JsonWriter.write(Map.of("pipelineId", PIPELINE)), PIPELINE))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("carried no state");
    }

    // The metrics face is read the same way, so the same distinctions are pinned here: only no-observation
    // reads as "nothing yet", and every other refusal stays loud. How many errors a pipeline has counted is
    // the sum over the codes it counted them under, so this face has no single cell to require any more --
    // which costs a guard, pinned below.

    @Test
    void readsThePublishedErrorCount() {
        assertThat(ControlPlane.interpretErrorCount(200, metrics(1), PIPELINE)).contains(1L);
    }

    @Test
    void addsUpTheFailuresOfEveryCodeThePipelineCountedThemUnder() {
        // The product publishes one cell per code; a specification asks how many errors there were. So the
        // answer is their sum, and a reading that took one cell would under-report whenever a pipeline
        // failed two ways -- which is the ordinary case for anything that fails more than once.
        String body = JsonWriter.write(Map.of("pipelineId", PIPELINE, "metrics", Map.of(
                "errors.connector.write-failed", 2L,
                "errors.TS0440008", 1L,
                "recordCount", 500L)));

        assertThat(ControlPlane.interpretErrorCount(200, body, PIPELINE)).contains(3L);
    }

    @Test
    void readsTheProductsNoObservationCodeAsNothingPublishedYetForMetrics() {
        assertThat(ControlPlane.interpretErrorCount(404, coded(MonitorError.NO_OBSERVATION.code()), PIPELINE))
                .isEmpty();
    }

    @Test
    void keepsAnotherCodesNotFoundLoudForMetrics() {
        assertThatThrownBy(
                        () ->
                                ControlPlane.interpretErrorCount(
                                        404, coded(LifecycleError.UNKNOWN_PIPELINE.code()), PIPELINE))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("got 404");
    }

    @Test
    void keepsAServerFailureLoudForMetrics() {
        assertThatThrownBy(() -> ControlPlane.interpretErrorCount(500, "boom", PIPELINE))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("got 500");
    }

    @Test
    void refusesAMetricsAnswerThatCarriesNoMetrics() {
        assertThatThrownBy(
                        () ->
                                ControlPlane.interpretErrorCount(
                                        200, JsonWriter.write(Map.of("pipelineId", PIPELINE)), PIPELINE))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("carried no metrics");
    }

    @Test
    void aPipelineThatCountedNoFailureReadsAsNoneRatherThanBeingRefused() {
        // The inversion of what this case used to assert, and the guard it costs is worth stating rather
        // than discovering. There used to be one errorCount cell the runtime derived from the state, so it
        // was always published and a missing one was a regression worth throwing over. A counter is absent
        // until something is counted, so a pipeline that has failed nothing has no cell here at all, and
        // the honest total over no cells is nought.
        //
        // What that gives up, stated no wider than it is: "nothing has failed" and "the publisher stopped"
        // are the same reading *for this word alone*. A specification asserting error_count: 0 next to
        // anything that had to read a live observation -- a state assertion, say -- has already excluded the
        // stopped publisher, and the nought still means nothing failed. Alone, it does not.
        assertThat(ControlPlane.interpretErrorCount(
                        200, JsonWriter.write(Map.of("pipelineId", PIPELINE, "metrics", Map.of())), PIPELINE))
                .contains(0L);
    }

    /**
     * The count a specification asserts on is one number, and the product publishes one per namespace. This
     * is where the two meet, so it is where a nest that discarded rows in a namespace nobody thought to look
     * at would go unreported.
     */
    @Test
    void addsUpTheDiscardedChangesOfEveryNamespaceThatReportedAny() {
        String body = JsonWriter.write(Map.of("pipelineId", PIPELINE, "metrics", Map.of(
                "errorCount", 0,
                "nestDeadLettered.nest.p.doc.items", 3,
                "nestDeadLettered.nest.p.doc.items.tags", 4)));

        assertThat(ControlPlane.interpretDeadLettered(200, body, PIPELINE)).contains(7L);
    }

    /**
     * A pipeline that discarded nothing publishes no such metric at all, and that reads as zero rather than
     * as nothing measured - which is what makes {@code dead_lettered: 0} an assertion a specification can
     * hold a healthy pipeline to, rather than a wait that never resolves.
     */
    @Test
    void readsAMetricsAnswerWithNoDiscardedChangesAsNoneRatherThanAsUnmeasured() {
        assertThat(ControlPlane.interpretDeadLettered(200, metrics(0L), PIPELINE)).contains(0L);
    }

    /** And an unpublished observation stays "not yet", the same window every other reading sits through. */
    @Test
    void readsAnUnpublishedObservationAsNothingYetForDiscardedChanges() {
        assertThat(ControlPlane.interpretDeadLettered(
                404, coded(MonitorError.NO_OBSERVATION.code()), PIPELINE)).isEmpty();
    }

    /** A metric whose name merely starts the same way is not one of these, and must not be added in. */
    @Test
    void countsOnlyTheMetricsThatAreDiscardedChanges() {
        String body = JsonWriter.write(Map.of("pipelineId", PIPELINE, "metrics", Map.of(
                "errorCount", 0,
                "nestStateEntries.nest.p.doc.items", 4_000,
                "nestDeadLettered.nest.p.doc.items", 3)));

        assertThat(ControlPlane.interpretDeadLettered(200, body, PIPELINE)).contains(3L);
    }

    // The durable position rides beside the metrics rather than inside them, because a position is a
    // string and every metric is a number. It is the one reading a witness may compare only for
    // difference: its shape belongs to the connector that issued it.

    /** The position for one table, taken from the map that carries them all. */
    @Test
    void readsTheDurablePositionOfOneTable() {
        String body = JsonWriter.write(Map.of("pipelineId", PIPELINE,
                "metrics", Map.of("errorCount", 0),
                "targetAckedPosition", Map.of("orders", "bin.000003:1544", "order_items", "bin.000003:2210")));

        assertThat(ControlPlane.interpretDurablePosition(200, body, PIPELINE, "order_items"))
                .contains("bin.000003:2210");
    }

    /**
     * A table with nothing acked yet reads as absent rather than as a crash, and so does a whole answer
     * carrying no positions at all. Both are real readings: positions appear only once something is acked,
     * so a witness watching for one has to be able to sit through the window where there is none.
     */
    @Test
    void readsATableWithNothingAckedYetAsAbsent() {
        String body = JsonWriter.write(Map.of("pipelineId", PIPELINE,
                "metrics", Map.of("errorCount", 0),
                "targetAckedPosition", Map.of("orders", "bin.000003:1544")));

        assertThat(ControlPlane.interpretDurablePosition(200, body, PIPELINE, "order_items")).isEmpty();
    }

    @Test
    void readsAnAnswerWithNoPositionsAtAllAsAbsent() {
        assertThat(ControlPlane.interpretDurablePosition(200, metrics(0L), PIPELINE, "orders")).isEmpty();
    }

    /** And an unpublished observation stays "not yet", the same window every other reading sits through. */
    @Test
    void readsAnUnpublishedObservationAsNothingYetForTheDurablePosition() {
        assertThat(ControlPlane.interpretDurablePosition(
                404, coded(MonitorError.NO_OBSERVATION.code()), PIPELINE, "orders")).isEmpty();
    }

    /** A server failure stays loud here too - it says nothing about where the frontier is. */
    @Test
    void keepsAServerFailureLoudForTheDurablePosition() {
        assertThatThrownBy(() -> ControlPlane.interpretDurablePosition(500, "boom", PIPELINE, "orders"))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("500");
    }

    // A verb the harness expects to be refused reads its answer the same way: the product declining a
    // request is the outcome under test, and everything else - it succeeding, or the server failing - is
    // the specification's own failure and has to stay loud. Only the client-error range is a refusal; a
    // 5xx is the server unable to answer at all, which says nothing about whether the request was
    // acceptable, and reading it as the expected refusal is how a real regression goes green.

    @Test
    void readsAClientErrorAsTheRefusalItIs() {
        assertThat(ControlPlane.interpretRefusal(400, coded("TS0010021"), "the batch"))
                .isEqualTo(new ControlPlane.Refusal(
                        400, "TS0010021", Map.of("pipeline", PIPELINE)));
    }

    /**
     * The named arguments travel with the refusal, because several refusals are only actionable through
     * them - which resources still reference the one being removed, what state a pipeline is actually in.
     * A reader that stopped at the code would leave a caller able to assert that a refusal happened but
     * never that it named the right thing.
     */
    @Test
    void carriesTheNamedArgumentsTheRefusalWasSentWith() {
        assertThat(ControlPlane.interpretRefusal(409, coded("artifact.in-use"), "the removal").params())
                .containsEntry("pipeline", PIPELINE);
    }

    /** A refusal that carried no arguments reads as none rather than as a missing field. */
    @Test
    void readsARefusalWithNoArgumentsAsCarryingNone() {
        assertThat(ControlPlane.interpretRefusal(
                        404, JsonWriter.write(Map.of("code", "artifact.not-found")), "the removal").params())
                .isEmpty();
    }

    /**
     * One null argument must not cost the whole refusal. The obvious defensive copy - {@code Map.copyOf} -
     * rejects a null value, so reading a body the server sent one in would throw here and lose the code and
     * message along with it, turning a precise refusal into an unexplained harness crash. The product side
     * has already been bitten by exactly this; the reader must not reintroduce it.
     */
    @Test
    void keepsARefusalWhoseArgumentTheServerSentAsNull() {
        ControlPlane.Refusal refusal = ControlPlane.interpretRefusal(
                409, "{\"code\":\"artifact.pipeline-not-stopped\",\"params\":{\"actual\":null}}", "the removal");

        assertThat(refusal.code()).isEqualTo("artifact.pipeline-not-stopped");
        // The value is pinned alongside the key: a reader that keeps the key but substitutes a
        // placeholder for the null would satisfy a key-only assertion while reporting an argument the
        // server never sent.
        assertThat(refusal.params()).containsEntry("actual", null);
    }

    /** Every 4xx, not only the one the product happens to use today. */
    @Test
    void readsAnyClientErrorAsARefusal() {
        assertThat(ControlPlane.interpretRefusal(409, coded("lifecycle.forbidden"), "the batch").status())
                .isEqualTo(409);
    }

    @Test
    void keepsAVerbThatWasNotRefusedAtAllLoud() {
        assertThatThrownBy(() -> ControlPlane.interpretRefusal(200, "{}", "the batch"))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("the batch");
    }

    @Test
    void keepsAServerFailureLoudRatherThanReadingItAsARefusal() {
        assertThatThrownBy(() -> ControlPlane.interpretRefusal(500, "boom", "the batch"))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("500");
    }

    /** A redirect is not the product declining anything either. */
    @Test
    void keepsARedirectLoud() {
        assertThatThrownBy(() -> ControlPlane.interpretRefusal(302, "", "the batch"))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("302");
    }

    // The cluster read has a refusal of the same kind, and it arrived for the same reason: a member
    // says it cannot read the cluster while its engine member is not active, which is a window the
    // product passes through rather than a failure. Waiting it out is what makes a poll a poll -- and
    // one transient answer ending a wait, on a face that answers 503 for seconds at a time, is a wait
    // that never witnessed anything. The other half is that nothing else gets the same patience.

    @Test
    void waitsOutTheOneMembershipRefusalThatMeansAskAgain() {
        assertThat(ControlPlane.interpretClusterMembers(
                        503, coded(ClusterError.MEMBERSHIP_UNREADABLE.code())))
                .isEmpty();
    }

    /**
     * Written on the code and not on the status, so that a 503 arriving from anywhere else stays loud.
     * A proxy in front of the product answers 503 too, and it means the opposite of this one.
     */
    @Test
    void keepsAnotherCodesUnavailableLoud() {
        assertThatThrownBy(() -> ControlPlane.interpretClusterMembers(
                        503, coded(LifecycleError.UNKNOWN_PIPELINE.code())))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("got 503");
    }

    /**
     * The answer this whole distinction exists to keep out: a page with no code on it. A caller cannot
     * tell one from the product having fallen over, so a wait that sat through it would sit through the
     * failure as well.
     */
    @Test
    void keepsAnUncodedPageLoud() {
        for (String body : List.of("", "<html><body>Internal Server Error</body></html>", "boom")) {
            assertThatThrownBy(() -> ControlPlane.interpretClusterMembers(500, body))
                    .isInstanceOf(AssertionError.class)
                    .hasMessageContaining("got 500");
        }
    }

    @Test
    void readsTheMembersOutOfAnAnswerInAStableOrder() {
        assertThat(ControlPlane.interpretClusterMembers(200, topology("node-c", "node-a")))
                .contains(List.of("node-a", "node-c"));
    }

    @Test
    void handoverWaitRequiresTheSuccessorAndAFreshObservationAfterATransientRefusal() throws Exception {
        try (var fixture = new SnapshotMetrics(List.of())) {
            var membershipReads = new AtomicInteger();
            var statusReads = new AtomicInteger();
            fixture.server.createContext("/api/cluster/members", exchange -> {
                int read = membershipReads.incrementAndGet();
                if (read == 1) {
                    awaitHandoverReply(exchange, 503, coded(ClusterError.MEMBERSHIP_UNREADABLE.code()));
                } else {
                    String owner = read == 2 ? "node-a" : "node-b";
                    awaitHandoverReply(exchange, 200, handoverTopology(owner));
                }
            });
            fixture.server.createContext("/api/pipelines/" + PIPELINE + "/status", exchange ->
                    awaitHandoverReply(exchange, 200, JsonWriter.write(Map.of(
                            "observedState", "FAILED",
                            "observedAgeMillis", statusReads.incrementAndGet() < 3 ? 1_000 : 999))));

            fixture.control.awaitPipelineControllerHandover(PIPELINE, "node-b", Duration.ofSeconds(3));

            assertThat(membershipReads.get()).isEqualTo(4);
            assertThat(statusReads.get()).isEqualTo(3);
        }
    }

    @Test
    void persistentMembershipRefusalFailsAtTheHandoverDeadline() throws Exception {
        try (var fixture = new SnapshotMetrics(List.of())) {
            String code = ClusterError.MEMBERSHIP_UNREADABLE.code();
            fixture.server.createContext("/api/cluster/members",
                    exchange -> awaitHandoverReply(exchange, 503, coded(code)));

            assertThatThrownBy(() -> fixture.control.awaitPipelineControllerHandover(
                    PIPELINE, "node-b", Duration.ofMillis(300)))
                    .isInstanceOf(AssertionError.class)
                    .hasMessageContaining("timed out")
                    .hasMessageContaining("HTTP 503")
                    .hasMessageContaining(code);
        }
    }

    @Test
    void handoverTimeoutKeepsTheLastPublishedStateAndTheLatestRefusal() throws Exception {
        try (var fixture = new SnapshotMetrics(List.of())) {
            var reads = new AtomicInteger();
            String code = ClusterError.MEMBERSHIP_UNREADABLE.code();
            fixture.server.createContext("/api/cluster/members", exchange -> {
                if (reads.incrementAndGet() == 1) {
                    awaitHandoverReply(exchange, 200, handoverTopology("node-b"));
                } else {
                    awaitHandoverReply(exchange, 503, coded(code));
                }
            });
            fixture.server.createContext("/api/pipelines/" + PIPELINE + "/status", exchange ->
                    awaitHandoverReply(exchange, 200, JsonWriter.write(Map.of(
                            "observedState", "FAILED", "observedAgeMillis", 1_200))));

            assertThatThrownBy(() -> fixture.control.awaitPipelineControllerHandover(
                    PIPELINE, "node-b", Duration.ofMillis(600)))
                    .isInstanceOf(AssertionError.class)
                    .hasMessageContaining("timed out")
                    .hasMessageContaining("node-b")
                    .hasMessageContaining("FAILED")
                    .hasMessageContaining("1200")
                    .hasMessageContaining("HTTP 503")
                    .hasMessageContaining(code);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void handoverDeadlineAlsoBoundsAStalledResponseBody(boolean statusRead) throws Exception {
        try (var fixture = new SnapshotMetrics(List.of())) {
            var releaseBody = new CountDownLatch(1);
            var requests = new AtomicInteger();
            if (statusRead) {
                fixture.server.createContext("/api/cluster/members",
                        exchange -> awaitHandoverReply(exchange, 200, handoverTopology("node-b")));
            }
            String endpoint = statusRead ? "/api/pipelines/" + PIPELINE + "/status" : "/api/cluster/members";
            fixture.server.createContext(endpoint, exchange -> {
                requests.incrementAndGet();
                exchange.sendResponseHeaders(200, 1);
                try (var output = exchange.getResponseBody()) {
                    releaseBody.await(3, TimeUnit.SECONDS);
                    output.write('{');
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            });

            try {
                assertTimeout(Duration.ofSeconds(2), () ->
                        assertThatThrownBy(() -> fixture.control.awaitPipelineControllerHandover(
                                PIPELINE, "node-b", Duration.ofMillis(500)))
                                .isInstanceOf(AssertionError.class)
                                .hasMessageContaining("timed out")
                                .hasMessageContaining(endpoint));
                assertThat(requests.get()).isEqualTo(1);
            } finally {
                releaseBody.countDown();
            }
        }
    }

    private static String handoverTopology(String owner) {
        return JsonWriter.write(Map.of("pipelines", List.of(Map.of(
                "pipelineId", PIPELINE, "controllerClaim", Map.of("ownerNodeId", owner)))));
    }

    @Test
    void unrelatedMembershipErrorsEndTheHandoverWaitImmediately() throws Exception {
        try (var fixture = new SnapshotMetrics(List.of())) {
            var reads = new AtomicInteger();
            fixture.server.createContext("/api/cluster/members", exchange -> {
                boolean first = reads.incrementAndGet() == 1;
                awaitHandoverReply(exchange, first ? 503 : 500, coded(first
                        ? LifecycleError.UNKNOWN_PIPELINE.code() : ClusterError.MEMBERSHIP_UNREADABLE.code()));
            });

            assertThatThrownBy(() -> fixture.control.awaitPipelineControllerHandover(
                    PIPELINE, "node-b", Duration.ofSeconds(3)))
                    .isInstanceOf(AssertionError.class).hasMessageContaining("got 503")
                    .hasMessageNotContaining("timed out");
            assertThat(reads.get()).isEqualTo(1);

            assertThatThrownBy(() -> fixture.control.awaitPipelineControllerHandover(
                    PIPELINE, "node-b", Duration.ofSeconds(3)))
                    .isInstanceOf(AssertionError.class).hasMessageContaining("got 500")
                    .hasMessageNotContaining("timed out");
            assertThat(reads.get()).isEqualTo(2);
        }
    }

    private static void awaitHandoverReply(com.sun.net.httpserver.HttpExchange exchange, int status, String body)
            throws java.io.IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, bytes.length);
        try (var output = exchange.getResponseBody()) {
            output.write(bytes);
        }
    }

    @Test
    void tellsARefusalsCodeFromHavingBeenAnsweredAtAll() {
        assertThat(ControlPlane.interpretClusterRefusal(200, topology("node-a"))).isEmpty();
        assertThat(ControlPlane.interpretClusterRefusal(
                        503, coded(ClusterError.MEMBERSHIP_UNREADABLE.code())))
                .contains(ClusterError.MEMBERSHIP_UNREADABLE.code());
    }

    /** A refusal with nothing to say is the failure, not a reading of one. */
    @Test
    void refusesToReportAnUncodedRefusalAsACode() {
        assertThatThrownBy(() -> ControlPlane.interpretClusterRefusal(500, "boom"))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("would not say why");
    }

    private static final class SnapshotMetrics implements AutoCloseable {
        final HttpServer server;
        final AtomicInteger reads = new AtomicInteger();
        final ControlPlane control;

        SnapshotMetrics(List<Map<String, Long>> samples) throws Exception {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", exchange -> {
                Map<String, ?> body;
                if (exchange.getRequestURI().getPath().equals("/auth/login")) {
                    body = Map.of("token", "controlled-token");
                } else {
                    Map<String, Long> sample = samples.get(Math.min(reads.getAndIncrement(), samples.size() - 1));
                    Map<String, Long> metrics = new java.util.LinkedHashMap<>();
                    sample.forEach((table, count) -> metrics.put("snapshot.rows.read." + table, count));
                    body = Map.of("metrics", metrics);
                }
                byte[] bytes = JsonWriter.write(body).getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, bytes.length);
                try (var output = exchange.getResponseBody()) { output.write(bytes); }
            });
            try {
                server.start();
                control = new ControlPlane(URI.create("http://127.0.0.1:" + server.getAddress().getPort()));
                control.login("test", "local-password");
            } catch (RuntimeException | Error failure) {
                try { server.stop(0); }
                catch (RuntimeException | Error cleanup) { failure.addSuppressed(cleanup); }
                throw failure;
            }
        }

        @Override public void close() { server.stop(0); }
    }

    /** A topology answer naming {@code nodeIds}, in the order given. */
    private static String topology(String... nodeIds) {
        List<Map<String, String>> members =
                java.util.Arrays.stream(nodeIds).map(id -> Map.of("nodeId", id)).toList();
        return JsonWriter.write(Map.of("clusterId", "cluster-a", "members", members));
    }

    private static String status(String state) {
        return JsonWriter.write(Map.of("pipelineId", PIPELINE, "state", state,
                "displayState", state, "observedState", state));
    }

    private static String metrics(long errorCount) {
        return JsonWriter.write(Map.of("pipelineId", PIPELINE,
                "metrics", Map.of("errors.connector.write-failed", errorCount)));
    }

    /** A structured coded error body, as the product's shared advice renders one. */
    private static String coded(String code) {
        return JsonWriter.write(Map.of("code", code, "params", Map.of("pipeline", PIPELINE), "message", "rendered"));
    }
}
