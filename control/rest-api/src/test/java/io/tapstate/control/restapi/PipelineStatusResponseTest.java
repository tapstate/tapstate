package io.tapstate.control.restapi;

import io.tapstate.control.core.PipelineCatalogItem;
import io.tapstate.control.core.PipelineStatus;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.messages.MessageCatalog;
import io.tapstate.spi.store.IoError;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Locale;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * How the status face answers "how current is this?". The projection reads now from the server's own clock,
 * because the caller's is its own: a client minutes out of step would otherwise call a stalled pipeline fresh.
 * When the projection carries no time, the face says so by omitting both fields rather than by substituting
 * anything — "nobody can say how old this is" is an answer, and the only honest one available.
 */
class PipelineStatusResponseTest {

    private static final Instant OBSERVED_AT = Instant.parse("2026-07-01T12:34:56.789Z");

    private final MessageCatalog catalog = MessageCatalog.bundled();

    @Test
    void monitoringCarriesTheExactSourceAndSinkArtifactsWithoutNoteCoordinates() {
        var source = new io.tapstate.control.core.ConnectorUsageQuery.Version("input",
                io.tapstate.core.model.PipelineNode.Purpose.CAPTURE, "mongodb", "1.0", "a".repeat(64), "capture-old", "chain-old");
        var sink = new io.tapstate.control.core.ConnectorUsageQuery.Version("target",
                io.tapstate.core.model.PipelineNode.Purpose.SYNC, "mysql", "2.0", "b".repeat(64), null, null);
        var response = PipelineStatusResponse.of(new PipelineStatus("reader", PipelineState.RUNNING), catalog)
                .withConnectorVersions(java.util.List.of(source, sink));
        assertThat(response.connectorVersions()).containsExactly(source, sink);
        assertThat(response.state()).isEqualTo(PipelineState.RUNNING);
    }

    @Test
    void runtimeAttachmentKeepsCapturedFactsAndLegacyResponsesOmitIt() throws Exception {
        var diagnostic = java.util.Map.<String, Object>of("message", "captured message",
                "cause", java.util.Map.of("rawMessage", "captured cause"));
        var failure = new io.tapstate.core.lifecycle.ObservationFailure("TS0060027",
                java.util.Map.of("connector", "fixture", "detail", "refused"), diagnostic);
        var status = new PipelineStatus("orders", PipelineState.FAILED, null, OBSERVED_AT).diagnosed(failure);
        var response = PipelineStatusResponse.of(status, catalog);
        assertThat(response.failure().diagnostic()).isEqualTo(diagnostic);
        assertThat(response.failure().params()).containsEntry("detail", "refused");
        var mapper = tools.jackson.databind.json.JsonMapper.builder().build();
        assertThat(mapper.readTree(mapper.writeValueAsString(response.failure())).path("diagnostic").path("cause")
                .path("rawMessage").asText()).isEqualTo("captured cause");
        assertThat(mapper.readTree(mapper.writeValueAsString(new ApiError("legacy", java.util.Map.of(), "old")))
                .has("diagnostic")).isFalse();
    }

    @Test
    void statusFailureRendersMessageAndSolutionInTheRequestedLanguage() {
        var failure = new io.tapstate.core.lifecycle.ObservationFailure("TS0060027",
                java.util.Map.of("connector", "mysql", "detail", "write refused"));
        var status = new PipelineStatus("orders", PipelineState.FAILED, null, OBSERVED_AT).diagnosed(failure);

        PipelineStatusResponse response = PipelineStatusResponse.of(status, catalog,
                Clock.fixed(OBSERVED_AT, ZoneOffset.UTC), Locale.forLanguageTag("zh-CN"));

        assertThat(response.failure().code()).isEqualTo("TS0060027");
        assertThat(response.failure().params()).containsEntry("detail", "write refused");
        assertThat(response.failure().message()).contains("\u8fde\u63a5\u5668", "mysql", "\u5411\u76ee\u6807\u7aef\u5199\u5165\u6570\u636e")
                .doesNotContain("write refused");
        assertThat(response.failure().solution()).contains("\u76ee\u6807\u7aef\u8fde\u63a5", "\u5199\u5165\u6743\u9650", "\u6280\u672f\u8be6\u60c5");
        assertThat(response.failure().diagnostic()).isEmpty();
    }

    @Test
    void aCurrentDiagnosisKeepsTheLastStoredStateAndAgeExplicit() {
        var failure = new io.tapstate.core.lifecycle.ObservationFailure("TS0440009", java.util.Map.of("pipeline", "orders"));
        var status = new PipelineStatus("orders", PipelineState.RUNNING, null, OBSERVED_AT).diagnosed(failure);
        var response = PipelineStatusResponse.of(status, catalog, Clock.fixed(OBSERVED_AT.plusSeconds(90), ZoneOffset.UTC));
        assertThat(response.state()).isEqualTo(PipelineState.FAILED);
        assertThat(response.observedState()).isEqualTo(PipelineState.RUNNING);
        assertThat(response.observedAt()).isEqualTo(OBSERVED_AT);
        assertThat(response.observedAgeMillis()).isEqualTo(90_000L);
        assertThat(response.failure().code()).isEqualTo(failure.code());
        var item = new PipelineCatalogItem("orders", "orders", null, null, null, null, null, true,
                new PipelineCatalogItem.Status(PipelineCatalogItem.DisplayState.FAILED, PipelineCatalogItem.UiState.STOPPING,
                        PipelineState.STOPPED, PipelineState.RUNNING, failure, OBSERVED_AT));
        var catalogResponse = PipelineStatusResponse.of(item, catalog, status);
        assertThat(catalogResponse.state()).isEqualTo(PipelineState.FAILED);
        assertThat(catalogResponse.observedState()).isEqualTo(PipelineState.RUNNING);
        assertThat(catalogResponse.displayState()).isEqualTo(PipelineCatalogItem.UiState.STOPPING);
    }

    @Test
    void carriesWhenTheObservationWasTakenAndHowLongAgoThatWas() {
        PipelineStatus status = new PipelineStatus("orders", PipelineState.RUNNING, null, OBSERVED_AT);

        PipelineStatusResponse response = PipelineStatusResponse.of(status, catalog,
                Clock.fixed(OBSERVED_AT.plusSeconds(90), ZoneOffset.UTC));

        assertThat(response.observedAt()).isEqualTo(OBSERVED_AT);
        // The age is asserted as a value, not as "present": an age measured from the wrong end, or from the
        // caller's clock, is present too - and reads as a healthy pipeline exactly when it is wrong.
        assertThat(response.observedAgeMillis()).isEqualTo(90_000L);
    }

    @Test
    void theAgeGrowsWhileNothingElseAboutThePipelineChanges() {
        PipelineStatus unchanged = new PipelineStatus("orders", PipelineState.RUNNING, null, OBSERVED_AT);

        PipelineStatusResponse earlier = PipelineStatusResponse.of(unchanged, catalog,
                Clock.fixed(OBSERVED_AT.plusSeconds(10), ZoneOffset.UTC));
        PipelineStatusResponse later = PipelineStatusResponse.of(unchanged, catalog,
                Clock.fixed(OBSERVED_AT.plusSeconds(310), ZoneOffset.UTC));

        // The same RUNNING state, read twice five minutes apart: this is what a stopped publisher looks like,
        // and the age is the only part of the answer that moves.
        assertThat(earlier.state()).isEqualTo(later.state());
        assertThat(later.observedAgeMillis() - earlier.observedAgeMillis()).isEqualTo(300_000L);
    }

    @Test
    void anObservationStampedAheadOfTheServingClockIsNotAnAgeBeforeThePresent() {
        // Two clocks, not one: a cluster publishes on whichever node converges and answers this read on
        // whichever node was dialled. A publishing node running 800ms ahead of the serving one makes the
        // difference negative, and negative is rendered by the reading face as an age before now -- a
        // pipeline last observed "-800ms ago".
        PipelineStatus status = new PipelineStatus("orders", PipelineState.RUNNING, null, OBSERVED_AT);

        PipelineStatusResponse response = PipelineStatusResponse.of(status, catalog,
                Clock.fixed(OBSERVED_AT.minusMillis(800), ZoneOffset.UTC));

        // Floored, not dropped: the reading is still an age and still says this observation is recent. The
        // direction is the safe one -- a floor can only make a reading look fresher, never stale, so clock
        // skew never turns into a publisher this product reports as stopped.
        assertThat(response.observedAgeMillis()).isZero();
        assertThat(response.observedAt()).isEqualTo(OBSERVED_AT);
    }

    @Test
    void saysNothingAboutAgeWhenTheObservationTimeIsNotKnown() {
        PipelineStatus status = new PipelineStatus("orders", PipelineState.RUNNING);

        PipelineStatusResponse response = PipelineStatusResponse.of(status, catalog,
                Clock.fixed(OBSERVED_AT, ZoneOffset.UTC));

        // Both omitted together. An age computed against a missing observation time would be an age measured
        // from the epoch, which serializes as a number and reads as a real answer.
        assertThat(response.observedAt()).isNull();
        assertThat(response.observedAgeMillis()).isNull();
    }

    @Test
    void runtimeOnlyNewObservationDoesNotClaimAnArtifactOrAnActionableLifecycleLabel() {
        PipelineStatus status = new PipelineStatus("orphan", PipelineState.NEW);

        PipelineStatusResponse response = PipelineStatusResponse.of(status, catalog);

        assertThat(response.state()).isEqualTo(PipelineState.NEW);
        assertThat(response.hasArtifact()).isFalse();
        assertThat(response.displayState()).isNull();
    }

    @Test
    void projectsAnUnobservedDraftAsNewWhilePreservingItsDraftDisplayState() {
        PipelineCatalogItem item = catalogItem(PipelineCatalogItem.UiState.DRAFT, null, null);

        PipelineStatusResponse response = PipelineStatusResponse.of(item, catalog);

        assertThat(response.state()).isEqualTo(PipelineState.NEW);
        assertThat(response.displayState()).isEqualTo(PipelineCatalogItem.UiState.DRAFT);
        assertThat(response.hasArtifact()).isFalse();
    }

    @Test
    void usesNewStateUntilTheRuntimePublishesAnObservation() {
        PipelineCatalogItem item = catalogItem(PipelineCatalogItem.UiState.STARTING,
                PipelineState.RUNNING, null);

        PipelineStatusResponse response = PipelineStatusResponse.of(item, catalog);

        assertThat(response.state()).isEqualTo(PipelineState.NEW);
        assertThat(response.desiredState()).isEqualTo(PipelineState.RUNNING);
        assertThat(response.observedState()).isNull();
        assertThat(response.observedAt()).isNull();
        assertThat(response.observedAgeMillis()).isNull();
    }

    @Test
    void clearingStatusCarriesThePlanWithoutRepublishingObservedStateOrTime() {
        var status = new PipelineCatalogItem.Status(PipelineCatalogItem.DisplayState.STOPPED,
                PipelineCatalogItem.UiState.STOPPING, PipelineState.STOPPED, null, null, null,
                null, PipelineCatalogItem.StopState.CLEARING);
        var item = new PipelineCatalogItem("orders", "Orders", null, "cdc", null, OBSERVED_AT,
                "content-hash", true, status);
        var plan = new io.tapstate.core.lifecycle.ExecutionPlan(
                "orders", 3L, 7L, 11L, java.util.List.of("m1"), java.util.List.of(), OBSERVED_AT);
        var detail = new io.tapstate.control.core.PipelineObservationQueryService.ClearingPlan(
                plan, java.util.List.of("m2"));

        var response = PipelineStatusResponse.of(item, catalog).withClearingPlan(detail);

        assertThat(response.state()).isEqualTo(PipelineState.STOPPED);
        assertThat(response.displayState()).isEqualTo(PipelineCatalogItem.UiState.STOPPING);
        assertThat(response.stopState()).isEqualTo(PipelineCatalogItem.StopState.CLEARING);
        assertThat(response.observedState()).isNull();
        assertThat(response.observedAt()).isNull();
        assertThat(response.plan()).isEqualTo(ExecutionPlanResponse.of(plan));
        assertThat(response.awaitingRebalance()).containsExactly("m2");
    }

    @Test
    void projectsRetiringStoppedStatusWithoutInventingAnObservation() {
        var status = new PipelineCatalogItem.Status(PipelineCatalogItem.DisplayState.STOPPED,
                PipelineCatalogItem.UiState.STOPPED, PipelineState.STOPPED, null, null, null, null, null);
        var item = new PipelineCatalogItem("orders", "Orders", null, "cdc", null, OBSERVED_AT,
                "content-hash", true, status);

        var response = PipelineStatusResponse.of(item, catalog);

        assertThat(response.state()).isEqualTo(PipelineState.STOPPED);
        assertThat(response.displayState()).isEqualTo(PipelineCatalogItem.UiState.STOPPED);
        assertThat(response.desiredState()).isEqualTo(PipelineState.STOPPED);
        assertThat(response.observedState()).isNull();
        assertThat(response.stopState()).isNull();
    }

    @Test
    void usesAuthoritativeRunningWithoutInventingAnObservation() {
        var status = new PipelineCatalogItem.Status(PipelineCatalogItem.DisplayState.RUNNING,
                PipelineCatalogItem.UiState.RUNNING, PipelineState.RUNNING, null, null, null);
        var item = new PipelineCatalogItem("orders", "Orders", null, "cdc", null, OBSERVED_AT,
                "content-hash", true, status);

        var response = PipelineStatusResponse.of(item, catalog);

        assertThat(response.state()).isEqualTo(PipelineState.RUNNING);
        assertThat(response.displayState()).isEqualTo(PipelineCatalogItem.UiState.RUNNING);
        assertThat(response.observedState()).isNull();
        assertThat(response.observedAt()).isNull();
    }

    @Test
    void knownStopTransitionCanBeReportedWithoutAnAuthoritativeState() {
        var status = new PipelineCatalogItem.Status(PipelineCatalogItem.DisplayState.STOPPING,
                PipelineCatalogItem.UiState.STOPPING, PipelineState.STOPPED, null, null, null);
        var item = new PipelineCatalogItem("orders", "Orders", null, "cdc", null, OBSERVED_AT,
                "content-hash", true, status);

        var response = PipelineStatusResponse.of(item, catalog);

        assertThat(response.displayState()).isEqualTo(PipelineCatalogItem.UiState.STOPPING);
        assertThat(response.desiredState()).isEqualTo(PipelineState.STOPPED);
        assertThat(response.state()).isNull();
        assertThat(response.observedState()).isNull();
    }

    @Test
    void aPublishedPipelineWithNoStateOrKnownTransitionStillReportsAReadFailure() {
        var status = new PipelineCatalogItem.Status(null, null, null, null, null, null);
        var item = new PipelineCatalogItem("orders", "Orders", null, "cdc", null, OBSERVED_AT,
                "content-hash", true, status);

        assertThatThrownBy(() -> PipelineStatusResponse.of(item, catalog))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
    }

    @Test
    void catalogProjectionPreservesTheAgeOfAnExistingObservation() {
        PipelineCatalogItem item = catalogItem(PipelineCatalogItem.UiState.RUNNING,
                PipelineState.RUNNING, PipelineState.RUNNING);

        PipelineStatusResponse response = PipelineStatusResponse.of(item, catalog,
                Clock.fixed(OBSERVED_AT.plusSeconds(30), ZoneOffset.UTC));

        assertThat(response.observedAt()).isEqualTo(OBSERVED_AT);
        assertThat(response.observedAgeMillis()).isEqualTo(30_000L);
    }

    @Test
    void runtimeObservationTakesPrecedenceOverDesiredState() {
        PipelineCatalogItem item = catalogItem(PipelineCatalogItem.UiState.STOPPING,
                PipelineState.RUNNING, PipelineState.STOPPED);

        PipelineStatusResponse response = PipelineStatusResponse.of(item, catalog);

        assertThat(response.state()).isEqualTo(PipelineState.STOPPED);
        assertThat(response.desiredState()).isEqualTo(PipelineState.RUNNING);
        assertThat(response.observedState()).isEqualTo(PipelineState.STOPPED);
    }

    private static PipelineCatalogItem catalogItem(PipelineCatalogItem.UiState displayState,
            PipelineState desiredState, PipelineState observedState) {
        PipelineCatalogItem.Status status = new PipelineCatalogItem.Status(
                PipelineCatalogItem.DisplayState.NEW, displayState, desiredState, observedState, null,
                observedState == null ? null : OBSERVED_AT);
        return new PipelineCatalogItem("orders", "Orders", null, "cdc", null, OBSERVED_AT,
                "content-hash", false, status);
    }
}
