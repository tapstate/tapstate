package io.tapstate.control.restapi;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.AuthenticationMode;
import io.tapstate.control.core.ClusterClaimView;
import io.tapstate.control.core.ClusterMemberView;
import io.tapstate.control.core.ClusterPipelineView;
import io.tapstate.control.core.ClusterProcessorView;
import io.tapstate.control.core.ClusterRecoveryView;
import io.tapstate.control.core.ClusterTopologyView;
import io.tapstate.control.core.ConnectionTestReport;
import io.tapstate.control.core.CurrentUserQueryService;
import io.tapstate.control.core.OperationRegistry;
import io.tapstate.control.core.SourceDraft;
import io.tapstate.control.core.SourceTableView;
import io.tapstate.control.core.SourceView;
import io.tapstate.control.core.TokenAdminService;
import io.tapstate.control.core.TokenService;
import io.tapstate.control.core.ViewCatalogItem;
import org.springframework.boot.jackson.autoconfigure.JsonMapperBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import tools.jackson.databind.DeserializationFeature;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * The public assembly entry point for the whole HTTP control face: the path-prefix configuration, Spring
 * Security chains, every verb controller, the pre-authentication entry points, the anonymous probe, and the
 * coded-error advice. The assembly root imports this one configuration to serve the control plane over HTTP;
 * the individual controllers and security adapters stay package-private and are wired here, from inside
 * their own package.
 *
 * <p>Bundling the security chains with the controllers is what makes the surface fail closed: the only way
 * to bring the verb controllers into a production context is through this configuration, and its security
 * configuration requires the operation registry and both credential verifiers. A production context cannot
 * come up with this HTTP face but without the guard.
 *
 * <p>The streaming channels are imported here too, and being here is the only thing that mounts them. A
 * websocket configuration left out of this list does not fail anything: no context misses a bean, no
 * projection gate covers a websocket path, and the one caller that asks for a follow registry asks
 * optionally and settles for a registry that does nothing. It shows up only as a handshake answered 404
 * by a product whose client, handler and tests all work.
 */
@Configuration
@Import({RestApiConfiguration.class, RestApiSecurityConfiguration.class, ArtifactController.class, AlertController.class, ConnectionController.class,
        ConnectorController.class, ConnectorCenterController.class, DataBrowserController.class, DataBrowserStreamConfiguration.class,
        PipelineController.class, JoinTargetController.class, PipelineObservationController.class, PipelineObservabilityController.class,
        PipelineLogsController.class,
        PipelinePositionController.class,
        PipelineStreamConfiguration.class, ClusterController.class, HealthController.class,
        VersionController.class, PdkVersionController.class, BrowserAuthController.class, AuthController.class, CloudAuthController.class, CurrentUserController.class,
        ClusterContextController.class,
        IssuerDiscoveryController.class, TokenController.class,
        SourceController.class,
        ViewController.class,
        SampleSourceController.class, SampleInstallJobController.class,
        StateStoreController.class, StorageControlController.class,
        ConnectorIconController.class,
        PipelineViewController.class,
        PipelineDeletionController.class,
        PipelineLayoutController.class,
        PipelineDraftController.class,
        AiProviderController.class, PipelineAssistantController.class, ConversationRequests.class,
        PipelineConversationController.class, ConversationMaintenance.class, RetrySettingsController.class,
        PipelinePreviewController.class, ValidationConfigurationController.class, ValidationReportController.class,
        SourceDraftController.class,
        DerivedSchemaController.class,
        AggregateStepController.class,
        ApiExceptionHandler.class})
public class ControlHttpFace {

    @Bean
    CurrentUserQueryService currentUserQueryService(ObjectProvider<AuthenticationMode> modes) {
        return new CurrentUserQueryService(modes.getIfAvailable(() -> AuthenticationMode.ON_PREM));
    }

    @Bean
    TokenAdminService tokenAdminService(TokenService tokens, AuditGate auditGate) {
        return new TokenAdminService(tokens, auditGate);
    }

    @Bean
    JsonMapperBuilderCustomizer sourceJsonContract() {
        return builder -> builder
                .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .addMixIn(SourceView.class, SourceScopeJson.class)
                .addMixIn(SourceTableView.class, NonNullSourceJson.class)
                .addMixIn(SourceDraft.SourceSrs.class, NonNullSourceJson.class)
                .addMixIn(ConnectionTestReport.Check.class, ConnectionTestCheckJson.class)
                .addMixIn(ViewCatalogItem.Freshness.class, ViewFreshnessJson.class)
                .addMixIn(ClusterTopologyView.class, ClusterTopologyJson.class)
                .addMixIn(ClusterMemberView.class, ClusterMemberJson.class)
                .addMixIn(ClusterClaimView.class, ClusterClaimJson.class)
                .addMixIn(ClusterPipelineView.class, ClusterPipelineJson.class)
                .addMixIn(ClusterProcessorView.class, ClusterProcessorJson.class)
                .addMixIn(ClusterTopologyView.MembershipObservation.class, OptionalClusterFactsJson.class)
                .addMixIn(ClusterProcessorView.Context.class, OptionalClusterFactsJson.class)
                .addMixIn(ClusterRecoveryView.class, OptionalClusterFactsJson.class)
                .addMixIn(ClusterRecoveryView.Reason.class, OptionalClusterFactsJson.class);
    }

    private interface ClusterTopologyJson {
        @JsonInclude(JsonInclude.Include.NON_NULL) Long profileGeneration();
        @JsonInclude(JsonInclude.Include.NON_NULL) String profileHash();
        @JsonInclude(JsonInclude.Include.NON_NULL) ClusterTopologyView.Recovery recovery();
        @JsonInclude(JsonInclude.Include.NON_NULL) ClusterTopologyView.ProfileRejection lastProfileRejection();
    }

    private interface ClusterMemberJson {
        @JsonInclude(JsonInclude.Include.NON_NULL) Instant heartbeatDeadline();
        @JsonInclude(JsonInclude.Include.NON_NULL) Boolean sessionLeased();
    }

    private interface ClusterClaimJson {
        @JsonInclude(JsonInclude.Include.NON_NULL) Instant leaseUntil();
    }

    private interface ClusterPipelineJson {
        @JsonInclude(JsonInclude.Include.NON_NULL) Long executionGeneration();
        @JsonInclude(JsonInclude.Include.NON_NULL) ClusterPipelineView.ParticipationSource participationSource();
        @JsonInclude(JsonInclude.Include.NON_NULL) ClusterRecoveryView recovery();
    }

    private interface ClusterProcessorJson {
        @JsonInclude(JsonInclude.Include.NON_NULL) ClusterProcessorView.Context context();
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    private interface OptionalClusterFactsJson {}

    private abstract static class ViewFreshnessJson {
        @JsonInclude(JsonInclude.Include.NON_NULL)
        abstract String aggregation();
    }

    private abstract static class ConnectionTestCheckJson {
        @JsonInclude(JsonInclude.Include.NON_EMPTY)
        abstract Map<String, Object> diagnostic();
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    private abstract static class NonNullSourceJson {
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    private abstract static class SourceScopeJson {
        // Null leaves the connection scope open; an empty list explicitly selects no tables.
        @JsonInclude(JsonInclude.Include.ALWAYS)
        abstract List<SourceTableView> tables();
    }

}
