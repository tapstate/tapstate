package io.tapstate.app;

import io.tapstate.core.lifecycle.ExecutionPlans;
import io.tapstate.adapters.mongostore.MongoAuthStores;
import io.tapstate.adapters.mongostore.MongoConnection;
import io.tapstate.adapters.pdk.ConnectorArtifactRegistrar;
import io.tapstate.adapters.pdk.ConnectorError;
import io.tapstate.adapters.pdk.ConnectorIntrospector;
import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.adapters.pdk.LocalConnectorArtifacts;
import io.tapstate.adapters.pdk.PdkCapabilityDeriver;
import io.tapstate.adapters.pdk.PdkConnectionTester;
import io.tapstate.adapters.pdk.PdkDataBrowser;
import io.tapstate.adapters.pdk.PdkSchemaDiscoverer;
import io.tapstate.adapters.pdk.RegistryConnectorProvisioner;
import io.tapstate.adapters.pdk.SeedConnectorSweep;
import io.tapstate.control.core.ApplyService;
import io.tapstate.control.core.AuthenticationMode;
import io.tapstate.control.core.CloudAuthenticationService;
import io.tapstate.control.core.LivePipelines;
import io.tapstate.control.core.AccessTokenService;
import io.tapstate.control.core.DocumentKeyAdvisories;
import io.tapstate.control.core.ReservedColumnAdvisories;
import io.tapstate.control.core.AggregateSizingAdvisories;
import io.tapstate.control.core.NestSizingAdvisories;
import io.tapstate.control.core.ExecutionAdvisories;
import io.tapstate.control.core.PlanAdvisories;
import io.tapstate.control.core.ConnectorCatalogView;
import io.tapstate.control.core.ArtifactMutationService;
import io.tapstate.control.core.ArtifactQueryService;
import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.BootstrapService;
import io.tapstate.control.core.ConnectionTestResultQueryService;
import io.tapstate.control.core.ConnectionTestService;
import io.tapstate.control.core.DefaultSourceVerification;
import com.hazelcast.core.HazelcastInstance;
import io.tapstate.control.core.ClusterIdentityService;
import io.tapstate.control.core.ClusterPipelineTopologyService;
import io.tapstate.control.core.ClusterTopologyService;
import io.tapstate.control.core.LiveClusterMembers;
import io.tapstate.control.core.LivePipelineRuns;
import io.tapstate.spi.store.ClusterMembershipStore;
import io.tapstate.control.core.ConnectorConfigValidator;
import io.tapstate.control.core.ConnectorRegisterService;
import io.tapstate.control.core.ControlOperations;
import io.tapstate.control.core.CredentialAuthenticator;
import io.tapstate.control.core.DataBrowserService;
import io.tapstate.control.core.LoginService;
import io.tapstate.control.core.OperationRegistry;
import io.tapstate.control.core.PasswordHasher;
import io.tapstate.control.core.DataBrowserTargetProbe;
import io.tapstate.control.core.DraftSyncingDefinitionWriter;
import io.tapstate.control.core.PipelineLifecycleService;
import io.tapstate.control.core.PipelineStartService;
import io.tapstate.control.core.PipelineWriteTargets;
import io.tapstate.control.core.PipelineOutputNames;
import io.tapstate.control.core.StartCheckEvaluator;
import io.tapstate.control.core.StartChecks;
import io.tapstate.control.core.StartPlanner;
import io.tapstate.control.core.PipelineDraftService;
import io.tapstate.control.core.PipelineDeletionService;
import io.tapstate.control.core.PipelineCatalogService;
import io.tapstate.control.core.PipelineLayoutService;
import io.tapstate.control.core.PipelineLogQueryService;
import io.tapstate.control.core.PipelineChains;
import io.tapstate.control.core.HistoryCursorCodec;
import io.tapstate.control.core.PipelineExplainService;
import io.tapstate.control.core.PipelineHistoryQueryService;
import io.tapstate.control.core.PipelineObservationQueryService;
import io.tapstate.control.core.PipelinePositionService;
import io.tapstate.control.core.PipelineProjectionService;
import io.tapstate.control.core.PipelineRepresentation;
import io.tapstate.control.core.PipelinePreviewService;
import io.tapstate.control.core.PipelineViewService;
import io.tapstate.control.core.ViewCatalogService;
import io.tapstate.control.core.SampleSourceService;
import io.tapstate.control.core.SampleSourceCredentialsProvider;
import io.tapstate.control.core.StateStoreSetupService;
import io.tapstate.control.core.SchemaDiscoveryService;
import io.tapstate.control.core.SchemaQueryService;
import io.tapstate.control.core.ResourceAttributionPolicy;
import io.tapstate.control.core.StateDatabasePolicy;
import io.tapstate.control.core.DataBrowserFollows;
import io.tapstate.control.core.AggregateStepChecks;
import io.tapstate.control.core.DerivedSchemas;
import io.tapstate.control.core.DeploymentProfile;
import io.tapstate.control.core.SourceConnectionResolver;
import io.tapstate.control.core.SchemaDerivation;
import io.tapstate.control.core.SourceDraftService;
import io.tapstate.control.core.SourceConfigRevealAuthorizer;
import io.tapstate.control.core.SourceConfigRevealService;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import tools.jackson.databind.json.JsonMapper;
import io.tapstate.control.core.SourceRepresentation;
import io.tapstate.control.core.SourceSchemaQueryService;
import io.tapstate.control.core.SourceLogQueryService;
import io.tapstate.control.core.SessionService;
import io.tapstate.control.core.SourceProjectionService;
import io.tapstate.control.core.TokenSecrets;
import io.tapstate.control.core.TokenService;
import io.tapstate.control.core.TokenSigner;
import io.tapstate.control.restapi.ControlHttpFace;
import io.tapstate.core.catalog.TapstateCatalog;
import io.tapstate.core.logging.LogSink;
import io.tapstate.core.logging.RingBufferLogSink;
import io.tapstate.core.logging.SecretRedactor;
import io.tapstate.runtime.engine.nest.NestSettings;
import io.tapstate.runtime.probe.ConnectionProbe;
import io.tapstate.runtime.probe.PipelinePreviewProbe;
import io.tapstate.runtime.probe.DataBrowserCollectionsProbe;
import io.tapstate.runtime.probe.DataBrowserFindProbe;
import io.tapstate.runtime.probe.DataBrowserStatsProbe;
import io.tapstate.runtime.probe.DelegatingConnectionProbe;
import io.tapstate.runtime.probe.DelegatingDataBrowserCollectionsProbe;
import io.tapstate.runtime.probe.DelegatingDataBrowserFindProbe;
import io.tapstate.runtime.probe.DelegatingDataBrowserStatsProbe;
import io.tapstate.runtime.probe.DelegatingDataBrowserTailProbe;
import io.tapstate.runtime.probe.DataBrowserTailProbe;
import io.tapstate.runtime.probe.DelegatingSchemaDiscoveryProbe;
import io.tapstate.runtime.probe.SchemaDiscoveryProbe;
import io.tapstate.spi.store.AuditStore;
import io.tapstate.spi.store.DataBrowser;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.messages.ExplanationCatalog;
import io.tapstate.messages.MessageCatalog;
import io.tapstate.messages.ConnectionDiagnosticCatalog;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.ConnectionTestResultStore;
import io.tapstate.spi.store.ConnectionTester;
import io.tapstate.spi.store.CapabilityDeriver;
import io.tapstate.spi.store.ClusterIdentityStore;
import io.tapstate.spi.store.ConnectorCatalogStore;
import io.tapstate.spi.store.ConnectorSpecStore;
import io.tapstate.spi.store.ConnectorRegistry;
import io.tapstate.spi.store.SchemaDiscoverer;
import io.tapstate.spi.store.SchemaStore;
import io.tapstate.spi.store.SessionStore;
import io.tapstate.spi.store.CloudSessionStore;
import io.tapstate.spi.store.SrsManagementViews;
import io.tapstate.spi.store.SrsReplicaSettingsStore;
import io.tapstate.spi.store.StorePort;
import io.tapstate.spi.store.WorkloadClaimStore;
import io.tapstate.spi.store.TokenStore;
import io.tapstate.spi.store.UserStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.lang.Nullable;

import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Clock;
import java.util.concurrent.Executors;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * Wires the control plane into the assembly root: the authentication ports over the store, the control-core
 * services, and the HTTP control face ({@link ControlHttpFace}) that projects the verbs onto an
 * authenticated {@code /api} surface. This is the driver-free service graph the running server exposes
 * under {@code --role=all}.
 *
 * <p>Gated, like the store it stands on, on {@code tapstate.store.mongo.enabled}: the control plane persists
 * to the store, so a run with no store (a substrate check) brings up neither the store nor the control
 * plane. Because the whole face — controllers and the interceptor that guards them — is imported together
 * through {@link ControlHttpFace}, there is no state in which the verb surface is served without the guard:
 * either the store is present and the entire authenticated face comes up, or it is absent and none of it
 * does.
 */
@Configuration
@ConditionalOnProperty(prefix = "tapstate.store.mongo", name = "enabled", matchIfMissing = true)
@EnableConfigurationProperties({ControlAuthProperties.class, ConnectorPluginProperties.class})
// The topology read face reads the cluster id, and a control plane assembled without the engine must
// still be able to stand up; the gate and the properties come from one place for everybody.
@Import({ClusterMembershipConfiguration.class, ControlHttpFace.class})
class ControlPlaneConfiguration {
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private CloudProductOutcomes cloudProductOutcomes;


    private static final Logger LOG = LoggerFactory.getLogger(ControlPlaneConfiguration.class);

    /** The number of random bytes in an ephemeral signing secret when none is configured. */
    private static final int EPHEMERAL_SECRET_BYTES = 32;

    /** The node-local log tail bounds: how many pipelines to retain lines for, and how many lines each. */
    private static final int MAX_LOGGED_PIPELINES = 64;
    private static final int MAX_LOG_LINES_PER_PIPELINE = 200;

    // ---- authentication ports over the store (the counterpart to StoreConfiguration's StorePort) ----

    @Bean
    @org.springframework.boot.autoconfigure.condition.ConditionalOnProperty(prefix = "tapstate.store.mongo", name = "enabled", matchIfMissing = true)
    io.tapstate.control.core.AiProviderService aiProviderService(
            ObjectProvider<io.tapstate.spi.store.AiProviderSettingsStore> stores, AuditGate auditGate) {
        var store = stores.getIfAvailable();
        // An optional provider feature cannot block a runtime whose active backend has no settings adapter.
        return store == null ? null : new io.tapstate.control.core.AiProviderService(store, auditGate);
    }

    @Bean
    MongoAuthStores authStores(MongoConnection storeConnection) {
        return new MongoAuthStores(storeConnection);
    }

    @Bean
    UserStore userStore(MongoAuthStores authStores) {
        return authStores.users();
    }

    @Bean
    TokenStore tokenStore(MongoAuthStores authStores) {
        return authStores.tokens();
    }

    @Bean
    SessionStore sessionStore(MongoAuthStores authStores) {
        return authStores.sessions();
    }

    @Bean
    CloudSessionStore cloudSessionStore(MongoAuthStores authStores, CloudRuntimeSettings cloud) {
        return cloud.cloud() ? authStores.cloudSessions() : null;
    }

    @Bean
    AuditStore auditStore(MongoAuthStores authStores) {
        return authStores.audit();
    }

    @Bean
    ClusterIdentityStore clusterIdentityStore(MongoAuthStores authStores) {
        return authStores.clusterIdentity();
    }

    @Bean
    ClusterIdentityService clusterIdentityService(ClusterIdentityStore store) {
        return new ClusterIdentityService(store);
    }

    /**
     * The topology read face.
     *
     * <p>Both collaborators are optional, and for different reasons. A single-node build keeps no
     * committed membership: one member is the whole cluster, and there is nothing for it to be outside
     * of. An assembly with no engine member -- the control plane brought up on its own -- has no member
     * list to read, and answers that it sees nobody, which is true of it: inventing itself as a
     * one-member cluster would be the control plane reporting a data plane that is not running.
     */
    @Bean
    ClusterTopologyService clusterTopologyService(
            ObjectProvider<HazelcastInstance> member,
            ObjectProvider<ClusterMembershipStore> membership,
            ClusterPipelineTopologyService pipelines,
            ClusterProperties clusterProperties,
            ObjectProvider<io.tapstate.spi.store.ClusterCapacityStore> capacity) {
        HazelcastInstance engine = member.getIfAvailable();
        return new ClusterTopologyService(
                engine == null ? LiveClusterMembers.none() : new HazelcastLiveClusterMembers(engine),
                membership.getIfAvailable(),
                pipelines,
                clusterProperties.getId(), capacity.getIfAvailable());
    }

    /**
     * The pipeline half of the topology read face.
     *
     * <p>Its two optional collaborators mirror the member half's. With no engine there are no runs to
     * report, and a control plane on its own says so rather than inventing an empty execution. With no
     * claim store nothing is fenced -- a single node owns everything it runs and there is nobody to take
     * it from -- so the pipelines are listed with no owner rather than with a fabricated one.
     */
    @Bean
    ClusterPipelineTopologyService clusterPipelineTopologyService(
            ObjectProvider<HazelcastInstance> member,
            ObjectProvider<WorkloadClaimStore> claims,
            StorePort storePort,
            ClusterProperties clusterProperties,
            ObjectProvider<io.tapstate.spi.store.ClusterRecoveryStore> recovery) {
        HazelcastInstance engine = member.getIfAvailable();
        return new ClusterPipelineTopologyService(
                engine == null ? LivePipelineRuns.none() : new HazelcastLivePipelineRuns(engine),
                new StoreBackedPipelineCaptures(storePort),
                claims.getIfAvailable(),
                storePort.desired(),
                clusterProperties.getId(),
                executionPlans(engine),
                clusterProperties.getProfile() == ClusterProperties.Profile.SINGLE ? null : recovery.getIfAvailable());
    }

    /**
     * Where a read face reads the plan of each pipeline's current run from: the cluster's own record of it,
     * whichever member submitted the run, or nowhere on a server that is no cluster member.
     */
    private static ExecutionPlans executionPlans(HazelcastInstance engine) {
        return engine == null ? ExecutionPlans.NONE : new HazelcastExecutionPlans(engine);
    }

    /**
     * The members a run would take part on now, by stable id; none on a server that is no cluster member, and none
     * while this member's engine cannot be asked.
     */
    private static Supplier<List<String>> dataMembers(HazelcastInstance engine) {
        return engine == null ? List::of : () -> ClusterMembershipGate.dataMembersIfReadable(engine);
    }

    // ---- the framework-free primitives bound to their control-ring ports ----

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    PasswordHasher passwordHasher() {
        return new BCryptPasswordHasher();
    }

    @Bean
    TokenSecrets tokenSecrets() {
        return new RandomTokenSecrets();
    }

    @Bean
    SigningSecret signingSecret(ControlAuthProperties properties) {
        return new SigningSecret(resolveSigningSecret(properties));
    }

    @Bean
    TokenSigner tokenSigner(SigningSecret secret, Clock clock) {
        return new HmacTokenSigner(secret.bytes(), HmacTokenSigner.DEFAULT_TTL, clock);
    }

    @Bean
    HistoryCursorCodec historyCursorCodec(SigningSecret secret, Clock clock) {
        return new HistoryCursorCodec(secret.bytes(), clock);
    }

    // ---- the control-core services (stateless, composed over the ports above) ----

    @Bean
    OperationRegistry operationRegistry() {
        return ControlOperations.registry();
    }

    @Bean
    TokenService tokenService(TokenStore tokenStore, TokenSecrets tokenSecrets, Clock clock) {
        return new TokenService(tokenStore, tokenSecrets, clock);
    }

    @Bean
    AccessTokenService accessTokenService(TokenSigner tokenSigner, Clock clock) {
        return new AccessTokenService(tokenSigner, clock);
    }

    @Bean
    SessionService sessionService(
            SessionStore sessionStore, TokenSecrets tokenSecrets, AccessTokenService accessTokens, Clock clock) {
        return new SessionService(sessionStore, tokenSecrets, accessTokens, clock);
    }

    @Bean
    LoginService loginService(
            UserStore userStore, PasswordHasher passwordHasher, AccessTokenService accessTokens) {
        return new LoginService(userStore, passwordHasher, accessTokens);
    }

    @Bean
    AuditGate auditGate(AuditStore auditStore, Clock clock) {
        return new AuditGate(auditStore, clock);
    }

    @Bean
    BootstrapService bootstrapService(UserStore userStore, PasswordHasher passwordHasher, AuditGate auditGate) {
        return new BootstrapService(userStore, passwordHasher, auditGate);
    }

    @Bean
    CredentialAuthenticator credentialAuthenticator(
            TokenService tokenService, TokenSigner tokenSigner, CloudRuntimeSettings cloud,
            ObjectProvider<CloudAuthenticationService> managedAuthentication) {
        // The managed verifier is supplied by the Cloud SDK integration. Until that provider is wired,
        // refusing every credential is the safe behavior: a Cloud runtime must never fall back to the
        // local issuer or accept an on-prem machine token merely because the external client is absent.
        // The Cloud credential surface is the local opaque session. SDK JWT verification is used
        // only while that session is created; workload requests neither validate nor refresh a Cloud JWT.
        return cloud.cloud()
                ? new CredentialAuthenticator(credential -> {
                    CloudAuthenticationService service = managedAuthentication.getIfAvailable();
                    return service == null ? java.util.Optional.empty() : service.authenticate(credential);
                })
                : new CredentialAuthenticator(tokenService, tokenSigner);
    }

    /** Direct on-prem/absent-SDK seam retained for focused assembly tests. */
    CredentialAuthenticator credentialAuthenticator(
            TokenService tokenService, TokenSigner tokenSigner, CloudRuntimeSettings cloud) {
        return cloud.cloud() ? CredentialAuthenticator.refusing()
                : new CredentialAuthenticator(tokenService, tokenSigner);
    }

    @Bean
    AuthenticationMode authenticationMode(CloudRuntimeSettings cloud) {
        return cloud.cloud() ? AuthenticationMode.CLOUD : AuthenticationMode.ON_PREM;
    }

    @Bean
    ApplyService applyService(
            ArtifactStore artifactStore, ConnectorCatalogView connectorCatalogView, AuditGate auditGate,
            SchemaStore schemaStore, @Nullable NestSettings nestSettings,
            SchemaDerivation derivation, LivePipelines livePipelines,
            ResourceAttributionPolicy attribution, StateDatabasePolicy stateDatabasePolicy,
            @Nullable ConnectionProbe connectionProbe) {
        // The online apply validates against the live catalog view (the bundled snapshot union the
        // connectors registered so far), so a connector registered at runtime is honoured without a restart.
        // It also reads the schema store, which is what lets it judge a row expression against the columns
        // its sources were discovered to hold - the one check that cannot run offline.
        // The advisory pass sizes each nest against the budget a pipeline that writes none of its own
        // would run on. Passing the running number rather than a copy is what keeps a deployment that
        // changed it from being advised against the number it used to have.
        // The settings are nullable because the control plane is assembled on its own in deployments
        // that run no engine, and the bean carrying them belongs to the engine's substrate. Sizing
        // still happens there, against the built-in default - which is the number a nest would run on
        // wherever it does run, absent a deployment saying otherwise. Requiring the bean instead would
        // take the whole control plane down in exactly the shape that never nests anything locally.
        NestSettings settings = nestSettings == null ? NestSettings.defaults() : nestSettings;
        // Applying re-derives every pipeline in the batch, whether or not it was written: a source that
        // moved under a pipeline nobody edited leaves that pipeline's content hash byte-identical, so
        // the write is skipped in exactly the case the model most needs refreshing.
        // Beside the sizing, the columns the batch would write: a column whose own name holds a dot
        // lands in a document store as a key that store reads as a path, so the ordinary read for it
        // answers nothing and no index can be declared over it. Nothing downstream of apply says this,
        // and the discovered model already holds the name, so this is the one moment it can be said.
        // Last, how the batch asks its nodes to run where that will not happen as written: a
        // pipeline-level parallelism or batch size nothing reads, and a source asking for parallel reads.
        var service = new ApplyService(connectorCatalogView::merged, artifactStore, auditGate, schemaStore,
                PlanAdvisories.all(
                        new NestSizingAdvisories(settings.entriesHeldInMemory()),
                        new DocumentKeyAdvisories(),
                        new ReservedColumnAdvisories(),
                        new ExecutionAdvisories(),
                        // What each aggregate step will keep in state. Said for every one, since the
                        // state is the only copy of what its totals come from and its size is known
                        // from the definition before anything is deployed.
                        new AggregateSizingAdvisories()),
                derivation, livePipelines, attribution, stateDatabasePolicy,
                stateDatabasePolicy == StateDatabasePolicy.CLOUD ? DeploymentProfile.CLOUD : DeploymentProfile.ON_PREM,
                connectorCatalogView::detail, connectionProbe);
        return cloudProductOutcomes == null ? service : service.onPipelineCreatedWithDefinition(cloudProductOutcomes::created)
                .onPipelineCreationContextAttempt(cloudProductOutcomes::beginPipelineCreationWithContext);
    }

    /** Preserves the direct assembly seam used by focused on-prem wiring tests. */
    ApplyService applyService(
            ArtifactStore artifactStore, ConnectorCatalogView connectorCatalogView, AuditGate auditGate,
            SchemaStore schemaStore, @Nullable NestSettings nestSettings,
            SchemaDerivation derivation, LivePipelines livePipelines) {
        return applyService(artifactStore, connectorCatalogView, auditGate, schemaStore, nestSettings,
                derivation, livePipelines, ResourceAttributionPolicy.onPrem(), StateDatabasePolicy.ON_PREM, null);
    }

    @Bean
    ResourceAttributionPolicy resourceAttributionPolicy(CloudRuntimeSettings cloud) {
        return cloud.cloud()
                ? ResourceAttributionPolicy.managedCloud()
                : ResourceAttributionPolicy.onPrem();
    }

    @Bean
    StateDatabasePolicy stateDatabasePolicy(CloudRuntimeSettings cloud) {
        return cloud.cloud() ? StateDatabasePolicy.CLOUD : StateDatabasePolicy.ON_PREM;
    }

    @Bean
    ArtifactQueryService artifactQueryService(ArtifactStore artifactStore) {
        return new ArtifactQueryService(artifactStore);
    }

    @Bean
    SourceConfigRevealAuthorizer sourceConfigRevealAuthorizer() {
        return SourceConfigRevealAuthorizer.denyAll();
    }

    @Bean
    SourceConfigRevealService sourceConfigRevealService(
            SourceConfigRevealAuthorizer authorizer, ArtifactStore artifactStore) {
        return new SourceConfigRevealService(authorizer, artifactStore);
    }

    /**
     * The one reading of which pipelines are up, shared by every guard that refuses a change to what a
     * live pipeline is running on. Assembled here so the refusals cannot be wired to different readings.
     */
    @Bean
    LivePipelines livePipelines(StorePort storePort) {
        return new LivePipelines(storePort.desired(), storePort.state());
    }

    @Bean
    ArtifactMutationService artifactMutationService(
            ArtifactStore artifactStore, StorePort storePort, AuditGate auditGate,
            ObjectProvider<DataBrowserFollows> follows, ObjectProvider<ArtifactMutationService.PipelineDeletion> pipelines) {
        // The removal takes the same artifact store bean apply writes through, so both paths see one
        // view of a resource. The dependent bookkeeping a removed pipeline owns is reclaimed straight
        // off the store port: those facets have no service in front of them.
        return new ArtifactMutationService(
                artifactStore, storePort.desired(), storePort.state(), storePort.observations(),
                storePort.layouts(), storePort.meta(), storePort.derivedSchemas(), storePort.rateHistory(),
                auditGate, follows.getIfAvailable(() -> DataBrowserFollows.NONE), pipelines.getIfAvailable());
    }

    @Bean
    StoreBackedDerivedSchemas derivedSchemas(StorePort storePort, AuditGate auditGate) {
        // Wired on the control plane rather than beside the data plane on purpose: the read exists to be
        // available when a start has just been refused, which is exactly the moment a data plane may not
        // be running at all.
        return new StoreBackedDerivedSchemas(storePort, auditGate);
    }

    @Bean
    AggregateStepChecks aggregateStepChecks(ObjectProvider<HazelcastInstance> member, AuditGate auditGate) {
        // Answered by the running step on whichever member runs it; a node with no data plane has no
        // member to ask through and says the step is not running.
        return new ClusterAggregateStepChecks(member.getIfAvailable(), auditGate);
    }

    @Bean
    SourceDraftService sourceDraftService(ConnectorCatalogView connectorCatalogView) {
        return new SourceDraftService(connectorCatalogView::merged);
    }

    // ---- the connector plane: the R5 synchronous connection-test verb, wired end to end ----
    // control-core service -> runtime probe -> adapter-pdk tester -> provisioner -> connector registry.
    // The PDK types stay inside the adapter-pdk beans; the runtime and control rings see only ports.

    @Bean(destroyMethod = "close")
    LocalConnectorRuntime localConnectorRuntime(StorePort storePort, ConnectorIntrospector introspector,
            ConnectorPluginProperties properties, ClusterProperties cluster, ConnectorCatalogStore catalog,
            ConnectorSpecStore specs, ConnectorCatalogBackground support, CloudRuntimeSettings cloud) throws java.io.IOException {
        if (!(storePort instanceof ThreeLayerStorePort backed) || cluster.getProfile() != ClusterProperties.Profile.SINGLE)
            return null;
        if (cloud.cloud() && !java.nio.file.Files.isRegularFile(
                properties.getSeedDir().toAbsolutePath().normalize().resolveSibling("release").resolve("connectors.lock.json")))
            return null;
        var local = new LocalConnectorArtifacts(properties.getPluginsDir(), introspector, catalog, specs,
                backed.connectorHoldings(), cluster.getNodeId() == null ? "single-member" : cluster.getNodeId().trim(),
                backed::copyLegacyConnectorArtifact, () -> java.util.stream.Stream.concat(
                        support.admittedIds().stream(), properties.getAlsoAcceptIds().stream()).distinct().toList(),
                ConnectorCatalogBackground.hostApiVersion());
        return new LocalConnectorRuntime(local, properties.getSeedDir(), cloud.cloud() ? null : properties.getDropDir(),
                () -> local.reclaim(support.loaderRetirementEligibleIds(), backed::retainedConnectorArtifacts));
    }

    @Bean
    ConnectorRegistry connectorRegistry(StorePort storePort, ConnectorCatalogStore catalog,
                                        ConnectorPluginProperties properties, CloudRuntimeSettings cloud,
                                        org.springframework.beans.factory.ObjectProvider<LocalConnectorRuntime> local) {
        var runtime = local.getIfAvailable();
        if (runtime != null) return runtime.artifacts().registryView();
        return cloud.cloud() ? new BundledConnectorRegistry(catalog, properties.getSeedDir()) : storePort.connectors();
    }

    @Bean
    ConnectorCatalogStore connectorCatalogStore(StorePort storePort) {
        return storePort.connectorCatalog();
    }

    @Bean
    ConnectorSpecStore connectorSpecStore(StorePort storePort) {
        return storePort.connectorSpecs();
    }

    @Bean
    PdkCapabilityDeriver capabilityDeriver(ConnectorProvisioner provisioner) {
        return new PdkCapabilityDeriver(provisioner);
    }

    @Bean
    ConnectorCatalogView connectorCatalogView(
            ConnectorCatalogStore connectorCatalogStore, ConnectorSpecStore connectorSpecStore,
            ConnectorRegistry connectorRegistry, CloudRuntimeSettings cloud, ConnectorCatalogBackground support,
            org.springframework.beans.factory.ObjectProvider<LocalConnectorRuntime> local) {
        // The online catalog view = the bundled snapshot overlaid with the rows derived for registered
        // connectors, read live; the offline native CLI keeps reading only the bundled snapshot.
        var runtime = local.getIfAvailable();
        return new ConnectorCatalogView(TapstateCatalog.load(),
                runtime == null ? connectorCatalogStore : runtime.view(connectorCatalogStore, support),
                connectorSpecStore, connectorRegistry, cloud.cloud() || runtime != null);
    }

    @Bean
    ConnectionTestResultStore connectionTestResultStore(StorePort storePort) {
        return storePort.connectionTestResults();
    }

    @Bean
    ConnectorIntrospector connectorIntrospector() {
        return new ConnectorIntrospector();
    }

    @Bean
    ConnectorProvisioner connectorProvisioner(
            ConnectorRegistry registry, ConnectorIntrospector introspector, ConnectorPluginProperties properties,
            CloudRuntimeSettings cloud, org.springframework.beans.factory.ObjectProvider<LocalConnectorRuntime> local) {
        var runtime = local.getIfAvailable();
        if (runtime != null) return runtime.artifacts();
        return new RegistryConnectorProvisioner(registry, introspector, properties.getPluginsDir(),
                properties.getSeedDir(), cloud.cloud());
    }

    // The startup seed sweep: the release's connectors/ directory goes through the same
    // register-if-absent path an explicit register uses, so restarts and concurrent nodes are harmless.

    @Bean(initMethod = "start", destroyMethod = "close")
    ConnectorCatalogBackground connectorCatalogBackground(ConnectorPluginProperties properties, Clock clock) {
        return new ConnectorCatalogBackground(properties.getPluginsDir().toAbsolutePath().normalize().getParent(), clock);
    }

    @Bean(destroyMethod = "close")
    ConnectorCenterRuntime connectorCenterRuntime(ConnectorCatalogBackground remote, CloudRuntimeSettings cloud,
            org.springframework.beans.factory.ObjectProvider<LocalConnectorRuntime> local) {
        var runtime = local.getIfAvailable();
        return runtime == null ? null : new ConnectorCenterRuntime(remote, runtime.artifacts(), cloud.cloud());
    }

    @Bean
    io.tapstate.control.core.ConnectorCenterService connectorCenterService(AuditGate audit,
            org.springframework.beans.factory.ObjectProvider<ConnectorCenterRuntime> center) {
        var runtime = center.getIfAvailable();
        return runtime == null ? null : new io.tapstate.control.core.ConnectorCenterService(runtime, audit);
    }

    @Bean
    ConnectorArtifactRegistrar connectorArtifactRegistrar(
            ConnectorRegistry registry, ConnectorIntrospector introspector,
            CapabilityDeriver capabilityDeriver, ConnectorCatalogStore connectorCatalogStore,
            ConnectorSpecStore connectorSpecStore, ConnectorPluginProperties properties, ConnectorCatalogBackground catalog) {
        return new ConnectorArtifactRegistrar(
                registry, introspector, capabilityDeriver, connectorCatalogStore, connectorSpecStore,
                catalog::admittedIds, properties.getAlsoAcceptIds());
    }

    @Bean
    SeedConnectorSweep seedConnectorSweep(ConnectorArtifactRegistrar registrar, PdkCapabilityDeriver deriver,
                                         CloudRuntimeSettings cloud) {
        int workers = Math.max(1, Runtime.getRuntime().availableProcessors());
        return cloud.cloud() ? new SeedConnectorSweep(artifact -> registrar.registerBundled(artifact, deriver), workers)
                : new SeedConnectorSweep(registrar, workers);
    }

    @Bean
    SeedSweepRunner seedSweepRunner(
            SeedConnectorSweep sweep, ConnectorPluginProperties properties, CloudRuntimeSettings cloud,
            ConnectorRegistry registry, ConnectorCatalogStore catalog, ConnectorSpecStore specs, CapabilityDeriver deriver,
            ConnectorCatalogBackground support, org.springframework.core.env.Environment environment,
            org.springframework.beans.factory.ObjectProvider<LocalConnectorRuntime> local) {
        var runtime = local.getIfAvailable();
        var readiness = cloud.cloud()
                ? CloudConnectorSeedReadiness.checkedRelease(
                        properties.getSeedDir(), registry, runtime == null ? catalog : runtime.view(catalog, support), specs, deriver,
                        "true".equals(environment.getProperty(WebDistribution.DEVELOPMENT_CONFIRMATION_PROPERTY)))
                : null;
        return new SeedSweepRunner(sweep, properties.getSeedDir(), readiness, runtime);
    }

    @Bean
    ViewStoreSeedRunner viewStoreSeedRunner(
            ArtifactStore artifactStore, MongoProperties mongoProperties, CloudRuntimeSettings cloud) {
        // The managed ArtifactStore, not the raw one behind it. Reaching past the decorator would make
        // this the one write in the process that skips secret tracking -- and the resource it writes is
        // built from the deployment's own store URI, which is the last one that should be the exception.
        // It changes nothing observable while the mongodb catalog marks `uri` non-secret; what it
        // removes is a seam where a later change to that marking would silently not apply here.
        // Only on-prem deployments seed a views Source. Cloud never publishes its metadata
        // connection as a Source and leaves any existing views resource untouched on restart.
        if (cloud.cloud()) return new ViewStoreSeedRunner(artifactStore, null, null, false);
        return new ViewStoreSeedRunner(artifactStore, mongoProperties.getUri(), mongoProperties.getTlsCaFile());
    }

    @Bean
    ConnectorRegisterService connectorRegisterService(ConnectorArtifactRegistrar registrar, AuditGate auditGate,
                                                       CloudRuntimeSettings cloud,
                                                       org.springframework.beans.factory.ObjectProvider<LocalConnectorRuntime> local) {
        var runtime = local.getIfAvailable();
        return new ConnectorRegisterService(cloud.cloud() ? (artifact, source) -> {
            throw new io.tapstate.core.common.TapstateException(ConnectorError.CLOUD_UPLOAD_DISABLED, java.util.Map.of(), null);
        } : runtime == null ? registrar : runtime.artifacts(), auditGate);
    }

    @Bean
    ConnectionTester connectionTester(ConnectorProvisioner provisioner, Clock clock,
            org.springframework.beans.factory.ObjectProvider<DefaultSourceVerification> verification,
            org.springframework.beans.factory.ObjectProvider<PdkConnectionTester.DefaultSourceSlot> slots,
            org.springframework.beans.factory.ObjectProvider<IsolatedConnectionDiagnostics.Active> diagnostics) {
        java.util.function.Predicate<io.tapstate.spi.store.ConnectionConfig> managed = config -> {
            var current = verification.getIfAvailable(); return current != null && current.manages(config);
        };
        var slot = slots.getIfAvailable();
        if (diagnostics.getIfAvailable() != null) {
            return new PdkConnectionTester(provisioner, clock, managed, java.util.Objects.requireNonNull(slot),
                    org.springframework.context.i18n.LocaleContextHolder::getLocale);
        }
        return slot == null ? new PdkConnectionTester(provisioner, clock, managed) : new PdkConnectionTester(provisioner, clock, managed, slot);
    }

    @Bean
    ConnectionProbe connectionProbe(ConnectionTester tester) {
        return new DelegatingConnectionProbe(tester);
    }

    @Bean
    ConnectorConfigValidator connectorConfigValidator(ConnectorCatalogView connectorCatalogView) {
        return new ConnectorConfigValidator(connectorCatalogView::merged);
    }

    @Bean
    ConnectionTestService connectionTestService(
            ConnectionProbe probe, ConnectionTestResultStore resultStore, AuditGate auditGate,
            ConnectorConfigValidator configValidator, SourceConnectionResolver sourceConnections,
            org.springframework.beans.factory.ObjectProvider<ConnectionTestService.Observer> observers, ConnectionTester tester,
            org.springframework.beans.factory.ObjectProvider<IsolatedConnectionDiagnostics.Active> diagnostics) {
        var observer = observers.getIfAvailable(() -> ignored -> ConnectionTestService.Attempt.NONE);
        var guarded = new ConnectionTestService.Observer() {
            @Override public boolean manages(io.tapstate.spi.store.ConnectionConfig config) { return observer.manages(config); }
            @Override public ConnectionTestService.Attempt begin(io.tapstate.spi.store.ConnectionConfig config) {
                if (observer.manages(config) && tester instanceof PdkConnectionTester pdk && !pdk.defaultTestAvailable())
                    throw new io.tapstate.core.common.TapstateException(io.tapstate.adapters.pdk.ConnectorError.INSTANCES_BUSY,
                            java.util.Map.of("connector", config.connectorId(), "timeout", "0s"), null);
                return observer.begin(config);
            }
        };
        var catalog = MessageCatalog.bundled();
        boolean candidate = diagnostics.getIfAvailable() != null;
        java.util.function.UnaryOperator<String> testText = candidate
                ? text -> catalog.renderConnectorTestText(text, org.springframework.context.i18n.LocaleContextHolder.getLocale())
                : catalog::renderConnectorTestText;
        var service = new ConnectionTestService(probe, resultStore, auditGate, configValidator, sourceConnections,
                guarded, testText, !candidate ? ignored -> java.util.Map.of()
                        : failure -> ConnectionDiagnosticCatalog.bundled().snapshot(failure,
                                org.springframework.context.i18n.LocaleContextHolder.getLocale()));
        return cloudProductOutcomes == null ? service : service.onPublishedResult(cloudProductOutcomes::connection)
                .onRequestedTestWithContext(cloudProductOutcomes::beginConnectionTestWithContext);
    }

    @Bean
    ConnectionTestResultQueryService connectionTestResultQueryService(ConnectionTestResultStore resultStore,
            org.springframework.beans.factory.ObjectProvider<DefaultSourceVerification> verification) {
        return new ConnectionTestResultQueryService(resultStore, id -> {
            var current = verification.getIfAvailable(); return current == null || current.canReadReport(id);
        });
    }

    // The schema-discovery half of the connection plane: the same provisioner feeds the PDK discoverer,
    // injected into the runtime seam; discovered models persist through the schema store.

    @Bean
    SchemaStore schemaStore(StorePort storePort) {
        return storePort.schemas();
    }

    @Bean
    SchemaDiscoverer schemaDiscoverer(ConnectorProvisioner provisioner) {
        return new PdkSchemaDiscoverer(provisioner);
    }

    @Bean
    SchemaDiscoveryProbe schemaDiscoveryProbe(SchemaDiscoverer discoverer) {
        return new DelegatingSchemaDiscoveryProbe(discoverer);
    }

    @Bean
    SchemaDiscoveryService schemaDiscoveryService(
            SchemaDiscoveryProbe probe, SchemaStore schemaStore, AuditGate auditGate, Clock clock,
            ConnectorConfigValidator configValidator, SourceConnectionResolver sourceConnections) {
        return new SchemaDiscoveryService(
                probe, schemaStore, auditGate, clock, configValidator, sourceConnections);
    }

    @Bean
    SourceConnectionResolver sourceConnectionResolver(
            ArtifactStore artifactStore, ConnectorCatalogView connectorCatalogView) {
        return new SourceConnectionResolver(artifactStore, connectorCatalogView::merged);
    }

    @Bean
    SchemaQueryService schemaQueryService(SchemaStore schemaStore) {
        return new SchemaQueryService(schemaStore);
    }

    @Bean
    SourceSchemaQueryService sourceSchemaQueryService(ArtifactStore artifactStore, SchemaStore schemaStore) {
        return new SourceSchemaQueryService(artifactStore, schemaStore);
    }

    @Bean SourceLogQueryService sourceLogQueryService(StorePort storePort, DataBrowser browser) {
        return new SourceLogQueryService(storePort, new SourceLogQueryService.ReplicaAccess() {
            @Override public Optional<SrsManagementViews.Replica> read(String source, String capture, String table) {
                return storePort.srsManagement().replica(source, capture, table, browser);
            }

            @Override public Optional<SrsManagementViews.Replica> update(String source, String capture, String table,
                    boolean enabled, SrsReplicaSettingsStore.RowKey key, Long expectedKeyVersion) {
                return storePort.srsManagement().update(source, capture, table, enabled, key, expectedKeyVersion, browser);
            }

            @Override public Optional<SrsManagementViews.Replica> rebuild(String source, String capture, String table,
                    long expectedKeyVersion, long expectedGeneration, long configurationRevision) {
                return storePort.srsManagement().rebuild(source, capture, table, expectedKeyVersion, expectedGeneration,
                        configurationRevision, browser);
            }
        });
    }

    // The read face over a declared source's own database. Unlike the two connection probes, the browser
    // holds live state between calls — a pool of initialized connector instances — so the assembly root
    // owns its shutdown; the three probes share that one browser rather than holding one each, which is
    // also why only the browser bean closes.

    @Bean(destroyMethod = "close")
    DataBrowser dataBrowser(ConnectorProvisioner provisioner) {
        return new PdkDataBrowser(provisioner);
    }

    @Bean
    DataBrowserCollectionsProbe dataBrowserCollectionsProbe(DataBrowser browser) {
        return new DelegatingDataBrowserCollectionsProbe(browser);
    }

    @Bean
    DataBrowserStatsProbe dataBrowserStatsProbe(DataBrowser browser) {
        return new DelegatingDataBrowserStatsProbe(browser);
    }

    @Bean
    DataBrowserFindProbe dataBrowserFindProbe(DataBrowser browser) {
        return new DelegatingDataBrowserFindProbe(browser);
    }

    @Bean
    DataBrowserTailProbe dataBrowserTailProbe(DataBrowser browser) {
        return new DelegatingDataBrowserTailProbe(browser);
    }

    @Bean
    DataBrowserService dataBrowserService(
            ArtifactStore artifactStore, SchemaStore schemaStore,
            DataBrowserCollectionsProbe collectionsProbe,
            DataBrowserStatsProbe statsProbe, DataBrowserFindProbe findProbe,
            DataBrowserTailProbe tailProbe, SourceConnectionResolver sourceConnections) {
        // The schema store is read, never written, from here: a listing reports what the last discovery
        // found and never runs one, which would turn a read into an audited write.
        return new DataBrowserService(
                artifactStore, schemaStore, collectionsProbe, statsProbe, findProbe, tailProbe,
                sourceConnections);
    }

    @Bean
    PipelineLifecycleService pipelineLifecycleService(
            ArtifactQueryService artifactQueryService, StorePort storePort, AuditGate auditGate) {
        return new PipelineLifecycleService(artifactQueryService, storePort.desired(), auditGate,
                storePort.state()::read);
    }

    @Bean
    DraftModelPlanner draftModelPlanner(StorePort store) {
        return new DraftModelPlanner(store);
    }

    @Bean
    io.tapstate.control.core.DraftNodeModels draftNodeModels(StorePort store, DraftModelPlanner planner) {
        return new io.tapstate.control.core.DraftNodeModels(store::draftModels, planner::plan);
    }

    @Bean(initMethod = "start", destroyMethod = "close")
    DraftModelWorker draftModelWorker(StorePort store, DraftModelPlanner planner, Clock clock) {
        return new DraftModelWorker(store, draft -> planner.plan(draft, null), clock);
    }

    @Bean
    PipelineDraftService pipelineDraftService(
            StorePort storePort, ArtifactQueryService artifacts, AuditGate auditGate, ApplyService applyService) {
        var service = new PipelineDraftService(storePort.drafts(), artifacts, auditGate, applyService);
        return cloudProductOutcomes == null ? service
                : service.onFirstPublicationContextAttempt(cloudProductOutcomes::beginPipelineCreationWithContext);
    }

    @Bean
    PipelineDeletionService pipelineDeletionService(
            ArtifactQueryService artifacts,
            ArtifactMutationService mutations,
            PipelineDraftService drafts) {
        return new PipelineDeletionService(artifacts, mutations, drafts);
    }

    @Bean
    PipelinePreviewService pipelinePreviewService(
            ApplyService applyService, PipelinePreviewProbe probe, Clock clock) {
        return new PipelinePreviewService(applyService, probe, clock);
    }

    @Bean
    PipelineCatalogService pipelineCatalogService(
            ArtifactQueryService artifacts,
            PipelineDraftService pipelineDrafts,
            PipelineObservationQueryService observations,
            StorePort storePort) {
        return new PipelineCatalogService(
                artifacts, pipelineDrafts, observations, storePort);
    }

    @Bean
    PipelineObservationQueryService pipelineObservationQueryService(
            ArtifactQueryService artifactQueryService, StorePort storePort, ObjectProvider<HazelcastInstance> member,
            ObjectProvider<io.tapstate.control.core.PipelineStatusDiagnostics> diagnostics) {
        HazelcastInstance engine = member.getIfAvailable();
        var observations = storePort.observations();
        var statusDiagnostics = diagnostics.getIfAvailable(() -> io.tapstate.control.core.PipelineStatusDiagnostics.NONE);
        if (storePort instanceof ThreeLayerStorePort scoped) {
            return new PipelineObservationQueryService(artifactQueryService, observations,
                    executionPlans(engine), dataMembers(engine), statusDiagnostics, Clock.systemUTC(), scoped::readSnapshot);
        }
        return new PipelineObservationQueryService(artifactQueryService, observations,
                executionPlans(engine), dataMembers(engine), statusDiagnostics);
    }

    @Bean
    PipelineHistoryQueryService pipelineHistoryQueryService(
            ArtifactQueryService artifactQueryService,
            StorePort storePort,
            MetricsHistoryProperties history,
            Clock clock,
            HistoryCursorCodec cursors) {
        return new PipelineHistoryQueryService(
                artifactQueryService, storePort.rateHistory(), history.getSampleInterval(), clock, cursors);
    }

    @Bean
    io.tapstate.control.core.PipelineNodeHistoryQuery pipelineNodeHistoryQuery(
            ArtifactQueryService artifacts, StorePort store, Clock clock) {
        return new NativeNodeHistoryQuery(artifacts, store instanceof ThreeLayerStorePort scoped ? scoped : null, clock);
    }

    @Bean
    PipelineExplainService pipelineExplainService(
            ArtifactQueryService artifactQueryService, StorePort storePort, Clock clock,
            ObjectProvider<HazelcastInstance> member) {
        ExplanationCatalog messages = ExplanationCatalog.bundled();
        HazelcastInstance engine = member.getIfAvailable();
        java.util.function.Predicate<String> stopPending = storePort instanceof ThreeLayerStorePort nativeStore
                ? nativeStore::stopPendingForExplain
                : pipeline -> storePort.desired().read(pipeline)
                        .filter(intent -> intent.targetState() == io.tapstate.core.lifecycle.PipelineState.STOPPED)
                        .flatMap(intent -> storePort.state().read(pipeline))
                        .filter(checkpoint -> io.tapstate.core.lifecycle.StateJson.parse(checkpoint.stateJson())
                                != io.tapstate.core.lifecycle.PipelineState.STOPPED)
                        .isPresent();
        return new PipelineExplainService(artifactQueryService, storePort.observations(), clock, messages::render,
                executionPlans(engine), dataMembers(engine), stopPending);
    }

    /**
     * Which chains a pipeline reads — the one part of the resume-point face that has to be resolved
     * here, because a chain's identity comes from the connector config, the selected tables and the srs
     * key, and this is where the sides that fill and read a chain both derive it.
     */
    @Bean
    PipelineChains pipelineChains(StorePort storePort) {
        return new StoreBackedPipelineChains(storePort);
    }

    /**
     * Which tables a pipeline writes, named by the topology build's own derivation -- resolved here for
     * the reason the chains above are: the side that binds a sink is the one that knows its table names.
     */
    @Bean
    PipelineOutputNames pipelineOutputNames(StorePort storePort, CloudRuntimeSettings cloud) {
        return new StoreBackedPipelineOutputNames(storePort, cloud.cloud());
    }

    @Bean
    PipelineWriteTargets pipelineWriteTargets(StorePort storePort, CloudRuntimeSettings cloud, ConnectorProvisioner connectors) {
        return new StoreBackedPipelineWriteTargets(storePort, cloud.cloud(), connectors);
    }

    /**
     * A person's start: the registered start checks, evaluated against how the start would load each
     * target and what each target holds, looked at through the data browser's own reads. The checks run
     * on virtual threads, one per check and one per target probed, so a slow target holds up nothing but
     * its own finding.
     */
    @Bean
    PipelineStartService pipelineStartService(PipelineLifecycleService lifecycle, PipelineChains pipelineChains,
            PipelineWriteTargets pipelineWriteTargets, StorePort storePort, DataBrowserService dataBrowserService,
            ApplyService applyService, AuditGate auditGate, Clock clock, ConnectorProvisioner connectorProvisioner) {
        MessageCatalog catalog = MessageCatalog.bundled();
        var meta = storePort.meta();
        var planner = storePort instanceof ThreeLayerStorePort nativeStore
                && pipelineChains instanceof StoreBackedPipelineChains chains
                && pipelineWriteTargets instanceof StoreBackedPipelineWriteTargets targets
                ? new StartPlanner((pipeline, scope) -> targets.capture(nativeStore, chains, pipeline, scope))
                : new StartPlanner(pipelineChains, meta, pipelineWriteTargets);
        var checks = new java.util.ArrayList<>(StartChecks.registered(
                new StoreBackedTargetIdentities(storePort, connectorProvisioner)));
        if (storePort instanceof ThreeLayerStorePort nativeStore && nativeStore.signedJoins())
            checks.add(new JoinTargetCheck(nativeStore, connectorProvisioner));
        if (storePort instanceof ThreeLayerStorePort nativeStore && nativeStore.cdcStartAdmissionEnabled()) {
            checks.add(new io.tapstate.control.core.CdcStartCheck());
        }
        StartCheckEvaluator evaluator = new StartCheckEvaluator(checks,
                planner,
                new DataBrowserTargetProbe(dataBrowserService),
                (code, params) -> catalog.render(code, params).message(),
                Executors.newVirtualThreadPerTaskExecutor(), clock);
        // A definition a start's answer changes is written together with the pipeline's draft, so the
        // editor's next publish neither undoes the answer nor is refused for being based on the old one.
        return new PipelineStartService(lifecycle, evaluator,
                new DraftSyncingDefinitionWriter(applyService, storePort.drafts(), auditGate, clock),
                ControlPlaneConfiguration::logAcceptedCdcWarnings);
    }

    private static void logAcceptedCdcWarnings(io.tapstate.spi.store.PipelineIntentScope scope,
            List<io.tapstate.control.core.StartFinding> findings) {
        var log = org.slf4j.LoggerFactory.getLogger("io.tapstate.app.CdcStartAdmission");
        var pipelineKey = io.tapstate.core.logging.PipelineAttribution.MDC_KEY;
        var generationKey = io.tapstate.core.logging.PipelineAttribution.STATE_GENERATION_MDC_KEY;
        var previousPipeline = org.slf4j.MDC.get(pipelineKey);
        var previousGeneration = org.slf4j.MDC.get(generationKey);
        org.slf4j.MDC.put(pipelineKey, scope.pipelineId());
        org.slf4j.MDC.put(generationKey, Long.toString(scope.stateGeneration()));
        try {
            findings.forEach(finding -> log.warn("CDC startup warning {}: {}", finding.code().code(), finding.params()));
        } finally {
            if (previousPipeline == null) org.slf4j.MDC.remove(pipelineKey);
            else org.slf4j.MDC.put(pipelineKey, previousPipeline);
            if (previousGeneration == null) org.slf4j.MDC.remove(generationKey);
            else org.slf4j.MDC.put(generationKey, previousGeneration);
        }
    }

    @Bean
    PipelinePositionService pipelinePositionService(PipelineChains pipelineChains, StorePort storePort,
            LivePipelines livePipelines, AuditGate auditGate, ObjectProvider<PipelinePositionService.WriteBack> nativeWrites) {
        return new PipelinePositionService(
                pipelineChains, storePort.meta(), storePort.artifacts(), livePipelines, auditGate, nativeWrites.getIfAvailable());
    }

    // ---- the node-local log tail: the sink, the appender that feeds it, and the read face over it ----

    /**
     * The one in-process log sink for this node. It is node-local, not store-backed: logs are not fanned
     * into the shared store like the other observation reads, so this bean is both fed (by the appender) and
     * read (by the logs read face) in-process.
     */
    @Bean
    LogSink logSink() {
        return new RingBufferLogSink(MAX_LOGGED_PIPELINES, MAX_LOG_LINES_PER_PIPELINE);
    }

    @Bean
    SecretRedactor secretRedactor() {
        return RedactingLogConverter.redactor(
                (ch.qos.logback.classic.LoggerContext) org.slf4j.LoggerFactory.getILoggerFactory());
    }

    @Bean
    ArtifactStore artifactStore(
            StorePort storePort, ConnectorCatalogView connectorCatalogView, SecretRedactor secretRedactor) {
        return new SecretTrackingArtifactStore(
                storePort.artifacts(), connectorCatalogView::merged, secretRedactor);
    }

    /** Attaches the pipeline log appender to the logging backend so the sink is fed; detaches on shutdown. */
    @Bean
    PipelineLogCapture pipelineLogCapture(LogSink logSink, SecretRedactor secretRedactor) {
        return new PipelineLogCapture(logSink, secretRedactor);
    }

    @Bean
    PipelineLogQueryService pipelineLogQueryService(LogSink logSink, ObjectProvider<NativeBusinessContext> business) {
        var nativeContext = business.getIfAvailable();
        return nativeContext == null ? new PipelineLogQueryService(logSink)
                : PipelineLogQueryService.scoped(logSink, nativeContext::pipelineLogWindow);
    }

    @Bean
    SourceRepresentation sourceRepresentation(ConnectorCatalogView connectorCatalogView) {
        return new SourceRepresentation(connectorCatalogView::merged);
    }

    @Bean
    SourceProjectionService sourceProjectionService(
            ApplyService applyService,
            ArtifactQueryService artifactQueryService,
            ArtifactMutationService artifactMutationService,
            SourceRepresentation representation, StorePort storePort) {
        return new SourceProjectionService(
                applyService, artifactQueryService, artifactMutationService, representation,
                storePort instanceof ThreeLayerStorePort nativeStore ? nativeStore::sourceLogDisabled : () -> {});
    }

    @Bean
    SampleSourceCredentialsProvider sampleSourceCredentialsProvider(
            CloudRuntimeSettings cloudSettings, JsonMapper objectMapper,
            @Value("${tapstate.sample.host:113.98.206.139}") String host,
            @Value("${tapstate.sample.password:}") String password) {
        if (cloudSettings.cloud()) {
            return new CloudSampleSourceCredentialsProvider(cloudSettings, objectMapper);
        }
        return new ConfiguredSampleSourceCredentialsProvider(host, password);
    }

    @Bean
    SampleSourceService sampleSourceService(SourceProjectionService sources, SchemaDiscoveryService discovery,
            ConnectionTestService connections, ConnectorCatalogView connectors,
            SampleSourceCredentialsProvider credentialsProvider) {
        return new SampleSourceService(sources, discovery, connections, connectors, credentialsProvider);
    }

    @Bean
    StateStoreSetupService stateStoreSetupService(ApplyService apply, ArtifactQueryService artifacts,
            SourceRepresentation representation, ConnectionTestService connections,
            CloudRuntimeSettings cloud) {
        return new StateStoreSetupService(apply, artifacts, representation,
                cloud.cloud() ? DeploymentProfile.CLOUD : DeploymentProfile.ON_PREM, connections);
    }

    @Bean
    PipelineRepresentation pipelineRepresentation() {
        return new PipelineRepresentation();
    }

    @Bean
    PipelineViewService pipelineViewService(
            ArtifactQueryService artifactQueryService,
            PipelineRepresentation representation,
            PipelineObservationQueryService observations, PipelineOutputNames outputNames) {
        return new PipelineViewService(artifactQueryService, representation, observations, outputNames);
    }

    @Bean
    ViewCatalogService viewCatalogService(ArtifactQueryService artifacts,
            PipelineObservationQueryService observations, DataBrowserService browser,
            PipelineOutputNames outputNames, StorePort store, MetricsHistoryProperties history, Clock clock,
            ObjectProvider<HazelcastInstance> members) {
        var delivery = new io.tapstate.control.core.ViewDeliveryHistory(store.rateHistory(), clock,
                history.getSampleInterval(), selection -> {
                    var member = members.getIfAvailable();
                    if (member == null) return null;
                    var job = member.getJet().getJob(selection.pipeline());
                    if (job == null || job.getStatus() != com.hazelcast.jet.core.JobStatus.RUNNING
                            || !io.tapstate.runtime.engine.Engine.matchesMonitorDefinition(job, selection.definition())) return null;
                    var id = io.tapstate.runtime.engine.JetLiveExecution.current(member, job.getId());
                    return id.isPresent() ? new io.tapstate.core.lifecycle.RateSample.StartupEvidence(
                            job.getId(), id.getAsLong(), null) : null;
                });
        return new ViewCatalogService(artifacts, observations, browser, outputNames, clock, delivery);
    }

    @Bean
    PipelineProjectionService pipelineProjectionService(
            ApplyService applyService,
            ArtifactQueryService artifactQueryService,
            PipelineRepresentation representation,
            PipelineViewService pipelineViewService, StorePort storePort, AuditGate auditGate, Clock clock) {
        return new PipelineProjectionService(applyService, artifactQueryService, representation, pipelineViewService,
                new DraftSyncingDefinitionWriter(applyService, storePort.drafts(), auditGate, clock));
    }

    @Bean
    PipelineLayoutService pipelineLayoutService(PipelineViewService pipelines, StorePort storePort) {
        return new PipelineLayoutService(pipelines, storePort.layouts());
    }

    /**
     * The signing secret from configuration, or a fresh random one when none is set. An unset secret is a
     * working single-node default, not an error — but session tokens then do not outlive a restart nor
     * cross nodes, so a warning names the trade-off.
     */
    private static byte[] resolveSigningSecret(ControlAuthProperties properties) {
        String configured = properties.getJwtSecret();
        if (configured != null && !configured.isBlank()) {
            return configured.getBytes(StandardCharsets.UTF_8);
        }
        byte[] ephemeral = new byte[EPHEMERAL_SECRET_BYTES];
        new SecureRandom().nextBytes(ephemeral);
        LOG.warn("No tapstate.control.auth.jwt-secret is configured; signing session tokens with an ephemeral "
                + "secret. Tokens will not survive a restart or work across nodes -- set a secret for a "
                + "restart-stable or multi-node deployment.");
        return ephemeral;
    }

    /** One startup key shared by session tokens and independently domain-separated history cursors. */
    static final class SigningSecret {
        private final byte[] bytes;

        SigningSecret(byte[] bytes) {
            this.bytes = bytes.clone();
        }

        byte[] bytes() {
            return bytes.clone();
        }
    }
}
