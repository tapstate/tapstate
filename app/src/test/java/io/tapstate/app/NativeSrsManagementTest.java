package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.StoreError;
import io.tapstate.control.core.ApplyService;
import io.tapstate.control.core.ArtifactMutationService;
import io.tapstate.control.core.ArtifactQueryService;
import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.PlanAdvisories;
import io.tapstate.control.core.SchemaDerivation;
import io.tapstate.control.core.SourceDraft;
import io.tapstate.control.core.SourceError;
import io.tapstate.control.core.SourceInput;
import io.tapstate.control.core.SourceRepresentation;
import io.tapstate.control.core.SourceTableDraft;
import io.tapstate.core.catalog.TapstateCatalog;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.PipelineSourceConfig;
import io.tapstate.core.model.SourceMode;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.Srs;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TableRef;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.canonical.SourceCaptureIdentity;
import io.tapstate.runtime.srs.SrsRingbuffer;
import io.tapstate.spi.store.*;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.tapstate.spi.store.SrsManagementViews.LogState.*;
import static io.tapstate.spi.store.SrsManagementViews.ReplicaState.*;
import static io.tapstate.spi.store.SrsReplicaSettingsStore.KeyKind.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class NativeSrsManagementTest {
    @Test
    void onlyAnAuditedAndCommittedLogDisableSignalsTheNativeStore() {
        var artifacts = spy(new InMemoryArtifactStore());
        var store = mock(ThreeLayerStorePort.class);
        var catalog = TapstateCatalog.load();
        var audits = mock(AuditStore.class);
        var apply = new ApplyService(() -> catalog, artifacts, new AuditGate(audits, Clock.systemUTC()),
                new InMemoryStorePort().schemas(), PlanAdvisories.none(), SchemaDerivation.none());
        var queries = spy(new ArtifactQueryService(artifacts));
        var sources = new ControlPlaneConfiguration().sourceProjectionService(apply,
                queries, mock(ArtifactMutationService.class), new SourceRepresentation(catalog), store);
        var enabled = new SourceInput(SOURCE, null, "mysql",
                Map.of("host", "localhost", "port", "3306", "database", "orders", "username", "app"),
                "cdc", List.of(new SourceTableDraft("literal", TABLE, null, null, null, null)),
                Map.of(), null, Map.of(), List.of());
        var disabled = new SourceInput(SOURCE, null, enabled.connector(), enabled.config(), enabled.mode(),
                enabled.tables(), enabled.options(), new SourceDraft.SourceSrs(null, null, null, null, false),
                Map.of(), List.of());
        String hash = sources.create("alice", enabled).contentHash();
        var original = artifacts.get(SOURCE).orElseThrow();
        var auditFailure = new IllegalStateException("audit unavailable");
        doThrow(auditFailure).doNothing().when(audits).record(any());
        assertThatThrownBy(() -> sources.replace("alice", SOURCE, hash, disabled))
                .isInstanceOfSatisfying(TapstateException.class, refusal -> {
                    assertThat(refusal.code()).isEqualTo(ControlError.AUDIT_BLOCKED);
                    assertThat(refusal.getCause()).isSameAs(auditFailure);
                });
        String stale = "0".repeat(64);
        assertThatThrownBy(() -> sources.replace("alice", SOURCE, stale, disabled))
                .isInstanceOfSatisfying(TapstateException.class,
                        refusal -> assertThat(refusal.code()).isEqualTo(SourceError.VERSION_CONFLICT));
        var blocked = new TapstateException(StoreError.SRS_HAS_ENABLED_REPLICAS,
                Map.of("id", SOURCE, "tables", List.of(TABLE)), null);
        doThrow(blocked).doCallRealMethod().when(artifacts).writeAll(anyList());
        assertThatThrownBy(() -> sources.replace("alice", SOURCE, hash, disabled)).isSameAs(blocked);
        verify(store, never()).sourceLogDisabled();
        doAnswer(call -> {
            assertThat(((SourceResource) artifacts.get(SOURCE).orElseThrow()).srsEnabled()).isFalse();
            return null;
        }).when(store).sourceLogDisabled();
        var off = sources.replace("alice", SOURCE, hash, disabled);
        var unchanged = sources.replace("alice", SOURCE, off.contentHash(), disabled);
        sources.replace("alice", SOURCE, unchanged.contentHash(), enabled);
        verify(store).sourceLogDisabled();

        // The read sees a disabled version. A concurrent writer restores the matching
        // enabled version before the conditional write checks its precondition.
        artifacts.save(new SourceRepresentation(catalog).toModel(disabled, (SourceResource) original));
        doAnswer(call -> {
            var snapshot = call.callRealMethod();
            artifacts.save(original);
            return snapshot;
        }).when(queries).getResource(SOURCE);
        assertThat(sources.replace("alice", SOURCE, hash, disabled).contentHash()).isEqualTo(off.contentHash());
        verify(store, times(2)).sourceLogDisabled();
    }

    private static final CachePreparation CACHE = new CachePreparation("setup",
            new CacheAuthScope("cluster", 1, StorageBinding.Mode.OP, "cache", 1));
    private static final String SOURCE = "input";
    private static final String CHAIN = "orders-chain";
    private static final String TABLE = "orders";
    private static final long CONFIG_REVISION = 9;
    private static final SrsReplicaSettingsStore.RowKey DISCOVERED_KEY =
            new SrsReplicaSettingsStore.RowKey(DISCOVERED, List.of("_id"));

    @Test
    void aStoppedSourceSharingAPhysicalReaderReportsItsOwnLogState() {
        var fixture = new Fixture();
        var disabled = saved(SOURCE, false);
        var peer = saved("peer", true);
        when(fixture.artifacts.list()).thenReturn(List.of(disabled, peer));
        when(fixture.artifacts.get(SOURCE)).thenReturn(Optional.of(disabled));

        assertThat(fixture.management.source(SOURCE).orElseThrow().logState()).isEqualTo(STOPPED);
        fixture.livePhysicalCapture();
        assertThat(fixture.management.source(SOURCE).orElseThrow().logState()).isEqualTo(STOPPED);

        when(fixture.port.isSourceLogAttached(SOURCE, fixture.capture)).thenReturn(true);
        assertThat(fixture.management.source(SOURCE).orElseThrow().logState()).isEqualTo(STOPPING);

        when(fixture.artifacts.get(SOURCE)).thenReturn(Optional.of(fixture.source));
        var summary = fixture.management.source(SOURCE).orElseThrow();
        assertThat(summary.logsEnabled()).isTrue();
        assertThat(summary.retention()).isEqualTo("3d");
        assertThat(summary.logState()).isEqualTo(STARTING);
    }

    @Test
    void aSourcePageCanShowSavedSourcesBeforeAnyCaptureIsPrepared() {
        var fixture = new Fixture();
        var waiting = fixture.management.sources(0, 50);
        assertThat(waiting).singleElement().satisfies(row -> {
            assertThat(row.id()).isEqualTo(SOURCE);
            assertThat(row.logState()).isEqualTo(STARTING);
        });
        assertThat(fixture.management.sources(1, 50)).isEmpty();
        verifyNoInteractions(fixture.claims, fixture.chains);
    }

    @Test
    void aSourcePageNeedsBothALiveClaimAndAMatchingCheckpointForRunning() {
        var fixture = new Fixture();
        var capture = fixture.capture;
        var preparation = fixture.preparations.readForSource(CACHE.businessScope(), SOURCE, capture).orElseThrow();
        when(fixture.preparations.readForSources(CACHE.businessScope(), Map.of(SOURCE, capture)))
                .thenReturn(Map.of(SOURCE, preparation));
        var key = new WorkloadClaimKey("cluster", WorkloadClaimType.CAPTURE, capture);
        var claim = new WorkloadClaim(key, new WorkloadOwner("node", "boot"), 1, 1, 1, Instant.EPOCH.plusSeconds(30));
        when(fixture.claims.readAll(argThat(keys -> keys != null && keys.size() == 1 && keys.contains(key)))).thenReturn(Map.of(key, new WorkloadClaimReading(claim, Duration.ofSeconds(30))));
        for (var status : List.of(new SrsChainStore.Status(capture, false, false),
                new SrsChainStore.Status(capture, true, true),
                new SrsChainStore.Status("another-capture", true, false))) {
            when(fixture.chains.statuses(Set.of(CHAIN))).thenReturn(Map.of(CHAIN, status));
            assertThat(fixture.management.sources(0, 1).getFirst().logState()).isEqualTo(STARTING);
        }
        when(fixture.chains.statuses(Set.of(CHAIN))).thenReturn(Map.of(CHAIN, new SrsChainStore.Status(capture, true, false)));
        assertThat(fixture.management.sources(0, 1).getFirst().logState()).isEqualTo(RUNNING);
        when(fixture.claims.readAll(argThat(keys -> keys != null && keys.size() == 1 && keys.contains(key)))).thenReturn(Map.of(key, new WorkloadClaimReading(claim, Duration.ZERO)));
        assertThat(fixture.management.sources(0, 1).getFirst().logState()).isEqualTo(STARTING);
    }

    @Test
    void tablePageReadsOnlyItsServingRingsAndKeepsUnknownFactsNull() {
        var fixture = new Fixture();
        fixture.schema(List.of("_id"));
        when(fixture.settings.getAll(List.of(fixture.identity))).thenReturn(Map.of(fixture.identity, fixture.configured(2)));
        when(fixture.controls.loadAll(List.of(fixture.physical))).thenReturn(Map.of(fixture.physical, fixture.ready()));
        when(fixture.chains.servingTables(CHAIN, fixture.capture, Set.of(TABLE))).thenReturn(Set.of(TABLE));
        String ring = SrsRingbuffer.ringName(CHAIN, TABLE);
        when(fixture.log.lastDurableTimes(Set.of(ring))).thenReturn(Map.of(ring, 12L));

        assertThat(fixture.management.tables(SOURCE, fixture.capture, 0, 1))
                .containsExactly(new SrsManagementViews.Table(TABLE, true, READY, 8L, 12L, 8L, false, null));
        assertThat(fixture.management.tables(SOURCE, fixture.capture, 1, 1)).isEmpty();
        assertThat(fixture.management.tables(SOURCE, "unknown", 0, 1)).isEmpty();

        when(fixture.preparations.readForSource(CACHE.businessScope(), SOURCE, fixture.capture)).thenReturn(Optional.empty());
        assertThat(fixture.management.tables(SOURCE, fixture.capture, 0, 1))
                .containsExactly(new SrsManagementViews.Table(TABLE, false, READY, 8L, null, 8L, false, null));
        verify(fixture.log).lastDurableTimes(Set.of());
    }

    @Test
    void enableUsesDiscoveredKeyAndRefusesUnknownOrExplicitKeylessChoices() {
        var fixture = new Fixture();
        fixture.schema(List.of("_id"));
        when(fixture.settings.compareAndSave(fixture.identity, CONFIG_REVISION, true, DISCOVERED_KEY))
                .thenAnswer(call -> {
                    when(fixture.settings.get(fixture.identity)).thenReturn(Optional.of(fixture.configured(2)));
                    return Optional.of(fixture.configured(2));
                });

        assertThat(fixture.management.update(SOURCE, fixture.capture, TABLE, true, null, null, null))
                .hasValueSatisfying(view -> {
                    assertThat(view.state()).isEqualTo(BUILDING);
                    assertThat(view.rowKey()).isEqualTo(DISCOVERED_KEY);
                    assertThat(view.actions()).containsExactly("disable");
                });
        assertThat(fixture.management.update(SOURCE, fixture.capture, "missing", true, null, null, null)).isEmpty();
        assertThatThrownBy(() -> fixture.management.update(SOURCE, fixture.capture, TABLE, true, null, 1L, null))
                .isInstanceOfSatisfying(TapstateException.class, error -> assertThat(error.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        var missing = new SrsReplicaSettingsStore.RowKey(SELECTED, List.of("missing"));
        assertThatThrownBy(() -> fixture.management.update(SOURCE, fixture.capture, TABLE, true, missing, 2L, null))
                .isInstanceOfSatisfying(TapstateException.class, error -> assertThat(error.code()).isEqualTo(IoError.DOCUMENT_INVALID));
        var keyless = new SrsReplicaSettingsStore.RowKey(KEYLESS, List.of());
        assertThatThrownBy(() -> fixture.management.update(SOURCE, fixture.capture, TABLE, true, keyless, 2L, null))
                .isInstanceOfSatisfying(TapstateException.class, error -> assertThat(error.code()).isEqualTo(IoError.SRS_REPLICA_IMAGE_UNPROVEN));
        verify(fixture.settings).compareAndSave(fixture.identity, CONFIG_REVISION, true, DISCOVERED_KEY);
    }

    @Test
    void rebuildKeepsTheSameCollectionAndChecksTheOriginalGenerationAndRevision() {
        var fixture = new Fixture();
        var original = fixture.configured(2);
        var control = fixture.ready();
        when(fixture.settings.get(fixture.identity)).thenReturn(Optional.of(original), Optional.of(fixture.configured(3)));
        when(fixture.controls.load(fixture.physical)).thenReturn(Optional.of(control));
        when(fixture.settings.requestRebuild(original, CONFIG_REVISION)).thenReturn(Optional.of(fixture.configured(3)));
        var browser = mock(DataBrowser.class);
        var statistics = new DataBrowserTableInfo(9L, null, 1L);
        when(browser.stats(any(), eq(control.collection()))).thenReturn(statistics);

        assertThat(fixture.management.rebuild(SOURCE, fixture.capture, TABLE, 2, 1, CONFIG_REVISION, browser))
                .hasValueSatisfying(view -> {
                    assertThat(view.collection()).isEqualTo(control.collection());
                    assertThat(view.state()).isEqualTo(BUILDING);
                    assertThat(view.keyVersion()).isEqualTo(3);
                    assertThat(view.appliedThrough()).isEqualTo(8);
                    assertThat(view.rebuildOnEnable()).isTrue();
                    assertThat(view.statistics()).isEqualTo(statistics);
                });
        assertThatThrownBy(() -> fixture.management.rebuild(SOURCE, fixture.capture, TABLE, 2, 1, CONFIG_REVISION - 1, browser))
                .isInstanceOfSatisfying(TapstateException.class, error -> assertThat(error.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        verify(fixture.settings).requestRebuild(original, CONFIG_REVISION);
    }

    @Test
    void onlyTheCurrentPublishedOverrideCanExposeItsReplica() {
        var fixture = new Fixture();
        var ref = new SourceRef.Spec(SOURCE, true, Map.of("preImage", true), "history");
        var published = new PipelineResource("published", null, List.of(ref), null, null, null, null, null);
        var canonical = PipelineSourceConfig.chain(ref, fixture.source);
        var override = SourceCaptureIdentity.sharedCapture(canonical);
        var preparation = mock(CapturePreparation.class);
        when(preparation.mode()).thenReturn(CapturePreparation.Mode.SHARED_SRS);
        when(preparation.captureId()).thenReturn(override);
        when(preparation.canonicalChainId()).thenReturn(canonical);
        when(preparation.sourceIdentityHash()).thenReturn(SourceCaptureIdentity.physical(
                fixture.source.connector(), PipelineSourceConfig.settings(ref, fixture.source)));
        when(fixture.preparations.read(CACHE.businessScope(), override)).thenReturn(Optional.of(preparation));
        var identity = NativeSrsManagement.identity(fixture.source, override, TABLE);
        var physical = new SrsReplicaId(CACHE.businessScope(), SOURCE, override, "events", "", TABLE);
        var anchor = new SrsTableCheckpoint(new SrsModelKey(CHAIN, TABLE, "cache", 1, 1), 3);
        var control = new SrsReplicaControl(physical, physical.shortName(0), 7, 1, 2, SrsReplicaControl.Phase.READY,
                "writer", null, anchor, 8L, 8L);
        when(fixture.settings.get(identity)).thenReturn(Optional.of(
                new SrsReplicaSettingsStore.Settings(identity, true, DISCOVERED_KEY, 2)));

        assertThat(fixture.management.replica(SOURCE, override, TABLE, null)).isEmpty();
        when(fixture.artifacts.list()).thenReturn(List.of(fixture.source, published));
        assertThat(fixture.management.replica(SOURCE, override, TABLE, null)).isEmpty();
        when(fixture.controls.load(physical)).thenReturn(Optional.of(control));

        assertThat(fixture.management.replica(SOURCE, override, TABLE, null)).hasValueSatisfying(view -> {
            assertThat(view.state()).isEqualTo(READY);
            assertThat(view.collection()).isEqualTo(control.collection());
            assertThat(view.actions()).containsExactly("rebuild");
        });
        when(fixture.settings.configurationRevision()).thenReturn(CONFIG_REVISION).thenReturn(CONFIG_REVISION + 1);
        assertThat(fixture.management.replica(SOURCE, override, TABLE, null)).isEmpty();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
            "versioned-undiscovered,false", "versioned-undiscovered,true",
            "undiscovered,false", "undiscovered,true", "undiscovered-wildcard,false", "undiscovered-wildcard,true",
            "stopped,false", "stopped,true", "nest,false", "nest,true", "join,false", "join,true",
            "nest-running,false", "nest-running,true", "join-paused,false", "join-paused,true",
            "versioned,false", "versioned,true", "versioned-default,false", "versioned-default,true",
            "repeat-default,false", "repeat-default,true", "predecessor,false", "predecessor,true",
            "independent,false", "independent,true", "independent-only,false", "predecessor-running,true",
            "independent-upgrade,true", "independent-upgrade-only,false", "predecessor-stale,false", "predecessor-alias,true",
            "predecessor-multi,false", "predecessor-missing,false", "predecessor-table,true", "predecessor-barrier,false",
            "attached-copy,false", "attached-other,true", "attached-changed,false", "attached-missing,true",
            "intermediate,false", "intermediate,true",
            "foreign-base,false", "foreign-base,true", "unpublished,false", "unpublished,true",
            "running,false", "running,true", "paused,false", "paused,true", "pending,false", "pending,true",
            "unknown,false", "unknown,true", "foreign,false", "foreign,true", "wrong-table,false", "wrong-table,true",
            "stale,false", "stale,true", "concurrent-edit,false", "concurrent-edit,true", "rekey,false", "rekey,true",
            "enable,false", "enable,true", "missing-control,false", "missing-control,true",
            "missing-setting,false", "missing-setting,true", "ahead,true", "gap,true", "building,true", "writing,true"
    })
    void onlyTheOriginalStoppedReaderCanRetireItsHistoricalReplica(String scenario, boolean pendingChange) {
        var f = new Fixture();
        boolean initialVersion = scenario.equals("versioned-undiscovered");
        boolean independent = scenario.startsWith("independent");
        boolean upgraded = scenario.startsWith("independent-upgrade");
        boolean multi = upgraded || scenario.equals("predecessor-multi");
        boolean predecessor = independent || scenario.startsWith("predecessor");
        boolean intermediate = scenario.equals("intermediate");
        var source = intermediate || scenario.equals("repeat-default") || predecessor
                ? new SourceResource(SOURCE, null, "mongodb", Map.of("database", "events", "preImage", true),
                        SourceMode.CDC, List.of(TableRef.literal(TABLE)), new Srs("orders", "3d", null, null, true), null)
                : f.source;
        when(f.artifacts.get(SOURCE)).thenReturn(Optional.of(source));
        if (initialVersion || scenario.startsWith("undiscovered"))
            when(f.schemas.get(SOURCE)).thenReturn(Optional.of(new DiscoveredSourceModel(SOURCE, "mongodb", 2,
                    new SourceModel(List.of(new SourceTable("other", List.of(new SourceField("_id", "objectId")),
                            List.of("_id"), List.of()))))));
        else f.schema(List.of("_id"));
        var ref = new SourceRef.Spec(SOURCE, true,
                initialVersion || scenario.equals("versioned-default") ? Map.of() : Map.of("preImage", true), "history");
        TransformBody body = switch (scenario) {
            case "join", "join-paused" -> new TransformBody.Join(io.tapstate.core.model.JoinEngine.BUILTIN, "SELECT * FROM orders");
            case "nest", "nest-running" -> new TransformBody.Nest(null, null, null, null,
                    new io.tapstate.core.model.NestRoot("orders", List.of("_id"), null, null, List.of()));
            default -> new TransformBody.Aggregate(List.of("_id"), null, Map.of(), Map.of());
        };
        var input = FromRef.literal(scenario.equals("undiscovered-wildcard") ? "history" : "history.orders");
        var step = Step.inline("counts", body instanceof TransformBody.Aggregate ? FromClause.list(input)
                : FromClause.aliases(Map.of("orders", input)), body, null);
        var pipeline = new PipelineResource("published", null, List.of(ref), List.of(step), null, null, null, null);
        when(f.artifacts.list()).thenReturn(List.of(source, pipeline));
        String base = scenario.equals("repeat-default") ? PipelineSourceConfig.chain(ref, source)
                : PipelineSourceConfig.authoredChain(ref, source);
        var scope = new PipelineIntentScope("cluster", 1, "cache", pipeline.id(), 2);
        when(f.port.scope(pipeline.id())).thenReturn(scope);
        String hash = "a".repeat(64);
        boolean versioned = initialVersion || intermediate || predecessor || Set.of("versioned-default", "versioned", "repeat-default", "foreign-base", "unpublished").contains(scenario);
        var successor = versioned ? SourceCaptureIdentity.versionedSharedChain(base, hash,
                initialVersion || independent && !upgraded ? null : PipelineConnectorExecutions.discriminator(scope, intermediate || multi ? 5 : 1)) : base;
        var chain = intermediate ? SourceCaptureIdentity.versionedSharedChain(base, "b".repeat(64),
                PipelineConnectorExecutions.discriminator(scope, 3)) : predecessor ? base : successor;
        var capture = SourceCaptureIdentity.sharedCapture(chain);
        if (versioned) {
            var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(scope, successor), 1);
            var held = new ConnectorRunBindings.Binding(ref.binding(), PipelineNode.Purpose.CAPTURE, source.connector(),
                    "1", hash, token, SourceCaptureIdentity.sharedCapture(successor), successor, scenario.equals("foreign-base") ? "other" : base);
            var key = new SrsConsumerKey(successor, pipeline.id(), ref.binding());
            var fence = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION,
                    pipeline.id()), new WorkloadOwner("node", "boot"), 1, 1, 1);
            var member = new SrsConsumerMembership(new SrsConsumerContext(key, 2), 1, false,
                    Set.of(scenario.equals("predecessor-table") ? "other" : TABLE), fence);
            if (intermediate || upgraded || scenario.startsWith("predecessor")) {
                // A first join on B followed by B-to-C leaves a detached B, not a detached authored chain.
                var prior = upgraded ? SourceCaptureIdentity.versionedSharedChain(base, "b".repeat(64), null) : chain;
                var priorKey = new SrsConsumerKey(prior, pipeline.id(), scenario.equals("predecessor-alias") ? "other" : ref.binding());
                var context = new SrsConsumerContext(priorKey, scenario.equals("predecessor-stale") ? 1 : 2);
                var detached = new SrsConsumerMembership(context, scenario.equals("predecessor-barrier") ? 1 : 2, true, Set.of(), fence);
                when(f.consumers.findMembership(priorKey)).thenReturn(Optional.of(detached));
                var history = new java.util.ArrayList<>(List.of(member));
                if (!scenario.equals("predecessor-missing")) history.add(detached);
                if (scenario.equals("predecessor-multi")) {
                    var middle = SourceCaptureIdentity.versionedSharedChain(base, "b".repeat(64),
                            PipelineConnectorExecutions.discriminator(scope, 3));
                    var second = new SrsConsumerContext(new SrsConsumerKey(middle, pipeline.id(), ref.binding()), 2);
                    history.add(new SrsConsumerMembership(second, 2, true, Set.of(), fence));
                }
                when(f.consumers.forPipeline(scope)).thenReturn(history);
            } else if (!scenario.equals("unpublished")) when(f.consumers.forPipeline(scope)).thenReturn(List.of(member));
            var bindings = scenario.equals("unpublished")
                    ? new ConnectorRunBindings(scope, 0, List.of(), new ConnectorRunBindings.Handoff(
                            1, ConnectorRunBindings.Phase.PREPARED, List.of(held), List.of()))
                    : new ConnectorRunBindings(scope, intermediate || multi ? 5 : 1, List.of(held), null);
            when(f.bindings.loadCurrent(pipeline.id())).thenReturn(Optional.of(bindings));
        }
        var preparation = new CapturePreparation(CACHE.businessScope(), CapturePreparation.Mode.SHARED_SRS,
                chain, capture, SourceCaptureIdentity.physical(source.connector(),
                        scenario.equals("foreign") ? Map.of("database", "other") : PipelineSourceConfig.settings(ref, source)),
                java.util.UUID.randomUUID().toString());
        when(f.preparations.read(CACHE.businessScope(), capture)).thenReturn(Optional.of(preparation));
        if (initialVersion) when(f.preparations.readForSource(CACHE.businessScope(), SOURCE, capture)).thenReturn(Optional.of(preparation));
        var id = NativeSrsManagement.identity(source, capture, TABLE);
        var physical = new SrsReplicaId(CACHE.businessScope(), SOURCE, capture, "events", "", TABLE);
        var control = mock(SrsReplicaControl.class);
        when(control.id()).thenReturn(physical);
        when(control.keyVersion()).thenReturn(switch (scenario) {
            case "ahead" -> 3L;
            case "gap" -> 1L;
            default -> pendingChange ? 1L : 2L;
        });
        if (scenario.equals("writing")) when(control.pendingWrite()).thenReturn(new SrsReplicaControl.Write("write", 1));
        when(control.phase()).thenReturn(scenario.equals("building")
                ? SrsReplicaControl.Phase.BUILDING : SrsReplicaControl.Phase.READY);
        if (!scenario.equals("missing-control")) when(f.controls.load(physical)).thenReturn(Optional.of(control));
        long currentVersion = scenario.equals("gap") ? 3L : 2L;
        if (!scenario.equals("missing-setting")) when(f.settings.get(id)).thenReturn(Optional.of(
                new SrsReplicaSettingsStore.Settings(id, true, DISCOVERED_KEY, currentVersion)));
        var root = mock(SrsChainState.class);
        when(root.captureId()).thenReturn(capture);
        when(root.miningChainId()).thenReturn(chain);
        var topology = new SrsConsumerTopology(CACHE.businessScope(), chain, 1, List.of());
        when(f.consumers.attachedWithChain(chain, f.chains)).thenReturn(new SrsConsumerStore.AttachedChain(topology, root));
        var state = mock(StateStore.class);
        var desired = mock(DesiredStore.class);
        when(f.port.state()).thenReturn(state);
        when(f.port.desired()).thenReturn(desired);
        var checkpoint = mock(io.tapstate.core.lifecycle.CheckpointDoc.class);
        when(checkpoint.stateJson()).thenReturn(switch (scenario) {
            case "paused", "join-paused" -> "PAUSED";
            case "running", "nest-running", "independent", "independent-upgrade", "predecessor-running" -> "RUNNING";
            default -> "STOPPED";
        });
        if (!scenario.equals("unknown")) when(state.read(pipeline.id())).thenReturn(Optional.of(checkpoint));
        if (scenario.equals("pending")) when(desired.read(pipeline.id())).thenReturn(Optional.of(
                new DesiredState(pipeline.id(), PipelineState.RUNNING, "next", false)));
        if (scenario.equals("independent") || scenario.equals("independent-upgrade")) {
            var owner = new PipelineResource("original", null, List.of(ref), List.of(step), null, null, null, null);
            when(f.artifacts.list()).thenReturn(List.of(source, pipeline, owner));
            var original = new PipelineIntentScope("cluster", 1, "cache", owner.id(), 1);
            when(f.port.scope(owner.id())).thenReturn(original);
            var stopped = mock(io.tapstate.core.lifecycle.CheckpointDoc.class);
            when(stopped.stateJson()).thenReturn("STOPPED");
            when(state.read(owner.id())).thenReturn(Optional.of(stopped));
            var key = new SrsConsumerKey(chain, owner.id(), ref.binding());
            var fence = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION,
                    owner.id()), new WorkloadOwner("node", "boot"), 1, 1, 1);
            var attached = new SrsConsumerMembership(new SrsConsumerContext(key, 1), 1, false, Set.of(TABLE), fence);
            when(f.consumers.forPipeline(original)).thenReturn(List.of(attached));
            when(f.consumers.attachedWithChain(chain, f.chains)).thenReturn(new SrsConsumerStore.AttachedChain(
                    new SrsConsumerTopology(CACHE.businessScope(), chain, 2, List.of(attached)), root));
        }
        if (scenario.startsWith("attached-")) {
            boolean other = scenario.equals("attached-other");
            var inputSource = other ? saved("secondary", true) : source;
            var alias = new SourceRef.Spec(inputSource.id(), true, ref.nodeConfig(), "history");
            var second = new SourceRef.Spec(inputSource.id(), true, ref.nodeConfig(), "second");
            var peer = new PipelineResource("peer", null, List.of(alias, second), other ? List.of(step) : null, null, null, null, null);
            var original = new PipelineIntentScope("cluster", 1, "cache", peer.id(), 1);
            var peerKey = new SrsConsumerKey(chain, peer.id(), alias.binding());
            var fence = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION,
                    peer.id()), new WorkloadOwner("node", "boot"), 1, 1, 1);
            var attached = new SrsConsumerMembership(new SrsConsumerContext(peerKey, 1), 1, false, Set.of(TABLE), fence);
            var secondKey = new SrsConsumerKey(chain, peer.id(), second.binding());
            var another = new SrsConsumerMembership(new SrsConsumerContext(secondKey, 1), 1, false, Set.of(TABLE), fence);
            var withPeer = new SrsConsumerTopology(CACHE.businessScope(), chain, 2, List.of(attached, another));
            when(f.consumers.attachedWithChain(chain, f.chains)).thenReturn(new SrsConsumerStore.AttachedChain(withPeer, root));
            if (!scenario.equals("attached-missing")) {
                when(f.artifacts.list()).thenReturn(other ? List.of(source, pipeline, inputSource, peer) : List.of(source, pipeline, peer));
                when(f.port.scope(peer.id())).thenReturn(original);
                var savedPeer = scenario.equals("attached-changed")
                        ? new PipelineResource(peer.id(), null, peer.sources(), List.of(step), null, null, null, null) : peer;
                when(f.cache.retainedSourceRoutes(eq(original), any())).thenReturn(PipelinePreparationInputs.of(
                        original, savedPeer, Map.of(inputSource.id(), inputSource),
                        Map.of(alias.binding(), Set.of(TABLE), second.binding(), Set.of(TABLE))));
            }
            var running = mock(io.tapstate.core.lifecycle.CheckpointDoc.class);
            when(running.stateJson()).thenReturn("RUNNING");
            when(state.read(peer.id())).thenReturn(Optional.of(running));
        }
        var disabled = new SrsReplicaSettingsStore.Settings(id, false, DISCOVERED_KEY, 2);
        when(f.settings.compareAndSave(id, CONFIG_REVISION, false, DISCOVERED_KEY)).thenReturn(Optional.of(disabled));
        java.util.function.Supplier<Optional<SrsManagementViews.Replica>> edit = () -> f.management.update(SOURCE, capture,
                scenario.equals("wrong-table") ? "other" : TABLE, scenario.equals("enable"),
                scenario.equals("rekey") ? DISCOVERED_KEY : null, scenario.equals("stale") ? 1L : currentVersion, null);
        if (scenario.equals("concurrent-edit")) {
            when(f.settings.compareAndSave(id, CONFIG_REVISION, false, DISCOVERED_KEY)).thenReturn(Optional.empty());
            assertThatThrownBy(edit::get).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
            verify(f.settings).compareAndSave(id, CONFIG_REVISION, false, DISCOVERED_KEY);
            return;
        }
        if (initialVersion || Set.of("predecessor-multi", "independent", "independent-upgrade", "attached-copy", "attached-other", "undiscovered", "stopped", "nest", "join", "versioned", "versioned-default", "repeat-default", "predecessor").contains(scenario)) {
            assertThat(edit.get()).hasValueSatisfying(view -> {
                assertThat(view.state()).isEqualTo(DISABLED);
                assertThat(view.capture()).isEqualTo(capture);
                assertThat(view.keyVersion()).isEqualTo(currentVersion);
                assertThat(view.rebuildOnEnable()).isEqualTo(pendingChange);
                assertThat(view.dependents()).isOne();
            });
            if (independent) {
                var other = NativeSrsManagement.identity(source, SourceCaptureIdentity.sharedCapture(successor), TABLE);
                verify(f.settings, never()).compareAndSave(eq(other), anyLong(), anyBoolean(), any());
            }
            if (multi) verify(f.consumers).forPipeline(scope);
            if (scenario.startsWith("attached-")) verify(f.cache).retainedSourceRoutes(any(), any());
            verify(f.settings).compareAndSave(id, CONFIG_REVISION, false, DISCOVERED_KEY);
            return;
        }
        boolean fenced = Set.of("stale", "ahead", "gap", "building", "writing").contains(scenario);
        if (fenced || Set.of("predecessor-running", "attached-missing", "attached-changed", "running", "paused", "nest-running", "join-paused", "pending", "unknown").contains(scenario))
            assertThatThrownBy(edit::get).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(fenced
                            ? IoError.WORKLOAD_CLAIM_FENCED : IoError.SRS_REPLICA_IN_USE));
        else assertThat(edit.get()).isEmpty();
        verify(f.settings, never()).compareAndSave(any(), anyLong(), anyBoolean(), any());
    }

    @Test
    void onlyAnActiveDependentOfTheCurrentCaptureCanBlockDisable() {
        var fixture = new Fixture();
        fixture.schema(List.of("_id"));
        var configured = fixture.configured(2);
        when(fixture.settings.get(fixture.identity)).thenReturn(Optional.of(configured));
        var preparation = fixture.preparations.readForSource(CACHE.businessScope(), SOURCE, fixture.capture).orElseThrow();
        String baseChain = PipelineSourceConfig.chain(SourceRef.bare(SOURCE), fixture.source);
        when(preparation.canonicalChainId()).thenReturn(baseChain);
        var ref = new SourceRef.Spec(SOURCE, true, Map.of(), "history");
        var aggregate = Step.inline("counts", FromClause.list(FromRef.literal("history.orders")),
                new TransformBody.Aggregate(List.of("_id"), null, Map.of(), Map.of()), null);
        var published = new PipelineResource("published", null, List.of(ref), List.of(aggregate), null, null, null, null);
        var copyOnly = new PipelineResource("copy-only", null, List.of(ref), null, null, null, null, null);
        when(fixture.artifacts.list()).thenReturn(List.of(fixture.source, published, copyOnly));
        var state = mock(StateStore.class);
        var desired = mock(DesiredStore.class);
        when(fixture.port.state()).thenReturn(state);
        when(fixture.port.desired()).thenReturn(desired);
        when(desired.read(published.id())).thenReturn(Optional.of(new DesiredState(
                published.id(), PipelineState.RUNNING, "intent-revision", false)));

        assertThat(fixture.management.dependents(SOURCE, fixture.capture, TABLE)).containsExactly(published.id());
        assertThat(fixture.management.dependents(SOURCE, fixture.capture, "items")).isEmpty();
        assertThatThrownBy(() -> fixture.management.update(SOURCE, fixture.capture, TABLE, false, null, 2L, null))
                .isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(IoError.SRS_REPLICA_IN_USE);
                    assertThat(error.args()).containsEntry("pipelines", Set.of(published.id()));
                });
        verify(fixture.settings, never()).compareAndSave(any(), anyLong(), anyBoolean(), any());

        when(desired.read(published.id())).thenReturn(Optional.empty());
        var disabled = new SrsReplicaSettingsStore.Settings(fixture.identity, false, DISCOVERED_KEY, 2);
        when(fixture.settings.compareAndSave(fixture.identity, CONFIG_REVISION, false, DISCOVERED_KEY)).thenAnswer(call -> {
            when(fixture.settings.get(fixture.identity)).thenReturn(Optional.of(disabled));
            return Optional.of(disabled);
        });
        assertThat(fixture.management.update(SOURCE, fixture.capture, TABLE, false, null, 2L, null))
                .hasValueSatisfying(view -> {
                    assertThat(view.state()).isEqualTo(DISABLED);
                    assertThat(view.actions()).containsExactly("enable");
                });
    }

    @Test
    void anOverrideRequiresItsEffectiveConnectorBindingWhenOneHasBeenPublished() {
        var fixture = new Fixture();
        var ref = new SourceRef.Spec(SOURCE, true, Map.of("preImage", true), "history");
        var published = new PipelineResource("published", null, List.of(ref), null, null, null, null, null);
        when(fixture.artifacts.list()).thenReturn(List.of(fixture.source, published));
        var baseChain = PipelineSourceConfig.chain(ref, fixture.source);
        var digest = "a".repeat(64);
        var chain = SourceCaptureIdentity.versionedSharedChain(baseChain, digest, null);
        var capture = SourceCaptureIdentity.sharedCapture(chain);
        var preparation = mock(CapturePreparation.class);
        when(preparation.mode()).thenReturn(CapturePreparation.Mode.SHARED_SRS);
        when(preparation.chainId()).thenReturn(chain);
        when(preparation.canonicalChainId()).thenReturn(chain);
        when(preparation.captureId()).thenReturn(capture);
        when(preparation.sourceIdentityHash()).thenReturn(SourceCaptureIdentity.physical(
                fixture.source.connector(), PipelineSourceConfig.settings(ref, fixture.source)));
        when(fixture.preparations.read(CACHE.businessScope(), capture)).thenReturn(Optional.of(preparation));
        var id = new SrsReplicaId(CACHE.businessScope(), SOURCE, capture, "events", "", TABLE);
        var held = new SrsReplicaControl(id, id.shortName(0), 1, 1, 1,
                SrsReplicaControl.Phase.READY, "writer", null,
                new SrsTableCheckpoint(new SrsModelKey(chain, TABLE, "cache", 1, 1), 0), 0L, 0);
        when(fixture.controls.load(id)).thenReturn(Optional.of(held));
        var scope = new PipelineIntentScope("cluster", 1, "cache", published.id(), 1);
        var notes = new RequiredNoteScope(new RequiredNoteOwner(1, "pdk.chain." + chain,
                RequiredNoteOwner.Kind.CHAIN, chain, 0), 1);
        var binding = new ConnectorRunBindings.Binding(ref.binding(), PipelineNode.Purpose.CAPTURE,
                fixture.source.connector(), "1.0", digest, notes, capture, chain);

        assertThat(fixture.management.tableLogPreparation(SOURCE, capture, TABLE)).isEmpty();
        when(fixture.bindings.loadCurrent(published.id())).thenReturn(Optional.of(
                new ConnectorRunBindings(scope, 1, List.of(binding), null)));
        assertThat(fixture.management.tableLogPreparation(SOURCE, capture, TABLE)).contains(preparation);
        assertThat(fixture.management.tableLogPreparation(SOURCE, capture, "items")).isEmpty();
        when(fixture.settings.configurationRevision()).thenReturn(CONFIG_REVISION, CONFIG_REVISION + 1);
        assertThat(fixture.management.tableLogPreparation(SOURCE, capture, TABLE)).isEmpty();
    }

    @Test
    void aReplacementRetainedUnderAnotherKeyCannotBlockTheCurrentReplica() {
        var f = new Fixture();
        var ref = new SourceRef.Spec(SOURCE, true, Map.of(), "history");
        var step = Step.inline("counts", FromClause.list(FromRef.literal("history.orders")),
                new TransformBody.Aggregate(List.of("_id"), null, Map.of(), Map.of()), null);
        var pipeline = new PipelineResource("published", null, List.of(ref), List.of(step), null, null, null, null);
        var scope = new PipelineIntentScope("cluster", 1, "cache", pipeline.id(), 2);
        when(f.port.scope(pipeline.id())).thenReturn(scope);
        when(f.artifacts.list()).thenReturn(List.of(f.source, pipeline));
        var base = PipelineSourceConfig.chain(ref, f.source);
        var id = SourceCaptureIdentity.sharedCapture(base);
        var current = new CapturePreparation(CACHE.businessScope(), CapturePreparation.Mode.SHARED_SRS,
                base, id, SourceCaptureIdentity.physical(f.source.connector(), f.source.config()), java.util.UUID.randomUUID().toString());
        when(f.preparations.readForSource(CACHE.businessScope(), SOURCE, id)).thenReturn(Optional.of(current));
        when(f.preparations.read(CACHE.businessScope(), id)).thenReturn(Optional.of(current));
        var key = new SrsConsumerKey("srs-recovery-" + "a".repeat(64), pipeline.id(), ref.binding());
        var fence = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION,
                pipeline.id()), new WorkloadOwner("node", "boot"), 1, 1, 1);
        var member = new SrsConsumerMembership(new SrsConsumerContext(key, 2), 1, false, Set.of(TABLE), fence);
        when(f.consumers.forPipeline(scope)).thenReturn(List.of(member));
        when(f.consumers.findMembership(key)).thenReturn(Optional.of(member));
        assertThat(f.management.replica(SOURCE, id, TABLE, null)).isPresent();
        assertThat(f.management.dependents(SOURCE, id, TABLE)).isEmpty();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"authored,true", "versioned,true", "handoff,true", "legacy,true", "legacy,false", "unkeyed,true", "unkeyed,false", "published,true", "published,false",
            "published-unkeyed,true", "published-unkeyed,false"})
    void unboundReplicaFollowsOnlyThisReadersCurrentMembership(String coordinate, boolean repeated) {
        var f = new Fixture();
        var source = new SourceResource(SOURCE, null, "mongodb", Map.of("database", "events", "preImage", true),
                SourceMode.CDC, List.of(TableRef.literal(TABLE)), new Srs(coordinate.endsWith("unkeyed") ? null : "orders", "3d", null, null, true), null);
        var ref = new SourceRef.Spec(SOURCE, true, repeated ? Map.of("preImage", true) : Map.of(), "history");
        var step = Step.inline("counts", FromClause.list(FromRef.literal("history.orders")),
                new TransformBody.Aggregate(List.of("_id"), null, Map.of(), Map.of()), null);
        var pipeline = new PipelineResource("published", null, List.of(ref), List.of(step), null, null, null, null);
        when(f.artifacts.get(SOURCE)).thenReturn(Optional.of(source));
        when(f.artifacts.list()).thenReturn(List.of(source, pipeline));
        var scope = new PipelineIntentScope("cluster", 1, "cache", pipeline.id(), 2);
        when(f.port.scope(pipeline.id())).thenReturn(scope);
        String chain = PipelineSourceConfig.authoredChain(ref, source);
        boolean handoff = coordinate.equals("handoff");
        if (handoff || coordinate.equals("versioned")) {
            var recovery = mock(io.tapstate.spi.store.CacheRecoveryStore.class);
            when(f.config.cacheRecoveries()).thenReturn(recovery);
            when(recovery.readForCaptureStartup(pipeline.id())).thenReturn(handoff ? Optional.empty() : Optional.of(
                    new io.tapstate.spi.store.PipelineCacheRecovery(java.util.UUID.randomUUID().toString(), null, scope)));
            var notes = mock(io.tapstate.spi.store.RequiredNoteStore.class);
            when(f.config.requiredNotes()).thenReturn(notes);
            var token = new io.tapstate.spi.store.RequiredNoteScope(io.tapstate.spi.store.RequiredNoteOwner.forNode(
                    1, new PipelineNode(pipeline.id(), ref.binding()), PipelineNode.Purpose.CAPTURE, 2), 1);
            when(notes.open(token.owner())).thenReturn(token);
            var origin = io.tapstate.adapters.pdk.ConnectorNoteOrigin.capture(
                    source.connector(), "a".repeat(64), source.config());
            when(notes.originIfPresent(token)).thenReturn(Optional.of(origin));
            chain = SourceCaptureIdentity.versionedSharedChain(chain, origin.artifactHash(),
                    handoff ? PipelineConnectorExecutions.discriminator(scope, 1) : null);
            var retained = new io.tapstate.spi.store.RequiredNoteScope(PipelineConnectorExecutions.chainOwner(scope, chain), 1);
            when(notes.open(retained.owner())).thenReturn(retained);
            when(notes.originIfPresent(retained)).thenReturn(Optional.of(origin));
        }
        boolean legacy = coordinate.equals("legacy") || coordinate.equals("unkeyed");
        if (legacy || coordinate.startsWith("published")) chain = PipelineSourceConfig.directCoordinate(ref, source);
        String capture = SourceCaptureIdentity.sharedCapture(chain);
        String base = PipelineSourceConfig.chain(ref, source);
        var shared = SourceCaptureIdentity.sharedCapture(base);
        var hash = SourceCaptureIdentity.physical(source.connector(), source.config());
        var old = legacy ? new CapturePreparation(CACHE.businessScope(), CapturePreparation.Mode.SHARED_SRS,
                "srs-recovery-" + "c".repeat(64), capture, hash, java.util.UUID.randomUUID().toString(), chain,
                java.util.UUID.randomUUID().toString()) : new CapturePreparation(CACHE.businessScope(), CapturePreparation.Mode.SHARED_SRS,
                chain, capture, hash, java.util.UUID.randomUUID().toString());
        var current = new CapturePreparation(CACHE.businessScope(), CapturePreparation.Mode.SHARED_SRS,
                base, shared, hash, java.util.UUID.randomUUID().toString());
        when(f.preparations.read(CACHE.businessScope(), capture)).thenReturn(Optional.of(old));
        when(f.preparations.readForSource(CACHE.businessScope(), SOURCE, shared)).thenReturn(Optional.of(current));
        var key = new SrsConsumerKey(old.chainId(), pipeline.id(), ref.binding());
        var fence = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION,
                pipeline.id()), new WorkloadOwner("node", "boot"), 1, 1, 1);
        var attached = new SrsConsumerMembership(new SrsConsumerContext(key, 2), 1, false, Set.of(TABLE), fence);
        if (handoff) {
            var identity = new io.tapstate.spi.store.SourceBindingIdentity(SOURCE, java.util.UUID.randomUUID().toString(), 1);
            attached = new SrsConsumerMembership(attached.context(), 1, false, Set.of(TABLE), fence, identity);
            when(f.consumers.forPipeline(scope)).thenReturn(List.of(attached));
            when(f.config.retainedCaptureSourceBinding(SOURCE)).thenReturn(
                    Optional.of(new io.tapstate.spi.store.SourceBindingSnapshot(source, "b".repeat(64), identity)));
        }
        when(f.consumers.findMembership(key)).thenReturn(Optional.of(attached));
        var replica = new SrsReplicaId(CACHE.businessScope(), SOURCE, capture, "events", "", TABLE);
        var control = mock(SrsReplicaControl.class);
        when(control.phase()).thenReturn(SrsReplicaControl.Phase.READY);
        when(f.controls.load(replica)).thenReturn(Optional.of(control));
        assertThat(f.management.tableLogPreparation(SOURCE, capture, TABLE)).contains(old);
        assertThat(f.management.replica(SOURCE, capture, TABLE, null)).isPresent();
        assertThat(f.management.dependents(SOURCE, capture, TABLE)).containsExactly(pipeline.id());
        assertThat(f.management.dependents(SOURCE, shared, TABLE)).isEmpty();
        f.schema(List.of("_id"));
        var settings = NativeSrsManagement.identity(source, capture, TABLE);
        when(f.settings.get(settings)).thenReturn(Optional.of(new SrsReplicaSettingsStore.Settings(settings, true, DISCOVERED_KEY, 2)));
        when(control.id()).thenReturn(replica);
        when(control.keyVersion()).thenReturn(2L);
        var root = mock(SrsChainState.class);
        when(root.captureId()).thenReturn(capture);
        when(root.miningChainId()).thenReturn(old.chainId());
        var topology = new SrsConsumerTopology(CACHE.businessScope(), old.chainId(), 1, List.of(attached));
        when(f.consumers.attachedWithChain(old.chainId(), f.chains)).thenReturn(new SrsConsumerStore.AttachedChain(topology, root));
        var state = mock(StateStore.class);
        when(f.port.state()).thenReturn(state);
        when(f.port.desired()).thenReturn(mock(DesiredStore.class));
        var stopped = mock(io.tapstate.core.lifecycle.CheckpointDoc.class);
        when(stopped.stateJson()).thenReturn("STOPPED");
        when(state.read(pipeline.id())).thenReturn(Optional.of(stopped));
        var disabled = new SrsReplicaSettingsStore.Settings(settings, false, DISCOVERED_KEY, 2);
        when(f.settings.compareAndSave(settings, CONFIG_REVISION, false, DISCOVERED_KEY)).thenReturn(Optional.of(disabled));
        if (coordinate.equals("authored")) {
            var peer = new PipelineResource("peer", null, List.of(ref), List.of(step), null, null, null, null);
            when(f.artifacts.list()).thenReturn(List.of(source, pipeline, peer));
            var other = new PipelineIntentScope("cluster", 1, "cache", peer.id(), 1);
            when(f.port.scope(peer.id())).thenReturn(other);
            var preparations = mock(PipelineStatePreparations.class);
            when(f.config.preparations()).thenReturn(preparations);
            when(preparations.read(peer.id())).thenReturn(Optional.of(
                    new PipelinePreparation(peer.id(), 1, PipelinePreparation.Phase.UNASSIGNED, null, null, null)));
            when(f.artifacts.list()).thenReturn(List.of(source, peer));
            assertThat(f.management.update(SOURCE, capture, TABLE, false, null, 2L, null)).isEmpty();
            when(f.artifacts.list()).thenReturn(List.of(source, pipeline, peer));
            assertThat(f.management.update(SOURCE, capture, TABLE, false, null, 2L, null)).isPresent();
            when(f.port.desired().read(peer.id())).thenReturn(Optional.of(
                    new DesiredState(peer.id(), PipelineState.RUNNING, "next", false)));
            assertThatThrownBy(() -> f.management.update(SOURCE, capture, TABLE, false, null, 2L, null))
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(IoError.SRS_REPLICA_IN_USE));
            var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(other, base), 1);
            var binding = new ConnectorRunBindings.Binding(ref.binding(), PipelineNode.Purpose.CAPTURE, source.connector(),
                    "1.0", "a".repeat(64), token, shared, base, base);
            when(f.bindings.loadCurrent(peer.id())).thenReturn(Optional.of(new ConnectorRunBindings(other, 1, List.of(binding), null)));
            var running = mock(io.tapstate.core.lifecycle.CheckpointDoc.class);
            when(running.stateJson()).thenReturn("RUNNING");
            when(state.read(peer.id())).thenReturn(Optional.of(running));
            var peerFence = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION,
                    peer.id()), new WorkloadOwner("node", "boot"), 1, 1, 1);
            var peerKey = new SrsConsumerKey(base, peer.id(), ref.binding());
            var peerMember = new SrsConsumerMembership(new SrsConsumerContext(peerKey, 1), 1, false, Set.of(TABLE), peerFence);
            when(f.consumers.forPipeline(other)).thenReturn(List.of(peerMember));
            when(f.consumers.findMembership(peerKey)).thenReturn(Optional.of(peerMember));
            assertThat(f.management.update(SOURCE, capture, TABLE, false, null, 2L, null)).isPresent();
            when(f.artifacts.list()).thenReturn(List.of(source, pipeline));
        }
        if (!coordinate.startsWith("published"))
            assertThat(f.management.update(SOURCE, capture, TABLE, false, null, 2L, null)).isPresent();
        if (coordinate.startsWith("published")) {
            var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(scope, chain), 1);
            var binding = new ConnectorRunBindings.Binding(ref.binding(), PipelineNode.Purpose.CAPTURE, source.connector(),
                    "1.0", "a".repeat(64), token, capture, chain, chain);
            when(f.bindings.loadCurrent(pipeline.id())).thenReturn(Optional.of(new ConnectorRunBindings(scope, 2, List.of(binding), null)));
            assertThat(f.management.tableLogPreparation(SOURCE, capture, TABLE)).contains(old);
            assertThat(f.management.replica(SOURCE, capture, TABLE, null)).isPresent();
            assertThat(f.management.dependents(SOURCE, capture, TABLE)).containsExactly(pipeline.id());
            assertThat(f.management.dependents(SOURCE, shared, TABLE)).isEmpty();
            assertThat(f.management.update(SOURCE, capture, TABLE, false, null, 2L, null)).isPresent();
            when(f.consumers.findMembership(key)).thenReturn(Optional.empty());
            assertThat(f.management.update(SOURCE, capture, TABLE, false, null, 2L, null)).isEmpty();
            assertThat(f.management.replica(SOURCE, capture, TABLE, null)).isEmpty();
            when(f.bindings.loadCurrent(pipeline.id())).thenReturn(Optional.empty());
        }
        if (handoff || coordinate.equals("versioned")) {
            var other = new SrsConsumerMembership(attached.context(), 1, false, Set.of("other"), fence, attached.sourceIdentity());
            when(f.consumers.findMembership(key)).thenReturn(Optional.of(other));
            assertThat(f.management.update(SOURCE, capture, TABLE, false, null, 2L, null)).isEmpty();
            when(f.consumers.findMembership(key)).thenReturn(Optional.empty());
            assertThat(f.management.update(SOURCE, capture, TABLE, false, null, 2L, null)).isEmpty();
            when(f.consumers.findMembership(key)).thenReturn(Optional.of(attached));
            var pending = new ConnectorRunBindings.Handoff(3, ConnectorRunBindings.Phase.PREPARED, List.of(), List.of());
            when(f.bindings.loadCurrent(pipeline.id())).thenReturn(Optional.of(new ConnectorRunBindings(scope, 0, List.of(), pending)));
            assertThat(f.management.update(SOURCE, capture, TABLE, false, null, 2L, null)).isEmpty();
            when(f.bindings.loadCurrent(pipeline.id())).thenReturn(Optional.empty());
            verify(f.settings).compareAndSave(settings, CONFIG_REVISION, false, DISCOVERED_KEY);
        }
        when(f.port.scope(pipeline.id())).thenReturn(new PipelineIntentScope("cluster", 1, "cache", pipeline.id(), 3));
        assertThat(f.management.tableLogPreparation(SOURCE, capture, TABLE)).isEmpty();
        assertThat(f.management.replica(SOURCE, capture, TABLE, null)).isEmpty();
        if (handoff || coordinate.equals("versioned"))
            assertThat(f.management.update(SOURCE, capture, TABLE, false, null, 2L, null)).isEmpty();
        assertThat(f.management.dependents(SOURCE, shared, TABLE)).containsExactly(pipeline.id());
    }

    private static SourceResource saved(String id, boolean enabled) {
        return new SourceResource(id, null, "mongodb", Map.of("database", "events"), SourceMode.CDC,
                List.of(TableRef.literal(TABLE)), new Srs(null, "3d", null, null, enabled), null);
    }

    private static final class Fixture {
        final SourceResource source = saved(SOURCE, true);
        final String capture = SourceCaptureIdentity.sharedCapture(PipelineSourceConfig.chain(SourceRef.bare(SOURCE), source));
        final SrsReplicaSettingsStore.Identity identity = NativeSrsManagement.identity(source, capture, TABLE);
        final SrsReplicaId physical = new SrsReplicaId(CACHE.businessScope(), SOURCE, capture, "events", "", TABLE);
        final SrsReplicaSettingsStore settings = mock(SrsReplicaSettingsStore.class);
        final SrsReplicaControlStore controls = mock(SrsReplicaControlStore.class);
        final CaptureStatePreparations preparations = mock(CaptureStatePreparations.class);
        final ArtifactStore artifacts = mock(ArtifactStore.class);
        final SrsChainStore chains = mock(SrsChainStore.class);
        final SrsLogStore log = mock(SrsLogStore.class);
        final SchemaStore schemas = mock(SchemaStore.class);
        final ConnectorBindingStore bindings = mock(ConnectorBindingStore.class);
        final WorkloadClaimStore claims = mock(WorkloadClaimStore.class);
        final ThreeLayerStorePort port = mock(ThreeLayerStorePort.class);
        final SrsConsumerStore consumers = mock(SrsConsumerStore.class);
        final NativeSrsManagement management;

        final MongoConfigurationDomain config = mock(MongoConfigurationDomain.class);
        final MongoCacheDomain cache = mock(MongoCacheDomain.class);
        Fixture() {
            when(config.preparations()).thenReturn(mock(PipelineStatePreparations.class));
            var bound = mock(StorageRuntime.Bound.class);
            var binding = new StorageBinding(new StorageSetupScope("cluster", "installation", "setup", 1),
                    StorageBinding.Mode.OP, 1, "views",
                    new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, "mongodb://cache/cache", "cache", null));
            when(bound.binding()).thenReturn(binding);
            when(bound.preparation()).thenReturn(CACHE);
            when(bound.cache()).thenReturn(cache);
            when(cache.srsReplicaControls(eq(CACHE.businessScope()), any())).thenReturn(controls);
            when(config.cacheRecoveries()).thenReturn(mock(io.tapstate.spi.store.CacheRecoveryStore.class));
            when(config.srsReplicaSettings()).thenReturn(settings);
            when(config.capturePreparations()).thenReturn(preparations);
            var intents = mock(PipelineIntentStore.class);
            when(intents.connectorBindings()).thenReturn(bindings);
            when(config.intents()).thenReturn(intents);
            when(settings.configurationRevision()).thenReturn(CONFIG_REVISION);
            when(port.artifacts()).thenReturn(artifacts);
            when(port.schemas()).thenReturn(schemas);
            when(port.workloadClaims()).thenReturn(claims);
            when(artifacts.get(SOURCE)).thenReturn(Optional.of(source));
            when(artifacts.list()).thenReturn(List.of(source));
            var preparation = mock(CapturePreparation.class);
            when(preparation.captureId()).thenReturn(capture);
            when(preparation.chainId()).thenReturn(CHAIN);
            when(preparations.readForSource(CACHE.businessScope(), SOURCE, capture)).thenReturn(Optional.of(preparation));
            var stores = new SrsStores(chains, mock(SrsModelStore.class), log, consumers);
            management = new NativeSrsManagement(config, bound, port, () -> {}, () -> stores, null);
        }

        void schema(List<String> key) {
            var model = new SourceModel(List.of(new SourceTable(TABLE, List.of(new SourceField("_id", "objectId")),
                    key, List.of())));
            when(schemas.get(SOURCE)).thenReturn(Optional.of(new DiscoveredSourceModel(SOURCE, "mongodb", 1, model)));
        }

        void livePhysicalCapture() {
            var key = new WorkloadClaimKey("cluster", WorkloadClaimType.CAPTURE, capture);
            var lease = new WorkloadClaim(key, new WorkloadOwner("node", "boot"), 1, 1, 1, Instant.EPOCH.plusSeconds(30));
            when(claims.read(key)).thenReturn(Optional.of(new WorkloadClaimReading(lease, Duration.ofSeconds(30))));
            when(chains.load(CHAIN)).thenReturn(Optional.of(
                    new SrsChainState(CHAIN, capture, "3d", 1, Set.of(TABLE), Set.of(TABLE), 0, null, null, 0, 0)));
        }

        SrsReplicaSettingsStore.Settings configured(long version) {
            return new SrsReplicaSettingsStore.Settings(identity, true, DISCOVERED_KEY, version);
        }

        SrsReplicaControl ready() {
            var anchor = new SrsTableCheckpoint(new SrsModelKey(CHAIN, TABLE, "cache", 1, 1), 3);
            return new SrsReplicaControl(physical, physical.shortName(0), 7, 1, 2, SrsReplicaControl.Phase.READY,
                    "writer", null, anchor, 8L, 8L);
        }
    }
}
