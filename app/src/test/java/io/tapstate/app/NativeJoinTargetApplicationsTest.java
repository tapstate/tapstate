package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoJoinResultStore;
import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.JoinTargetApplications;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.*;
import java.nio.charset.StandardCharsets;
import java.security.KeyPairGenerator;
import java.time.Clock;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.MockedStatic;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.*;

class NativeJoinTargetApplicationsTest {
    private final MongoConfigurationDomain config = mock(MongoConfigurationDomain.class);
    private final MongoCacheDomain cache = mock(MongoCacheDomain.class);
    private final MongoJoinResultStore results = mock(MongoJoinResultStore.class);
    private final ArtifactStore artifacts = mock(ArtifactStore.class);
    private final JoinReplicaPreparation.Target target = mock(JoinReplicaPreparation.Target.class);
    private final Runnable release = mock(Runnable.class);
    private final ArtifactStore.ReadableInventory inventory =
            new ArtifactStore.ReadableInventory(List.of(), Optional.empty());
    private NativeJoinTargetApplications applications;
    private MockedStatic<StoreBackedDagSource> dag;

    @BeforeEach void bindInitialExport() throws Exception {
        var bound = mock(StorageRuntime.Bound.class);
        var preparation = new CachePreparation("setup", new CacheAuthScope("cluster", 1, StorageBinding.Mode.OP, "cache", 1));
        when(bound.preparation()).thenReturn(preparation);
        when(bound.cache()).thenReturn(cache);
        var mapping = new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.ACTIVE, null);
        var mappings = mock(PipelineStateMappings.class);
        when(config.pipelineStates()).thenReturn(mappings);
        when(mappings.read("pipeline")).thenReturn(Optional.of(mapping));
        var header = new MongoConfigurationDomain.PipelineDisplayHeader(mapping,
                new PipelinePreparation("pipeline", 1, PipelinePreparation.Phase.UNASSIGNED, null, null, null),
                Optional.empty(), Optional.empty(), false);
        when(config.pipelineDisplayHeaders(List.of("pipeline"), true)).thenReturn(Map.of("pipeline", header));
        when(config.intents()).thenReturn(mock(PipelineIntentStore.class));
        when(config.cacheRecoveries()).thenReturn(mock(CacheRecoveryStore.class));
        when(config.bindings()).thenReturn(mock(StorageBindingStore.class));
        when(config.bindings().cachePreparation()).thenReturn(Optional.of(preparation));

        var root = new ThreeLayerStorePort(config, bound, ignored -> {
            throw new AssertionError("Export cannot prepare pipeline state");
        });
        var models = mock(MongoConfigurationDomain.AuthoringModels.class);
        var scope = root.scope("pipeline");
        when(models.scope()).thenReturn(scope);
        var node = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"),
                new WorkloadOwner("node", "boot"), 1, 0, 0);
        var port = root.forUnpreparedControl(models, node, () -> {});
        when(cache.unpreparedJoinApplication(eq(models), eq(node), eq("joined"), eq("destination"), any(), any()))
                .thenReturn(results);
        var key = KeyPairGenerator.getInstance("Ed25519").generateKeyPair().getPublic();
        applications = new NativeJoinTargetApplications(new AuditGate(mock(AuditStore.class), Clock.systemUTC()),
                id -> new StoreBackedDerivedSchemas.Command(port, release), artifacts,
                Base64.getEncoder().encodeToString(key.getEncoded()));

        when(config.configurationRevision()).thenReturn(1L, 2L, 2L);
        when(artifacts.runtimeStartInventory("pipeline")).thenReturn(Optional.of(inventory));
        when(results.prepare("original", "allocation", 123)).thenReturn("statement".getBytes(StandardCharsets.UTF_8));
        when(target.contract()).thenReturn("original");
        dag = mockStatic(StoreBackedDagSource.class);
        dag.when(() -> StoreBackedDagSource.joinApplicationTarget(eq(port), any(), eq("pipeline"), eq("joined"), eq("out")))
                .thenReturn(target);
    }

    @AfterEach void closeDag() {
        dag.close();
    }

    private String export() {
        return applications.request("caller", "pipeline",
                new JoinTargetApplications.Request("joined", "out", "destination", "writer", "allocation", 123));
    }

    @Test void stableRecheckExportsOnceUnderTheOriginalCommand() {
        assertThat(export()).isEqualTo("statement");

        verify(artifacts, times(2)).runtimeStartInventory("pipeline");
        verify(target, times(2)).contract();
        verify(results).prepare("original", "allocation", 123);
        verify(release).run();
    }

    enum Change { INTENT, RECOVERY, MISSING_DRAFT, CACHE_REPLACED, MANAGED_DEFAULT, CONTRACT, SECOND_REVISION }

    @ParameterizedTest @EnumSource(Change.class)
    void changedExportInputsFenceBeforeOpeningTheApplication(Change change) {
        switch (change) {
            case INTENT -> when(config.intents().load("pipeline")).thenReturn(Optional.of(mock(PipelineIntentSnapshot.class)));
            case RECOVERY -> when(config.cacheRecoveries().read("pipeline")).thenReturn(Optional.of(mock(PipelineCacheRecovery.class)));
            case MISSING_DRAFT -> when(config.pipelineDisplayHeaders(List.of("pipeline"), true)).thenReturn(Map.of());
            case CACHE_REPLACED -> when(config.bindings().cachePreparation()).thenReturn(Optional.of(
                    new CachePreparation("new", new CacheAuthScope("cluster", 2, StorageBinding.Mode.OP, "replacement", 1))));
            case MANAGED_DEFAULT -> when(artifacts.runtimeStartInventory("pipeline")).thenReturn(Optional.of(inventory))
                    .thenReturn(Optional.of(new ArtifactStore.ReadableInventory(List.of(), Optional.empty(), Optional.of("new"))));
            case CONTRACT -> when(target.contract()).thenReturn("original", "changed");
            case SECOND_REVISION -> when(config.configurationRevision()).thenReturn(1L, 2L, 3L);
        }

        assertThatThrownBy(this::export).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        verifyNoInteractions(cache);
        verify(release).run();
    }

    @Test void receiptSubmissionCannotReuseTheExportRecheck() {
        var receipt = new JoinTargetApplications.Submission("joined", "out", "destination", "writer", "AQ==");
        assertThatThrownBy(() -> applications.submit("caller", "pipeline", receipt))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
        verify(artifacts).runtimeStartInventory("pipeline");
        verifyNoInteractions(cache);
        verify(release).run();
    }
}
