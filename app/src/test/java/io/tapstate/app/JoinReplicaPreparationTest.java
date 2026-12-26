package io.tapstate.app;

import io.tapstate.adapters.mongostore.JoinTargetAllocation;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoJoinResultStore;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.sql.SourceColumn;
import io.tapstate.core.sql.SqlFrontEnd;
import io.tapstate.spi.store.*;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiConsumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

class JoinReplicaPreparationTest {
    @Test
    void anUnavailableLookupIndexReportsTheDimensionChain() {
        var scope = new PipelineIntentScope("cluster", 1, "cache", "flow", 1);
        var fact = run(scope, "fact");
        var dimension = run(scope, "dimension");
        Runnable active = () -> {};
        var cache = mock(MongoCacheDomain.class);
        var stores = mock(SrsStores.class);
        var consumers = mock(SrsConsumerStore.class);
        var chains = mock(SrsChainStore.class);
        var models = mock(SrsModelStore.class);
        when(stores.consumers()).thenReturn(consumers);
        when(stores.chains()).thenReturn(chains);
        when(stores.models()).thenReturn(models);
        when(cache.runtimeSrs(fact.cacheScope(), active)).thenReturn(stores);
        var authority = mock(JoinTargetAllocation.class);
        var results = mock(MongoJoinResultStore.class);
        when(cache.joinResults(scope, fact.originalClaim(), "step", "output", authority, active)).thenReturn(results);
        when(results.completedAnchors()).thenReturn(Map.of());

        var factInput = input(fact, consumers, chains, models);
        var dimensionInput = input(dimension, consumers, chains, models);
        var identity = dimensionInput.identity();
        var id = new SrsReplicaId(fact.cacheScope(), identity.sourceId(), identity.binding(),
                identity.database(), identity.schema(), identity.table());
        var key = new SrsReplicaSettingsStore.RowKey(SrsReplicaSettingsStore.KeyKind.DISCOVERED, List.of("id"));
        var settings = mock(SrsReplicaSettingsStore.class);
        when(settings.get(identity)).thenReturn(Optional.of(new SrsReplicaSettingsStore.Settings(identity, true, key, 1)));
        var controls = mock(SrsReplicaControlStore.class);
        when(cache.srsReplicaControls(fact.cacheScope(), active)).thenReturn(controls);
        var anchor = new SrsTableCheckpoint(modelKey(dimension), -1);
        var ready = SrsReplicaControl.reserved(id, id.shortName(0), 1).startBuild("writer", 1, anchor)
                .finishScan("writer", anchor).publishReady("writer");
        when(controls.load(id)).thenReturn(Optional.of(ready));
        var lookup = mock(SrsReplicaLookup.class, withSettings().extraInterfaces(SrsReplicaScan.class));
        when(cache.srsReplicaLookup(fact.cacheScope(), active)).thenReturn(lookup);
        var columns = List.of(new SourceColumn("id", TapstateType.INT64, false));
        var plan = SqlFrontEnd.derive("SELECT f.id FROM fact f JOIN dimension d ON f.id=d.id", List.of(
                new io.tapstate.core.sql.SourceTable("fact", columns), new io.tapstate.core.sql.SourceTable("dimension", columns)));
        @SuppressWarnings("unchecked")
        var health = (BiConsumer<SrsReplicaId, String>) mock(BiConsumer.class);

        assertThat(JoinReplicaPreparation.prepare(cache, settings, "step", plan,
                Map.of("f", factInput, "d", dimensionInput), "output", authority, List.of(), health, active)).isEmpty();
        verify(health).accept(id, dimension.miningChainId());

        when(((SrsReplicaScan) lookup).prepare(any())).thenReturn(true);
        var prepared = JoinReplicaPreparation.prepare(cache, settings, "step", plan,
                Map.of("f", factInput, "d", dimensionInput), "output", authority, List.of(), health, active).orElseThrow();
        var legacy = new SrsReplicaControl(id, ready.collection(), ready.revision(), ready.generation(), 1,
                ready.phase(), ready.writer(), null, anchor, ready.catchUpThrough(), ready.acknowledgedThrough());
        when(controls.load(id)).thenReturn(Optional.of(legacy));
        var text = List.of(new SourceColumn("id", TapstateType.STRING, false),
                new SourceColumn("other", TapstateType.INT64, false));
        var tables = List.of(new io.tapstate.core.sql.SourceTable("fact", text),
                new io.tapstate.core.sql.SourceTable("dimension", text));
        var model = modelKey(dimension);
        when(models.require(model)).thenReturn(new SrsModel(model, "dimension",
                new SourceTable("dimension", List.of(new SourceField("id", "varchar", TapstateType.STRING),
                        new SourceField("other", "bigint", TapstateType.INT64)), List.of("id"), List.of()), 0));
        var statement = "SELECT f.id FROM fact f LEFT JOIN dimension d ON f.id=d.id";
        assertThat(JoinReplicaPreparation.prepare(cache, settings, "step", SqlFrontEnd.derive(statement, tables),
                Map.of("f", factInput, "d", dimensionInput), "output", authority, List.of(), health, active)).isPresent();
        var alternative = SqlFrontEnd.derive(statement + " OR f.other=d.other", tables);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> JoinReplicaPreparation.prepare(cache, settings,
                "step", alternative, Map.of("f", factInput, "d", dimensionInput), "output", authority, List.of(), health, active))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, error ->
                        assertThat(error.code()).isEqualTo(IoError.JOIN_REPLICA_REBUILD_REQUIRED));

        var selected = SqlFrontEnd.derive("SELECT f.id, d.other AS projected FROM fact f JOIN dimension d ON f.id=d.id", tables);
        var target = mock(JoinReplicaPreparation.Target.class);
        when(target.contract()).thenReturn("contract");
        var challenge = new MongoJoinResultStore.Challenge("output", "writer", null, 1, null);
        when(cache.submittedJoinTarget(scope, fact.originalClaim(), "step", "contract", null, active))
                .thenReturn(new MongoJoinResultStore.Submission(authority, challenge, null));
        var output = List.of(new io.tapstate.spi.sink.TargetField("id", "varchar", false),
                new io.tapstate.spi.sink.TargetField("projected", "bigint", false));
        when(target.table()).thenReturn(new io.tapstate.spi.sink.TargetTable("output", output, List.of(), null, List.of("id")));
        assertThat(JoinReplicaPreparation.submitted(cache, settings, "step", selected,
                Map.of("f", factInput, "d", dimensionInput), target, null, health, active)).isPresent();
        when(target.table()).thenReturn(new io.tapstate.spi.sink.TargetTable("output", output, List.of(), null, List.of("projected")));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> JoinReplicaPreparation.submitted(cache, settings,
                "step", selected, Map.of("f", factInput, "d", dimensionInput), target, null, health, active))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, error ->
                        assertThat(error.code()).isEqualTo(IoError.JOIN_REPLICA_REBUILD_REQUIRED));

        var scan = (SrsReplicaScan) lookup;
        when(scan.snapshot(any(), any())).thenAnswer(call -> {
            java.util.Set<SrsReplicaScan.Index> requested = call.getArgument(0);
            requested.forEach(index -> index.table().requireCompatible(controls.load(id).orElseThrow()));
            return true;
        });
        for (var order : List.of(List.of("id", "projected"), List.of("projected", "id"))) {
            when(controls.load(id)).thenReturn(Optional.of(ready));
            var loads = new java.util.ArrayList<JoinReplicaFullLoad>();
            var readers = new java.util.ArrayList<JoinReplicaMatches>();
            var checkpoints = new java.util.ArrayList<MongoJoinResultStore>();
            var writer = mock(io.tapstate.adapters.pdk.PdkJoinWriter.class);
            var state = new io.tapstate.runtime.engine.join.MapJoinStores();
            for (String column : order) {
                when(target.table()).thenReturn(new io.tapstate.spi.sink.TargetTable(
                        "output", output, List.of(), null, List.of(column)));
                var match = JoinReplicaPreparation.submitted(cache, settings, "step", selected,
                        Map.of("f", factInput, "d", dimensionInput), target, null, health, active)
                        .orElseThrow().prepared().matches();
                readers.add(match);
                checkpoints.add(mock(MongoJoinResultStore.class));
                loads.add(new JoinReplicaFullLoad("step", match, checkpoints.getLast(),
                        List.of(column), writer, Runnable::run, state));
            }
            var first = loads.getFirst();
            first.coordinate(List.of(loads.getLast()));
            when(controls.load(id)).thenReturn(Optional.of(legacy));
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> first.fact("one", Map.of("id", "one")))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, error -> {
                        assertThat(error.code()).isEqualTo(IoError.JOIN_REPLICA_REBUILD_REQUIRED);
                        assertThat(error.args()).containsOnly(Map.entry("source", id.sourceId()), Map.entry("table", id.table()));
                    });
            org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                    readers.getFirst().awaitApplied(java.util.Set.of("d"), -1, active))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(IoError.JOIN_REPLICA_REBUILD_REQUIRED));
            assertThat(state.fact("one")).isNull();
            checkpoints.forEach(store -> verify(store, never()).confirmPrivate(anyString(), anyBoolean()));
            verifyNoInteractions(writer);
        }

        var numericIdentity = new SrsReplicaSettingsStore.RowKey(SrsReplicaSettingsStore.KeyKind.SELECTED,
                List.of("id", "other"));
        when(settings.get(identity)).thenReturn(Optional.of(
                new SrsReplicaSettingsStore.Settings(identity, true, numericIdentity, 1)));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> JoinReplicaPreparation.prepare(cache, settings,
                "step", SqlFrontEnd.derive(statement, tables), Map.of("f", factInput, "d", dimensionInput),
                "output", authority, List.of(), health, active))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, error -> {
                    assertThat(error.code().code()).isEqualTo("TS0480074");
                    assertThat(error.args()).containsOnly(Map.entry("source", id.sourceId()), Map.entry("table", id.table()));
                });
        when(settings.get(identity)).thenReturn(Optional.of(new SrsReplicaSettingsStore.Settings(identity, true, key, 1)));

        var failure = new io.tapstate.core.common.TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE,
                Map.of("chain", dimension.miningChainId()), null);
        doThrow(failure).when(health).accept(id, dimension.miningChainId());
        var writing = ready.beginWrite("writer", new SrsReplicaControl.Write("unconfirmed", 0));
        when(controls.load(id)).thenReturn(Optional.of(writing));
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                prepared.matches().awaitApplied(java.util.Set.of("d"), 0, () -> {
                    if (attempts.incrementAndGet() > 1) throw new AssertionError("waited after terminal failure");
                })).isSameAs(failure);
        when(controls.load(id)).thenReturn(Optional.empty());
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                prepared.matches().awaitApplied(java.util.Set.of("d"), 0, active))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, error ->
                        assertThat(error.args()).containsEntry("chain", dimension.miningChainId()));
    }

    private static SrsConsumerRun run(PipelineIntentScope scope, String source) {
        return new SrsConsumerRun(scope, source + "-chain", source, 1, "owner", "boot", 1, 1, 0);
    }

    private static SrsModelKey modelKey(SrsConsumerRun run) {
        return new SrsModelKey(run.miningChainId(), run.sourceId(), "cache", 1, 0);
    }

    private static JoinReplicaPreparation.Input input(SrsConsumerRun run, SrsConsumerStore consumers,
            SrsChainStore chains, SrsModelStore models) {
        String table = run.sourceId();
        String capture = table + "-capture";
        var chain = mock(SrsChainState.class);
        when(chain.captureId()).thenReturn(capture);
        when(chains.load(run.miningChainId())).thenReturn(Optional.of(chain));
        when(consumers.attached(run, table)).thenReturn(true);
        var progress = mock(SrsConsumerProgress.class);
        when(progress.membershipRevision()).thenReturn(run.membershipRevision());
        var key = modelKey(run);
        when(progress.snapshot()).thenReturn(new SrsSnapshotPin(1, "seam", Map.of(table, key)));
        when(consumers.snapshotResumeProgress(run.context())).thenReturn(Optional.of(progress));
        when(models.require(key)).thenReturn(new SrsModel(key, table,
                new SourceTable(table, List.of(new SourceField("id", "integer")), List.of("id"), List.of()), 0));
        var binding = new PipelineCaptureBindings.LoggedSource(run, 1, Map.of(table, -1L), run.miningChainId(), capture);
        return new JoinReplicaPreparation.Input(binding, table, "database", "", table, table);
    }
}
