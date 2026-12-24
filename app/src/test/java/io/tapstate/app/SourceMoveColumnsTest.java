package io.tapstate.app;

import static org.assertj.core.api.Assertions.assertThat;

import io.tapstate.core.dsl.NodeModelEvidence;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.JoinEngine;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.RenameSpec;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.sql.JoinKind;
import io.tapstate.core.sql.JoinPlan;
import io.tapstate.core.sql.JoinTree;
import io.tapstate.runtime.engine.nest.NestInbound;
import io.tapstate.runtime.engine.nest.NestLookup;
import io.tapstate.runtime.engine.nest.NestSettings;
import io.tapstate.runtime.engine.nest.NestTopology;
import io.tapstate.runtime.engine.nest.NestVertex;
import io.tapstate.spi.sink.TargetField;
import io.tapstate.spi.sink.TargetIndex;
import io.tapstate.spi.sink.TargetTable;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class SourceMoveColumnsTest {
    @Test
    void onlyTheAttestedStableKeyCanExcludeAMoveWithoutAPreviousDocument() {
        var delta = new io.tapstate.core.event.RowDelta("_id", List.of("status"), List.of());
        var key = List.of("_id");
        var after = Map.<String, Object>of("_id", 7, "status", "inactive");
        var update = Envelope.update(1, "orders", Map.of(), after, null).withRowDelta(delta);

        assertThat(ScopedKeyMoveGuard.mayMove(update, key)).isFalse();
        assertThat(ScopedKeyMoveGuard.mayMove(update.withRowDelta(null), key)).isTrue();
        assertThat(ScopedKeyMoveGuard.mayMove(update, List.of("_id", "status"))).isTrue();
        assertThat(ScopedKeyMoveGuard.mayMove(update, List.of("status"))).isTrue();
        var changed = Envelope.update(1, "orders", Map.of("_id", 8), after, null).withRowDelta(delta);
        assertThat(ScopedKeyMoveGuard.mayMove(changed, key)).isTrue();
        var missing = Envelope.update(1, "orders", Map.of(), Map.of("status", "inactive"), null);
        assertThat(ScopedKeyMoveGuard.mayMove(missing.withRowDelta(delta), key)).isTrue();
        var inconsistent = Envelope.update(1, "orders", Map.of(), Map.of("_id", 7), null);
        assertThat(ScopedKeyMoveGuard.mayMove(inconsistent.withRowDelta(delta), key)).isTrue();
    }

    @Test
    void onlyAnAttestedAssociationMoveWithTheSamePinnedRowIdentityCanUseJoinReplay() {
        var keys = List.of("id", "code");
        var id = new io.tapstate.spi.store.SrsReplicaSettingsStore.Identity("shop", "capture", "", "", "customers");
        var rowKey = new io.tapstate.spi.store.SrsReplicaSettingsStore.RowKey(
                io.tapstate.spi.store.SrsReplicaSettingsStore.KeyKind.SELECTED, List.of("id"));
        var settings = new io.tapstate.spi.store.SrsReplicaSettingsStore.Settings(id, true, rowKey, 3);
        var pin = JoinReplicaPreparation.DimensionKey.proven(List.of("id"), settings);
        assertThat(pin).isEqualTo(new JoinReplicaPreparation.DimensionKey("id", 3));
        assertThat(JoinReplicaPreparation.DimensionKey.proven(List.of("code"), settings)).isNull();
        assertThat(JoinReplicaPreparation.DimensionKey.proven(List.of(), settings)).isNull();
        assertThat(JoinReplicaPreparation.DimensionKey.proven(List.of("id"), null)).isNull();
        var before = Map.<String, Object>of("id", 7, "code", "C7");
        var after = Map.<String, Object>of("id", 7, "code", "B");
        var delta = new io.tapstate.core.event.RowDelta("id", List.of("code"), List.of());
        var move = Envelope.update(1, "customers", before, after, null);
        assertThat(ScopedKeyMoveGuard.mayMove(move, keys)).isTrue();
        assertThat(ScopedKeyMoveGuard.journaledAssociation(move.withRowDelta(delta), keys, pin)).isTrue();
        assertThat(ScopedKeyMoveGuard.journaledAssociation(move.withRowDelta(delta), keys, null)).isFalse();
        assertThat(ScopedKeyMoveGuard.journaledAssociation(move, keys, pin)).isFalse();
        assertThat(ScopedKeyMoveGuard.journaledAssociation(move.withRowDelta(
                new io.tapstate.core.event.RowDelta("id", List.of("name"), List.of())), keys, pin)).isFalse();
        for (var previous : List.of(Map.<String, Object>of("id", 8, "code", "C7"),
                Map.<String, Object>of("id", 7), Map.<String, Object>of("code", "C7"))) {
            var uncertain = Envelope.update(1, "customers", previous, after, null).withRowDelta(delta);
            assertThat(ScopedKeyMoveGuard.mayMove(uncertain, keys)).isTrue();
            assertThat(ScopedKeyMoveGuard.journaledAssociation(uncertain, keys, pin)).isFalse();
        }
    }

    @Test
    void aStableColumnInACompleteImageDoesNotIdentifyACompositeJoinDimension() {
        var primary = List.of("hospital", "number");
        var id = new io.tapstate.spi.store.SrsReplicaSettingsStore.Identity("src", "capture", "", "", "cases");
        var key = new io.tapstate.spi.store.SrsReplicaSettingsStore.RowKey(
                io.tapstate.spi.store.SrsReplicaSettingsStore.KeyKind.DISCOVERED, primary);
        var settings = new io.tapstate.spi.store.SrsReplicaSettingsStore.Settings(id, true, key, 1);
        var pin = JoinReplicaPreparation.DimensionKey.proven(primary, settings);
        assertThat(pin).isNull();
        var before = Map.<String, Object>of("hospital", "H1", "number", "7", "patient", "P1");
        var after = Map.<String, Object>of("hospital", "H1", "number", "7", "patient", "P9");
        var complete = new io.tapstate.core.event.RowDelta("hospital", List.of("number", "patient"), List.of(), true);
        var change = Envelope.update(1, "cases", before, after, null).withRowDelta(complete);
        var fields = List.of("hospital", "number", "patient");
        assertThat(ScopedKeyMoveGuard.mayMove(change, fields)).isTrue();
        assertThat(ScopedKeyMoveGuard.journaledAssociation(change, fields, pin)).isFalse();
    }

    @Test
    void nestChecksRenamedKeysAndUniqueIndexesOnTheirSourceColumns() {
        var table = new TargetTable("orders", List.of(new TargetField("id", "bigint", true)),
                List.of(new TargetIndex(List.of("number"), true)));
        var evidence = new NodeModelEvidence(Map.of(
                "id", rootField("row_id"), "number", rootField("order_no"), "customer", rootField("owner")),
                List.of(), null);
        var guarded = List.copyOf(SourceMoveColumns.nestRootColumns(table, List.of("customer"), evidence));
        assertThat(guarded).containsExactlyInAnyOrder("row_id", "order_no", "owner");
        var before = Map.<String, Object>of("row_id", 1, "order_no", 42, "owner", 8, "label", "old");
        assertThat(ScopedKeyMoveGuard.mayMove(Envelope.update(1, "orders", before,
                Map.of("row_id", 1, "order_no", 42, "owner", 8, "label", "new"), null), guarded)).isFalse();
        assertThat(ScopedKeyMoveGuard.mayMove(Envelope.update(2, "orders", before,
                Map.of("row_id", 1, "order_no", 43, "owner", 8, "label", "old"), null), guarded)).isTrue();
    }

    private static NodeModelEvidence.Field rootField(String name) {
        return new NodeModelEvidence.Field(null, NodeModelEvidence.Nullability.NON_NULL,
                NodeModelEvidence.Presence.REQUIRED, new NodeModelEvidence.Origin("db", "orders", name));
    }

    @Test
    void aDirectCopyGuardsIsolatedUniqueValueChangesAndLeavesOrdinaryUpdatesUnarmed() {
        var model = new TargetTable("orders", List.of(new TargetField("id", "bigint", true),
                new TargetField("owner", "varchar", false), new TargetField("label", "varchar", false)),
                List.of(new TargetIndex(List.of("id"), true), new TargetIndex(List.of("owner"), true),
                        new TargetIndex(List.of("label"), false)));
        var guarded = List.copyOf(SourceMoveColumns.directCopyColumns("orders", model, List.of(), Map.of()));
        assertThat(guarded).containsExactlyInAnyOrder("id", "owner");
        var before = Map.<String, Object>of("id", 1, "owner", "Ada", "label", "old");
        var ordinary = Envelope.update(1, "orders", before,
                Map.of("id", 1, "owner", "Ada", "label", "new"), null);
        var move = Envelope.update(2, "orders", before,
                Map.of("id", 1, "owner", "Bob", "label", "old"), null);
        var missing = Envelope.update(3, "orders", Map.of("id", 1),
                Map.of("id", 1, "owner", "Bob", "label", "old"), null);
        assertThat(ScopedKeyMoveGuard.mayMove(move, List.of("id"))).isFalse();
        assertThat(ScopedKeyMoveGuard.mayMove(move, guarded)).isTrue();
        assertThat(ScopedKeyMoveGuard.mayMove(missing, guarded)).isTrue();
        assertThat(ScopedKeyMoveGuard.mayMove(ordinary, guarded)).isFalse();
    }

    @Test
    void comparesOnlyTheCompleteCompositeKeyAcrossSparseUpdateImages() {
        var keys = List.of("tenant", "id");
        var oldKey = Map.<String, Object>of("tenant", "west", "id", 7L);
        var changedPayload = Map.<String, Object>of("tenant", "west", "id", 7L, "note", "updated");
        var movedKey = Map.<String, Object>of("tenant", "east", "id", 7L);
        var partialKey = Map.<String, Object>of("id", 7L);

        assertThat(ScopedKeyMoveGuard.mayMove(Envelope.update(1, "orders", oldKey, changedPayload, null), keys)).isFalse();
        assertThat(ScopedKeyMoveGuard.mayMove(Envelope.update(2, "orders", oldKey, movedKey, null), keys)).isTrue();
        assertThat(ScopedKeyMoveGuard.mayMove(Envelope.update(3, "orders", partialKey, movedKey, null), keys)).isTrue();
        assertThat(ScopedKeyMoveGuard.mayMove(Envelope.update(4, "orders", oldKey, partialKey, null), keys)).isTrue();
    }

    @Test
    void directCopyTracksOnlyEffectiveSelectionsForEachSinkAndFinalTable() {
        var model = new TargetTable("orders", List.of(new TargetField("id", "bigint", true),
                new TargetField("tenant", "varchar", false), new TargetField("order_no", "bigint", false),
                new TargetField("default_key", "varchar", false), new TargetField("audit_key", "bigint", false)),
                List.of(new TargetIndex(List.of("id"), true)));
        var rename = new RenameSpec(Map.of("west.orders", "archive"), null, null, null);
        var archive = new SyncElement("copy", "db", null, rename, null, null, null,
                List.of("default_key"), Map.of("archive", List.of("tenant", "order_no")));
        var audit = new SyncElement("audit", "log", null, null, null, null, null, null,
                Map.of("orders", List.of("audit_key")));
        var origins = Map.of("west_stream", "west", "east_stream", "east");
        var sinks = List.of(archive, audit);
        var guarded = List.copyOf(SourceMoveColumns.directCopyColumns("west_stream", model, sinks, origins));
        assertThat(guarded).containsExactlyInAnyOrder("id", "tenant", "order_no", "audit_key");
        assertThat(SourceMoveColumns.directCopyColumns("east_stream", model, sinks, origins))
                .containsExactlyInAnyOrder("id", "default_key", "audit_key");
        var before = Map.<String, Object>of("id", 1, "tenant", "A", "order_no", 7, "audit_key", 12);
        var move = Envelope.update(1, "west_stream", before,
                Map.of("id", 1, "tenant", "A", "order_no", 8, "audit_key", 12), null);
        var stable = Envelope.update(2, "west_stream", before,
                Map.of("id", 1, "tenant", "A", "order_no", 7, "audit_key", 12, "label", "changed"), null);
        assertThat(ScopedKeyMoveGuard.mayMove(move, guarded)).isTrue();
        assertThat(ScopedKeyMoveGuard.mayMove(stable, guarded)).isFalse();
    }

    @Test
    void directSourceAliasesProtectChangedStateKeysWithoutRegisteringProjectionOnlyUpdates() {
        var aliases = FromClause.aliases(Map.of("orders", FromRef.literal("one.rows"),
                "people", FromRef.literal("two.rows"), "child", FromRef.literal("one.rows")));
        var sql = new TransformBody.Join(JoinEngine.BUILTIN, "SELECT people.email FROM orders LEFT JOIN people ON orders.owner = people.email");
        var join = new JoinTree.Join(new JoinTree.Source("orders", "rows"),
                new JoinTree.Source("alternative", "rows", "people"), JoinKind.LEFT,
                List.of(new JoinTree.KeyPair(new JoinTree.ColumnRef("orders", "owner"),
                        new JoinTree.ColumnRef("alternative", "email"))), false);
        var compiled = new StoreBackedDagSource.CompiledJoin(new JoinPlan(List.of(), join, Map.of()),
                List.of("id"), Map.of(), Map.of(), sql, List.of());
        var tracked = new NestInbound(0, "child", List.of("children"), List.of("parent"), List.of("code"), true, "rows");
        var root = new NestVertex(List.of(), "root", "root-state", List.of("id"), List.of(), List.of(tracked));
        var resolver = new NestVertex(List.of("children"), "resolver", "resolver-state", List.of("code"),
                List.of("parent_group"), List.of(tracked));
        var lookup = new NestLookup(List.of("children", "person"), "people", "people-lookup", "lookup-state",
                List.of("external_id"), "child", List.of("lookup_fk"), List.of("custom_identity"),
                List.of("children"), 1, true, List.of("person_id"));
        var nest = new OperatorCoordinatePlan.NestStep("db",
                new NestTopology(List.of(root, resolver), List.of(), List.of(), List.of(lookup), true), NestSettings.defaults());
        var body = new TransformBody.Nest(null, null, new NestRoot("orders", List.of("id"), null, true, List.of()));
        var keys = SourceMoveColumns.forDirectInputs(Map.of("join", Step.inline("join", aliases, sql, Map.of()),
                        "nest", Step.inline("nest", aliases, body, Map.of())),
                Map.of("join", compiled), Map.of("nest", nest),
                ref -> List.of(((FromRef.Literal) ref).ref()), Set.of("one.rows", "two.rows"));

        assertThat(keys.get("one.rows")).containsExactlyInAnyOrder("owner", "parent", "code",
                "parent_group", "lookup_fk", "custom_identity");
        assertThat(keys.get("two.rows")).containsExactlyInAnyOrder("email", "person_id", "external_id");
        var before = Map.<String, Object>of("id", 1, "person_id", 2, "external_id", 3, "email", "a", "label", "old");
        var ordinary = Envelope.update(1, "two.rows", before, Map.of("id", 1, "person_id", 2, "external_id", 3, "email", "a", "label", "new"), null);
        var move = Envelope.update(2, "two.rows", before, Map.of("id", 1, "person_id", 2, "external_id", 3, "email", "b", "label", "old"), null);
        assertThat(ScopedKeyMoveGuard.mayMove(ordinary, List.copyOf(keys.get("two.rows")))).isFalse();
        assertThat(ScopedKeyMoveGuard.mayMove(move, List.of("id"))).isFalse();
        assertThat(ScopedKeyMoveGuard.mayMove(move, List.copyOf(keys.get("two.rows")))).isTrue();
    }
}
