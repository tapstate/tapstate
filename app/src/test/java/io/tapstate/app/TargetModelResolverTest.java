package io.tapstate.app;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.RenameSpec;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.NodeColumns;
import io.tapstate.core.dsl.NodeModelDerivation;
import io.tapstate.core.dsl.NodeModelEvidence;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.SourceMode;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.TableRef;
import io.tapstate.spi.sink.TargetField;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceIndex;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Coverage for resolving a sink's write-side target model from the discovered source model: the pure mapping
 * of one discovered {@link SourceTable} onto a {@link TargetTable}, where the table-level ordered primary-key
 * column list becomes per-field key flags whose order the sink keys an upsert on.
 */
class TargetModelResolverTest {
    @Test
    void selectsTheOrderedKeyOnTheFinalTableAndValidatesOnlyItsEffectiveFields() {
        var orders = new TargetTable("orders", List.of(new TargetField("id", "long", true),
                new TargetField("order_no", "string", false), new TargetField("tenant", "string", false)));
        var customers = new TargetTable("customers", List.of(new TargetField("id", "long", true),
                new TargetField("customer_no", "string", false)));
        var inputs = Map.of("orders", orders, "customers", customers);
        var rename = new RenameSpec(null, null, "archive_", null);
        var overrides = Map.of("archive_orders", List.of("tenant", "order_no"));
        var sync = new SyncElement("sync_1", "dest", null, rename, null, null, null,
                List.of("customer_no"), overrides);

        var result = TargetModelResolver.syncTargets(inputs, inputs.keySet(), sync, Map.of());
        assertThat(result.get("orders").name()).isEqualTo("archive_orders");
        assertThat(result.get("orders").fields()).isEqualTo(orders.fields());
        assertThat(result.get("orders").writeKey()).containsExactly("tenant", "order_no");
        assertThat(result.get("orders").indexes()).isEmpty();
        assertThat(result.get("customers").fields()).isEqualTo(customers.fields());
        assertThat(result.get("customers").writeKey()).containsExactly("customer_no");

        var perTableOnly = new SyncElement("sync_1", "dest", null, rename, null, null, null, null, overrides);
        assertThat(TargetModelResolver.syncTargets(inputs, inputs.keySet(), perTableOnly, Map.of())
                .get("customers").fields()).isEqualTo(customers.fields());
    }

    @Test
    void restoringPhysicalPreparationKeepsTheBindingMatchKey() {
        var physical = new TargetTable("orders", List.of(new TargetField("id", "bigint", true),
                new TargetField("number", "bigint", false)));
        var selected = new SyncElement("sync", "dest", null, null, null, null, null, List.of("number"), null, Boolean.TRUE);
        var planned = TargetModelResolver.syncTargets(Map.of("input", physical), List.of("input"), selected, Map.of()).get("input");
        assertThat(planned.uniqueMatchKey()).isFalse();
        assertThat(planned.createMatchIndex()).isTrue();
        var body = io.tapstate.adapters.pdk.PdkSinkPreparations.model(planned).canonical();
        assertThat(body).isEqualTo(io.tapstate.adapters.pdk.PdkSinkPreparations.model(physical).canonical());

        var nonUniqueBound = new TargetTable(planned.name(), planned.fields(), planned.indexes(),
                planned.unwindIdentity(), planned.matchFields(), "0".repeat(64), false, true);
        var restoredNonUnique = StoreBackedDagSource.PdkSinkWriterBinder.restoreLogical(nonUniqueBound, body);
        assertThat(restoredNonUnique.fields()).isEqualTo(physical.fields());
        assertThat(restoredNonUnique.writeKey()).containsExactly("number");
        assertThat(restoredNonUnique.matchOriginHash()).isEqualTo("0".repeat(64));
        assertThat(restoredNonUnique.uniqueMatchKey()).isFalse();
        assertThat(restoredNonUnique.createMatchIndex()).isTrue();

        var uniqueBound = new TargetTable(planned.name(), planned.fields(), planned.indexes(),
                planned.unwindIdentity(), planned.matchFields(), "1".repeat(64), true, false);
        var restoredUnique = StoreBackedDagSource.PdkSinkWriterBinder.restoreLogical(uniqueBound, body);
        assertThat(restoredUnique.writeKey()).containsExactly("number");
        assertThat(restoredUnique.matchOriginHash()).isEqualTo("1".repeat(64));
        assertThat(restoredUnique.uniqueMatchKey()).isTrue();
        assertThat(restoredUnique.createMatchIndex()).isFalse();
    }

    @Test
    void refusesAnOverrideOnThePreRenameNameAndAnIncompleteCompositeSelection() {
        var table = TargetModelResolver.toTargetTable(oneColumnTable("orders"));
        var rename = new RenameSpec(null, null, "archive_", null);
        var preRename = new SyncElement("sync_1", "dest", null, rename, null, null, null,
                null, Map.of("orders", List.of("id")));
        var inputs = Map.of("stream", table);
        assertThatThrownBy(() -> TargetModelResolver.syncTargets(inputs, inputs.keySet(), preRename, Map.of()))
                .isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(ActuationError.SYNC_MATCH_TABLE_UNKNOWN);
                    assertThat(error.args()).containsEntry("table", "orders");
                });

        var missing = new SyncElement("sync_1", "dest", null, rename, null, null, null,
                List.of("id", "tenant"), null);
        assertThatThrownBy(() -> TargetModelResolver.syncTargets(inputs, inputs.keySet(), missing, Map.of()))
                .isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(ActuationError.SYNC_MATCH_FIELD_UNKNOWN);
                    assertThat(error.args()).containsEntry("field", "tenant").containsEntry("table", "archive_orders");
                });
    }

    @Test
    void reconcileSharedPhysicalTablesMergesCompatibleSchemasAndRejectsConflicts() {
        var decimal18 = new io.tapstate.core.common.NumericType(64, true, true, false,
                new java.math.BigDecimal("-99999999999999.9999"),
                new java.math.BigDecimal("99999999999999.9999"), 18, 4);
        var decimal10 = new io.tapstate.core.common.NumericType(64, true, true, false,
                new java.math.BigDecimal("-99999999.99"),
                new java.math.BigDecimal("99999999.99"), 10, 2);
        var str10 = new io.tapstate.core.common.StringType(10L, false, false, null, null);
        var str20 = new io.tapstate.core.common.StringType(20L, false, false, null, null);
        var a = new TargetTable("all_orders", List.of(
                new TargetField("id", "BIGINT", true, TapstateType.INT64),
                new TargetField("tag", null, false, TapstateType.STRING, null, str10),
                new TargetField("code", "varchar(10)", false, TapstateType.STRING),
                new TargetField("note", "varchar", false, TapstateType.STRING)),
                List.of(new io.tapstate.spi.sink.TargetIndex(List.of("id"), true),
                        new io.tapstate.spi.sink.TargetIndex(List.of("note"), true),
                        new io.tapstate.spi.sink.TargetIndex(List.of("tag"), false)),
                null, List.of("id"), null, false, false);
        var b = new TargetTable("all_orders", List.of(
                new TargetField("id", "bigint", true, TapstateType.INT64),
                new TargetField("tag", "varchar", false, TapstateType.STRING, null, str10),
                new TargetField("code", "text", false, TapstateType.STRING)),
                List.of(new io.tapstate.spi.sink.TargetIndex(List.of("id"), true)),
                null, List.of("id"), null, false, false);
        var ordered = new java.util.LinkedHashMap<String, TargetTable>();
        ordered.put("orders_a", a);
        ordered.put("orders_b", b);
        var merged = TargetModelResolver.reconcileSharedPhysicalTables("sync_1", ordered, false);
        assertThat(merged.get("orders_a")).isEqualTo(merged.get("orders_b"));
        assertThat(merged.get("orders_a").fields()).extracting(TargetField::name)
                .containsExactly("id", "tag", "code", "note");
        assertThat(merged.get("orders_a").fields().get(0).type()).isEqualTo("BIGINT");
        assertThat(merged.get("orders_a").fields().get(1).type()).isEqualTo("varchar");
        assertThat(merged.get("orders_a").fields().get(2).type()).isNull();
        // Unique index on note is dropped because only orders_a declares it; shared unique + non-unique remain.
        assertThat(merged.get("orders_a").indexes()).extracting(io.tapstate.spi.sink.TargetIndex::fields)
                .containsExactlyInAnyOrder(List.of("id"), List.of("tag"));

        // Conflicting numericType, stringType, deferredDecimal, raw SQL type, and writeKey fail closed.
        assertThatThrownBy(() -> TargetModelResolver.reconcileSharedTable("sync_1",
                new TargetTable("t", List.of(new TargetField("amt", "decimal", false, TapstateType.DECIMAL, decimal18))),
                new TargetTable("t", List.of(new TargetField("amt", "decimal", false, TapstateType.DECIMAL, decimal10))),
                false)).isInstanceOf(io.tapstate.core.dsl.DslException.class);
        assertThatThrownBy(() -> TargetModelResolver.reconcileSharedTable("sync_1",
                new TargetTable("t", List.of(new TargetField("tag", "varchar", false, TapstateType.STRING, null, str10))),
                new TargetTable("t", List.of(new TargetField("tag", "varchar", false, TapstateType.STRING, null, str20))),
                false)).isInstanceOf(io.tapstate.core.dsl.DslException.class);
        assertThatThrownBy(() -> TargetModelResolver.reconcileSharedTable("sync_1",
                new TargetTable("t", List.of(TargetField.deferredDecimal("amt", decimal18))),
                new TargetTable("t", List.of(new TargetField("amt", "varchar", false, TapstateType.STRING))),
                false)).isInstanceOf(io.tapstate.core.dsl.DslException.class);
        assertThatThrownBy(() -> TargetModelResolver.reconcileSharedTable("sync_1",
                new TargetTable("t", List.of(new TargetField("raw", "bigint", false))),
                new TargetTable("t", List.of(new TargetField("raw", "varchar", false))),
                false)).isInstanceOf(io.tapstate.core.dsl.DslException.class);
        assertThatThrownBy(() -> TargetModelResolver.reconcileSharedTable("sync_1",
                new TargetTable("t", List.of(new TargetField("a", "bigint", true))),
                new TargetTable("t", List.of(new TargetField("b", "bigint", true))),
                false)).isInstanceOf(io.tapstate.core.dsl.DslException.class);
        // Append mode tolerates differing source primary keys when column types are compatible.
        var appended = TargetModelResolver.reconcileSharedTable("sync_1",
                new TargetTable("t", List.of(new TargetField("a", "bigint", true))),
                new TargetTable("t", List.of(new TargetField("b", "bigint", true))),
                true);
        assertThat(appended.fields()).extracting(TargetField::name).containsExactly("a", "b");

        // Non-match_fields streams keep per-stream unwindIdentity untouched for identity checks.
        var unwindA = new TargetTable("orders", List.of(new TargetField("_id", "varchar", true)),
                List.of(), new io.tapstate.spi.sink.UnwindIdentity(List.of("_id"), "original_a"));
        var unwindB = new TargetTable("orders", List.of(new TargetField("_id", "varchar", true)),
                List.of(), new io.tapstate.spi.sink.UnwindIdentity(List.of("_id"), "original_b"));
        var untouched = TargetModelResolver.reconcileSharedPhysicalTables("sync_1",
                Map.of("orders_a", a, "orders_b", b, "u_a", unwindA, "u_b", unwindB), false);
        assertThat(untouched.get("u_a").unwindIdentity()).isEqualTo(unwindA.unwindIdentity());
        assertThat(untouched.get("u_b").unwindIdentity()).isEqualTo(unwindB.unwindIdentity());
        assertThat(untouched.get("orders_a")).isEqualTo(untouched.get("orders_b"));

        // Legacy decimal declarations without NumericType reject incompatible precision/scale in any stream order,
        // while accepting case-only differences (DECIMAL(10,2) vs decimal(10,2)).
        var dec10Lower = new TargetTable("all_dec", List.of(
                new TargetField("id", "bigint", true, TapstateType.INT64),
                new TargetField("amt", "decimal(10,2)", false, TapstateType.DECIMAL)),
                List.of(), null, List.of("id"), null, false, false);
        var dec10Upper = new TargetTable("all_dec", List.of(
                new TargetField("id", "bigint", true, TapstateType.INT64),
                new TargetField("amt", "DECIMAL(10,2)", false, TapstateType.DECIMAL)),
                List.of(), null, List.of("id"), null, false, false);
        var dec12 = new TargetTable("all_dec", List.of(
                new TargetField("id", "bigint", true, TapstateType.INT64),
                new TargetField("amt", "decimal(12,2)", false, TapstateType.DECIMAL)),
                List.of(), null, List.of("id"), null, false, false);
        var decCaseMerged = TargetModelResolver.reconcileSharedTable("sync_1", dec10Lower, dec10Upper, false);
        assertThat(decCaseMerged.fields().get(1).type()).isEqualTo("DECIMAL(10,2)");

        var conflictFirst = new java.util.LinkedHashMap<String, TargetTable>();
        conflictFirst.put("s1", dec10Lower);
        conflictFirst.put("s2", dec12);
        conflictFirst.put("s3", dec10Lower);
        assertThatThrownBy(() -> TargetModelResolver.reconcileSharedPhysicalTables("sync_1", conflictFirst, false))
                .isInstanceOf(io.tapstate.core.dsl.DslException.class);

        var conflictLast = new java.util.LinkedHashMap<String, TargetTable>();
        conflictLast.put("s1", dec10Lower);
        conflictLast.put("s2", dec10Upper);
        conflictLast.put("s3", dec12);
        assertThatThrownBy(() -> TargetModelResolver.reconcileSharedPhysicalTables("sync_1", conflictLast, false))
                .isInstanceOf(io.tapstate.core.dsl.DslException.class);

        // Unparseable or out-of-range legacy decimal tokens also fail closed against a differing decimal spelling.
        for (String badDecimal : List.of("numeric(10,2)", "decimal(66,2)", "decimal(10,31)",
                "decimal(5,6)", "decimal(999999999999,2)")) {
            var badStream = new TargetTable("all_dec", List.of(
                    new TargetField("id", "bigint", true, TapstateType.INT64),
                    new TargetField("amt", badDecimal, false, TapstateType.DECIMAL)),
                    List.of(), null, List.of("id"), null, false, false);
            assertThatThrownBy(() -> TargetModelResolver.reconcileSharedTable("sync_1", dec10Lower, badStream, false))
                    .isInstanceOf(io.tapstate.core.dsl.DslException.class);
        }
    }


    @Test
    void selectedPhysicalTableLoadsItsOrderedKeysAndOnlyDerivesTheSelectedFilterOnce() {
        var fields = List.of(new SourceField("tenant", "varchar", TapstateType.STRING),
                new SourceField("id", "bigint", TapstateType.INT64), new SourceField("external", "varchar", TapstateType.STRING));
        var physical = new SourceTable("orders", fields, List.of("tenant", "id"), List.of(
                new SourceIndex("duplicate_pk", List.of("tenant", "id"), true),
                new SourceIndex("ordinary", List.of("external"), false),
                new SourceIndex("__t__{\"unique\":true}", List.of("tenant"), true),
                new SourceIndex("__t__{\"unique\":true,\"sparse\":true}", List.of("external", "id"), true)));
        var columns = NodeColumns.known(SourceSchemaCopy.columnsOf(physical));
        var orders = new NodeModelDerivation.SourceNode("orders", "sales", "sales", "orders", "orders", columns);
        var people = new NodeModelDerivation.SourceNode("people", "directory", "directory", "people", "people", columns);
        var origin = TargetModelResolver.capturedSourceOutput(orders, physical);
        var graph = new PipelineResource("sync", null, List.of(SourceRef.bare("sales"), SourceRef.bare("directory")), List.of(
                Step.inline("order_filter", FromClause.list(FromRef.literal("sales")), new TransformBody.Filter("true"), null),
                Step.inline("people_filter", FromClause.list(FromRef.literal("directory")), new TransformBody.Filter("true"), null)),
                null, null, null, null);
        var selected = NodeModelDerivation.prepareEvidenceStreams(graph, List.of(orders, people), java.util.Set.of("sales", "directory"));
        var calls = new java.util.ArrayList<String>();
        try (var counted = org.mockito.Mockito.mockStatic(NodeColumns.class, invocation -> {
            if (invocation.getMethod().getName().equals("of") && invocation.getArguments().length == 4
                    && invocation.getArgument(0) instanceof String step) calls.add(step);
            return invocation.callRealMethod();
        })) {
            var answer = selected.inputs("orders", origin, FromClause.list(FromRef.literal("order_filter"), FromRef.literal("people_filter"))).merged();
            assertThat(calls).containsExactly("order_filter");
            assertThat(answer.evidence().identities()).hasSize(3);
            var keys = answer.evidence().identities();
            assertThat(keys.getFirst().matches(List.of("tenant", "id"))).isTrue();
            assertThat(keys.get(1).unavailable()).isEqualTo(NodeModelEvidence.Reason.PARTIAL_OR_UNVERIFIED_INDEX);
            assertThat(keys.get(2).unavailable()).isEqualTo(NodeModelEvidence.Reason.PARTIAL_OR_UNVERIFIED_INDEX);
        }
    }

    @Test
    void restoringAnEditKeepsInterleavedUnavailableAndCompositeKeysInDiscoveryOrder() {
        var ordered = List.of("tenant", "external");
        var table = new SourceTable("orders", List.of(new SourceField("tenant", "int", TapstateType.INT64),
                new SourceField("external", "varchar", TapstateType.STRING)), List.of(), List.of(
                new SourceIndex("unknown_tenant", List.of("tenant"), true),
                new SourceIndex("verified", ordered, true),
                new SourceIndex("unknown_external", List.of("external"), true)), null, List.of(ordered));
        var input = new NodeModelDerivation.SourceNode("orders", "sales", "sales", "orders", "orders",
                NodeColumns.known(SourceSchemaCopy.columnsOf(table)));
        var output = TargetModelResolver.capturedSourceOutput(input, table);
        var model = DraftModelInputs.render(TargetModelResolver.toTargetTable(table), output.evidence(), "shape", List.of("sales.orders"));
        var saved = new io.tapstate.spi.store.DraftModelStore.SavedStage(model, DraftStreamState.encode(output, null));
        var restored = DraftStreamState.restore(saved);
        assertThat(restored.evidence()).isEqualTo(output.evidence());
        assertThat(restored.evidence().identities()).extracting(key -> key.matches(ordered)).containsExactly(false, true, false);
        assertThat(restored.columns()).isEqualTo(output.columns());
    }

    @Test
    void aSecondaryIdentityRequiresAnObservationOnTheCurrentDiscovery() {
        var ordered = List.of("tenant", "external");
        var fields = List.of(new SourceField("tenant", "int", TapstateType.INT64),
                new SourceField("external", "varchar", TapstateType.STRING));
        var indexes = List.of(new SourceIndex("uq_tenant_external", ordered, true));
        var old = new SourceTable("orders", fields, List.of(), indexes);
        var observed = new SourceTable("orders", fields, List.of(), indexes, null, List.of(ordered));
        var input = new NodeModelDerivation.SourceNode("orders", "sales", "sales", "orders", "orders",
                NodeColumns.known(SourceSchemaCopy.columnsOf(old)));

        var fresh = TargetModelResolver.capturedSourceOutput(input, observed).evidence();
        assertThat(fresh.identities()).singleElement().satisfies(key -> {
            assertThat(key.matches(ordered)).isTrue();
            assertThat(key.matches(List.of("external", "tenant"))).isFalse();
        });
        assertThat(TargetModelResolver.capturedSourceOutput(input, old).evidence().identities())
                .singleElement().satisfies(key -> assertThat(key.unavailable())
                        .isEqualTo(NodeModelEvidence.Reason.PARTIAL_OR_UNVERIFIED_INDEX));
    }

    @Test
    void sourceConstraintsDeduplicatesDuplicateUniqueIndexesAndGuardsDuplicatePrimaryKeyColumns() {
        var fields = List.of(new SourceField("id", "bigint", TapstateType.INT64),
                new SourceField("email", "varchar", TapstateType.STRING));
        var dupIndexes = new SourceTable("orders", fields, List.of("id"), List.of(
                new SourceIndex("uq_email_a", List.of("email"), true),
                new SourceIndex("uq_email_b", List.of("email"), true)), null, List.of(List.of("email")));
        var constraints = TargetModelResolver.sourceConstraints(dupIndexes);
        assertThat(constraints).hasSize(2);
        assertThat(constraints.get(0).fields()).containsExactly("id");
        assertThat(constraints.get(1).fields()).containsExactly("email");

        var malformedPk = new SourceTable("orders", fields, List.of("id", "id"), List.of(
                new SourceIndex("uq_email", List.of("email"), true)), null, List.of(List.of("email")));
        assertThat(TargetModelResolver.sourceConstraints(malformedPk)).singleElement()
                .satisfies(identity -> assertThat(identity.fields()).containsExactly("email"));
    }

    @Test
    void legacy_qualified_rename_follows_the_source_model_name_for_an_assembled_stream() {
        TargetTable discovered = TargetModelResolver.toTargetTable(oneColumnTable("AA_0716"));
        var identity = new io.tapstate.spi.sink.UnwindIdentity(List.of("id"), "original_id");
        TargetTable root = new TargetTable(discovered.name(), discovered.fields(), discovered.indexes(), identity);

        Map<String, TargetTable> targets = TargetModelResolver.renameAll(
                Map.of("k2__nest", root), List.of("k2__nest"),
                new io.tapstate.core.model.RenameSpec(Map.of("mysql.AA_0716", "k2"), null, null, null),
                Map.of("AA_0716", "mysql"));

        assertThat(targets).containsOnlyKeys("k2__nest");
        assertThat(targets.get("k2__nest").name()).isEqualTo("k2");
        assertThat(targets.get("k2__nest").unwindIdentity()).isEqualTo(identity);
    }

    @Test
    void numericDescriptorSurvivesTableRenamingAndRekeying() throws Exception {
        var number = new io.tapstate.core.common.NumericType(128, true, false, true, new java.math.BigDecimal("-99999999999999.9999"), new java.math.BigDecimal("99999999999999.9999"), 18, 4);
        var source = new SourceTable("orders", List.of(new SourceField("amount", "decimal(18,4)",
                io.tapstate.core.common.TapstateType.DECIMAL, null, number)), List.of(), List.of());
        var result = TargetModelResolver.keyedOn(TargetModelResolver.rename(TargetModelResolver.toTargetTable(source),
                new io.tapstate.core.model.RenameSpec(null, null, "archive_", null)), List.of("amount"));
        assertThat(result.fields().getFirst().numericType()).isEqualTo(number);
        var bytes = new java.io.ByteArrayOutputStream();
        try (var out = new java.io.ObjectOutputStream(bytes)) { out.writeObject(result); }
        try (var in = new java.io.ObjectInputStream(new java.io.ByteArrayInputStream(bytes.toByteArray()))) {
            assertThat(in.readObject()).isEqualTo(result);
        }
    }

    @Test
    void carriesInferredTypesThroughRenamesAndKeyChanges() {
        SourceTable source = new SourceTable("orders", List.of(
                new SourceField("id", "SOURCE_NUMBER", io.tapstate.core.common.TapstateType.INT64, null),
                new SourceField("email", "SOURCE_TEXT", io.tapstate.core.common.TapstateType.STRING, null)),
                List.of("id"), List.of());
        TargetTable target = TargetModelResolver.keyedOn(TargetModelResolver.rename(
                TargetModelResolver.toTargetTable(source),
                new io.tapstate.core.model.RenameSpec(null, null, "archive_", null)), List.of("email"));
        assertThat(target.fields()).extracting(TargetField::inferredType).containsExactly(
                io.tapstate.core.common.TapstateType.STRING, io.tapstate.core.common.TapstateType.INT64);
    }

    @Test
    void maps_a_discovered_table_to_a_target_table_flagging_the_primary_key() {
        SourceTable orders = new SourceTable(
                "orders",
                List.of(new SourceField("id", "INT"), new SourceField("amount", "DECIMAL")),
                List.of("id"),
                List.of());

        TargetTable target = TargetModelResolver.toTargetTable(orders);

        assertThat(target.name()).isEqualTo("orders");
        assertThat(target.fields()).containsExactly(
                new TargetField("id", "INT", true, io.tapstate.core.common.TapstateType.UNKNOWN),
                new TargetField("amount", "DECIMAL", false, io.tapstate.core.common.TapstateType.UNKNOWN));
    }

    @Test
    void orders_primary_key_fields_by_key_order_so_the_upsert_key_matches_the_source() {
        SourceTable line = new SourceTable(
                "line",
                List.of(new SourceField("a", "INT"), new SourceField("b", "INT"), new SourceField("c", "INT")),
                List.of("c", "a"),
                List.of());

        TargetTable target = TargetModelResolver.toTargetTable(line);

        // The sink keys an upsert in target-field order, so the key columns must lead in key order (c, a);
        // the non-key fields follow in source order.
        assertThat(target.fields()).containsExactly(
                new TargetField("c", "INT", true, io.tapstate.core.common.TapstateType.UNKNOWN),
                new TargetField("a", "INT", true, io.tapstate.core.common.TapstateType.UNKNOWN),
                new TargetField("b", "INT", false, io.tapstate.core.common.TapstateType.UNKNOWN));
    }

    @Test
    void maps_a_table_with_no_primary_key_to_all_non_key_fields() {
        SourceTable logs = new SourceTable(
                "logs", List.of(new SourceField("msg", "TEXT")), List.of(), List.of());

        TargetTable target = TargetModelResolver.toTargetTable(logs);

        assertThat(target.fields()).containsExactly(new TargetField("msg", "TEXT", false, io.tapstate.core.common.TapstateType.UNKNOWN));
    }

    @Test
    void resolves_the_target_from_the_discovered_model_of_the_named_source() {
        InMemoryStorePort store = new InMemoryStorePort();
        store.artifacts().save(cdcSource("src_mysql", "orders"));
        store.artifacts().save(pipeline("p", "src_mysql"));
        store.schemas().save(discovered("src_mysql", "mysql", new SourceTable(
                "orders",
                List.of(new SourceField("id", "INT"), new SourceField("amount", "DECIMAL")),
                List.of("id"),
                List.of())));

        TargetModelResolver.ResolvedTarget target = new TargetModelResolver(store).resolve("src_mysql");

        assertThat(target).isEqualTo(new TargetModelResolver.ResolvedTarget("orders", new TargetTable("orders", List.of(
                new TargetField("id", "INT", true, io.tapstate.core.common.TapstateType.UNKNOWN),
                new TargetField("amount", "DECIMAL", false, io.tapstate.core.common.TapstateType.UNKNOWN)), List.of(new io.tapstate.spi.sink.TargetIndex(List.of("id"), true)))));
    }

    @Test
    void resolves_the_table_with_no_model_when_the_source_schema_was_never_discovered() {
        InMemoryStorePort store = new InMemoryStorePort();
        store.artifacts().save(cdcSource("src_mysql", "orders"));
        store.artifacts().save(pipeline("p", "src_mysql"));

        TargetModelResolver.ResolvedTarget target = new TargetModelResolver(store).resolve("src_mysql");

        assertThat(target).isEqualTo(new TargetModelResolver.ResolvedTarget("orders", null));
    }

    @Test
    void ignores_a_discovered_model_from_a_different_connector() {
        InMemoryStorePort store = new InMemoryStorePort();
        store.artifacts().save(cdcSource("src_mysql", "orders"));
        store.artifacts().save(pipeline("p", "src_mysql"));
        store.schemas().save(discovered("src_mysql", "postgres", new SourceTable(
                "orders", List.of(new SourceField("id", "BIGINT")), List.of("id"), List.of())));

        TargetModelResolver.ResolvedTarget target = new TargetModelResolver(store).resolve("src_mysql");

        assertThat(target).isEqualTo(new TargetModelResolver.ResolvedTarget("orders", null));
    }

    @Test
    void resolves_every_table_of_a_source_from_one_read_of_its_discovery() {
        // The discovery is stored per connection and holds every table of it, so resolving a source's
        // tables is one read and a walk. Reading it again per table is the same answer at N times the
        // cost, and it is invisible in every case that seeds one or two tables - the sizes this is
        // written against are the ones a real connection has.
        InMemoryStorePort store = new InMemoryStorePort();
        store.artifacts().save(multiTableSource("src_mysql", "orders", "customers", "shipments"));
        PipelineResource pipeline = pipeline("p", "src_mysql");
        store.artifacts().save(pipeline);
        store.schemas().save(new DiscoveredSourceModel("src_mysql", "mysql", 0L, new SourceModel(
                List.of(oneColumnTable("orders"), oneColumnTable("customers"),
                        oneColumnTable("shipments")))));
        int before = store.schemaStore().reads();

        Map<String, TargetTable> targets = new TargetModelResolver(store).resolveAll(pipeline);

        // It really did resolve all three: a resolution that answered nothing would also read nothing,
        // and the count below would be the count this is looking for.
        assertThat(targets.keySet()).containsExactly("orders", "customers", "shipments");
        assertThat(store.schemaStore().reads() - before).isEqualTo(1);
    }

    @Test
    void preservesIndexesThroughRenameAndAddsTheChosenUpsertKey() {
        SourceTable source = new SourceTable("orders", List.of(
                new SourceField("id", "INT"), new SourceField("email", "TEXT")),
                List.of("id"), List.of(new io.tapstate.spi.store.SourceIndex(
                        "email_lookup", List.of("email"), false)));
        TargetTable resolved = TargetModelResolver.toTargetTable(source);
        assertThat(resolved.indexes()).containsExactly(
                new io.tapstate.spi.sink.TargetIndex(List.of("id"), true),
                new io.tapstate.spi.sink.TargetIndex(List.of("email"), false));
        TargetTable renamed = TargetModelResolver.rename(resolved,
                new io.tapstate.core.model.RenameSpec(null, null, "archive_", null));
        assertThat(renamed.indexes()).isEqualTo(resolved.indexes());
        // The chosen upsert key gets the unique index it needs, stated rather than proved: the key is
        // the caller's choice and the plain index discovery found over that column constrains nothing.
        assertThat(TargetModelResolver.keyedOn(renamed, List.of("email")).indexes())
                .containsAll(resolved.indexes())
                .contains(new io.tapstate.spi.sink.TargetIndex(List.of("email"), true, false));
    }

    // ---- fixtures ----------------------------------------------------------------------

    private static SourceResource multiTableSource(String id, String... tables) {
        return new SourceResource(id, null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                java.util.Arrays.stream(tables).map(t -> (TableRef) TableRef.literal(t)).toList(),
                null, null);
    }

    private static SourceTable oneColumnTable(String name) {
        return new SourceTable(name, List.of(new SourceField("id", "INT")), List.of("id"), List.of());
    }

    private static SourceResource cdcSource(String id, String table) {
        return new SourceResource(id, null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                List.of(TableRef.literal(table)), null, null);
    }

    private static PipelineResource pipeline(String id, String sourceId) {
        return new PipelineResource(id, null, List.of(SourceRef.spec(sourceId, true)), null, null, null, null, null);
    }

    private static DiscoveredSourceModel discovered(String connectionId, String connectorId, SourceTable table) {
        return new DiscoveredSourceModel(connectionId, connectorId, 0L, new SourceModel(List.of(table)));
    }
}
