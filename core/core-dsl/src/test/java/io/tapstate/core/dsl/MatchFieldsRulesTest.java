package io.tapstate.core.dsl;

import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.ServeResource;
import io.tapstate.core.model.SourceMode;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.TableRef;
import io.tapstate.core.model.WriteMode;
import io.tapstate.core.model.canonical.CanonicalWriter;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

class MatchFieldsRulesTest {

    @Test
    void resolvesPerTableThenDefaultAndLeavesUnconfiguredTablesToInference() {
        Map<String, List<String>> byTable = new LinkedHashMap<>();
        byTable.put("archive_orders", List.of("tenant_id", "external_order_no"));
        SyncElement sync = element(WriteMode.UPSERT, List.of("tenant_id", "order_no"), byTable);

        Workspace.of(workspace(sync));

        assertThat(sync.matchFieldsForTable("archive_orders"))
                .contains(List.of("tenant_id", "external_order_no"));
        assertThat(sync.matchFieldsForTable("archive_shipments"))
                .contains(List.of("tenant_id", "order_no"));
        assertThat(element(WriteMode.UPSERT, null, Map.of("archive_orders", List.of("id")))
                .matchFieldsForTable("archive_shipments")).isEmpty();
        assertThat(element(WriteMode.UPSERT, null, null).matchFieldsForTable("orders")).isEmpty();
    }

    @Test
    void rejectsEmptyListsAndAnEmptyTableMap() {
        assertInvalid(element(WriteMode.UPSERT, List.of(), null), "serve.sync[0].match_fields");
        assertInvalid(element(WriteMode.UPSERT, null, Map.of()), "serve.sync[0].match_fields_by_table");
        assertInvalid(element(WriteMode.UPSERT, null, Map.of("orders", List.of())),
                "serve.sync[0].match_fields_by_table.orders");
        Map<String, List<String>> missingOverride = new LinkedHashMap<>();
        missingOverride.put("orders", null);
        assertInvalid(element(WriteMode.UPSERT, null, missingOverride),
                "serve.sync[0].match_fields_by_table.orders");
    }

    @Test
    void rejectsBlankAndDuplicateFieldNames() {
        assertInvalid(element(WriteMode.UPSERT, Arrays.asList("tenant", "tenant"), null),
                "serve.sync[0].match_fields");
        assertInvalid(element(WriteMode.UPSERT, Arrays.asList("tenant", " "), null),
                "serve.sync[0].match_fields");
        assertInvalid(element(WriteMode.UPSERT, null,
                Map.of("orders", Arrays.asList("tenant", "tenant"))),
                "serve.sync[0].match_fields_by_table.orders");
        Map<String, List<String>> blankTable = new LinkedHashMap<>();
        blankTable.put(" ", List.of("id"));
        assertInvalid(element(WriteMode.UPSERT, null, blankTable),
                "serve.sync[0].match_fields_by_table");
    }

    @Test
    void rejectsExplicitMatchFieldsOnAppendWriters() {
        assertInvalid(element(WriteMode.APPEND, List.of("order_no"), null), "serve.sync[0].write_mode");
        assertInvalid(element(WriteMode.APPEND, null, Map.of("archive_orders", List.of("order_no"))),
                "serve.sync[0].write_mode");
    }

    @Test
    void omittedFieldsKeepLegacyCanonicalFormAndInferenceSelection() {
        SyncElement sync = element(null, null, null);

        Workspace.of(workspace(sync));

        assertThat(sync.matchFieldsForTable("orders")).isEmpty();
        assertThat(new CanonicalWriter().write(workspace(sync).getLast()))
                .doesNotContain("match_fields");
    }

    @Test
    void validatesSyncElementsInsideReusableServeDefinitions() {
        Resource definition = new ServeResource("shared_serve", null,
                List.of(element(WriteMode.APPEND, List.of("order_no"), null)), null, null, null);
        Throwable thrown = catchThrowable(() -> Workspace.of(List.of(definition)));

        assertThat(thrown).isInstanceOf(DslException.class);
        DslException error = (DslException) thrown;
        assertThat(error.code()).isEqualTo(DslError.ILLEGAL_VALUE);
        assertThat(error.path()).isEqualTo("sync[0].write_mode");
    }

    @Test
    void validateOutputAcceptsOnlyIntegerOrStringScalarMatchFields() {
        var idField = new NodeModelEvidence.Field(io.tapstate.core.common.TapstateType.INT64,
                NodeModelEvidence.Nullability.NON_NULL, NodeModelEvidence.Presence.REQUIRED, null);
        var codeField = new NodeModelEvidence.Field(io.tapstate.core.common.TapstateType.STRING,
                NodeModelEvidence.Nullability.NON_NULL, NodeModelEvidence.Presence.REQUIRED, null);
        var validIdentity = new NodeModelEvidence.Candidate("src", "orders",
                new NodeModelEvidence.SourceIdentity(NodeModelEvidence.Kind.PRIMARY_KEY, List.of("id", "code"), true),
                List.of(), List.of(List.of("id"), List.of("code")), null);
        var validModel = new NodeModelEvidence(Map.of("id", idField, "code", codeField), List.of(validIdentity), null);
        MatchFieldsRules.validateOutput("serve.sync[0]", "orders", List.of("id", "code"), validModel);

        Throwable missing = catchThrowable(() ->
                MatchFieldsRules.validateOutput("serve.sync[0]", "orders", List.of("absent"), validModel));
        assertThat(missing).isInstanceOfSatisfying(DslException.class, error -> {
            assertThat(error.code()).isEqualTo(DslError.ILLEGAL_VALUE);
            assertThat(error.args()).containsEntry("expected", "a required non-null scalar output field with a known type");
        });

        for (var unsupported : List.of(
                io.tapstate.core.common.TapstateType.BOOLEAN,
                io.tapstate.core.common.TapstateType.DOUBLE,
                io.tapstate.core.common.TapstateType.DECIMAL,
                io.tapstate.core.common.TapstateType.BINARY,
                io.tapstate.core.common.TapstateType.DATE,
                io.tapstate.core.common.TapstateType.TIME,
                io.tapstate.core.common.TapstateType.DATETIME,
                io.tapstate.core.common.TapstateType.YEAR)) {
            var field = new NodeModelEvidence.Field(unsupported,
                    NodeModelEvidence.Nullability.NON_NULL, NodeModelEvidence.Presence.REQUIRED, null);
            var candidate = new NodeModelEvidence.Candidate("src", "orders",
                    new NodeModelEvidence.SourceIdentity(NodeModelEvidence.Kind.PRIMARY_KEY, List.of("k"), true),
                    List.of(), List.of(List.of("k")), null);
            var model = new NodeModelEvidence(Map.of("k", field), List.of(candidate), null);
            Throwable thrown = catchThrowable(() ->
                    MatchFieldsRules.validateOutput("serve.sync[0]", "orders", List.of("k"), model));
            assertThat(thrown).as("unsupported scalar type %s", unsupported)
                    .isInstanceOfSatisfying(DslException.class, error -> {
                        assertThat(error.code()).isEqualTo(DslError.ILLEGAL_VALUE);
                        assertThat(error.args()).containsEntry("expected", "a required non-null integer or string output field");
                    });
        }
    }

    private static void assertInvalid(SyncElement sync, String expectedPath) {
        Throwable thrown = catchThrowable(() -> Workspace.of(workspace(sync)));

        assertThat(thrown).isInstanceOf(DslException.class);
        DslException error = (DslException) thrown;
        assertThat(error.code()).isEqualTo(DslError.ILLEGAL_VALUE);
        assertThat(error.path()).isEqualTo(expectedPath);
    }

    private static SyncElement element(
            WriteMode mode, List<String> matchFields, Map<String, List<String>> byTable) {
        return new SyncElement("out", "warehouse", mode, null, null, null, null, matchFields, byTable);
    }

    private static List<Resource> workspace(SyncElement sync) {
        return List.of(
                new SourceResource("input", null, "mysql", Map.of(), SourceMode.CDC,
                        List.of(TableRef.literal("orders")), null, null),
                new SourceResource("warehouse", null, "mysql", Map.of(), null, null, null, null),
                new PipelineResource("orders_sync", null, List.of(SourceRef.bare("input")), null, null,
                        new ServeBlock.Inline(null, FromRef.literal("orders"), List.of(sync), null, null),
                        null, null));
    }
}
