package io.tapstate.app;

import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.ValidationConfigurationService;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.*;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.CanonicalWriter;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationMethod;
import io.tapstate.core.validation.ValidationKey;
import io.tapstate.core.validation.ValidationKeyBinding;
import io.tapstate.core.validation.ValidationOperatorBinding;
import io.tapstate.spi.store.ValidationReportAdmission;
import io.tapstate.core.validation.ValidationTaskSpec;
import io.tapstate.adapters.pdk.ConnectorRef;
import io.tapstate.adapters.pdk.PdkValidationCounts;
import io.tapstate.adapters.pdk.PdkValidationReads;
import io.tapstate.spi.store.ValidationReadHandle;
import io.tapstate.spi.store.ValidationRowCursor;
import io.tapstate.core.validation.ValidationRunSpec;
import io.tapstate.core.validation.ValidationMode;
import io.tapstate.core.validation.ValidationValues;
import java.util.concurrent.CompletableFuture;
import org.mockito.Mockito;
import io.tapstate.runtime.probe.ValidationEvaluation;
import io.tapstate.spi.store.ValidationTaskStore;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;

class ValidationSelectedDeclarationsTest {
    @Test void physicalChoicesRejectDifferentAliasDestinationsInEitherOrder() {
        for (String from : List.of("[left.orders, right.orders]", "[right.orders, left.orders]")) {
            for (String east : List.of("east_orders", "west_orders")) {
                var original = inputs("serve: {from: input.orders, sync: [{id: out, source: target}]}", false);
                var canonical = new TreeMap<>(original.canonicalResources());
                canonical.put("flow", """
                        version: tapstate/v1
                        kind: pipeline
                        id: flow
                        source: [{id: input, as: left}, {id: input, as: right}]
                        serve: {from: %s, sync: [{id: out, source: target,
                          rename: {map: {left.orders: west_orders, right.orders: %s}}}]}
                        """.formatted(from, east));
                var hashes = new TreeMap<String, String>();
                canonical.forEach((id, body) -> hashes.put(id, CanonicalHash.of(new DslParser().parse(body))));
                var input = new ValidationTaskStore.DeclarationInputs(original.selection(), 5, hashes, canonical, original.parentGeneration());
                var choice = List.of(new ValidationSelectedDeclarations.Choice("mapping", "out", "input", "orders"));
                if (east.equals("east_orders")) {
                    assertThatThrownBy(() -> ValidationSelectedDeclarations.preflight(input, choice))
                        .isInstanceOfSatisfying(TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(ValidationError.RULE_UNSUPPORTED);
                            assertThat(failure.args()).containsEntry("field", "rename");
                            assertThat(failure.args().toString()).doesNotContain("source-secret");
                        });
                    var saved = new ValidationTaskSpec.Mapping("mapping", ValidationTaskSpec.OutputKind.SYNC, "out",
                            new ValidationTaskSpec.Table("input", "input", "source_db", "source_schema", "orders", null, null),
                            new ValidationTaskSpec.Table("out", "target", "target_db", null, "west_orders", null, null), null);
                    assertThatThrownBy(() -> ValidationDirectMappings.declare(savedQualification(input, saved)))
                            .isInstanceOfSatisfying(TapstateException.class, failure -> {
                                assertThat(failure.code()).isEqualTo(ValidationError.RULE_UNSUPPORTED);
                                assertThat(failure.args()).containsEntry("field", "rename");
                            });
                } else assertThat(ValidationSelectedDeclarations.preflight(input, choice).mappings()).singleElement()
                        .satisfies(mapping -> assertThat(mapping.mapping().target().table()).isEqualTo("west_orders"));
            }
        }
    }

    @Test void siblingDottedNameReachesPreflightAndSavedMappingChecks() {
        var original = inputs("serve: {from: input.orders, sync: [{id: out, source: target}]}", false);
        var canonical = new TreeMap<>(original.canonicalResources());
        canonical.put("other", "version: tapstate/v1\nkind: source\nid: other\nconnector: fixture\ntables: [input.orders]\n");
        canonical.put("flow", """
                version: tapstate/v1
                kind: pipeline
                id: flow
                source: [input, other]
                view: {id: sibling, from: other, primary_key: id}
                serve: {from: input.orders, sync: [{id: out, source: target,
                  rename: {map: {input.orders: archive}, prefix: live_}}]}
                """);
        var hashes = new TreeMap<String, String>();
        canonical.forEach((id, body) -> hashes.put(id, CanonicalHash.of(new DslParser().parse(body))));
        var collected = new ValidationTaskStore.DeclarationInputs(original.selection(), 5, hashes, canonical, original.parentGeneration());
        var selected = ValidationSelectedDeclarations.preflight(collected,
                List.of(new ValidationSelectedDeclarations.Choice("mapping", "out", "input", "orders")));
        var mapping = selected.mappings().getFirst().mapping();
        assertThat(mapping.target().table()).isEqualTo("live_orders");
        var spec = new ValidationTaskSpec("flow", hashes, 1, ValidationTaskCompiler.RULES_VERSION, List.of(mapping));
        assertThat(ValidationDirectMappings.declare(savedCount(selected, spec))).singleElement()
                .satisfies(declared -> assertThat(declared.mapping().target().table()).isEqualTo("live_orders"));
        var wrong = new ValidationTaskSpec.Mapping(mapping.mappingId(), mapping.outputKind(), mapping.outputId(), mapping.source(),
                new ValidationTaskSpec.Table("out", "target", "target_db", null, "archive", null, null), null);
        assertThatThrownBy(() -> ValidationDirectMappings.declare(savedCount(selected,
                new ValidationTaskSpec("flow", hashes, 1, ValidationTaskCompiler.RULES_VERSION, List.of(wrong)))))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.args()).containsEntry("field", "direct.targetTableScope"));
    }

    @Test void dynamicSiblingQualificationRefusesOnlyDifferentDestinations() {
        for (String selector : List.of("'/ord.*/'", "missing", "orders", "order_history")) {
            var original = qualificationInputs(selector, "{replace: {from: right.orders, to: summary}}");
            var choice = List.of(new ValidationSelectedDeclarations.Choice("mapping", "out", "right", "orders"));
            if (selector.startsWith("'") || selector.equals("missing")) {
                assertThatThrownBy(() -> ValidationSelectedDeclarations.preflight(original, choice))
                        .isInstanceOfSatisfying(TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(ValidationError.RULE_UNSUPPORTED);
                            assertThat(failure.args()).containsEntry("field", "rename");
                            assertThat(failure.args().toString()).doesNotContain("ord.*", "source-secret");
                        });
                var side = new io.tapstate.core.validation.ValidationOperatorBinding.Side(
                        io.tapstate.core.validation.ValidationOperatorBinding.Strategy.NATIVE_COUNT, List.of(), "a".repeat(64), "b".repeat(64));
                var operator = new io.tapstate.core.validation.ValidationOperatorBinding(side, side, List.of(), List.of(),
                        List.of(new io.tapstate.core.validation.ValidationOperatorBinding.Rule("joined", "join", "1", "c".repeat(64))));
                var mapping = new ValidationTaskSpec.Mapping("mapping", ValidationTaskSpec.OutputKind.SYNC, "out",
                        new ValidationTaskSpec.Table("right", "right", null, null, "orders", null, null),
                        new ValidationTaskSpec.Table("out", "target", null, null, "orders", null, null), null, operator);
                assertThatThrownBy(() -> ValidationDirectMappings.declare(savedQualification(original, mapping)))
                        .isInstanceOfSatisfying(TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(ValidationError.RULE_UNSUPPORTED);
                            assertThat(failure.args()).containsEntry("field", "rename");
                        });
            } else {
                var selected = ValidationSelectedDeclarations.preflight(original, choice);
                var mapping = selected.operatorMappings().getFirst();
                assertThat(mapping.target().table()).isEqualTo(selector.equals("orders") ? "summary" : "orders");
                var side = new io.tapstate.core.validation.ValidationOperatorBinding.Side(
                        io.tapstate.core.validation.ValidationOperatorBinding.Strategy.NATIVE_COUNT, List.of(), "a".repeat(64), "b".repeat(64));
                var operator = new io.tapstate.core.validation.ValidationOperatorBinding(side, side, List.of(), List.of(),
                        List.of(new io.tapstate.core.validation.ValidationOperatorBinding.Rule("joined", "join", "1", "c".repeat(64))));
                var bound = new ValidationTaskSpec.Mapping(mapping.mappingId(), mapping.outputKind(), mapping.outputId(),
                        mapping.source(), mapping.target(), null, operator);
                assertThat(ValidationDirectMappings.declare(savedQualification(original, bound))).singleElement()
                        .satisfies(declared -> assertThat(declared.mapping().target().table()).isEqualTo(mapping.target().table()));
            }
        }
        var same = qualificationInputs("'/ord.*/'", "{map: {orders: archive, right.orders: archive}}");
        assertThat(ValidationSelectedDeclarations.preflight(same,
                List.of(new ValidationSelectedDeclarations.Choice("mapping", "out", "right", "orders"))).operatorMappings())
                .singleElement().satisfies(mapping -> assertThat(mapping.target().table()).isEqualTo("archive"));
    }

    @Test void wrongKindSiblingCannotAuthorizeAComparisonAddress() {
        var original = qualificationInputs("orders", "{replace: {from: right.orders, to: summary}}");
        var canonical = new TreeMap<>(original.canonicalResources());
        canonical.put("left", "version: tapstate/v1\nkind: view\nid: left\nprimary_key: id\n");
        var hashes = new TreeMap<String, String>();
        canonical.forEach((id, body) -> hashes.put(id, CanonicalHash.of(new DslParser().parse(body))));
        var input = new ValidationTaskStore.DeclarationInputs(original.selection(), 5, hashes, canonical, original.parentGeneration());
        assertThatThrownBy(() -> ValidationSelectedDeclarations.preflight(input,
                List.of(new ValidationSelectedDeclarations.Choice("mapping", "out", "right", "orders"))))
                .isInstanceOfSatisfying(io.tapstate.core.dsl.DslException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(io.tapstate.core.dsl.DslError.MISSING_REFERENCE);
                    assertThat(failure.args()).containsEntry("ref", "left");
                });
    }

    private static ValidationSavedDeclarations savedQualification(ValidationTaskStore.DeclarationInputs original, ValidationTaskSpec.Mapping mapping) {
        var comparison = new ValidationTaskSpec("flow", original.dependencyHashes(), 1, ValidationTaskCompiler.RULES_VERSION, List.of(mapping));
        var task = new ValidationReportAdmission.Task("cluster", "flow", "task", UUID.randomUUID());
        var command = UUID.randomUUID();
        var snapshot = new ValidationTaskStore.Snapshot(task, 1, command, comparison,
                ValidationTaskStore.Settings.defaults(ValidationMethod.COUNT, 0), 1, command, false,
                new ValidationTaskStore.Mode(1, null), new ValidationTaskStore.Mode(1, null));
        return ValidationSavedDeclarations.inspect(new ValidationTaskStore.Inputs(snapshot,
                original.configurationRevision(), original.canonicalResources()), "target");
    }

    private static ValidationTaskStore.DeclarationInputs qualificationInputs(String leftTables, String rename) {
        var original = inputs("serve: {from: input.orders, sync: [{id: out, source: target}]}", false);
        var canonical = new TreeMap<String, String>();
        canonical.put("target", original.canonicalResources().get("target"));
        canonical.put("right", "version: tapstate/v1\nkind: source\nid: right\nconnector: fixture\ntables: [orders]\n");
        canonical.put("left", "version: tapstate/v1\nkind: source\nid: left\nconnector: fixture\ntables: [" + leftTables + "]\n");
        canonical.put("flow", """
                version: tapstate/v1
                kind: pipeline
                id: flow
                source: [right, left]
                transforms: [{id: joined, type: join, from: {o: right.orders, c: right.orders}, engine: builtin,
                  sql: 'SELECT o.id FROM o LEFT JOIN c ON o.id = c.id'}]
                view: {id: sibling, from: left, primary_key: id}
                serve: {from: joined, sync: [{id: out, source: target, rename: %s}]}
                """.formatted(rename));
        if (leftTables.equals("missing")) canonical.remove("left");
        var hashes = new TreeMap<String, String>();
        canonical.forEach((id, body) -> hashes.put(id, CanonicalHash.of(new DslParser().parse(body))));
        return new ValidationTaskStore.DeclarationInputs(original.selection(), 5, hashes, canonical, original.parentGeneration());
    }

    @Test void collectedQualificationDependenciesReachPreflightAndSavedMappingValidation() {
        var resources = new LinkedHashMap<String, Resource>();
        var parser = new DslParser();
        for (String id : List.of("right", "left", "target")) resources.put(id, parser.parse(
                "version: tapstate/v1\nkind: source\nid: " + id + "\nconnector: fixture\nmode: cdc\ntables: [orders]\n"));
        var pipeline = (PipelineResource) parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: flow
                source: [right, left]
                transforms: [{id: joined, type: join, from: {o: right.orders, c: right.orders}, engine: builtin,
                  sql: 'SELECT o.id FROM o LEFT JOIN c ON o.id = c.id'}]
                view: {id: unrelated, from: left, primary_key: id}
                serve: {from: joined, sync: [{id: out, source: target,
                  rename: {replace: {from: right.orders, to: summary}}}]}
                """);
        resources.put("flow", pipeline);
        var loaded = new LinkedHashMap<String, Resource>();
        loaded.put(pipeline.id(), pipeline);
        var lookup = new AbstractMap<String, Resource>() {
            @Override public Resource get(Object id) {
                var value = resources.get(id);
                if (value != null) loaded.put((String) id, value);
                return value;
            }
            @Override public Set<Entry<String, Resource>> entrySet() { throw new UnsupportedOperationException("named lookup only"); }
        };
        var inspection = io.tapstate.core.dsl.ValidationDeclarations.inspect(pipeline, lookup,
                new io.tapstate.core.dsl.ValidationDeclarations.Output(io.tapstate.core.dsl.ValidationDeclarations.OutputKind.SYNC, "out"),
                io.tapstate.core.dsl.ValidationDeclarations.Limits.defaults());
        // The collector keeps only the closure after named discovery has finished.
        loaded.keySet().retainAll(inspection.requiredResourceIds());
        var canonical = new TreeMap<String, String>();
        var hashes = new TreeMap<String, String>();
        loaded.forEach((id, value) -> { canonical.put(id, new CanonicalWriter().write(value)); hashes.put(id, CanonicalHash.of(value)); });
        assertThat(canonical).containsKey("flow");
        assertThat(hashes).containsKey("flow");
        var collected = new ValidationTaskStore.DeclarationInputs(new ValidationTaskStore.Selection("flow", List.of("out")),
                7, hashes, canonical, UUID.randomUUID());
        var selected = ValidationSelectedDeclarations.preflight(collected,
                List.of(new ValidationSelectedDeclarations.Choice("mapping", "out", "right", "orders")));
        var mapping = selected.operatorMappings().getFirst();
        assertThat(mapping.target().table()).isEqualTo("summary");
        assertThat(collected.dependencyHashes()).containsOnlyKeys("flow", "right", "left", "target");
        var side = new io.tapstate.core.validation.ValidationOperatorBinding.Side(
                io.tapstate.core.validation.ValidationOperatorBinding.Strategy.NATIVE_COUNT, List.of(), "a".repeat(64), "b".repeat(64));
        var operator = new io.tapstate.core.validation.ValidationOperatorBinding(side, side, List.of(), List.of(),
                List.of(new io.tapstate.core.validation.ValidationOperatorBinding.Rule("joined", "join", "1", "c".repeat(64))));
        var savedMapping = new ValidationTaskSpec.Mapping(mapping.mappingId(), mapping.outputKind(), mapping.outputId(),
                mapping.source(), mapping.target(), null, operator);
        var spec = new ValidationTaskSpec("flow", hashes, 1, ValidationTaskCompiler.RULES_VERSION, List.of(savedMapping));
        var saved = savedCount(selected, spec);
        assertThat(ValidationDirectMappings.declare(saved)).singleElement().satisfies(declaration ->
                assertThat(declaration.mapping().target().table()).isEqualTo("summary"));
        var wrong = new ValidationTaskSpec.Mapping(mapping.mappingId(), mapping.outputKind(), mapping.outputId(),
                mapping.source(), new ValidationTaskSpec.Table("out", "target", null, null, "orders", null, null), null, operator);
        var stale = savedCount(selected, new ValidationTaskSpec("flow", hashes, 1, ValidationTaskCompiler.RULES_VERSION, List.of(wrong)));
        assertThatThrownBy(() -> ValidationDirectMappings.declare(stale)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.args()).containsEntry("field", "direct.targetTableScope"));
    }

    @Test void partiallyKnownBindingsStillQualifyJoinFactsForPreflightAndSavedMappings() {
        for (String viewed : List.of("left.orders", "/left[.]orders/")) {
            var original = inputs("serve: {from: input.orders, sync: [{id: out, source: target}]}", false);
            var resources = new LinkedHashMap<String, String>();
            resources.put("target", original.canonicalResources().get("target"));
            resources.put("right", "version: tapstate/v1\nkind: source\nid: right\nconnector: fixture\ntables: [orders]\n");
            resources.put("left", "version: tapstate/v1\nkind: source\nid: left\nconnector: fixture\ntables: [orders, customers]\n");
            resources.put("flow", """
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: [left, right]
                    transforms: [{id: joined, from: {o: right.orders, c: left.customers}, type: join,
                      engine: builtin, sql: 'SELECT o.id FROM o LEFT JOIN c ON o.id = c.id'}]
                    view: {id: separate, from: '%s', primary_key: id}
                    serve: {from: joined, sync: [{id: out, source: target, rename: {replace: {from: right.orders, to: summary}}}]}
                    """.formatted(viewed));
            var hashes = new TreeMap<String, String>();
            resources.forEach((id, value) -> hashes.put(id, CanonicalHash.of(new DslParser().parse(value))));
            var input = new ValidationTaskStore.DeclarationInputs(original.selection(), 5, hashes, resources,
                    original.parentGeneration());
            var selected = ValidationSelectedDeclarations.preflight(input,
                    List.of(new ValidationSelectedDeclarations.Choice("mapping", "out", "right", "orders")));
            var mapping = selected.operatorMappings().getFirst();
            assertThat(mapping.target().table()).isEqualTo("summary");
            var side = new io.tapstate.core.validation.ValidationOperatorBinding.Side(
                    io.tapstate.core.validation.ValidationOperatorBinding.Strategy.NATIVE_COUNT, List.of(), "a".repeat(64), "b".repeat(64));
            var operator = new io.tapstate.core.validation.ValidationOperatorBinding(side, side, List.of(), List.of(),
                    List.of(new io.tapstate.core.validation.ValidationOperatorBinding.Rule("joined", "join", "1", "c".repeat(64))));
            var saved = new ValidationTaskSpec.Mapping(mapping.mappingId(), mapping.outputKind(), mapping.outputId(),
                    mapping.source(), mapping.target(), null, operator);
            assertThat(ValidationDirectMappings.declare(selected.artifacts(), List.of(saved), ignored -> selected.mapping("mapping")))
                    .singleElement().satisfies(declaration -> assertThat(declaration.mapping().target().table()).isEqualTo("summary"));
            var wrong = new ValidationTaskSpec.Mapping(mapping.mappingId(), mapping.outputKind(), mapping.outputId(),
                    mapping.source(), new ValidationTaskSpec.Table("out", "target", "target_db", null, "orders", null, null), null, operator);
            assertThatThrownBy(() -> ValidationDirectMappings.declare(selected.artifacts(), List.of(wrong), ignored -> selected.mapping("mapping")))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.args()).containsEntry("field", "direct.targetTableScope"));
        }
    }

    @Test void aSeparateViewStillQualifiesTheSelectedJoinFact() {
        var original = inputs("serve: {from: input.orders, sync: [{id: out, source: target}]}", false);
        var resources = new LinkedHashMap<String, String>();
        resources.put("target", original.canonicalResources().get("target"));
        resources.put("right", "version: tapstate/v1\nkind: source\nid: right\nconnector: fixture\ntables: [orders, customers]\n");
        resources.put("flow", """
                version: tapstate/v1
                kind: pipeline
                id: flow
                source: [left, right]
                transforms: [{id: joined, from: {o: right.orders, c: right.customers}, type: join,
                  engine: builtin, sql: 'SELECT o.id FROM o LEFT JOIN c ON o.id = c.id'}]
                view: {id: separate, from: left.orders, primary_key: id}
                serve: {from: joined, sync: [{id: out, source: target, rename: {replace: {from: right.orders, to: summary}}}]}
                """);
        var hashes = new TreeMap<String, String>();
        resources.forEach((id, value) -> hashes.put(id, CanonicalHash.of(new DslParser().parse(value))));
        var inputs = new ValidationTaskStore.DeclarationInputs(original.selection(), 5, hashes, resources,
                original.parentGeneration());
        var selected = ValidationSelectedDeclarations.preflight(inputs,
                List.of(new ValidationSelectedDeclarations.Choice("mapping", "out", "right", "orders")));
        assertThat(selected.operatorMappings()).singleElement().satisfies(mapping ->
                assertThat(mapping.target().table()).isEqualTo("summary"));
    }

    @Test void aJoinLookupDoesNotPublishASecondRenamedTarget() {
        var original = inputs("serve: {from: input.orders, sync: [{id: out, source: target}]}", false);
        var resources = new LinkedHashMap<String, String>();
        resources.put("target", original.canonicalResources().get("target"));
        resources.put("src", "version: tapstate/v1\nkind: source\nid: src\nconnector: fixture\ntables: [old_orders]\n");
        resources.put("crm", "version: tapstate/v1\nkind: source\nid: crm\nconnector: fixture\ntables: [orders]\n");
        resources.put("flow", """
                version: tapstate/v1
                kind: pipeline
                id: flow
                source: [src, crm]
                transforms: [{id: joined, from: {o: src.old_orders, c: crm.orders}, type: join,
                  engine: builtin, sql: 'SELECT o.id FROM o LEFT JOIN c ON o.id = c.id'}]
                serve: {from: joined, sync: [{id: out, source: target, rename: {replace: {from: old_, to: ''}}}]}
                """);
        var hashes = new TreeMap<String, String>();
        resources.forEach((id, value) -> hashes.put(id, CanonicalHash.of(new DslParser().parse(value))));
        var input = new ValidationTaskStore.DeclarationInputs(original.selection(), 5, hashes, resources,
                original.parentGeneration());
        var selected = ValidationSelectedDeclarations.preflight(input,
                List.of(new ValidationSelectedDeclarations.Choice("mapping", "out", "src", "old_orders")));
        var mapping = selected.operatorMappings().getFirst();
        assertThat(mapping.target().table()).isEqualTo("orders");
        var side = new ValidationOperatorBinding.Side(ValidationOperatorBinding.Strategy.NATIVE_COUNT,
                List.of(), "a".repeat(64), "b".repeat(64));
        var key = List.of(new ValidationKeyBinding.Component(List.of("id"), ValidationKey.Kind.EXACT_NUMBER, Set.of("exact-number")));
        var lookup = new ValidationTaskSpec.Table("c", "crm", null, null, "orders", null, null);
        var relation = new ValidationOperatorBinding.Relation("c", null, List.of("c"),
                ValidationOperatorBinding.Shape.JOIN, lookup, key, key, List.of(), List.of(), hashes.get("crm"), "d".repeat(64));
        var operator = new ValidationOperatorBinding(side, side, List.of(), List.of(relation),
                List.of(new ValidationOperatorBinding.Rule("joined", "join", "1", "c".repeat(64))));
        var saved = new ValidationTaskSpec.Mapping(mapping.mappingId(), mapping.outputKind(), mapping.outputId(),
                mapping.source(), mapping.target(), null, operator);
        assertThat(ValidationDirectMappings.declare(selected.artifacts(), List.of(saved),
                ignored -> selected.mapping("mapping"))).singleElement().satisfies(declaration ->
                        assertThat(declaration.mapping().target().table()).isEqualTo("orders"));

        // The same lookup also routed directly to the sink contributes independent rows.
        var independent = new LinkedHashMap<>(resources);
        independent.put("flow", resources.get("flow").replace("from: joined,", "from: [joined, crm.orders],"));
        var updatedHashes = new TreeMap<>(hashes);
        updatedHashes.put("flow", CanonicalHash.of(new DslParser().parse(independent.get("flow"))));
        var both = ValidationSelectedDeclarations.preflight(new ValidationTaskStore.DeclarationInputs(
                original.selection(), 6, updatedHashes, independent, original.parentGeneration()),
                List.of(new ValidationSelectedDeclarations.Choice("mapping", "out", "src", "old_orders")));
        assertThatThrownBy(() -> ValidationDirectMappings.declare(both.artifacts(), List.of(saved),
                ignored -> both.mapping("mapping"))).isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ValidationError.RULE_UNSUPPORTED);
                    assertThat(failure.args()).containsEntry("rule", "direct.target-fan-in");
                });
    }

    @Test void aSingleNestRootUsesItsPhysicalNameForSavedSyncRename() {
        String definition = """
                transforms:
                  - id: old_summary
                    type: nest
                    from: {o: input.old_orders, c: input.orders}
                    root:
                      from: o
                      key: [id]
                      embed: [{from: c, on: {id: id}, as: array, path: orders, arrayKey: [id]}]
                serve:
                  from: old_summary
                  sync: [{id: out, source: target, rename: {replace: {from: old_, to: ''}}}]
                """;
        var tables = List.<TableRef>of(TableRef.literal("old_orders"), TableRef.literal("orders"));
        var choices = List.of(new ValidationSelectedDeclarations.Choice("mapping", "out", "input", "old_orders"));
        var selected = ValidationSelectedDeclarations.preflight(inputs(definition, false, tables), choices);
        assertThat(selected.operatorMappings()).singleElement()
                .satisfies(mapping -> assertThat(mapping.target().table()).isEqualTo("orders"));
        var draft = selected.operatorMappings().getFirst();
        var scope = org.mockito.Mockito.mock(NativeValidationMetadata.Scope.class);
        org.mockito.Mockito.when(scope.declarations()).thenReturn(selected);
        org.mockito.Mockito.when(scope.method()).thenReturn(ValidationMethod.COUNT);
        var sourceFields = List.of(new io.tapstate.spi.store.SourceField("id", "BIGINT",
                io.tapstate.core.common.TapstateType.INT64));
        var sourceModel = new io.tapstate.spi.store.SourceTable("old_orders", sourceFields, List.of("id"), List.of());
        var observed = new io.tapstate.adapters.pdk.PdkValidationReads.Metadata(sourceModel,
                new io.tapstate.adapters.pdk.PdkValidationReads.Binding("bound", "codec"));
        org.mockito.Mockito.when(scope.operatorModel(draft.source())).thenReturn(
                new NativeValidationMetadata.Side(observed, null, "a".repeat(64)));
        var primary = new ValidationEvaluation.Index(List.of("id"), true);
        var source = new ValidationEvaluation.Input("SOURCE", "input", "source_db", "source_schema", "old_orders",
                "a".repeat(64), true, true, true, true, false, true, List.of(primary), "ORDERED_SCAN");
        var target = new ValidationEvaluation.Input("TARGET", "target", "target_db", null, "orders",
                "b".repeat(64), true, true, true, true, true, true, List.of(), "NATIVE_COUNT");
        org.mockito.Mockito.when(scope.inputs(draft.mappingId())).thenReturn(List.of(source, target));
        var compiled = ValidationOperatorCompiler.compile(scope, Map.of(), null, List.of(draft.mappingId()));
        assertThat(compiled).isNotNull();
        var saved = compiled.comparison().mappings().getFirst();
        assertThat(saved.operator().relations()).isEmpty();
        assertThat(ValidationDirectMappings.declare(selected.artifacts(), List.of(saved),
                ignored -> selected.mapping("mapping"))).singleElement()
                .satisfies(declaration -> assertThat(declaration.mapping().target().table()).isEqualTo("orders"));
        var both = ValidationSelectedDeclarations.preflight(inputs(
                definition.replace("from: old_summary", "from: [old_summary, input.orders]"), false, tables), choices);
        assertThatThrownBy(() -> ValidationDirectMappings.declare(both.artifacts(), List.of(saved),
                ignored -> both.mapping("mapping"))).isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ValidationError.RULE_UNSUPPORTED);
                    assertThat(failure.args()).containsEntry("rule", "direct.target-fan-in");
                });
    }

    @Test void unrenamedChainedNestsKeepTheLegacyPhysicalValidationTarget() {
        var selected = ValidationSelectedDeclarations.preflight(inputs("""
                transforms:
                  - {id: assembled, type: nest, from: {o: input.orders}, root: {from: o, key: [id]}}
                  - {id: shipped, type: nest, from: {previous: assembled}, root: {from: previous, key: [id]}}
                  - {id: priced, type: map, from: shipped, fields: {total: $amount}}
                serve: {from: priced, sync: [{id: out, source: target}]}
                """, false), List.of(choice("orders")));
        assertThat(selected.operatorMappings()).singleElement()
                .satisfies(mapping -> assertThat(mapping.target().table()).isEqualTo("orders"));
    }

    @Test void chainedPassthroughNestsKeepTheFirstRootPublishedName() {
        var selected = ValidationSelectedDeclarations.preflight(inputs("""
                transforms:
                  - {id: old_summary, type: nest, from: {o: input.orders}, root: {from: o, key: [id]}}
                  - {id: final, type: nest, from: {previous: old_summary}, root: {from: previous, key: [id]}}
                serve:
                  from: final
                  sync: [{id: out, source: target, rename: {replace: {from: old_, to: ''}}}]
                """, false), List.of(choice("orders")));
        assertThat(selected.operatorMappings()).singleElement()
                .satisfies(mapping -> assertThat(mapping.target().table()).isEqualTo("summary"));
    }

    @Test void qualifiedJoinValidationUsesThePublishedFactName() {
        for (String rename : List.of("", ", rename: {replace: {from: right.orders, to: summary}}",
                ", rename: {map: {right.orders: archive}}",
                ", rename: {map: {right.orders: archive}, literalTables: [right.orders], prefix: live_}")) {
            var original = inputs("serve: {from: input.orders, sync: [{id: out, source: target}]}", false);
            var resources = new LinkedHashMap<String, String>();
            original.canonicalResources().forEach((id, value) -> { if (id.equals("target")) resources.put(id, value); });
            for (String id : List.of("left", "right")) resources.put(id, "version: tapstate/v1\nkind: source\nid: "
                    + id + "\nconnector: fixture\ntables: [orders]\n");
            resources.put("flow", """
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: [left, right]
                    transforms: [{id: joined, from: {o: right.orders, c: left.orders}, type: join,
                      engine: builtin, sql: 'SELECT o.id FROM o LEFT JOIN c ON o.id = c.id'}]
                    serve: {from: joined, sync: [{id: out, source: target%s}]}
                    """.formatted(rename));
            var hashes = new TreeMap<String, String>();
            resources.forEach((id, value) -> hashes.put(id, CanonicalHash.of(new DslParser().parse(value))));
            var inputs = new ValidationTaskStore.DeclarationInputs(original.selection(), 5, hashes, resources,
                    original.parentGeneration());
            var selected = ValidationSelectedDeclarations.preflight(inputs,
                    List.of(new ValidationSelectedDeclarations.Choice("mapping", "out", "right", "orders")));
            String expected = rename.isEmpty() ? "right.orders" : rename.contains("replace") ? "summary"
                    : rename.contains("literalTables") ? "live_right.orders" : "archive";
            assertThat(selected.operatorMappings()).singleElement().satisfies(mapping ->
                    assertThat(mapping.target().table()).isEqualTo(expected));
            assertThat(ValidationSelectedDeclarations.syncTable(selected.mapping("mapping"), "right", "orders"))
                    .isEqualTo(expected);
            var mapping = selected.operatorMappings().getFirst();
            var side = new io.tapstate.core.validation.ValidationOperatorBinding.Side(
                    io.tapstate.core.validation.ValidationOperatorBinding.Strategy.NATIVE_COUNT,
                    List.of(), "a".repeat(64), "b".repeat(64));
            var operator = new io.tapstate.core.validation.ValidationOperatorBinding(side, side, List.of(), List.of(),
                    List.of(new io.tapstate.core.validation.ValidationOperatorBinding.Rule("joined", "join", "1", "c".repeat(64))));
            var saved = new ValidationTaskSpec.Mapping(mapping.mappingId(), mapping.outputKind(), mapping.outputId(),
                    mapping.source(), mapping.target(), null, operator);
            assertThat(ValidationDirectMappings.declare(selected.artifacts(), List.of(saved),
                    ignored -> selected.mapping("mapping"))).singleElement().satisfies(declaration ->
                            assertThat(declaration.mapping().target().table()).isEqualTo(expected));
            var wrong = new ValidationTaskSpec.Mapping(mapping.mappingId(), mapping.outputKind(), mapping.outputId(),
                    mapping.source(), new ValidationTaskSpec.Table("out", "target", "target_db", null, "wrong", null, null),
                    null, operator);
            assertThatThrownBy(() -> ValidationDirectMappings.declare(selected.artifacts(), List.of(wrong),
                    ignored -> selected.mapping("mapping"))).isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.args()).containsEntry("field", "direct.targetTableScope"));
        }
    }

    @Test void separateViewRoutesKeepDirectValidationOnThePhysicalTable() {
        var selected = ValidationSelectedDeclarations.preflight(inputs("""
                view: {id: visible, from: input.input.orders, primary_key: id}
                serve:
                  from: input.orders
                  sync:
                    - id: out
                      source: target
                      rename: {map: {input.orders: archive}, prefix: live_}
                """, false, List.of(TableRef.regex(".*"))), List.of(choice("orders")));
        assertThat(selected.mappings()).singleElement().satisfies(item ->
                assertThat(item.mapping().target().table()).isEqualTo("live_orders"));
        var store = new InMemoryStorePort();
        selected.artifacts().list().forEach(store.artifacts()::save);
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("input", "fixture", 1L,
                new io.tapstate.spi.store.SourceModel(List.of(
                        new io.tapstate.spi.store.SourceTable("orders", List.of(new io.tapstate.spi.store.SourceField("id", "integer")), List.of("id"), List.of()),
                        new io.tapstate.spi.store.SourceTable("input.orders", List.of(new io.tapstate.spi.store.SourceField("id", "integer")), List.of("id"), List.of())))));
        var pipeline = (PipelineResource) store.artifacts().get("flow").orElseThrow();
        var actual = new StoreBackedDagSource(store).outputNameResult(pipeline).outputs().stream()
                .filter(output -> output.element().equals("out")).map(output -> output.table()).toList();
        assertThat(actual).containsExactly("live_orders");
        var detail = new io.tapstate.control.core.PipelineViewService(
                new io.tapstate.control.core.ArtifactQueryService(store.artifacts()),
                new io.tapstate.control.core.PipelineRepresentation()).get("flow");
        assertThat(detail.dag().nodes()).filteredOn(node -> node.type().equals("target"))
                .singleElement().satisfies(node -> assertThat(node.label()).isEqualTo(actual.getFirst()));
    }

    @Test void viewProjectionAgreesWithResolvedSyncNames() {
        for (String from : List.of("visible", "mapped")) {
            var inputs = inputs("""
                    transforms: [{id: mapped, from: visible, type: filter, expr: 'after.id > 0'}]
                    view: {id: visible, from: input.old_orders, primary_key: id}
                    serve:
                      from: %s
                      sync: [{id: out, source: target, rename: {replace: {from: old_, to: ''}, prefix: live_}}]
                    """.formatted(from), false, List.of(TableRef.literal("old_orders")));
            var store = new InMemoryStorePort();
            inputs.canonicalResources().values().forEach(text -> store.artifacts().save(new DslParser().parse(text)));
            var pipeline = (PipelineResource) store.artifacts().get("flow").orElseThrow();
            var actual = new StoreBackedDagSource(store).outputNameResult(pipeline).outputs().stream()
                    .filter(output -> output.element().equals("out")).map(output -> output.table()).toList();
            assertThat(actual).containsExactly("live_orders");
            var detail = new io.tapstate.control.core.PipelineViewService(
                    new io.tapstate.control.core.ArtifactQueryService(store.artifacts()),
                    new io.tapstate.control.core.PipelineRepresentation()).get("flow");
            assertThat(detail.dag().nodes()).filteredOn(node -> node.type().equals("target"))
                    .singleElement().satisfies(node -> assertThat(node.label()).isEqualTo(actual.getFirst()));
        }
    }

    @Test void explicitRoutesReserveDottedPhysicalNamesBeforeDiscovery() {
        var selected = ValidationSelectedDeclarations.preflight(inputs("""
                serve:
                  from: [input.orders, input.input.orders]
                  sync:
                    - id: out
                      source: target
                      rename: {map: {input.orders: special}, prefix: live_}
                """, false, List.of(TableRef.regex(".*"))), List.of(choice("orders"),
                        new ValidationSelectedDeclarations.Choice("other", "out", "input", "input.orders")));
        assertThat(selected.mappings()).extracting(item -> item.mapping().target().table())
                .containsExactly("live_orders", "special");
    }

    @Test void qualifiedExceptionsResolveTheSamePhysicalTableAsTheWriter() {
        for (boolean literal : List.of(false, true)) {
            var selected = ValidationSelectedDeclarations.preflight(inputs("""
                    serve:
                      from: input.old_orders
                      sync:
                        - id: out
                          source: target
                          rename:
                            map: {input.old_orders: archive}
                            replace: {from: old_, to: ''}
                            %s
                    """.formatted(literal ? "literalTables: [input.old_orders]" : ""), false,
                    List.of(TableRef.literal("old_orders"))), List.of(choice("old_orders")));
            assertThat(selected.mappings().getFirst().mapping().target().table())
                    .isEqualTo(literal ? "orders" : "archive");
        }
    }

    @Test void prefixedGatherCannotFallBackToCountingParents() {
        for (String prefix : List.of("type: filter, expr: 'after.id > 0'", "type: map, fields: {price: $amount}")) {
            var selected = ValidationSelectedDeclarations.preflight(inputs("""
                    transforms:
                      - {id: selected, from: input.orders, %s}
                      - id: assembled
                        type: nest
                        from: {o: selected, i: input.items}
                        root:
                          from: o
                          key: [id]
                          embed: [{from: i, key: [id], on: {owner: id}, as: array, path: items, arrayKey: [sku]}]
                      - {id: expanded, from: assembled, type: unwind, path: items, element_key: sku}
                    serve: {from: expanded, sync: [{id: out, source: target}]}
                    """.formatted(prefix), false), List.of(choice("orders")));
            var draft = selected.operatorMappings().getFirst();
            var output = selected.mapping(draft.mappingId());
            assertThat(ValidationNestPreflight.declare(output, draft, selected.artifacts())).isEmpty();
            var scope = org.mockito.Mockito.mock(NativeValidationMetadata.Scope.class);
            org.mockito.Mockito.when(scope.method()).thenReturn(ValidationMethod.COUNT);
            org.mockito.Mockito.when(scope.declarations()).thenReturn(selected);
            org.mockito.Mockito.when(scope.inputs(draft.mappingId())).thenReturn(List.of(
                    new ValidationEvaluation.Input("SOURCE", "input", "source_db", "source_schema", "orders",
                            "a".repeat(64), true, true, false, false, true, true, List.of(), "ORDERED_SCAN"),
                    new ValidationEvaluation.Input("DEPENDENCY", "input", "source_db", "source_schema", "items",
                            "a".repeat(64), true, true, false, false, true, true, List.of(), "LOOKUP"),
                    new ValidationEvaluation.Input("TARGET", "target", "target_db", null, "orders",
                            "b".repeat(64), true, true, false, false, false, false, List.of(), "NATIVE_COUNT")));
            assertThat(ValidationOperatorCompiler.compile(scope, Map.of(), null, List.of(draft.mappingId()))).isNull();
        }
    }

    @Test void aggregateAveragesUseTheDeclaredScaleEvenWhenAllRowsAreWholeNumbers() {
        var selected = ValidationSelectedDeclarations.preflight(inputs("""
                transforms: [{id: totals, from: input.orders, type: aggregate, key: [id], fields: {mean: {avg: $amount}}}]
                serve: {from: totals, sync: [{id: out, source: target, on_full_load: clear}]}
                """, false), List.of(choice("orders")));
        var draft = selected.operatorMappings().getFirst();
        var scope = org.mockito.Mockito.mock(NativeValidationMetadata.Scope.class, org.mockito.Mockito.withSettings()
                .useConstructor(org.mockito.Mockito.mock(ValidationMemberResources.Metadata.class), java.time.Instant.MAX,
                        ValidationMethod.FULL_COLUMN).outerInstance(org.mockito.Mockito.mock(NativeValidationMetadata.class)));
        org.mockito.Mockito.when(scope.method()).thenReturn(ValidationMethod.FULL_COLUMN);
        org.mockito.Mockito.when(scope.declarations()).thenReturn(selected);
        var inputs = new ArrayList<ValidationEvaluation.Input>();
        for (var table : List.of(draft.source(), draft.target())) {
            boolean target = table.equals(draft.target());
            var key = target ? "aggregate" : "id";
            var field = new io.tapstate.spi.store.SourceField(key, target ? "varchar" : "bigint",
                    target ? io.tapstate.core.common.TapstateType.STRING : io.tapstate.core.common.TapstateType.INT64);
            var amount = new io.tapstate.spi.store.SourceField(target ? "mean" : "amount", "decimal(38,8)",
                    io.tapstate.core.common.TapstateType.DECIMAL, null,
                    new io.tapstate.core.common.NumericType(null, true, false, null, null, null, 38, 8));
            var model = new io.tapstate.spi.store.SourceTable(table.table(), List.of(field, amount), List.of(key), List.of());
            var side = new NativeValidationMetadata.Side(new io.tapstate.adapters.pdk.PdkValidationReads.Metadata(model,
                    new io.tapstate.adapters.pdk.PdkValidationReads.Binding("bound", "codec")), null, "a".repeat(64));
            org.mockito.Mockito.when(scope.operatorModel(table)).thenReturn(side);
            inputs.add(new ValidationEvaluation.Input(target ? "TARGET" : "SOURCE", table.sourceId(), table.database(),
                    table.schema(), table.table(), side.artifactHash(), true, false, false, false, true, true,
                    List.of(new ValidationEvaluation.Index(List.of(key), true)), "ORDERED_SCAN"));
        }
        var id = draft.mappingId();
        org.mockito.Mockito.when(scope.inputs(id)).thenReturn(inputs);
        var confirmation = new ValidationTaskCompiler.Confirmation(UUID.randomUUID(),
                List.of(new ValidationTaskCompiler.Pair("aggregate", "aggregate")));
        assertThat(ValidationOperatorCompiler.compile(scope, Map.of(id, confirmation), null, List.of(id))).isNotNull();
        var field = scope.aggregates.get(id).fields().getFirst();
        var mean = io.tapstate.core.dsl.aggregate.Aggregates.of(field.function()).init(field.argumentType());
        for (int row = 1; row <= 3; row++) {
            mean.add(io.tapstate.core.dsl.aggregate.Contribution.of(java.math.BigDecimal.valueOf(row == 1 ? 1 : 0), List.of(row)));
        }
        assertThat(mean.result()).isEqualTo(new java.math.BigDecimal("0.33333333"));
    }

    @Test void aGlobalAggregateCannotAuthorizeAnotherMappingsTextIndex() {
        var aggregate = ValidationSelectedDeclarations.preflight(inputs("""
                transforms: [{id: totals, from: input.orders, type: aggregate, key: [id], fields: {n: {count: true}}}]
                serve: {from: totals, sync: [{id: out, source: target, on_full_load: clear}]}
                """, false), List.of(choice("orders")));
        var other = ValidationSelectedDeclarations.preflight(inputs("""
                transforms: [{id: renamed, from: input.items, type: map, fields: {price: $amount}}]
                serve: {from: renamed, sync: [{id: out, source: target}]}
                """, false), List.of(choice("items")));
        var metadata = org.mockito.Mockito.mock(NativeValidationMetadata.class);
        var scope = org.mockito.Mockito.mock(NativeValidationMetadata.Scope.class, org.mockito.Mockito.withSettings()
                .useConstructor(org.mockito.Mockito.mock(ValidationMemberResources.Metadata.class), java.time.Instant.MAX,
                        ValidationMethod.COUNT).outerInstance(metadata));
        org.mockito.Mockito.when(scope.method()).thenReturn(ValidationMethod.COUNT);
        var selected = org.mockito.Mockito.mock(ValidationSelectedDeclarations.class);
        org.mockito.Mockito.when(scope.declarations()).thenReturn(selected);
        org.mockito.Mockito.when(selected.original()).thenReturn(aggregate.original());
        var first = aggregate.operatorMappings().getFirst();
        var second = other.operatorMappings().getFirst();
        for (var selection : List.of(aggregate, other)) {
            var draft = selection.operatorMappings().getFirst();
            org.mockito.Mockito.when(selected.mapping(draft.mappingId())).thenReturn(selection.mapping(draft.mappingId()));
            var facts = new ArrayList<ValidationEvaluation.Input>();
            for (var table : List.of(draft.source(), draft.target())) {
                boolean target = table.equals(draft.target());
                var key = target ? "aggregate" : "id";
                var field = new io.tapstate.spi.store.SourceField(key, target ? "varchar" : "bigint",
                        target ? io.tapstate.core.common.TapstateType.STRING : io.tapstate.core.common.TapstateType.INT64);
                var model = new io.tapstate.spi.store.SourceTable(table.table(), List.of(field), List.of(key), List.of());
                var side = new NativeValidationMetadata.Side(new io.tapstate.adapters.pdk.PdkValidationReads.Metadata(model,
                        new io.tapstate.adapters.pdk.PdkValidationReads.Binding("bound","codec")), null, "a".repeat(64));
                org.mockito.Mockito.when(scope.operatorModel(table)).thenReturn(side);
                facts.add(new ValidationEvaluation.Input(target ? "TARGET" : "SOURCE", table.sourceId(), table.database(),
                        table.schema(), table.table(), side.artifactHash(), true, !target, false, false, true, true,
                        List.of(new ValidationEvaluation.Index(List.of(key), true)), "ORDERED_SCAN"));
            }
            org.mockito.Mockito.when(scope.inputs(draft.mappingId())).thenReturn(facts);
        }
        org.mockito.Mockito.when(selected.operatorMappings()).thenReturn(List.of(second));
        assertThat(ValidationOperatorCompiler.compile(scope, Map.of(), null, List.of(second.mappingId()))).isNull();
        org.mockito.Mockito.when(selected.operatorMappings()).thenReturn(List.of(first));
        assertThat(ValidationOperatorCompiler.compile(scope, Map.of(), null, List.of(first.mappingId()))).isNotNull();
        org.mockito.Mockito.when(selected.operatorMappings()).thenReturn(List.of(first, second));
        assertThat(ValidationOperatorCompiler.compile(scope, Map.of(), null, List.of(first.mappingId(), second.mappingId()))).isNull();
    }

    @Test void aggregateRenamesApplyToThePublishedStepWhileTheReaderUsesThePhysicalTable() {
        var inputs = inputs("""
                transforms:
                  - { id: totals, from: input.orders, type: aggregate, key: [id], fields: { n: { count: true } } }
                serve: { from: totals, sync: [{ id: out, source: target, on_full_load: clear, rename: { prefix: checked_ } }] }
                """, false);
        var selected = ValidationSelectedDeclarations.preflight(inputs, List.of(choice("orders")));
        var mapping = selected.operatorMappings().getFirst();
        assertThat(mapping.source().table()).isEqualTo("orders");
        assertThat(mapping.target().table()).isEqualTo("checked_totals");
    }

    @Test void aStaticMapDoesNotChangeTheOrderPolicyOfAnIndependentRenamedTable() {
        var declaration = """
                transforms: [{id: priced, type: map, from: input.items, fields: {price: $amount}}]
                serve: {from: [input.orders, priced], sync: [{id: out, source: target, rename: {prefix: checked_}}]}
                """;
        var inputs = inputs(declaration, false);
        var selected = ValidationSelectedDeclarations.preflight(inputs, List.of(choice("items"), choice("orders")));
        assertThat(selected.mappings()).extracting(entry -> entry.mapping().target().table()).containsExactly("checked_orders");
        assertThat(selected.operatorMappings()).extracting(entry -> entry.target().table()).containsExactly("checked_items");
        assertThat(selected.mapping("mapping_orders").steps()).isEmpty();
        assertThat(selected.mapping("mapping_items").steps()).containsOnlyKeys("priced");
        assertThat(selected.mapping("mapping_items").requiredResourceIds()).isEqualTo(inputs.dependencyHashes().keySet());

        // An unselected transformation must not create a new legacy direct definition.
        var subset = ValidationSelectedDeclarations.preflight(inputs, List.of(choice("orders")));
        assertThat(subset.mappings()).isEmpty();
        assertThat(subset.mapping("mapping_orders").routes()).hasSize(2);
        var collision = inputs(declaration.replace("prefix: checked_", "map: {orders: joined, items: joined}"), false);
        var shared = ValidationSelectedDeclarations.preflight(collision, List.of(choice("items")));
        assertThat(shared.mapping("mapping_items").routes()).hasSize(2);
    }

    @Test void physicalBindingsAreDerivedFromTheSelectedSnapshotBeforeAnyTaskOrModelExists(){
        var inputs=inputs("serve: { from: [input.orders, input.items], sync: [{ id: out, source: target, rename: { prefix: checked_ } }] }",false);
        var selected=ValidationSelectedDeclarations.inspect(inputs,List.of(choice("orders"),choice("items")));
        assertThat(selected.original()).isSameAs(inputs);
        assertThat(selected.mappings()).extracting(value->value.mapping().source().table()).containsExactly("orders","items");
        assertThat(selected.mappings()).extracting(value->value.mapping().target().table()).containsExactly("checked_orders","checked_items");
        assertThat(selected.mappings()).allSatisfy(value->{
            assertThat(value.mapping().source().database()).isEqualTo("source_db");assertThat(value.mapping().source().schema()).isEqualTo("source_schema");
            assertThat(value.mapping().target().sourceId()).isEqualTo("target");assertThat(value.mapping().target().database()).isEqualTo("target_db");
            assertThat(value.mapping().keys()).isNull();assertThat(value.mapping().source().modelVersion()).isNull();assertThat(value.mapping().target().codecBinding()).isNull();
        });
        assertThat(selected.toString()).doesNotContain("password","source-secret","target-secret");
        assertThat(selected.mappings().toString()).doesNotContain("password","source-secret","target-secret");
        assertThatThrownBy(()->selected.artifacts().saveAll(List.of())).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(()->selected.mappings().clear()).isInstanceOf(UnsupportedOperationException.class);
    }
    @Test void candidatesRejectTransformsAndUnselectedFanInBeforeAnyIndependentMetadataCall(){
        var filtered=inputs("transforms: [{ id: filtered, from: input.orders, type: filter, expr: 'true' }]\nserve: { from: filtered, sync: [{ id: out, source: target }] }",false);
        assertThatThrownBy(()->ValidationSelectedDeclarations.inspect(filtered,List.of(choice("orders"))))
                .isInstanceOfSatisfying(TapstateException.class,failure->{assertThat(failure.code()).isEqualTo(ValidationError.RULE_UNSUPPORTED);assertThat(failure.args()).containsEntry("node","filtered");});
        var fanIn=inputs("serve: { from: [input.orders, input.items], sync: [{ id: out, source: target, rename: { map: { orders: joined, items: joined } } }] }",false);
        assertThatThrownBy(()->ValidationSelectedDeclarations.inspect(fanIn,List.of(choice("orders"))))
                .isInstanceOf(TapstateException.class).hasMessageContaining("target-fan-in");
    }
    @Test void selectedOutputCannotAuthorizeAnotherTableDeclaredOnTheSameSource(){
        var inputs=inputs("serve: { from: input.orders, sync: [{ id: out, source: target }] }",false);
        assertThatThrownBy(()->ValidationSelectedDeclarations.inspect(inputs,List.of(choice("items"))))
                .isInstanceOf(TapstateException.class).hasMessageContaining("sourceTableScope");
    }
    @Test void choicesCannotInjectAnotherOutputDestinationOrRepeatedMappingIdentity(){
        var inputs=inputs("serve: { from: input.orders, sync: [{ id: out, source: target }] }",false);
        assertThatThrownBy(()->ValidationSelectedDeclarations.inspect(inputs,List.of(new ValidationSelectedDeclarations.Choice("mapping","foreign","input","orders"))))
                .isInstanceOf(TapstateException.class).hasMessageContaining("outputSelection");
        assertThatThrownBy(()->ValidationSelectedDeclarations.inspect(inputs,List.of(new ValidationSelectedDeclarations.Choice("mapping","out","target","orders"))))
                .isInstanceOf(TapstateException.class).hasMessageContaining("sourceScope");
        assertThatThrownBy(()->ValidationSelectedDeclarations.inspect(inputs,List.of(choice("orders"),choice("orders"))))
                .isInstanceOf(TapstateException.class).hasMessageContaining("duplicateMapping");
    }
    @Test void selectedBodiesAndExactDependencyClosureAreValidatedIndependentlyOfTheirInternalDescriptor(){
        var inputs=inputs("serve: { from: input.orders, sync: [{ id: out, source: target }] }",false);
        var changed=new HashMap<>(inputs.canonicalResources());changed.put("input",changed.get("input").replace("source-secret","changed-secret"));
        var forged=new ValidationTaskStore.DeclarationInputs(inputs.selection(),inputs.configurationRevision(),inputs.dependencyHashes(),changed,inputs.parentGeneration());
        assertThatThrownBy(()->ValidationSelectedDeclarations.inspect(forged,List.of(choice("orders"))))
                .isInstanceOf(TapstateException.class).hasMessageContaining("validationInputs");
        assertThatThrownBy(()->ValidationSelectedDeclarations.inspect(inputs("serve: { from: input.orders, sync: [{ id: out, source: target }] }",true),List.of(choice("orders"))))
                .isInstanceOf(TapstateException.class).hasMessageContaining("dependencyClosure");
    }
    @Test void aSelectedDependencyCannotReplaceTheDeclaredNestRootOrJoinFact() {
        for (var rule : List.of(
                "type: nest, root: {from: o, key: [id], embed: [{from: i, on: {order_id: id}, as: array, path: items, arrayKey: [id]}]}",
                "type: join, engine: builtin, sql: 'SELECT o.id FROM o LEFT JOIN i ON o.id = i.order_id'")) {
            var definition = inputs("transforms: [{id: assembled, from: {o: input.orders, i: input.items}, " + rule
                    + "}]\nserve: {from: assembled, sync: [{id: out, source: target}]}",false);
            var selected = ValidationSelectedDeclarations.preflight(definition,List.of(choice("orders")));
            assertThat(selected.operatorMappings()).singleElement().satisfies(mapping ->
                    assertThat(mapping.target().table()).isEqualTo("orders"));
            assertThatThrownBy(() -> ValidationSelectedDeclarations.preflight(definition,List.of(choice("items"))))
                    .isInstanceOfSatisfying(TapstateException.class,failure ->
                            assertThat(failure.args()).containsEntry("field","selection.sourceTableScope"));
        }
    }

    @Test void verifiedUnionFanInExplainsTheExecutionLimitBeforeAnyReadStarts() {
        for (var method : ValidationMethod.values()) {
            for (int branches : List.of(5, 6, 7)) {
                var rejected = unionPreflight(branches, method, "upsert", true);
                assertThat(rejected.readiness()).isEqualTo(ValidationEvaluation.Readiness.UNAVAILABLE);
                assertThat(rejected.findings()).containsExactly(new ValidationEvaluation.Finding(
                        ValidationError.FULL_RESOURCE_PLAN_UNAVAILABLE.code(),
                        Map.of("node", "merged", "resource", "branches", "required", Integer.toString(branches), "limit", "4")));
                assertThat(unionPreflight(branches, method, "upsert", false).readiness())
                        .isEqualTo(ValidationEvaluation.Readiness.NOT_CHECKED);
            }
        }
    }

    @Test void filtersBeforeTheSameUnionKeepTheProvenCapacityRequirement() {
        for (var method : ValidationMethod.values()) {
            for (int branches : List.of(5, method == ValidationMethod.COUNT ? 16 : 8)) {
                var direct = unionPreflight(branches, method, "upsert", true);
                var filtered = unionPreflight(branches, method, "upsert", true, "filters");
                assertThat(filtered.findings()).as("%s, %d branches", method, branches).isEqualTo(direct.findings());
                assertThat(filtered.readiness()).isEqualTo(ValidationEvaluation.Readiness.UNAVAILABLE);
                assertThat(unionPreflight(branches, method, "upsert", false, "filters").readiness())
                        .isEqualTo(ValidationEvaluation.Readiness.NOT_CHECKED);
            }
        }
        assertThat(unionPreflight(5, ValidationMethod.COUNT, "append", true, "filters").readiness())
                .isEqualTo(ValidationEvaluation.Readiness.NOT_CHECKED);
    }

    @Test void unionCapacityUsesTheRequiredPlanAndNeverInfersContentionFromBranchCountAlone() {
        for (var method : List.of(ValidationMethod.UNIQUE_KEY, ValidationMethod.FULL_COLUMN)) {
            var excess = unionPreflight(8, method, "upsert", true);
            assertThat(excess.readiness()).isEqualTo(ValidationEvaluation.Readiness.UNAVAILABLE);
            assertThat(excess.findings()).containsExactly(new ValidationEvaluation.Finding(ValidationError.FULL_RESOURCE_PLAN_UNAVAILABLE.code(),
                    Map.of("node", "merged", "resource", "connections", "required", "9", "limit", "8")));
            assertThat(unionPreflight(8, method, "upsert", false).readiness()).isEqualTo(ValidationEvaluation.Readiness.NOT_CHECKED);
        }
        var unique = unionPreflight(8, ValidationMethod.FULL_COLUMN, "upsert", true, "unique");
        assertThat(unique.findings()).extracting(ValidationEvaluation.Finding::code)
                .containsExactly(ValidationError.FULL_RESOURCE_PLAN_UNAVAILABLE.code());
        var count = unionPreflight(16, ValidationMethod.COUNT, "upsert", true);
        assertThat(count.readiness()).isEqualTo(ValidationEvaluation.Readiness.UNAVAILABLE);
        assertThat(count.findings()).containsExactly(new ValidationEvaluation.Finding(ValidationError.FULL_RESOURCE_PLAN_UNAVAILABLE.code(),
                Map.of("node", "merged", "resource", "MiB", "required", "272", "limit", "256")));
        assertThat(unionPreflight(15, ValidationMethod.COUNT, "upsert", true).findings()).containsExactly(
                new ValidationEvaluation.Finding(ValidationError.FULL_RESOURCE_PLAN_UNAVAILABLE.code(),
                        Map.of("node", "merged", "resource", "branches", "required", "15", "limit", "4")));
        assertThat(unionPreflight(16, ValidationMethod.COUNT, "append", true).readiness()).isEqualTo(ValidationEvaluation.Readiness.NOT_CHECKED);
        assertThat(unionPreflight(16, ValidationMethod.COUNT, "upsert", false).readiness()).isEqualTo(ValidationEvaluation.Readiness.NOT_CHECKED);
    }

    private static ValidationEvaluation.Mapping unionPreflight(int branches, ValidationMethod method, String mode, boolean complete) {
        return unionPreflight(branches, method, mode, complete, "current");
    }

    @Test void aMissingModelChangedArtifactOrIncompatibleKeyCannotProveAnOrderedMerge() {
        for (var method : List.of(ValidationMethod.COUNT, ValidationMethod.UNIQUE_KEY, ValidationMethod.FULL_COLUMN)) {
            for (var fault : List.of("missing", "text", "otherBinding")) {
                var unknown = unionPreflight(16, method, "upsert", true, fault);
                assertThat(unknown.readiness()).isEqualTo(ValidationEvaluation.Readiness.NOT_CHECKED);
                assertThat(unknown.findings()).extracting(ValidationEvaluation.Finding::code)
                        .containsExactly(ValidationError.FULL_BINDING_UNVERIFIED.code());
            }
        }
    }

    private static ValidationEvaluation.Mapping unionPreflight(int branches, ValidationMethod method, String mode,
                                                                boolean complete, String fault) {
        var names = java.util.stream.IntStream.range(0, branches).mapToObj(i -> i == 0 ? "orders" : "s" + i).toList();
        var filters = new StringBuilder();
        var sources = String.join(", ", names.stream().map(name -> {
            if (!fault.equals("filters")) return "input." + name;
            filters.append("  - {id: kept_").append(name).append(", from: input.").append(name)
                    .append(", type: filter, expr: 'after.id > 0'}\n");
            return "kept_" + name;
        }).toList());
        var rename = String.join(", ", names.stream().skip(1).map(name -> name + ": orders").toList());
        var declaration = inputs("""
                transforms:
                %s  - {id: merged, type: union, from: [%s]}
                serve: {from: merged, sync: [{id: out, source: target, write_mode: %s, rename: {map: {%s}}}]}
                """.formatted(filters, sources, mode, rename), false, names.stream().map(TableRef::literal).map(TableRef.class::cast).toList());
        return evaluateUnion(declaration, names, method, complete, fault);
    }

    @Test void onlyConflictingWritesForEverySourceRowNeedAnUnrecoverableWinner() {
        var full = ValidationMethod.FULL_COLUMN;
        var rejected = taggedUnion(full, "upsert", "tag: blue", "current");
        assertThat(rejected.readiness()).isEqualTo(ValidationEvaluation.Readiness.UNAVAILABLE);
        assertThat(rejected.findings()).containsExactly(new ValidationEvaluation.Finding(
                ValidationError.FULL_WRITE_ORDER_UNAVAILABLE.code(), Map.of("node", "merged", "left", "first", "right", "second", "key", "id")));
        for (var method : List.of(ValidationMethod.COUNT, ValidationMethod.UNIQUE_KEY)) {
            assertThat(taggedUnion(method, "upsert", "tag: blue", "current").readiness())
                    .isEqualTo(ValidationEvaluation.Readiness.NOT_CHECKED);
        }
        for (var fault : List.of("missing", "text", "otherBinding", "noIndex", "noTag", "filtered", "otherSource")) {
            assertThat(taggedUnion(full, "upsert", "tag: blue", fault).readiness()).as(fault)
                    .isEqualTo(ValidationEvaluation.Readiness.NOT_CHECKED);
        }
        for (var rule : List.of("tag: blue, extra: 7", "extra: kept, tag: blue", "total: $amount, tag: blue",
                "tag: blue, id: $id")) {
            assertThat(taggedUnion(full, "upsert", rule, "current").findings()).as(rule).isEqualTo(rejected.findings());
        }
        assertThat(taggedUnion(full, "upsert", "tag: blue", "bothText").findings()).isEqualTo(rejected.findings());
        for (var rule : List.of("tag: red", "other: blue", "tag: $name", "tag: 2",
                "tag: blue, id: fixed", "tag: blue, old: $id", "tag: blue, id: false", "tag: blue, id: $other")) {
            assertThat(taggedUnion(full, "upsert", rule, "current").readiness()).as(rule)
                    .isEqualTo(ValidationEvaluation.Readiness.NOT_CHECKED);
        }
        assertThat(taggedUnion(full, "append", "tag: blue", "current").readiness())
                .isEqualTo(ValidationEvaluation.Readiness.NOT_CHECKED);
        assertThat(taggedUnion(full, "upsert", "tag: blue", "unconfirmed").readiness())
                .isEqualTo(ValidationEvaluation.Readiness.KEY_CONFIRMATION_REQUIRED);
    }

    private static ValidationEvaluation.Mapping taggedUnion(ValidationMethod method, String mode, String rule, String fault) {
        boolean other = fault.equals("otherSource");
        var names = other ? List.of("orders", "items") : List.of("orders");
        var filtered = fault.equals("filtered");
        var declaration = inputs("""
                transforms:
                  - {id: first, from: input.orders, type: map, fields: {tag: red}}
                %s  - {id: second, from: %s, type: map, fields: {%s}}
                  - {id: merged, type: union, from: [first, second]}
                serve: {from: merged, sync: [{id: out, source: target, write_mode: %s%s}]}
                """.formatted(filtered ? "  - {id: kept, from: input.orders, type: filter, expr: 'after.id > 1'}\n" : "",
                        filtered ? "kept" : other ? "input.items" : "input.orders", rule, mode,
                        other ? ", rename: {map: {items: orders}}" : ""), false,
                names.stream().map(TableRef::literal).map(TableRef.class::cast).toList());
        return evaluateUnion(declaration, names, method, true, fault);
    }

    private static ValidationEvaluation.Mapping evaluateUnion(ValidationTaskStore.DeclarationInputs declaration,
            List<String> names, ValidationMethod method, boolean complete, String fault) {
        var choice = choice("orders");
        var selected = ValidationSelectedDeclarations.preflight(declaration, List.of(choice));
        var scope = org.mockito.Mockito.mock(NativeValidationMetadata.Scope.class);
        org.mockito.Mockito.when(scope.declarations()).thenReturn(selected);
        org.mockito.Mockito.when(scope.method()).thenReturn(method);
        org.mockito.Mockito.when(scope.writesEnabled()).thenReturn(true);
        var field = new io.tapstate.spi.store.SourceField("id", "BIGINT", io.tapstate.core.common.TapstateType.INT64);
        var model = new io.tapstate.spi.store.SourceTable("orders", List.of(field), List.of("id"), List.of());
        var observation = org.mockito.Mockito.mock(io.tapstate.spi.store.SchemaStore.TableObservation.class);
        org.mockito.Mockito.when(observation.table()).thenReturn(model);
        org.mockito.Mockito.when(observation.modelVersion()).thenReturn("current");
        org.mockito.Mockito.when(scope.modelFor(org.mockito.ArgumentMatchers.any())).thenReturn(Optional.of(observation));
        org.mockito.Mockito.when(scope.operatorModel(org.mockito.ArgumentMatchers.any())).thenAnswer(call -> {
            ValidationTaskSpec.Table table = call.getArgument(0);
            boolean destination = table.sourceId().equals("target");
            boolean altered = names.size() == 1 ? destination : table.table().equals("s2");
            if (altered && fault.equals("missing")) return null;
            var key = fault.equals("bothText") || altered && fault.equals("text")
                    ? new io.tapstate.spi.store.SourceField("id", "TEXT", io.tapstate.core.common.TapstateType.STRING) : field;
            var fields = names.size() == 1 && destination && !fault.equals("noTag")
                    ? List.of(key, new io.tapstate.spi.store.SourceField("tag", "TEXT", io.tapstate.core.common.TapstateType.STRING))
                    : List.of(key);
            var physical = new io.tapstate.spi.store.SourceTable(table.table(), fields, List.of("id"), List.of());
            var metadata = new io.tapstate.adapters.pdk.PdkValidationReads.Metadata(physical,
                    new io.tapstate.adapters.pdk.PdkValidationReads.Binding("current", "codec"));
            return new NativeValidationMetadata.Side(metadata, null, (altered && fault.equals("otherBinding") ? "c"
                    : table.sourceId().equals("target") ? "b" : "a").repeat(64));
        });
        var indexes = List.of(new ValidationEvaluation.Index(List.of("id"), !fault.equals("unique")));
        var inputs = new ArrayList<ValidationEvaluation.Input>();
        for (var name : names) {
            boolean root = name.equals("orders");
            inputs.add(new ValidationEvaluation.Input(root ? "SOURCE" : "DEPENDENCY", "input", "source_db", "source_schema",
                    name, "a".repeat(64), complete || !name.equals("s2") ? Boolean.TRUE : null,
                    true, true, true, true, true, indexes, root ? method == ValidationMethod.COUNT ? "BATCH_SCAN" : "ORDERED_SCAN" : "LOOKUP"));
        }
        inputs.add(new ValidationEvaluation.Input("TARGET", "target", "target_db", null, "orders",
                "b".repeat(64), true, true, true, true, true, true, fault.equals("noIndex") ? List.of() : indexes, method == ValidationMethod.COUNT ? "NATIVE_COUNT" : "ORDERED_SCAN"));
        org.mockito.Mockito.when(scope.inputs(choice.mappingId())).thenReturn(inputs);
        var reader = org.mockito.Mockito.mock(NativeValidationMetadata.class);
        var deadline = java.time.Instant.now().plusSeconds(5);
        var projection = method == ValidationMethod.UNIQUE_KEY
                ? Map.of(choice.mappingId(), new NativeValidationMetadata.Projection(List.of("id"), List.of("id")))
                : Map.<String,NativeValidationMetadata.Projection>of();
        org.mockito.Mockito.when(reader.inspect(declaration.selection(), List.of(choice), method, projection, deadline, true)).thenReturn(scope);
        var confirmations = method == ValidationMethod.COUNT || fault.equals("unconfirmed") ? Map.<String, ValidationEvaluation.Confirmation>of()
                : Map.of(choice.mappingId(), new ValidationEvaluation.Confirmation(UUID.randomUUID(), List.of(new ValidationEvaluation.Pair("id", "id"))));
        var selection = new ValidationEvaluation.Choice(choice.mappingId(), "out", "input", "orders");
        try (var evaluated = new NativeValidationEvaluation(reader).evaluate(new ValidationEvaluation.Request(
                declaration.selection(), List.of(selection), method, confirmations, null, deadline))) {
            assertThat(evaluated.comparison()).isEmpty();
            assertThat(evaluated.view().fingerprint()).isNull();
            return evaluated.view().mappings().getFirst();
        }
    }

    @Test void joinLookupsMustAllStartAtTheFact() {
        for (String parent : List.of("o", "i")) {
            var declaration = inputs("""
                    transforms: [{id: assembled, from: {o: input.orders, i: input.items, m: input.more}, type: join, engine: builtin,
                                  sql: 'SELECT o.id FROM o INNER JOIN i ON o.id = i.order_id INNER JOIN m ON %s.id = m.order_id'}]
                    serve: {from: assembled, sync: [{id: out, source: target}]}
                    """.formatted(parent), false);
            var selected = ValidationSelectedDeclarations.preflight(declaration, List.of(choice("orders")));
            var draft = selected.operatorMappings().getFirst();
            var output = selected.mapping(draft.mappingId());
            var step = ValidationSelectedDeclarations.singleOperator(output).orElseThrow();
            var tables = ValidationSelectedDeclarations.physicalAliases(output, step, selected.artifacts()).orElseThrow();
            var scope = org.mockito.Mockito.mock(NativeValidationMetadata.Scope.class);
            org.mockito.Mockito.when(scope.declarations()).thenReturn(selected);
            var observed = new HashMap<String, ValidationJoinPreflight.Model>();
            var inputs = new ArrayList<ValidationEvaluation.Input>();
            var fields = List.of("id", "order_id").stream().map(name -> new io.tapstate.spi.store.SourceField(
                    name, "BIGINT", io.tapstate.core.common.TapstateType.INT64)).toList();
            for (var alias : List.of("o", "i", "m", "out")) {
                boolean target = alias.equals("out");
                var table = target ? draft.target() : tables.get(alias);
                var model = new io.tapstate.spi.store.SourceTable(table.table(), fields, List.of("id"), List.of());
                var hash = (target ? "b" : "a").repeat(64);
                var metadata = new io.tapstate.adapters.pdk.PdkValidationReads.Metadata(model,
                        new io.tapstate.adapters.pdk.PdkValidationReads.Binding("version", "codec"));
                var side = new NativeValidationMetadata.Side(metadata, null, hash);
                if (!target) observed.put(alias, new ValidationJoinPreflight.Model(model, "version", "codec", hash, true));
                org.mockito.Mockito.when(scope.operatorModel(table)).thenReturn(side);
                if (alias.equals("o")) org.mockito.Mockito.when(scope.operatorModel(draft.source())).thenReturn(side);
                inputs.add(new ValidationEvaluation.Input(target ? "TARGET" : alias.equals("o") ? "SOURCE" : "DEPENDENCY",
                        table.sourceId(), table.database(), table.schema(), table.table(), hash, true, true, true, true, true, true,
                        List.of(new ValidationEvaluation.Index(List.of("id"), true)), "ORDERED_SCAN"));
            }
            var evidence = ValidationJoinPreflight.inspect(step, draft, tables, observed,
                    plan -> org.mockito.Mockito.when(scope.join(draft.mappingId())).thenReturn(plan));
            assertThat(evidence.findings()).isEmpty();
            assertThat(evidence.relations()).extracting(ValidationEvaluation.Relation::parentAlias).containsExactly("o", parent);
            org.mockito.Mockito.when(scope.relations(draft.mappingId())).thenReturn(evidence);
            org.mockito.Mockito.when(scope.inputs(draft.mappingId())).thenReturn(inputs);
            var key = new ValidationTaskCompiler.Confirmation(UUID.randomUUID(), List.of(new ValidationTaskCompiler.Pair("id", "id")));
            for (var method : ValidationMethod.values()) {
                org.mockito.Mockito.when(scope.method()).thenReturn(method);
                var compiled = ValidationOperatorCompiler.compile(scope, method == ValidationMethod.COUNT ? Map.of()
                        : Map.of(draft.mappingId(), key), null, List.of(draft.mappingId()));
                assertThat(compiled != null).as("%s parent %s", method, parent).isEqualTo(parent.equals("o"));
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(ValidationMethod.class)
    void saveRetainsTheSpecificJoinFindingForEveryMethod(ValidationMethod method) {
        for (var problem : List.of("domain", "payload", "unknownON", "staleDomain", "stale", "absent")) {
            var decl = inputs("""
                    transforms: [{id: assembled, from: {o: input.orders, i: input.items}, type: join, engine: builtin,
                                  sql: 'SELECT o.id FROM o INNER JOIN i ON o.id = i.order_id'}]
                    serve: {from: assembled, sync: [{id: out, source: target}]}
                    """, false);
            var choice = choice("orders");
            var selected = ValidationSelectedDeclarations.preflight(decl, List.of(choice));
            var draft = selected.operatorMappings().getFirst();
            var output = selected.mapping(draft.mappingId());
            var step = ValidationSelectedDeclarations.singleOperator(output).orElseThrow();
            var tables = ValidationSelectedDeclarations.physicalAliases(output, step, selected.artifacts()).orElseThrow();
            var scope = org.mockito.Mockito.mock(NativeValidationMetadata.Scope.class);
            org.mockito.Mockito.when(scope.declarations()).thenReturn(selected);
            org.mockito.Mockito.when(scope.method()).thenReturn(method);
            org.mockito.Mockito.when(scope.writesEnabled()).thenReturn(true);
            var observed = new HashMap<String, ValidationJoinPreflight.Model>();
            var inputs = new ArrayList<ValidationEvaluation.Input>();
            for (var alias : List.of("o", "i", "out")) {
                boolean target = alias.equals("out");
                var table = target ? draft.target() : tables.get(alias);
                var number = io.tapstate.core.common.TapstateType.INT64;
                var key = new io.tapstate.spi.store.SourceField("id", "BIGINT", number);
                var foreign = (problem.equals("domain") || problem.equals("payload") || problem.equals("staleDomain")) && alias.equals("i")
                        ? new io.tapstate.spi.store.SourceField("order_id", "TEXT", io.tapstate.core.common.TapstateType.STRING)
                        : new io.tapstate.spi.store.SourceField("order_id", "BIGINT", number);
                if (problem.equals("unknownON") && alias.equals("i"))
                    foreign = new io.tapstate.spi.store.SourceField("order_id", "unresolved");
                var fields = problem.equals("payload") ? List.of(key, foreign, new io.tapstate.spi.store.SourceField("unused", "opaque"))
                        : List.of(key, foreign);
                var model = new io.tapstate.spi.store.SourceTable(table.table(), fields, List.of("id"), List.of());
                var hash = (target ? "b" : "a").repeat(64);
                if (!target) observed.put(alias, new ValidationJoinPreflight.Model(model, "version", "codec", hash,
                        !problem.startsWith("stale") || !alias.equals("i")));
                var observation = org.mockito.Mockito.mock(io.tapstate.spi.store.SchemaStore.TableObservation.class);
                org.mockito.Mockito.when(observation.table()).thenReturn(model);
                org.mockito.Mockito.when(scope.modelFor(target ? draft.target() : alias.equals("o") ? draft.source() : table))
                        .thenReturn(Optional.of(observation));
                inputs.add(new ValidationEvaluation.Input(target ? "TARGET" : alias.equals("o") ? "SOURCE" : "DEPENDENCY",
                        table.sourceId(), table.database(), table.schema(), table.table(), hash, true, true, true, true, true, true,
                        List.of(new ValidationEvaluation.Index(List.of("id"), true)), "ORDERED_SCAN"));
            }
            var evidence = problem.equals("absent") ? ValidationJoinPreflight.declarations(step, tables)
                    : ValidationJoinPreflight.inspect(step, draft, tables, observed);
            assertThat(evidence.findings()).isNotEmpty();
            org.mockito.Mockito.when(scope.inputs(choice.mappingId())).thenReturn(inputs);
            org.mockito.Mockito.when(scope.relations(choice.mappingId())).thenReturn(evidence);
            var reader = org.mockito.Mockito.mock(NativeValidationMetadata.class);
            var clock = java.time.Clock.fixed(java.time.Instant.EPOCH, java.time.ZoneOffset.UTC);
            var tasks = org.mockito.Mockito.mock(ValidationTaskStore.class);
            var service = new ValidationConfigurationService("cluster", tasks, new NativeValidationEvaluation(reader),
                    new ValidationScheduleCalculator(), new AuditGate(event -> {}, clock), clock);
            for (boolean confirmed : method == ValidationMethod.COUNT ? List.of(false) : List.of(true, false)) {
                var keys = confirmed ? Map.of(choice.mappingId(), new ValidationConfigurationService.Confirmation(
                        UUID.randomUUID().toString(), List.of(new ValidationConfigurationService.Pair("id","id"))))
                        : Map.<String, ValidationConfigurationService.Confirmation>of();
                var projection = confirmed && method == ValidationMethod.UNIQUE_KEY
                        ? Map.of(choice.mappingId(), new NativeValidationMetadata.Projection(List.of("id"), List.of("id")))
                        : Map.<String, NativeValidationMetadata.Projection>of();
                org.mockito.Mockito.when(reader.inspect(decl.selection(), List.of(choice), method, projection, clock.instant().plusSeconds(45), true)).thenReturn(scope);
                var request = new ValidationConfigurationService.Input("flow", "task", null, "0", method.name(),
                        List.of(new ValidationConfigurationService.Choice(choice.mappingId(), "out", "input", "orders")), keys);
                try (var result = service.evaluate(request)) {
                    var mapping = result.view().mappings().getFirst();
                    var saved = service.save("operator", new ValidationConfigurationService.Save(request,
                            "a".repeat(64), UUID.randomUUID().toString(), 10, null, false));
                    var reason = evidence.findings().getFirst();
                    var expected = new ValidationConfigurationService.Finding(reason.code(), reason.params());
                    assertThat(saved.outcome()).isEqualTo("PRECHECK_REQUIRED");
                    assertThat(saved.finding()).as("%s confirmed=%s", problem, confirmed).isEqualTo(expected);
                    assertThat(mapping.findings()).contains(expected);
                    assertThat(result.view().fingerprint()).isNull();
                    assertThat(mapping.readiness()).as("%s confirmed=%s", problem, confirmed)
                            .isEqualTo(problem.equals("domain") || problem.equals("payload") ? "UNAVAILABLE" : "NOT_CHECKED");
                }
            }
            org.mockito.Mockito.verify(tasks, org.mockito.Mockito.never()).createFresh(org.mockito.ArgumentMatchers.any());
        }
    }

    @Test void innerCountRequiresAReadableDimensionOnlyWhenItsIdentityIsKnown() {
        var missing = countJoin("INNER", true, true, false);
        assertThat(missing.readiness()).isEqualTo(ValidationEvaluation.Readiness.UNAVAILABLE);
        assertThat(missing.findings()).containsExactly(new ValidationEvaluation.Finding(
                ValidationError.FULL_RELATION_READ_INCOMPLETE.code(), Map.of("node", "assembled", "table", "items")));
        var left = countJoin("LEFT", true, true, false);
        assertThat(left.readiness()).isEqualTo(ValidationEvaluation.Readiness.AVAILABLE);
        assertThat(left.findings()).isEmpty();
        for (var other : List.of(countJoin("INNER", true, true, true), countJoin("INNER", true, null, false),
                countJoin("INNER", false, true, false))) {
            assertThat(other.readiness()).isEqualTo(ValidationEvaluation.Readiness.NOT_CHECKED);
            assertThat(other.findings()).allMatch(finding ->
                    finding.code().equals(ValidationError.FULL_BINDING_UNVERIFIED.code()));
        }
    }

    @Test void orderedLeftCountNeedsNoDimensionButAnInnerCountCannotLoseItsLookup() {
        var left = countJoin("LEFT", true, true, false, false);
        assertThat(left.readiness()).isEqualTo(ValidationEvaluation.Readiness.AVAILABLE);
        assertThat(left.inputs().getFirst().readCandidate()).isEqualTo("ORDERED_SCAN");
    }

    private static ValidationEvaluation.Mapping countJoin(String kind, boolean current, Boolean present, boolean batch) {
        return countJoin(kind, current, present, batch, true);
    }

    private static ValidationEvaluation.Mapping countJoin(String kind, boolean current, Boolean present, boolean batch,
            boolean nativeSource) {
        var declaration = inputs("""
                transforms: [{id: assembled, from: {o: input.orders, i: input.items}, type: join, engine: builtin,
                              sql: 'SELECT o.id FROM o %s JOIN i ON o.id = i.order_id'}]
                serve: {from: assembled, sync: [{id: out, source: target%s}]}
                """.formatted(kind, nativeSource ? "" : ", rename: {replace: {from: items, to: orders}}"), false);
        var choice = choice("orders");
        var selected = ValidationSelectedDeclarations.preflight(declaration, List.of(choice));
        var draft = selected.operatorMappings().getFirst();
        var output = selected.mapping(draft.mappingId());
        var step = ValidationSelectedDeclarations.singleOperator(output).orElseThrow();
        var tables = ValidationSelectedDeclarations.physicalAliases(output, step, selected.artifacts()).orElseThrow();
        var scope = org.mockito.Mockito.mock(NativeValidationMetadata.Scope.class);
        org.mockito.Mockito.when(scope.declarations()).thenReturn(selected);
        org.mockito.Mockito.when(scope.method()).thenReturn(ValidationMethod.COUNT);
        org.mockito.Mockito.when(scope.writesEnabled()).thenReturn(true);
        var observed = new HashMap<String, ValidationJoinPreflight.Model>();
        var fields = List.of("id", "order_id").stream().map(name -> new io.tapstate.spi.store.SourceField(name,
                "BIGINT", io.tapstate.core.common.TapstateType.INT64)).toList();
        tables.forEach((alias, table) -> {
            var model = new io.tapstate.spi.store.SourceTable(table.table(), fields, List.of("id"), List.of());
            observed.put(alias, new ValidationJoinPreflight.Model(model, "version", "codec", "a".repeat(64), current));
        });
        var evidence = ValidationJoinPreflight.inspect(step, draft, tables, observed,
                plan -> org.mockito.Mockito.when(scope.join(draft.mappingId())).thenReturn(plan));
        org.mockito.Mockito.when(scope.relations(draft.mappingId())).thenReturn(evidence);
        var fact = new io.tapstate.adapters.pdk.PdkValidationReads.Metadata(observed.get("o").table(),
                new io.tapstate.adapters.pdk.PdkValidationReads.Binding("version", "codec"));
        org.mockito.Mockito.when(scope.operatorModel(draft.source())).thenReturn(
                new NativeValidationMetadata.Side(fact, null, "a".repeat(64)));
        var primary = new ValidationEvaluation.Index(List.of("id"), true);
        var dependency = new ValidationEvaluation.Input("DEPENDENCY", "input", "source_db", "source_schema", "items",
                "a".repeat(64), present, true, true, batch, false, true, List.of(), null);
        var source = new ValidationEvaluation.Input("SOURCE", "input", "source_db", "source_schema", "orders",
                "a".repeat(64), true, nativeSource, true, true, true, true, List.of(primary), "ORDERED_SCAN");
        var target = new ValidationEvaluation.Input("TARGET", "target", "target_db", null, "orders",
                (nativeSource ? "b" : "a").repeat(64), true, true, true, true, true, true, List.of(), "NATIVE_COUNT");
        org.mockito.Mockito.when(scope.inputs(draft.mappingId())).thenReturn(List.of(source, dependency, target));
        var reader = org.mockito.Mockito.mock(NativeValidationMetadata.class);
        var deadline = java.time.Instant.now().plusSeconds(5);
        org.mockito.Mockito.when(reader.inspect(declaration.selection(), List.of(choice), ValidationMethod.COUNT,
                Map.of(), deadline, true)).thenReturn(scope);
        var selection = new ValidationEvaluation.Choice(draft.mappingId(), "out", "input", "orders");
        var request = new ValidationEvaluation.Request(declaration.selection(), List.of(selection), ValidationMethod.COUNT,
                Map.of(), null, deadline);
        try (var evaluated = new NativeValidationEvaluation(reader).evaluate(request)) {
            if (!nativeSource) {
                var binding = evaluated.comparison().orElseThrow().mappings().getFirst().operator();
                assertThat(binding.relations()).isEmpty();
                if (kind.equals("LEFT")) {
                    assertThat(ValidationDirectMappings.declare(selected.artifacts(),
                            evaluated.comparison().orElseThrow().mappings(), ignored -> selected.mapping(draft.mappingId())))
                            .singleElement().satisfies(direct ->
                                    assertThat(direct.mapping().operator().relations()).isEmpty());
                }
                verifyOrderedRootCount(selected, evaluated.comparison().orElseThrow(), scope.join(draft.mappingId()));
                var inner = Step.inline(step.id(), step.from(), new TransformBody.Join(JoinEngine.BUILTIN,
                        "SELECT o.id FROM o INNER JOIN i ON o.id = i.order_id"), null);
                var plans = new ArrayList<io.tapstate.core.sql.JoinPlan>();
                ValidationJoinPreflight.inspect(inner, draft, tables, observed, plans::add);
                var innerPlan = plans.getFirst();
                assertThatThrownBy(() -> ValidationJoinProgram.forCount(innerPlan, binding))
                        .isInstanceOfSatisfying(TapstateException.class, failure ->
                                assertThat(failure.args()).containsEntry("field", "join.relations"));
            }
            return evaluated.view().mappings().getFirst();
        }
    }

    @Test void nestedPreviousRowReferencesRefuseOnlyMethodsThatNeedTheValue() {
        var expressions = Map.of("before.status == 'open' && after.id > 0", "status",
                "before.a == before.b", "a", "!before.flag", "flag", "has(before.oldId)", "oldId",
                "after.id > 0 || before.oldId == 1", "oldId", "size(before) > 0", "before");
        for (var method : ValidationMethod.values()) {
            for (var expr : expressions.entrySet()) {
                var response = preflightRule("type: filter, expr: \"" + expr.getKey() + "\"", method, true);
                assertThat(response.readiness()).isEqualTo(ValidationEvaluation.Readiness.UNAVAILABLE);
                assertThat(response.findings()).containsExactly(new ValidationEvaluation.Finding(
                        ValidationError.FULL_HISTORY_INPUT_UNAVAILABLE.code(), Map.of("node", "projected", "field", expr.getValue())));
            }
            var key = preflightRule("type: map, fields: {id: '=before.id + 1'}", method, true);
            assertThat(key.findings()).containsExactly(new ValidationEvaluation.Finding(
                    ValidationError.FULL_HISTORY_INPUT_UNAVAILABLE.code(), Map.of("node", "projected", "field", "id")));
            var nonKey = preflightRule("type: map, fields: {amount: '=before.qty + 1'}", method, true);
            if (method == ValidationMethod.FULL_COLUMN) {
                assertThat(nonKey.findings()).containsExactly(new ValidationEvaluation.Finding(
                        ValidationError.FULL_HISTORY_INPUT_UNAVAILABLE.code(), Map.of("node", "projected", "field", "qty")));
            } else assertThat(nonKey.readiness()).isEqualTo(ValidationEvaluation.Readiness.AVAILABLE);
        }
    }

    @Test void previousRowDiagnosticsKeepTheAffectedDestinationInAMixedMap() {
        var rule = "type: map, fields: {amount: '=before.qty + 1', id: '=before.originalId + 1'}";
        for (var method : ValidationMethod.values()) {
            var response = preflightRule(rule, method, true);
            assertThat(response.readiness()).isEqualTo(ValidationEvaluation.Readiness.UNAVAILABLE);
            assertThat(response.findings()).singleElement().satisfies(finding -> {
                assertThat(finding.code()).isEqualTo(ValidationError.FULL_HISTORY_INPUT_UNAVAILABLE.code());
                if (method != ValidationMethod.FULL_COLUMN) assertThat(finding.params()).containsEntry("field", "originalId");
            });
        }
    }

    @Test void previousRowRequirementsAreBoundToTheActualExpressionAndWriteKey() {
        for (var expression : List.of("before.price >= 10", "10 < before.price", "after.name == 'before.price'", "after.before == 10",
                "after.items.exists(before, before.price > 0)")) {
            var selected = ValidationSelectedDeclarations.preflight(inputs("""
                    transforms: [{id: eligible, from: input.orders, type: filter, expr: "%s"}]
                    serve: {from: eligible, sync: [{id: out, source: target}]}
                    """.formatted(expression), false), List.of(choice("orders")));
            var history = ValidationHistoryInput.inspect(selected.mapping("mapping_orders"));
            if (expression.startsWith("after.")) assertThat(history).isNull();
            else assertThat(history).isEqualTo(new ValidationHistoryInput("eligible", "price", null));
        }
        var selected = ValidationSelectedDeclarations.preflight(inputs("""
                transforms: [{id: priced, from: input.orders, type: map, fields: {id: '=before.oldId'}}]
                serve: {from: priced, sync: [{id: out, source: target, match_fields: [id]}]}
                """, false), List.of(choice("orders")));
        var scope = org.mockito.Mockito.mock(NativeValidationMetadata.Scope.class);
        org.mockito.Mockito.when(scope.declarations()).thenReturn(selected);
        var history = ValidationHistoryInput.inspect(selected.mapping("mapping_orders"));
        for (var method : io.tapstate.core.validation.ValidationMethod.values()) {
            org.mockito.Mockito.when(scope.method()).thenReturn(method);
            assertThat(history.required(scope, selected.operatorMappings().getFirst(), null)).isTrue();
        }
    }

    @Test void confirmedWriteKeyLossAndUnsupportedScriptInputsAreNotIncompleteDiscovery() {
        var drop = "type: map, fields: {id: false}";
        var script = "type: js, script: 'function process(r){r.after.stamp=Date.now();return r;}'";
        for (var method : List.of(ValidationMethod.COUNT, ValidationMethod.UNIQUE_KEY, ValidationMethod.FULL_COLUMN)) {
            var lost = preflightRule(drop, method, true);
            assertThat(lost.readiness()).isEqualTo(ValidationEvaluation.Readiness.UNAVAILABLE);
            assertThat(lost.findings()).containsExactly(new ValidationEvaluation.Finding(
                    ValidationError.FULL_OUTPUT_IDENTITY_UNAVAILABLE.code(), Map.of("node", "projected", "field", "id")));
            assertThat(preflightRule(drop, method, false).readiness()).isEqualTo(ValidationEvaluation.Readiness.NOT_CHECKED);
            assertThat(preflightRule("type: map, fields: {amount: false}", method, true).readiness())
                    .isEqualTo(ValidationEvaluation.Readiness.AVAILABLE);
            var clock = preflightRule(script, method, true);
            assertThat(clock.readiness()).isEqualTo(ValidationEvaluation.Readiness.UNAVAILABLE);
            assertThat(clock.findings()).containsExactly(new ValidationEvaluation.Finding(
                    ValidationError.FULL_REPLAY_UNAVAILABLE.code(), Map.of("node", "projected")));
            var initializer = "type: js, script: 'const start = Date.now(); function process(r){return r;}'";
            var initialized = preflightRule(initializer, method, true);
            assertThat(initialized.readiness()).isEqualTo(ValidationEvaluation.Readiness.UNAVAILABLE);
            assertThat(initialized.findings()).isEqualTo(clock.findings());
            assertThat(clock.replayRules()).extracting(ValidationEvaluation.ReplayRule::node).containsExactly("projected");
        }
    }

    @Test void explicitWriteKeyEvidenceDoesNotReplacePhysicalCandidatesOrSurviveIndexWithdrawal() {
        var map = "type: map, fields: {label: fixed}";
        for (var method : List.of(ValidationMethod.UNIQUE_KEY, ValidationMethod.FULL_COLUMN)) {
            var known = preflightRule(map, method, true);
            assertThat(known.target().pipelineWriteKeyUnknown()).isFalse();
            assertThat(known.target().candidates()).containsExactly(
                    new ValidationEvaluation.Candidate("PIPELINE_WRITE", List.of("id"), List.of()),
                    new ValidationEvaluation.Candidate("PRIMARY_KEY", List.of("id"), List.of()));
            assertThat(known.source().candidates()).extracting(ValidationEvaluation.Candidate::origin)
                    .containsExactly("PRIMARY_KEY");
            var withdrawn = preflightRule(map, method, false);
            assertThat(withdrawn.target().pipelineWriteKeyUnknown()).isTrue();
            assertThat(withdrawn.target().candidates()).isEmpty();
            var implicit = preflightRule(map, method, true, "");
            assertThat(implicit.target().pipelineWriteKeyUnknown()).isTrue();
            assertThat(implicit.target().candidates()).extracting(ValidationEvaluation.Candidate::origin)
                    .containsExactly("PRIMARY_KEY");
        }
    }

    @Test void operatorKeyPriorityIsIndependentOfIndexDiscoveryOrder() {
        var primary = new ValidationEvaluation.Index(List.of("id"), true);
        var single = new ValidationEvaluation.Index(List.of("amount"), false);
        var compound = new ValidationEvaluation.Index(List.of("amount", "id"), false);
        var physical = List.of(
                new ValidationEvaluation.Candidate("PRIMARY_KEY", primary.fields(), List.of()),
                new ValidationEvaluation.Candidate("UNIQUE_INDEX", single.fields(), List.of("INDEX_COVERAGE_REQUIRED")),
                new ValidationEvaluation.Candidate("UNIQUE_INDEX", compound.fields(), List.of("INDEX_COVERAGE_REQUIRED")));
        var target = new ArrayList<>(physical);
        target.addFirst(new ValidationEvaluation.Candidate("PIPELINE_WRITE", primary.fields(), List.of()));
        for (var method : List.of(ValidationMethod.UNIQUE_KEY, ValidationMethod.FULL_COLUMN)) {
            for (var indexes : List.of(List.of(compound, single, primary), List.of(primary, single, compound))) {
                var mapping = preflightRule("type: map, fields: {label: fixed}", method, ", match_fields: [id]", indexes, indexes);
                assertThat(mapping.readiness()).isEqualTo(ValidationEvaluation.Readiness.AVAILABLE);
                assertThat(mapping.source().candidates()).containsExactlyElementsOf(physical);
                assertThat(mapping.target().candidates()).containsExactlyElementsOf(target);
                assertThat(mapping.inputs()).allSatisfy(input -> assertThat(input.declaredKeys()).isEqualTo(indexes));
            }
        }
    }

    private static ValidationEvaluation.Mapping preflightRule(String rule, ValidationMethod method, boolean currentIndex) {
        return preflightRule(rule, method, currentIndex, ", match_fields: [id]");
    }

    private static ValidationEvaluation.Mapping preflightRule(String rule, ValidationMethod method, boolean currentIndex, String match) {
        var keys = List.of(new ValidationEvaluation.Index(List.of("id"), true));
        return preflightRule(rule, method, match, keys, currentIndex ? keys : List.of());
    }

    private static ValidationEvaluation.Mapping preflightRule(String rule, ValidationMethod method, String match,
            List<ValidationEvaluation.Index> sourceIndexes, List<ValidationEvaluation.Index> targetIndexes) {
        var declaration = inputs("transforms: [{id: projected, from: input.orders, " + rule
                + "}]\nserve: {from: projected, sync: [{id: out, source: target" + match + "}]}", false);
        var choice = choice("orders");
        var selected = ValidationSelectedDeclarations.preflight(declaration, List.of(choice));
        var draft = selected.operatorMappings().getFirst();
        var scope = org.mockito.Mockito.mock(NativeValidationMetadata.Scope.class);
        org.mockito.Mockito.when(scope.declarations()).thenReturn(selected);
        org.mockito.Mockito.when(scope.method()).thenReturn(method);
        org.mockito.Mockito.when(scope.writesEnabled()).thenReturn(true);
        var source = new ValidationEvaluation.Input("SOURCE", "input", "source_db", "source_schema", "orders",
                "a".repeat(64), true, true, false, false, true, true, sourceIndexes, "ORDERED_SCAN");
        var target = new ValidationEvaluation.Input("TARGET", "target", "target_db", null, "orders",
                "b".repeat(64), true, true, false, false, true, true, targetIndexes, "ORDERED_SCAN");
        org.mockito.Mockito.when(scope.inputs(draft.mappingId())).thenReturn(List.of(source, target));
        var fields = List.of("id", "amount").stream().map(name -> new io.tapstate.spi.store.SourceField(name,
                "BIGINT", io.tapstate.core.common.TapstateType.INT64)).toList();
        var model = new io.tapstate.spi.store.SourceTable("orders", fields, List.of("id"), List.of());
        var observed = new io.tapstate.adapters.pdk.PdkValidationReads.Metadata(model,
                new io.tapstate.adapters.pdk.PdkValidationReads.Binding("bound", "codec"));
        for (var table : List.of(draft.source(), draft.target())) {
            org.mockito.Mockito.when(scope.operatorModel(table)).thenReturn(new NativeValidationMetadata.Side(observed, null,
                    table.equals(draft.source()) ? source.artifactHash() : target.artifactHash()));
        }
        var facts = org.mockito.Mockito.mock(io.tapstate.spi.store.SchemaStore.TableObservation.class);
        org.mockito.Mockito.when(facts.table()).thenReturn(model);
        org.mockito.Mockito.when(facts.modelVersion()).thenReturn("bound");
        org.mockito.Mockito.when(scope.modelFor(org.mockito.Mockito.any())).thenReturn(Optional.of(facts));
        var reader = org.mockito.Mockito.mock(NativeValidationMetadata.class);
        var deadline = java.time.Instant.now().plusSeconds(5);
        var projection = method == ValidationMethod.UNIQUE_KEY
                ? Map.of(choice.mappingId(), new NativeValidationMetadata.Projection(List.of("id"), List.of("id")))
                : Map.<String,NativeValidationMetadata.Projection>of();
        org.mockito.Mockito.when(reader.inspect(declaration.selection(),List.of(choice),method,projection,deadline,true)).thenReturn(scope);
        var confirmations = method == ValidationMethod.COUNT ? Map.<String, ValidationEvaluation.Confirmation>of()
                : Map.of(choice.mappingId(), new ValidationEvaluation.Confirmation(UUID.randomUUID(), List.of(new ValidationEvaluation.Pair("id", "id"))));
        var selection = new ValidationEvaluation.Choice(choice.mappingId(), "out", "input", "orders");
        var request = new ValidationEvaluation.Request(declaration.selection(), List.of(selection), method, confirmations, null, deadline);
        try (var evaluated = new NativeValidationEvaluation(reader).evaluate(request)) {
            var response = evaluated.view().mappings().getFirst();
            if (response.readiness() != ValidationEvaluation.Readiness.AVAILABLE) {
                assertThat(evaluated.comparison()).isEmpty();
                assertThat(evaluated.view().fingerprint()).isNull();
            }
            return response;
        }
    }

    @Test void aStaticMapRemovingTheDeclaredArrayBlocksOnlyNewUsesOfItsOldName() {
        var array = io.tapstate.core.common.TapstateType.ARRAY;
        for (var method : ValidationMethod.values()) {
            for (var rule : List.of("items: false", "archived: $items")) {
                var denied = arrayPreflight(method, rule, "items", array, false);
                assertThat(denied.readiness()).isEqualTo(ValidationEvaluation.Readiness.UNAVAILABLE);
                assertThat(denied.findings()).singleElement().satisfies(finding -> {
                    assertThat(finding.code()).isEqualTo(ValidationError.FULL_ARRAY_SHAPE_UNAVAILABLE.code());
                    assertThat(finding.params()).isEqualTo(Map.of("node", "expanded", "field", "items"));
                });
                assertThat(arrayPreflight(method, rule, "items", array, false, "amount: false").findings())
                        .isEqualTo(denied.findings());
                assertThat(arrayPreflight(method, rule, "items", array, false, "items: 1").findings())
                        .noneMatch(finding -> finding.code().equals(ValidationError.FULL_ARRAY_SHAPE_UNAVAILABLE.code()));
                assertThat(arrayPreflight(method, rule, "items", array, true).readiness())
                        .isEqualTo(ValidationEvaluation.Readiness.AVAILABLE);
            }
            for (var rule : List.of("amount: false", "items: $items", "archived: $items, items: $other")) {
                assertThat(arrayPreflight(method, rule, "items", array, false).readiness())
                        .isEqualTo(ValidationEvaluation.Readiness.AVAILABLE);
            }
            assertThat(arrayPreflight(method, "archived: $items", "archived", array, false).readiness())
                    .isEqualTo(ValidationEvaluation.Readiness.AVAILABLE);
            for (var type : List.of(io.tapstate.core.common.TapstateType.UNKNOWN, io.tapstate.core.common.TapstateType.STRING)) {
                assertThat(arrayPreflight(method, "items: false", "items", type, false).findings())
                        .noneMatch(finding -> finding.code().equals(ValidationError.FULL_ARRAY_SHAPE_UNAVAILABLE.code()));
            }
        }
    }

    private static ValidationEvaluation.Mapping arrayPreflight(ValidationMethod method, String rule, String path,
            io.tapstate.core.common.TapstateType type, boolean saved) {
        return arrayPreflight(method, rule, path, type, saved, null);
    }

    private static ValidationEvaluation.Mapping arrayPreflight(ValidationMethod method, String rule, String path,
            io.tapstate.core.common.TapstateType type, boolean saved, String earlierRule) {
        var earlier = earlierRule == null ? "" :
                "  - {id: earlier, from: input.orders, type: map, fields: {" + earlierRule + "}}\n";
        var declarations = inputs("""
                transforms:
                %s  - {id: projected, from: %s, type: map, fields: {%s}}
                  - {id: expanded, from: projected, type: unwind, path: %s, include_array_index: seq}
                serve: {from: expanded, sync: [{id: out, source: target, match_fields: [id, seq]}]}
                """.formatted(earlier, earlierRule == null ? "input.orders" : "earlier", rule, path), false);
        return arrayEvaluation(method, declarations, type, saved, List.of("id", "seq"));
    }

    @Test void positionComparisonRequiresAnOrderedArrayModelAndScansTheSource() {
        var declarations = inputs("""
                transforms: [{id: eligible, type: filter, from: input.orders, expr: 'after.items[0] >= 5'}]
                serve: {from: eligible, sync: [{id: out, source: target}]}
                """, false);
        for (var method : ValidationMethod.values()) {
            var ready = arrayEvaluation(method, declarations, io.tapstate.core.common.TapstateType.ARRAY, false, List.of("id"));
            assertThat(ready.readiness()).isEqualTo(ValidationEvaluation.Readiness.AVAILABLE);
            assertThat(ready.inputs().getFirst().readCandidate()).isEqualTo("ORDERED_SCAN");
            if (method == ValidationMethod.COUNT) assertThat(ready.inputs().getLast().readCandidate()).isEqualTo("NATIVE_COUNT");
            for (var other : List.of(io.tapstate.core.common.TapstateType.STRING, io.tapstate.core.common.TapstateType.JSON,
                    io.tapstate.core.common.TapstateType.UNKNOWN)) {
                var notProven = arrayEvaluation(method, declarations, other, false, List.of("id"));
                assertThat(notProven.readiness()).isEqualTo(ValidationEvaluation.Readiness.NOT_CHECKED);
            }
        }
    }

    private static ValidationEvaluation.Mapping arrayEvaluation(ValidationMethod method,
            ValidationTaskStore.DeclarationInputs declarations, io.tapstate.core.common.TapstateType type,
            boolean saved, List<String> keys) {
        var selected = ValidationSelectedDeclarations.preflight(declarations, List.of(choice("orders")));
        var draft = selected.operatorMappings().getFirst();
        var scope = org.mockito.Mockito.mock(NativeValidationMetadata.Scope.class);
        org.mockito.Mockito.when(scope.method()).thenReturn(method);
        org.mockito.Mockito.when(scope.writesEnabled()).thenReturn(true);
        org.mockito.Mockito.when(scope.declarations()).thenReturn(selected);
        var source = new ValidationEvaluation.Input("SOURCE", "input", "source_db", "source_schema", "orders",
                "a".repeat(64), true, true, true, true, true, true,
                List.of(new ValidationEvaluation.Index(List.of("id"), true)), "ORDERED_SCAN");
        var target = new ValidationEvaluation.Input("TARGET", "target", "target_db", null, "orders",
                "b".repeat(64), true, true, true, true, true, true,
                List.of(new ValidationEvaluation.Index(keys, true)), "ORDERED_SCAN");
        org.mockito.Mockito.when(scope.inputs(draft.mappingId())).thenReturn(List.of(source, target));
        for (var input : List.of(source, target)) {
            var table = input == source ? draft.source() : draft.target();
            var fields = new ArrayList<io.tapstate.spi.store.SourceField>();
            for (var name : List.of("id", "amount", "items", "other", "seq")) {
                if (input == source && name.equals("seq")) continue;
                var fieldType = name.equals("items") || name.equals("other") ? type : io.tapstate.core.common.TapstateType.INT64;
                fields.add(fieldType == io.tapstate.core.common.TapstateType.UNKNOWN
                        ? new io.tapstate.spi.store.SourceField(name, "unresolved")
                        : new io.tapstate.spi.store.SourceField(name, fieldType.name(), fieldType));
            }
            var model = new io.tapstate.spi.store.SourceTable("orders", fields, input.declaredKeys().getFirst().fields(), List.of());
            var metadata = new io.tapstate.adapters.pdk.PdkValidationReads.Metadata(model,
                    new io.tapstate.adapters.pdk.PdkValidationReads.Binding("bound", "codec"));
            org.mockito.Mockito.when(scope.operatorModel(table)).thenReturn(new NativeValidationMetadata.Side(metadata, null, input.artifactHash()));
            var observation = org.mockito.Mockito.mock(io.tapstate.spi.store.SchemaStore.TableObservation.class);
            org.mockito.Mockito.when(observation.table()).thenReturn(model);
            org.mockito.Mockito.when(observation.modelVersion()).thenReturn("bound");
            org.mockito.Mockito.when(scope.modelFor(table)).thenReturn(Optional.of(observation));
        }
        var owner = org.mockito.Mockito.mock(NativeValidationMetadata.class);
        org.mockito.Mockito.when(owner.inspect(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.anyList(),
                org.mockito.ArgumentMatchers.eq(method), org.mockito.ArgumentMatchers.anyMap(),
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.eq(true))).thenReturn(scope);
        var id = UUID.randomUUID();
        var confirmations = method == ValidationMethod.COUNT ? Map.<String, ValidationEvaluation.Confirmation>of()
                : Map.of(draft.mappingId(), new ValidationEvaluation.Confirmation(id,
                        keys.stream().map(name -> new ValidationEvaluation.Pair(name, name)).toList()));
        var previous = saved ? ValidationOperatorCompiler.compile(scope, method == ValidationMethod.COUNT ? Map.of()
                : Map.of(draft.mappingId(), new ValidationTaskCompiler.Confirmation(id,
                        keys.stream().map(name -> new ValidationTaskCompiler.Pair(name, name)).toList())),
                null, List.of(draft.mappingId())).comparison() : null;
        var choices = List.of(new ValidationEvaluation.Choice(draft.mappingId(), "out", "input", "orders"));
        try (var result = new NativeValidationEvaluation(owner).evaluate(new ValidationEvaluation.Request(declarations.selection(),
                choices, method, confirmations, previous, java.time.Instant.now().plusSeconds(10), true, saved ? method : null))) {
            var mapping = result.view().mappings().getFirst();
            assertThat(result.comparison().isPresent()).isEqualTo(mapping.readiness() == ValidationEvaluation.Readiness.AVAILABLE);
            assertThat(result.view().fingerprint() == null).isEqualTo(result.comparison().isEmpty());
            return mapping;
        }
    }

    @Test void originalIntegerRangesRequireNonNullEvidenceAndPreserveSavedScans() {
        var scope = org.mockito.Mockito.mock(NativeValidationMetadata.Scope.class);
        org.mockito.Mockito.when(scope.method()).thenReturn(io.tapstate.core.validation.ValidationMethod.COUNT);
        var id = new io.tapstate.spi.store.SourceField("id", "BIGINT", io.tapstate.core.common.TapstateType.INT64);
        var amount = new io.tapstate.spi.store.SourceField("amount", "BIGINT", io.tapstate.core.common.TapstateType.INT64);
        var model = new io.tapstate.spi.store.SourceTable("orders", List.of(id, amount), List.of("id"), List.of());
        var metadata = new io.tapstate.adapters.pdk.PdkValidationReads.Metadata(model,
                new io.tapstate.adapters.pdk.PdkValidationReads.Binding("bound", "codec"));
        var index = new io.tapstate.runtime.probe.ValidationEvaluation.Index(List.of("id"), true);
        var target = new io.tapstate.runtime.probe.ValidationEvaluation.Input("TARGET", "target", "target_db", null,
                "orders", "b".repeat(64), true, true, false, false, false, false, List.of(), "NATIVE_COUNT");
        for (String expression : List.of("after.id >= 10", "after.amount >= 10", "after.id == 10", "after.id >= 10.5",
                "after.id >= 10 && after.id < 20")) {
            var selected = ValidationSelectedDeclarations.preflight(inputs("""
                    transforms: [{id: eligible, from: input.orders, type: filter, expr: '%s'}]
                    serve: {from: eligible, sync: [{id: out, source: target}]}
                    """.formatted(expression), false), List.of(choice("orders")));
            var draft = selected.operatorMappings().getFirst();
            org.mockito.Mockito.when(scope.declarations()).thenReturn(selected);
            org.mockito.Mockito.when(scope.operatorModel(draft.source())).thenReturn(new NativeValidationMetadata.Side(metadata, null, "a".repeat(64)));
            var order = List.of(draft.mappingId());
            io.tapstate.core.validation.ValidationTaskSpec oldScan = null;
            for (boolean capable : List.of(false, true)) {
                var source = new io.tapstate.runtime.probe.ValidationEvaluation.Input("SOURCE", "input", "source_db",
                        "source_schema", "orders", "a".repeat(64), true, capable, false, false, true, true,
                        List.of(index), "ORDERED_SCAN");
                org.mockito.Mockito.when(scope.inputs(draft.mappingId())).thenReturn(List.of(source, target));
                var spec = ValidationOperatorCompiler.compile(scope, Map.of(), null, order).comparison();
                var path = spec.mappings().getFirst().operator();
                if (capable && expression.equals("after.id >= 10")) {
                    assertThat(path.source().strategy().name()).isEqualTo("NATIVE_COUNT");
                    assertThat(path.rules().getFirst().version()).isEqualTo("integer-range-v1");
                    verifySavedCountArtifacts(selected, spec);
                    assertThat(ValidationOperatorCompiler.compile(scope, Map.of(), spec, order).comparison()).isEqualTo(spec);
                } else assertThat(path.source().strategy().name()).isEqualTo("ORDERED_SCAN");
                if (!capable) oldScan = spec;
                else assertThat(ValidationOperatorCompiler.compile(scope, Map.of(), oldScan, order).comparison()).isEqualTo(oldScan);
            }
        }
    }

    @Test void directCountCanPinAnOrderedSourceWithoutChangingTheNativeTarget() {
        var selected=ValidationSelectedDeclarations.preflight(inputs("serve: { from: input.orders, sync: [{ id: out, source: target }] }",false),
                List.of(choice("orders")));
        var draft=selected.mappings().getFirst().mapping();
        var scope=org.mockito.Mockito.mock(NativeValidationMetadata.Scope.class);
        org.mockito.Mockito.when(scope.declarations()).thenReturn(selected);
        org.mockito.Mockito.when(scope.method()).thenReturn(io.tapstate.core.validation.ValidationMethod.COUNT);
        var field=new io.tapstate.spi.store.SourceField("id","BIGINT",io.tapstate.core.common.TapstateType.INT64,null);
        var model=new io.tapstate.spi.store.SourceTable("orders",List.of(field),List.of("id"),List.of());
        var metadata=new io.tapstate.adapters.pdk.PdkValidationReads.Metadata(model,new io.tapstate.adapters.pdk.PdkValidationReads.Binding("bound","codec"));
        org.mockito.Mockito.when(scope.operatorModel(draft.source())).thenReturn(new NativeValidationMetadata.Side(metadata,null,"a".repeat(64)));
        var index=new io.tapstate.runtime.probe.ValidationEvaluation.Index(List.of("id"),true);
        var target=new io.tapstate.runtime.probe.ValidationEvaluation.Input("TARGET","target","target_db",null,"orders",
                "b".repeat(64),true,true,false,false,false,false,List.of(),"NATIVE_COUNT");
        for (boolean current : List.of(true,false)) {
            var source=new io.tapstate.runtime.probe.ValidationEvaluation.Input("SOURCE","input","source_db","source_schema","orders",
                    "a".repeat(64),true,false,false,false,true,true,current?List.of(index):List.of(),"ORDERED_SCAN");
            org.mockito.Mockito.when(scope.inputs(draft.mappingId())).thenReturn(List.of(source,target));
            var compiled=ValidationOperatorCompiler.compile(scope,Map.of(),null,List.of(draft.mappingId()));
            if (!current) { assertThat(compiled).isNull(); continue; }
            var op=compiled.comparison().mappings().getFirst().operator();
            assertThat(op.source().strategy().name()).isEqualTo("ORDERED_SCAN");
            assertThat(op.target().strategy().name()).isEqualTo("NATIVE_COUNT");
            assertThat(op.source().physicalKey().getFirst().path()).containsExactly("id");
        }
    }

    @Test void directCountCanBindABatchOnlyTargetButCannotRecoverAnAbsentReader() {
        var selected = ValidationSelectedDeclarations.preflight(inputs(
                "serve: {from: input.orders, sync: [{id: out, source: target}]}", false), List.of(choice("orders")));
        var draft = selected.mappings().getFirst().mapping();
        var scope = org.mockito.Mockito.mock(NativeValidationMetadata.Scope.class);
        org.mockito.Mockito.when(scope.declarations()).thenReturn(selected);
        org.mockito.Mockito.when(scope.method()).thenReturn(io.tapstate.core.validation.ValidationMethod.COUNT);
        var source = new io.tapstate.runtime.probe.ValidationEvaluation.Input("SOURCE", "input", "source_db",
                "source_schema", "orders", "a".repeat(64), true, true, false, false, false, false, List.of(), "NATIVE_COUNT");
        var order = List.of(draft.mappingId());
        for (boolean batch : List.of(true, false)) {
            var target = new io.tapstate.runtime.probe.ValidationEvaluation.Input("TARGET", "target", "target_db",
                    null, "orders", "b".repeat(64), true, false, false, batch, false, false, List.of(), batch ? "BATCH_SCAN" : null);
            org.mockito.Mockito.when(scope.inputs(draft.mappingId())).thenReturn(List.of(source, target));
            var plan = ValidationOperatorCompiler.compile(scope, Map.of(), null, order);
            if (!batch) {
                assertThat(plan).isNull();
                continue;
            }
            var binding = plan.comparison().mappings().getFirst().operator();
            assertThat(binding.source().strategy().name()).isEqualTo("NATIVE_COUNT");
            assertThat(binding.target().strategy().name()).isEqualTo("BATCH_SCAN");
            assertThat(binding.target().physicalKey()).isEmpty();
            assertThat(ValidationOperatorCompiler.compile(scope, Map.of(), plan.comparison(), order)).isEqualTo(plan);
        }
    }

    @Test void unboundOrderedCountAndItsSiblingDoNotRequestWriteAccessOrKeyConfirmation() {
        var original = inputs("""
                transforms: [{id: priced, type: map, from: input.items, fields: {price: $amount}}]
                serve: {from: [input.orders, priced], sync: [{id: out, source: target}]}
                """, false);
        var choices = List.of(choice("orders"), choice("items"));
        var selected = ValidationSelectedDeclarations.preflight(original, choices);
        var scope = org.mockito.Mockito.mock(NativeValidationMetadata.Scope.class);
        org.mockito.Mockito.when(scope.declarations()).thenReturn(selected);
        org.mockito.Mockito.when(scope.method()).thenReturn(ValidationMethod.COUNT);
        org.mockito.Mockito.when(scope.writesEnabled()).thenReturn(true);
        var id = choices.getFirst().mappingId();
        var source = new NativeValidationMetadata.Side(null, null, "a".repeat(64),
                new PdkValidationCounts.Capabilities(null, false, true));
        var target = new NativeValidationMetadata.Side(null, PdkValidationCounts.Operation.PARTITION_FILTER, "b".repeat(64));
        org.mockito.Mockito.when(scope.mappings()).thenReturn(List.of(new NativeValidationMetadata.Mapping(id, source, target)));
        org.mockito.Mockito.when(scope.inputs(id)).thenReturn(List.of(
                new ValidationEvaluation.Input("SOURCE", "input", "source_db", "source_schema", "orders",
                        "a".repeat(64), true, false, false, false, true, false, List.of(), "ORDERED_SCAN"),
                new ValidationEvaluation.Input("TARGET", "target", "target_db", null, "orders",
                        "b".repeat(64), true, true, false, false, false, false, List.of(), "NATIVE_COUNT")));
        var reader = org.mockito.Mockito.mock(NativeValidationMetadata.class);
        var clock = java.time.Clock.fixed(java.time.Instant.EPOCH, java.time.ZoneOffset.UTC);
        org.mockito.Mockito.when(reader.inspect(original.selection(), choices, ValidationMethod.COUNT, Map.of(),
                clock.instant().plusSeconds(45), true)).thenReturn(scope);
        var tasks = org.mockito.Mockito.mock(ValidationTaskStore.class);
        var service = new ValidationConfigurationService("cluster", tasks, new NativeValidationEvaluation(reader),
                new ValidationScheduleCalculator(), new AuditGate(event -> {}, clock), clock);
        var request = new ValidationConfigurationService.Input("flow", "task", UUID.randomUUID().toString(), "0",
                "COUNT", choices.stream().map(c -> new ValidationConfigurationService.Choice(
                        c.mappingId(), c.outputId(), c.sourceId(), c.table())).toList(), Map.of());
        var refused = service.save("operator", new ValidationConfigurationService.Save(request, "a".repeat(64),
                UUID.randomUUID().toString(), 10, null, false));
        assertThat(refused.outcome()).isEqualTo("PRECHECK_REQUIRED");
        org.mockito.Mockito.verify(tasks, org.mockito.Mockito.never()).createFresh(org.mockito.ArgumentMatchers.any());
        try (var result = service.evaluate(request)) {
            assertThat(result.view().fingerprint()).isNull();
            var mappings = result.view().mappings();
            assertThat(mappings).extracting(ValidationConfigurationService.Mapping::readiness).containsExactly("NOT_CHECKED", "NOT_CHECKED");
            for (var mapping : mappings)
                assertThat(mapping.findings()).extracting(ValidationConfigurationService.Finding::code)
                        .containsExactly(ValidationError.FULL_BINDING_UNVERIFIED.code());
            assertThat(refused.finding()).isEqualTo(mappings.getFirst().findings().getFirst());
        }
    }

    @Test void countPreflightDistinguishesARetainedBatchPlanFromIncompatibleWritersAndMissingReads() {
        var selected = ValidationSelectedDeclarations.preflight(inputs(
                "serve: {from: input.orders, sync: [{id: out, source: target}]}", false), List.of(choice("orders")));
        var draft = selected.mappings().getFirst().mapping();
        var source = new ValidationEvaluation.Input("SOURCE", "input", "source_db", "source_schema", "orders",
                "a".repeat(64), true, true, false, false, false, false, List.of(), "NATIVE_COUNT");
        for (boolean allowed : List.of(false, true)) {
            for (boolean batch : List.of(true, false)) {
                var target = new ValidationEvaluation.Input("TARGET", "target", "target_db", null, "orders",
                        "b".repeat(64), true, false, false, batch, false, false, List.of(), batch ? "BATCH_SCAN" : null);
                var scope = org.mockito.Mockito.mock(NativeValidationMetadata.Scope.class);
                org.mockito.Mockito.when(scope.declarations()).thenReturn(selected);
                org.mockito.Mockito.when(scope.method()).thenReturn(ValidationMethod.COUNT);
                org.mockito.Mockito.when(scope.writesEnabled()).thenReturn(allowed);
                org.mockito.Mockito.when(scope.inputs(draft.mappingId())).thenReturn(List.of(source, target));
                org.mockito.Mockito.when(scope.mappings()).thenReturn(List.of(new NativeValidationMetadata.Mapping(draft.mappingId(),
                        new NativeValidationMetadata.Side(null, PdkValidationCounts.Operation.PARTITION_FILTER, "a".repeat(64)),
                        new NativeValidationMetadata.Side(null, null, "b".repeat(64),
                                new PdkValidationCounts.Capabilities(null, batch, false)))));
                var reader = org.mockito.Mockito.mock(NativeValidationMetadata.class);
                var c = choice("orders");
                var deadline = java.time.Instant.now().plusSeconds(5);
                org.mockito.Mockito.when(reader.inspect(selected.original().selection(), List.of(c), ValidationMethod.COUNT,
                        Map.of(), deadline, true)).thenReturn(scope);
                var request = new ValidationEvaluation.Request(selected.original().selection(),
                        List.of(new ValidationEvaluation.Choice(c.mappingId(), c.outputId(), c.sourceId(), c.table())),
                        ValidationMethod.COUNT, Map.of(), null, deadline);
                try (var evaluation = new NativeValidationEvaluation(reader).evaluate(request)) {
                    var mapping = evaluation.view().mappings().getFirst();
                    if (allowed && batch) {
                        assertThat(mapping.inputs()).extracting(ValidationEvaluation.Input::readCandidate)
                                .containsExactly("NATIVE_COUNT", "BATCH_SCAN");
                        assertThat(evaluation.view().fingerprint()).isNotBlank();
                        verifySavedCountArtifacts(selected, evaluation.comparison().orElseThrow());
                    } else {
                        assertThat(evaluation.comparison()).isEmpty();
                        assertThat(evaluation.view().fingerprint()).isNull();
                        assertThat(mapping.readiness()).isEqualTo(batch ? ValidationEvaluation.Readiness.WRITE_DISABLED
                                : ValidationEvaluation.Readiness.UNAVAILABLE);
                        assertThat(mapping.findings()).extracting(ValidationEvaluation.Finding::code)
                                .contains(batch ? ValidationError.FULL_WRITE_DISABLED.code() : ValidationError.FULL_EXACT_COUNT_UNAVAILABLE.code());
                    }
                }
            }
        }
    }

    @Test void unionCountDrainsBothBranchesAndKeepsTheOriginalReadFailure() {
        var selected = ValidationSelectedDeclarations.preflight(inputs("""
                transforms: [{id: merged, type: union, from: [input.orders, input.items]}]
                serve: {from: merged, sync: [{id: out, source: target, write_mode: upsert, rename: {map: {items: orders}}}]}
                """, false), List.of(choice("orders")));
        var id = selected.operatorMappings().getFirst().mappingId();
        var scope = Mockito.mock(NativeValidationMetadata.Scope.class);
        Mockito.when(scope.method()).thenReturn(ValidationMethod.COUNT);
        Mockito.when(scope.declarations()).thenReturn(selected);
        var hash = "a".repeat(64);
        var indexes = List.of(new ValidationEvaluation.Index(List.of("id"), true));
        Mockito.when(scope.operatorModel(any())).thenAnswer(call -> {
            ValidationTaskSpec.Table table = call.getArgument(0);
            var field = new io.tapstate.spi.store.SourceField("id", "BIGINT", io.tapstate.core.common.TapstateType.INT64);
            var model = new io.tapstate.spi.store.SourceTable(table.table(), List.of(field), List.of("id"), List.of());
            return new NativeValidationMetadata.Side(new PdkValidationReads.Metadata(model,
                    new PdkValidationReads.Binding("current", "codec")), null, hash);
        });
        Mockito.when(scope.inputs(id)).thenReturn(List.of(
                new ValidationEvaluation.Input("SOURCE", "input", "source_db", "source_schema", "orders",
                        hash, true, true, false, false, true, true, indexes, "ORDERED_SCAN"),
                new ValidationEvaluation.Input("DEPENDENCY", "input", "source_db", "source_schema", "items",
                        hash, true, true, false, false, true, true, indexes, "LOOKUP"),
                new ValidationEvaluation.Input("TARGET", "target", "target_db", null, "orders",
                        hash, true, true, false, false, true, true, indexes, "NATIVE_COUNT")));
        var comparison = ValidationOperatorCompiler.compile(scope, Map.of(), null, List.of(id)).comparison();
        for (String fault : List.of("receipt", "close", "fatal", "opening")) {
            var artifact = Mockito.mock(ConnectorRef.class);
            var plan = countPlan(selected, comparison, null, artifact);
            var first = Mockito.mock(ValidationReadHandle.class);
            var second = Mockito.mock(ValidationReadHandle.class);
            var primary = new TapstateException(ValidationError.READ_FAILED, Map.of("table", "orders"), null);
            Throwable cleanup = fault.equals("fatal") ? new AssertionError("branch cleanup")
                    : new IllegalStateException("branch cleanup");
            Mockito.when(first.next()).thenThrow(primary);
            try (var reads = Mockito.mockStatic(PdkValidationReads.class)) {
                for (var cursor : List.of(first, second)) {
                    if (!fault.equals("receipt")) Mockito.doThrow(cleanup).doNothing().when(cursor).close();
                    Mockito.when(cursor.workersExited()).thenReturn(CompletableFuture.completedFuture(null));
                    Mockito.when(cursor.rowsReleased()).thenReturn(CompletableFuture.completedFuture(null));
                    reads.when(() -> PdkValidationReads.cleanupCompleted(cursor)).thenReturn(fault.equals("receipt")
                            ? CompletableFuture.failedFuture(cleanup) : CompletableFuture.completedFuture(null));
                }
                var scans = reads.<ValidationReadHandle>when(() -> PdkValidationReads.scan(any(), eq(artifact), anyString(),
                        anyString(), any(), anyList(), eq(false), any(), any(), any(), anyInt(), any(), anyInt(), eq(true)));
                if (fault.equals("opening")) scans.thenReturn(first).thenThrow(primary);
                else scans.thenReturn(first, second);
                var error = catchThrowable(() -> plan.counts().getFirst().source().read(() -> {}));
                boolean fatal = fault.equals("fatal");
                assertThat(error).isSameAs(fatal ? cleanup : primary);
                assertThat(error.getSuppressed()).contains(fatal ? primary : cleanup);
                for (var cursor : fault.equals("opening") ? List.of(first) : List.of(first, second)) {
                    Mockito.verify(cursor).close();
                    Mockito.verify(cursor).workersExited();
                    Mockito.verify(cursor).rowsReleased();
                    reads.verify(() -> PdkValidationReads.cleanupCompleted(cursor));
                }
            } finally {
                plan.close();
            }
            assertThat(plan.drained()).isTrue();
        }
    }

    private static void verifyOrderedRootCount(ValidationSelectedDeclarations selected, ValidationTaskSpec comparison,
            io.tapstate.core.sql.JoinPlan join) {
        var artifact = Mockito.mock(ConnectorRef.class);
        var row = Mockito.mock(ValidationRowCursor.Row.class);
        Mockito.when(row.values()).thenReturn(ValidationValues.ownRow(Map.of("id", 7L), ValidationOperatorProgram.ROW));
        var cursor = Mockito.mock(ValidationReadHandle.class);
        Mockito.when(cursor.next()).thenReturn(Optional.of(row)).thenReturn(Optional.empty());
        Mockito.when(cursor.workersExited()).thenReturn(CompletableFuture.completedFuture(null));
        Mockito.when(cursor.rowsReleased()).thenReturn(CompletableFuture.completedFuture(null));
        var plan = countPlan(selected, comparison, join, artifact);
        try (var reads = Mockito.mockStatic(PdkValidationReads.class)) {
            reads.when(() -> PdkValidationReads.scan(any(), eq(artifact), anyString(), eq("orders"), any(), anyList(),
                    eq(false), any(), any(), any(), anyInt(), any())).thenReturn(cursor);
            reads.when(() -> PdkValidationReads.cleanupCompleted(cursor)).thenReturn(CompletableFuture.completedFuture(null));
            var count = plan.counts().getFirst().source().read(() -> {});
            assertThat(count.count()).isOne();
            assertThat(count.read().contractVersion()).isEqualTo("pdk-ordered-count-v1");
            reads.verify(() -> PdkValidationReads.relation(any(), any(), any(), any(), any(), any(), any(),
                    any(), any(), any(), any(), anyInt(), any()), Mockito.never());
            Mockito.verify(cursor, Mockito.times(2)).next();
            Mockito.verify(row).close();
            Mockito.verify(cursor).close();
        } finally {
            plan.close();
        }
        assertThat(plan.drained()).isTrue();
    }

    private static NativeValidationFullJob.Plan countPlan(ValidationSelectedDeclarations selected,
            ValidationTaskSpec comparison, io.tapstate.core.sql.JoinPlan join, ConnectorRef artifact) {
        var saved = savedCount(selected, comparison);
        var mapping = comparison.mappings().getFirst();
        if (join != null) saved.bindJoins(Map.of(mapping.mappingId(), join));
        var reservation = Mockito.mock(NativeValidationOwnerReservations.Reservation.class, Mockito.RETURNS_DEEP_STUBS);
        reservation.declarations = saved;
        Mockito.when(reservation.spec()).thenReturn(new ValidationRunSpec(comparison, ValidationMode.FULL, ValidationMethod.COUNT));
        Mockito.when(reservation.resources().budget().identity().owner().nodeId()).thenReturn("node");
        Mockito.when(reservation.resources().budget().envelope().bytes()).thenReturn(64L * 1024 * 1024);
        // Both fixture resources use the same connector and therefore the same retained artifact.
        Mockito.when(artifact.className()).thenReturn("fixture");
        Mockito.when(artifact.contentHash()).thenReturn(mapping.operator().source().artifactHash());
        return new NativeValidationPdkPlans(ignored -> artifact, java.time.Clock.systemUTC()).prepare(reservation);
    }

    private static ValidationSavedDeclarations savedCount(ValidationSelectedDeclarations selected, ValidationTaskSpec comparison) {
        var task = new ValidationReportAdmission.Task("cluster", "flow", "task", UUID.randomUUID());
        var command = UUID.randomUUID();
        var snapshot = new ValidationTaskStore.Snapshot(task, 1, command, comparison,
                ValidationTaskStore.Settings.defaults(ValidationMethod.COUNT, 0), 1, command, false,
                new ValidationTaskStore.Mode(1, null), new ValidationTaskStore.Mode(1, null));
        return ValidationSavedDeclarations.inspect(new ValidationTaskStore.Inputs(snapshot,
                selected.original().configurationRevision(), selected.original().canonicalResources()), "target");
    }

    private static void verifySavedCountArtifacts(ValidationSelectedDeclarations selected, ValidationTaskSpec comparison) {
        var saved = savedCount(selected, comparison);
        var original = org.mockito.Mockito.mock(ConnectorRef.class);
        var target = org.mockito.Mockito.mock(ConnectorRef.class);
        org.mockito.Mockito.when(original.contentHash()).thenReturn("a".repeat(64));
        org.mockito.Mockito.when(target.contentHash()).thenReturn("b".repeat(64));
        var metadata = new NativeValidationMetadata(
                org.mockito.Mockito.mock(io.tapstate.adapters.mongostore.MongoConfigurationDomain.class),
                org.mockito.Mockito.mock(ValidationMemberResources.Member.class),
                org.mockito.Mockito.mock(io.tapstate.adapters.pdk.ConnectorProvisioner.class), java.time.Clock.systemUTC());
        assertThatThrownBy(() -> metadata.requireSavedFull(saved, ValidationMethod.COUNT, null, null))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ValidationError.INVALID_CONTRACT);
                    assertThat(failure.args()).containsEntry("field", "metadata.startupMetadata");
                });
        // A raw count needs no row transform, but both original connector bindings remain mandatory.
        assertThat(ValidationOperatorProgram.compile(saved, Map.of("input", original, "target", target))).isEmpty();
        assertThatThrownBy(() -> ValidationOperatorProgram.compile(saved, Map.of("input", original, "target", original)))
                .isInstanceOf(TapstateException.class).hasMessageContaining("operator.artifact");
    }

    @Test void wholeSourceViewChecksTheSelectedTableAndProjectedIdentity() {
        var orders = List.<TableRef>of(TableRef.literal("orders"));
        for (var method : ValidationMethod.values()) {
            assertThat(viewPlan(method, "input.orders", orders, "id")).isTrue();
            assertThat(viewPlan(method, "input", orders, "id")).isTrue();
            assertThat(viewPlan(method, "input", orders, "wrong")).isFalse();
            assertThat(viewPlan(method, "renamed", orders, "id")).isFalse();
            assertThat(viewPlan(method, "renamed", orders, "order_id")).isTrue();
            assertThat(viewPlan(method, "input", List.of(TableRef.literal("orders"), TableRef.literal("items")), "id")).isFalse();
            assertThat(viewPlan(method, "input", List.of(TableRef.regex("ord.*")), "id")).isFalse();
            assertThat(viewPlan(method, "input", null, "id")).isFalse();
        }
    }

    private static boolean viewPlan(ValidationMethod method, String from, List<TableRef> tables, String outputKey) {
        var transform = from.equals("renamed")
                ? "transforms: [{id: renamed, from: input, type: map, fields: {order_id: $id}}]\n" : "";
        var original = inputs(transform + "view: {id: out, from: " + from + ", primary_key: " + outputKey + "}", false, tables);
        var bound = new ValidationTaskStore.DeclarationInputs(original.selection(), original.configurationRevision(),
                original.dependencyHashes(), original.canonicalResources(), original.parentGeneration(), "target");
        var selected = ValidationSelectedDeclarations.preflight(bound, List.of(choice("orders")));
        var draft = selected.operatorMappings().getFirst();
        var scope = org.mockito.Mockito.mock(NativeValidationMetadata.Scope.class);
        org.mockito.Mockito.when(scope.declarations()).thenReturn(selected);
        org.mockito.Mockito.when(scope.method()).thenReturn(method);
        var facts = new ArrayList<ValidationEvaluation.Input>();
        for (var table : List.of(draft.source(), draft.target())) {
            boolean target = table.equals(draft.target());
            var name = target ? outputKey : "id";
            var field = new io.tapstate.spi.store.SourceField(name, "BIGINT", io.tapstate.core.common.TapstateType.INT64);
            var model = new io.tapstate.spi.store.SourceTable(table.table(), List.of(field), List.of(name), List.of());
            var metadata = new io.tapstate.adapters.pdk.PdkValidationReads.Metadata(model,
                    new io.tapstate.adapters.pdk.PdkValidationReads.Binding("bound", "codec"));
            var side = new NativeValidationMetadata.Side(metadata, null, (target ? "b" : "a").repeat(64));
            org.mockito.Mockito.when(scope.operatorModel(table)).thenReturn(side);
            facts.add(new ValidationEvaluation.Input(target ? "TARGET" : "SOURCE", table.sourceId(), table.database(),
                    table.schema(), table.table(), side.artifactHash(), true, true, false, false, true, true,
                    List.of(new ValidationEvaluation.Index(List.of(name), true)), "ORDERED_SCAN"));
        }
        org.mockito.Mockito.when(scope.inputs(draft.mappingId())).thenReturn(facts);
        var confirmation = new ValidationTaskCompiler.Confirmation(UUID.randomUUID(), List.of(new ValidationTaskCompiler.Pair("id", outputKey)));
        var keys = method == ValidationMethod.COUNT ? Map.<String,ValidationTaskCompiler.Confirmation>of()
                : Map.of(draft.mappingId(), confirmation);
        var order = List.of(draft.mappingId());
        var compiled = ValidationOperatorCompiler.compile(scope, keys, null, order);
        if (compiled == null) return false;
        assertThat(ValidationOperatorCompiler.compile(scope, keys, compiled.comparison(), order)).isEqualTo(compiled);
        return true;
    }

    private static ValidationSelectedDeclarations view(String tail,String options) {
        var original=inputs("""
                transforms:
                  - id: assembled
                    type: nest
                    from: {o: input.orders, i: input.items}
                    root: {from: o, key: [id], embed: [{from: i, on: {order_id: id}, as: array, path: items, arrayKey: [id]}]}
                  - {id: projected, from: assembled, %s}
                view: {id: out, from: projected, primary_key: id%s}
                """.formatted(tail,options),false);
        var bound=new ValidationTaskStore.DeclarationInputs(original.selection(),original.configurationRevision(),
                original.dependencyHashes(),original.canonicalResources(),original.parentGeneration(),"target");
        return ValidationSelectedDeclarations.preflight(bound,List.of(choice("orders")));
    }

    @Test void aViewCountsPhysicalParentsOnlyWhileTheFinalKeyAndParticipationAreProven(){
        var selected=view("type: map, fields: {summary: '=after.items.size()'}","");
        var draft=selected.operatorMappings().getFirst();
        assertThat(draft.outputKind()).isEqualTo(io.tapstate.core.validation.ValidationTaskSpec.OutputKind.VIEW);
        assertThat(draft.target().table()).isEqualTo("out");
        assertThat(draft.target().sourceId()).isEqualTo("target");
        var scope=org.mockito.Mockito.mock(NativeValidationMetadata.Scope.class);
        org.mockito.Mockito.when(scope.declarations()).thenReturn(selected);
        org.mockito.Mockito.when(scope.method()).thenReturn(io.tapstate.core.validation.ValidationMethod.COUNT);
        var field=new io.tapstate.spi.store.SourceField("id","BIGINT",io.tapstate.core.common.TapstateType.INT64,null);
        var model=new io.tapstate.spi.store.SourceTable("orders",List.of(field),List.of("id"),List.of());
        var meta=new io.tapstate.adapters.pdk.PdkValidationReads.Metadata(model,new io.tapstate.adapters.pdk.PdkValidationReads.Binding("bound","codec"));
        org.mockito.Mockito.when(scope.operatorModel(draft.source())).thenReturn(new NativeValidationMetadata.Side(meta,null,"a".repeat(64)));
        var index=new io.tapstate.runtime.probe.ValidationEvaluation.Index(List.of("id"),true);
        var target=new io.tapstate.runtime.probe.ValidationEvaluation.Input("TARGET","target","target_db",null,"out",
                "b".repeat(64),true,true,false,false,false,false,List.of(),"NATIVE_COUNT");
        for(boolean valid:List.of(true,false)){
            var source=new io.tapstate.runtime.probe.ValidationEvaluation.Input("SOURCE","input","source_db","source_schema","orders",
                    "a".repeat(64),true,true,false,false,false,true,valid?List.of(index):List.of(),"NATIVE_COUNT");
            org.mockito.Mockito.when(scope.inputs(draft.mappingId())).thenReturn(List.of(source,target));
            var compiled=ValidationOperatorCompiler.compile(scope,Map.of(),null,List.of(draft.mappingId()));
            if(!valid){assertThat(compiled).isNull();continue;}
            var op=compiled.comparison().mappings().getFirst().operator();
            assertThat(op.source().strategy().name()).isEqualTo("NATIVE_COUNT");
            assertThat(op.target().strategy().name()).isEqualTo("NATIVE_COUNT");
            assertThat(op.relations()).isEmpty();
            verifySavedCountArtifacts(selected, compiled.comparison());
        }
        for(var changed:List.of(view("type: filter, expr: 'after.id > 5'",""),
                view("type: map, fields: {id: '=after.id + 1'}",""),
                view("type: map, fields: {other: $id}",""),
                view("type: map, fields: {note: example}",", write_mode: append"))){
            assertThat(ValidationOperatorProgram.countViewParents(changed.mapping(changed.operatorMappings().getFirst().mappingId()),changed.operatorMappings().getFirst())).isFalse();
        }
    }

    private static ValidationSelectedDeclarations mixed(String projection) {
        var original = inputs("""
                transforms:
                  - {id: points, type: map, from: input.items, fields: {kind: points}}
                  - {id: awards, type: map, from: input.more, fields: {kind: awards}}
                  - {id: movements, type: union, from: [points, awards]}
                  - {id: shards, type: map, from: [input.s0, input.s1], fields: {shard: '=src'}}
                  - id: assembled
                    type: nest
                    from: {p: input.orders, m: movements, s: shards}
                    root:
                      from: p
                      key: [id]
                      embed:
                        - {from: m, on: {owner: id}, as: array, path: items, arrayKey: [kind, id]}
                        - {from: s, on: {owner: id}, as: array, path: sessions, arrayKey: [shard, id]}
                  - {id: picked, type: map, from: assembled, fields: {notes: "=%s"}}
                view: {id: out, from: picked, primary_key: id}
                """.formatted(projection),false);
        return ValidationSelectedDeclarations.preflight(new ValidationTaskStore.DeclarationInputs(original.selection(),
                original.configurationRevision(),original.dependencyHashes(),original.canonicalResources(),
                original.parentGeneration(),"target"),List.of(choice("orders")));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void eachTaggedArrayMayHaveOnePhysicalInput(boolean second) {
        var original = inputs("""
                transforms:
                  - {id: points, type: map, from: input.items, fields: {kind: points}}
                %s  - id: assembled
                    type: nest
                    from: {p: input.orders, m: points%s}
                    root:
                      from: p
                      key: [id]
                      embed:
                        - {from: m, on: {owner: id}, as: array, path: items, arrayKey: [kind, id]}
                %sview: {id: out, from: assembled, primary_key: id}
                """.formatted(second ? "  - {id: shards, type: map, from: input.s0, fields: {shard: '=src'}}\n" : "",
                        second ? ", s: shards" : "",
                        second ? "        - {from: s, on: {owner: id}, as: array, path: sessions, arrayKey: [shard, id]}\n" : ""), false);
        var selected = ValidationSelectedDeclarations.preflight(new ValidationTaskStore.DeclarationInputs(original.selection(),
                original.configurationRevision(), original.dependencyHashes(), original.canonicalResources(),
                original.parentGeneration(), "target"), List.of(choice("orders")));
        var draft = selected.operatorMappings().getFirst();
        var output = selected.mapping(draft.mappingId());
        var declaration = ValidationNestPreflight.declare(output, draft, selected.artifacts()).orElseThrow();
        assertThat(declaration.prefix()).isEmpty();
        assertThat(declaration.branches().parts()).containsEntry("m", new ValidationNestBranches.Part("m", "kind", "points"))
                .hasSize(second ? 2 : 1);
        if (second) assertThat(declaration.branches().parts()).containsEntry("s", new ValidationNestBranches.Part("s", "shard", "s0"));
        assertThat(ValidationOperatorProgram.rules(output, "hash")).allMatch(rule -> rule.version().equals("nest-branches-v1"));
        var models = new LinkedHashMap<String, NativeValidationMetadata.Side>();
        declaration.inputs().forEach((alias, table) -> {
            var columns = List.of("id", "owner").stream().map(name -> new io.tapstate.spi.store.SourceField(
                    name, "BIGINT", io.tapstate.core.common.TapstateType.INT64)).toList();
            var model = new io.tapstate.spi.store.SourceTable(table.table(), columns, List.of("id"), List.of());
            var metadata = new io.tapstate.adapters.pdk.PdkValidationReads.Metadata(model,
                    new io.tapstate.adapters.pdk.PdkValidationReads.Binding("current", "codec"));
            models.put(alias, new NativeValidationMetadata.Side(metadata, null, "a".repeat(64)));
        });
        for (var method : List.of(ValidationMethod.UNIQUE_KEY, ValidationMethod.FULL_COLUMN)) {
            var result = ValidationNestPreflight.inspect(declaration, models, method, List.of()).evidence();
            assertThat(result.findings()).isEmpty();
            assertThat(result.relations()).hasSize(second ? 2 : 1).allSatisfy(relation -> {
                assertThat(relation.physicalIdentity()).containsExactly("id");
                assertThat(relation.memberIdentity()).containsExactly(relation.alias().equals("m") ? "kind" : "shard", "id");
            });
        }
    }

    @Test void physicalBranchesOfTheSameMemberPathStayDistinct() {
        var selected = mixed("after.sessions.filter(e, e.shard == 's1' && e.id == 7).map(e, e.note)");
        var output = selected.mapping(selected.operatorMappings().getFirst().mappingId());
        var draft = selected.operatorMappings().getFirst();
        var declaration = ValidationNestPreflight.declare(output,draft,selected.artifacts());
        assertThat(declaration).isPresent();
        assertThat(declaration.orElseThrow().inputs().values()).extracting(table -> table.table())
                .containsExactlyInAnyOrder("orders","items","more","s0","s1");
        assertThat(ValidationOperatorProgram.rules(output,"definition")).extracting(rule -> rule.stepId())
                .containsExactlyInAnyOrder("points","awards","movements","shards","assembled","picked");
        var unsafe = mixed("after.sessions[0].note");
        assertThat(ValidationNestPreflight.declare(unsafe.mapping(unsafe.operatorMappings().getFirst().mappingId()),unsafe.operatorMappings().getFirst(),
                unsafe.artifacts())).isEmpty();
    }

    @Test void anOrdinalTargetNeedsTheCompleteCurrentUniqueIndexInWriteOrder() {
        checkOrdinalTarget(false);
    }

    @Test void aFilterAfterExpansionRetainsTheOriginalOrderedIdentity() {
        checkOrdinalTarget(true);
    }

    private void checkOrdinalTarget(boolean filtered) {
        var selected = ValidationSelectedDeclarations.preflight(inputs("""
                transforms:
                  - {id: live, type: filter, from: input.orders, expr: 'after.active == true'}
                  - {id: named, type: map, from: live, fields: {owner: $_id}}
                  - {id: expanded, type: unwind, from: named, path: badges, include_array_index: ordinal}
                %s
                serve: {from: %s, sync: [{id: out, source: target}]}
                """.formatted(filtered ? "  - {id: kept, type: filter, from: expanded, expr: 'after.ordinal == 1'}" : "",
                        filtered ? "kept" : "expanded"),false),List.of(choice("orders")));
        var draft = selected.operatorMappings().getFirst();
        var scope = org.mockito.Mockito.mock(NativeValidationMetadata.Scope.class);
        org.mockito.Mockito.when(scope.declarations()).thenReturn(selected);
        org.mockito.Mockito.when(scope.method()).thenReturn(io.tapstate.core.validation.ValidationMethod.FULL_COLUMN);
        var fields = List.of("_id","owner","ordinal").stream().map(name ->
                new io.tapstate.spi.store.SourceField(name,"BIGINT",io.tapstate.core.common.TapstateType.INT64,null)).toList();
        var model = new io.tapstate.spi.store.SourceTable("orders",fields,List.of("_id"),List.of());
        var metadata = new io.tapstate.adapters.pdk.PdkValidationReads.Metadata(model,
                new io.tapstate.adapters.pdk.PdkValidationReads.Binding("bound","codec"));
        var side = new NativeValidationMetadata.Side(metadata,null,"a".repeat(64));
        org.mockito.Mockito.when(scope.operatorModel(draft.source())).thenReturn(side);
        org.mockito.Mockito.when(scope.operatorModel(draft.target())).thenReturn(side);
        var pk = new io.tapstate.runtime.probe.ValidationEvaluation.Index(List.of("_id"),true);
        var source = new io.tapstate.runtime.probe.ValidationEvaluation.Input("SOURCE","input","source_db","source_schema",
                "orders","a".repeat(64),true,true,false,false,true,true,List.of(pk),"ORDERED_SCAN");
        try (var replay = new ValidationReplay(selected.mapping(selected.operatorMappings().getFirst().mappingId()),List.of("_id"),"orders",()->{})) {
            assertThat(replay.replacesParentId()).isTrue();
            var row = io.tapstate.core.validation.ValidationValues.ownRow(
                    Map.of("_id",101L,"active",true,"badges",List.of("blue","gold")),ValidationOperatorProgram.ROW);
            assertThat(replay.apply(row)).hasSize(filtered ? 1 : 2).allSatisfy(result ->
                    assertThat(result.fields()).containsEntry("owner",101L).doesNotContainKey("_id"));
        }
        var order = List.of("owner","ordinal");
        var keys = new ValidationTaskCompiler.Confirmation(UUID.randomUUID(),
                order.stream().map(name -> new ValidationTaskCompiler.Pair(name,name)).toList());
        for (var index : List.of(List.of("ordinal","owner"),List.of("owner"),order)) {
            var target = new io.tapstate.runtime.probe.ValidationEvaluation.Input("TARGET","target","target_db",null,
                    "orders","b".repeat(64),true,true,false,false,true,true,
                    List.of(pk,new io.tapstate.runtime.probe.ValidationEvaluation.Index(index,false)),"ORDERED_SCAN");
            org.mockito.Mockito.when(scope.inputs(draft.mappingId())).thenReturn(List.of(source,target));
            var compiled = ValidationOperatorCompiler.compile(scope,Map.of(draft.mappingId(),keys),null,List.of(draft.mappingId()));
            if (!index.equals(order)) assertThat(compiled).isNull();
            else {
                assertThat(compiled).isNotNull();
                var bound = compiled.comparison().mappings().getFirst().operator();
                assertThat(bound.source().physicalKey().getFirst().path()).containsExactly("_id");
                assertThat(bound.comparisonKey().getLast().origin().name()).isEqualTo("ORDINAL");
            }
        }
    }

    @Test void onlyAnOrdinalGatherWithTheEntireParentIdentityCanCountExpandedRows() {
        var key = List.of("tenant", "order_id", "seq");
        for (var method : ValidationMethod.values()) {
            assertThat(expansionPlan(method, "include_array_index: seq", key, key, true))
                    .isEqualTo(method == ValidationMethod.COUNT);
        }
        assertThat(expansionPlan(ValidationMethod.COUNT, "include_array_index: seq", List.of(), key, true)).isTrue();
        for (var bad : List.of(List.of("order_id", "seq"), List.of("order_id", "tenant", "seq"),
                List.of("tenant", "order_id"))) {
            assertThat(expansionPlan(ValidationMethod.COUNT, "include_array_index: seq", List.of(), bad, true)).isFalse();
            assertThat(expansionPlan(ValidationMethod.COUNT, "include_array_index: seq", bad, key, true)).isFalse();
            assertThat(expansionPlan(ValidationMethod.COUNT, "include_array_index: seq", bad, bad, true)).isFalse();
            assertThat(expansionPlan(ValidationMethod.COUNT, "include_array_index: seq", key, bad, true)).isFalse();
        }
        for (var unsupported : List.of("include_array_index: seq, preserve_null_and_empty_arrays: true",
                "include_array_index: seq, element_key: sku", "element_key: sku", "include_array_index: tenant")) {
            assertThat(expansionPlan(ValidationMethod.COUNT, unsupported, key, key, true)).isFalse();
        }
        assertThat(expansionPlan(ValidationMethod.COUNT, "include_array_index: seq", key, key, false)).isFalse();
    }

    @Test void gatheredElementCountRequiresTheMemberIdentityAndTheEntireWriteKey() {
        var key = List.of("tenant", "order_id", "sku");
        var ordinal = List.of("tenant", "order_id", "seq");
        var parent = List.of("tenant", "order_id");
        for (var options : List.of("element_key: sku", "element_key: sku, include_array_index: seq")) {
            assertThat(expansionPlan(ValidationMethod.COUNT, options, List.of(), key, true)).isTrue();
            assertThat(expansionPlan(ValidationMethod.COUNT, options, key, key, true)).isTrue();
            assertThat(expansionPlan(ValidationMethod.COUNT, options, key, key, false)).isFalse();
            for (var bad : List.of(parent, ordinal, List.of("order_id", "sku"))) {
                assertThat(expansionPlan(ValidationMethod.COUNT, options, bad, key, true)).isFalse();
                assertThat(expansionPlan(ValidationMethod.COUNT, options, List.of(), bad, true)).isFalse();
            }
            for (var method : List.of(ValidationMethod.UNIQUE_KEY, ValidationMethod.FULL_COLUMN)) {
                assertThat(expansionPlan(method, options, key, key, true)).isFalse();
            }
        }
        assertThat(expansionPlan(ValidationMethod.COUNT, "element_key: owner", List.of(),
                List.of("tenant", "order_id", "owner"), true)).isFalse();
        for (var extra : List.of("preserve_null_and_empty_arrays: true", "include_array_index: sku",
                "include_array_index: order_id", "include_array_index: tenant", "include_array_index: items")) {
            assertThat(expansionPlan(ValidationMethod.COUNT, "element_key: sku, " + extra, List.of(), key, true)).isFalse();
        }
    }

    @Test void anOrdinalRefusalRequiresCurrentModelsAndAMultiMemberJoin() {
        var key = List.of("tenant", "order_id", "seq");
        var scope = expansionScope(ValidationMethod.UNIQUE_KEY, "include_array_index: seq", "", key, true);
        var selected = scope.declarations();
        var mapping = selected.operatorMappings().getFirst();
        var output = selected.mapping(mapping.mappingId());
        var inputs = scope.inputs(mapping.mappingId());
        var confirmed = new ValidationTaskCompiler.Confirmation(UUID.randomUUID(),
                key.stream().map(name -> new ValidationTaskCompiler.Pair(name, name)).toList());
        assertThat(ValidationNestExpansion.ordinalFinding(scope, output, mapping, inputs, confirmed)).isNull();
        var fields = key.stream().map(name -> new io.tapstate.spi.store.SourceField(name, "BIGINT",
                io.tapstate.core.common.TapstateType.INT64)).toList();
        var target = new io.tapstate.adapters.pdk.PdkValidationReads.Metadata(
                new io.tapstate.spi.store.SourceTable("orders", fields, key, List.of()),
                new io.tapstate.adapters.pdk.PdkValidationReads.Binding("bound", "codec"));
        org.mockito.Mockito.when(scope.operatorModel(mapping.target())).thenReturn(
                new NativeValidationMetadata.Side(target, null, "c".repeat(64)),
                new NativeValidationMetadata.Side(target, null, "b".repeat(64)));
        assertThat(ValidationNestExpansion.ordinalFinding(scope, output, mapping, inputs, confirmed)).isNull();
        assertThat(ValidationNestExpansion.ordinalFinding(scope, output, mapping, inputs, confirmed))
                .isEqualTo(new ValidationEvaluation.Finding(ValidationError.FULL_MEMBER_ORDER_UNAVAILABLE.code(),
                        Map.of("node", "expanded", "field", "seq")));
        var unique = new ArrayList<>(inputs);
        unique.set(1, new ValidationEvaluation.Input("DEPENDENCY", "input", "source_db", "source_schema", "items",
                "a".repeat(64), true, true, true, false, true, true, List.of(
                new ValidationEvaluation.Index(List.of("id"), true),
                new ValidationEvaluation.Index(List.of("owner", "owner_tenant"), false)), "LOOKUP"));
        assertThat(ValidationNestExpansion.ordinalFinding(scope, output, mapping, unique, confirmed)).isNull();
    }

    @Test void onlyFullComparisonNeedsTheSeparateDisplayIndexOnGatheredMembers() {
        var key = List.of("tenant", "order_id", "sku");
        var confirmed = new ValidationTaskCompiler.Confirmation(UUID.randomUUID(),
                key.stream().map(name -> new ValidationTaskCompiler.Pair(name, name)).toList());
        for (var method : ValidationMethod.values()) {
            for (boolean display : List.of(false, true)) {
                var options = display ? "element_key: sku, include_array_index: seq" : "element_key: sku";
                var scope = expansionScope(method, options, "", key, true);
                var selected = scope.declarations();
                var mapping = selected.operatorMappings().getFirst();
                var output = selected.mapping(mapping.mappingId());
                var inputs = scope.inputs(mapping.mappingId());
                for (boolean present : List.of(false, true)) {
                    var columns = new ArrayList<>(key);
                    if (present) columns.add("seq");
                    var fields = columns.stream().map(name -> new io.tapstate.spi.store.SourceField(name, "BIGINT",
                            io.tapstate.core.common.TapstateType.INT64)).toList();
                    var model = new io.tapstate.adapters.pdk.PdkValidationReads.Metadata(
                            new io.tapstate.spi.store.SourceTable("orders", fields, key, List.of()),
                            new io.tapstate.adapters.pdk.PdkValidationReads.Binding("bound", "codec"));
                    org.mockito.Mockito.when(scope.operatorModel(mapping.target())).thenReturn(
                            new NativeValidationMetadata.Side(model, null, "b".repeat(64)));
                    var finding = ValidationNestExpansion.ordinalFinding(scope, output, mapping, inputs, confirmed);
                    if (method == ValidationMethod.FULL_COLUMN && display && present) {
                        assertThat(finding).isEqualTo(new ValidationEvaluation.Finding(
                                ValidationError.FULL_MEMBER_ORDER_UNAVAILABLE.code(), Map.of("node", "expanded", "field", "seq")));
                    } else assertThat(finding).isNull();
                }
            }
        }
    }

    @Test void anExplicitTableOverrideTakesPrecedenceOverTheDerivedOrdinalKey() {
        var key = List.of("tenant", "order_id", "seq");
        var scope = expansionScope(ValidationMethod.COUNT, "include_array_index: seq",
                ", match_fields: [tenant, order_id, seq], match_fields_by_table: {orders: [tenant, order_id]}", key, true);
        var mapping = scope.declarations().operatorMappings().getFirst();
        assertThat(ValidationOperatorCompiler.compile(scope, Map.of(), null, List.of(mapping.mappingId()))).isNull();
    }

    private static boolean expansionPlan(ValidationMethod method, String options, List<String> writeKey,
            List<String> index, boolean childQuery) {
        var scope = expansionScope(method, options, writeKey.isEmpty() ? "" : ", match_fields: " + writeKey, index, childQuery);
        if (scope == null) return false;
        var draft = scope.declarations().operatorMappings().getFirst();
        var confirmation = method == ValidationMethod.COUNT ? null : new ValidationTaskCompiler.Confirmation(UUID.randomUUID(),
                writeKey.stream().map(name -> new ValidationTaskCompiler.Pair(name, name)).toList());
        var compiled = ValidationOperatorCompiler.compile(scope, method == ValidationMethod.COUNT ? Map.of()
                : Map.of(draft.mappingId(), confirmation), null, List.of(draft.mappingId()));
        return compiled != null;
    }

    private static NativeValidationMetadata.Scope expansionScope(ValidationMethod method, String options,
            String match, List<String> index, boolean childQuery) {
        var selected = ValidationSelectedDeclarations.preflight(inputs("""
                transforms:
                  - id: assembled
                    type: nest
                    from: {o: input.orders, i: input.items}
                    root:
                      from: o
                      key: [tenant, id]
                      embed: [{from: i, key: [id], on: {owner: id, owner_tenant: tenant}, as: array, path: items, arrayKey: [sku]}]
                  - {id: renamed, from: assembled, type: map, fields: {order_id: $id}}
                  - {id: expanded, from: renamed, type: unwind, path: items, %s}
                serve: {from: expanded, sync: [{id: out, source: target%s}]}
                """.formatted(options, match), false), List.of(choice("orders")));
        var draft = selected.operatorMappings().getFirst();
        var declaration = ValidationNestPreflight.declare(selected.mapping(draft.mappingId()), draft, selected.artifacts());
        if (declaration.isEmpty()) return null;
        var scope = org.mockito.Mockito.mock(NativeValidationMetadata.Scope.class);
        org.mockito.Mockito.when(scope.method()).thenReturn(method);
        org.mockito.Mockito.when(scope.declarations()).thenReturn(selected);
        var models = new LinkedHashMap<String, NativeValidationMetadata.Side>();
        var inputs = new ArrayList<ValidationEvaluation.Input>();
        for (var alias : List.of("o", "i")) {
            var table = declaration.orElseThrow().inputs().get(alias);
            boolean parent = alias.equals("o");
            var primary = parent ? List.of("tenant", "id") : List.of("id");
            var fields = (parent ? primary : List.of("id", "owner", "owner_tenant", "sku")).stream()
                    .map(name -> new io.tapstate.spi.store.SourceField(name, "BIGINT", io.tapstate.core.common.TapstateType.INT64)).toList();
            var model = new io.tapstate.spi.store.SourceTable(table.table(), fields, primary, List.of());
            var metadata = new io.tapstate.adapters.pdk.PdkValidationReads.Metadata(model,
                    new io.tapstate.adapters.pdk.PdkValidationReads.Binding("bound", "codec"));
            var side = new NativeValidationMetadata.Side(metadata, null, "a".repeat(64));
            models.put(alias, side);
            org.mockito.Mockito.when(scope.operatorModel(table)).thenReturn(side);
            var physical = new ValidationTaskSpec.Table(table.sourceId(), table.sourceId(), table.database(),
                    table.schema(), table.table(), null, null);
            org.mockito.Mockito.when(scope.operatorModel(physical)).thenReturn(side);
            if (parent) org.mockito.Mockito.when(scope.operatorModel(draft.source())).thenReturn(side);
            inputs.add(new ValidationEvaluation.Input(parent ? "SOURCE" : "DEPENDENCY", "input", "source_db", "source_schema",
                    table.table(), "a".repeat(64), true, true, true, false, parent || childQuery, true,
                    List.of(new ValidationEvaluation.Index(primary, true)), "ORDERED_SCAN"));
        }
        inputs.add(new ValidationEvaluation.Input("TARGET", "target", "target_db", null, "orders", "b".repeat(64),
                true, true, true, false, true, true, List.of(new ValidationEvaluation.Index(index, true)), "NATIVE_COUNT"));
        org.mockito.Mockito.when(scope.inputs(draft.mappingId())).thenReturn(inputs);
        var evidence = ValidationNestPreflight.inspect(declaration.orElseThrow(), models, method, inputs).evidence();
        org.mockito.Mockito.when(scope.relations(draft.mappingId())).thenReturn(evidence);
        return scope;
    }

    @Test void onlyDirectPositionTestsOnUnorderedMembersProveAnOrderDependency() {
        var keys = List.of(new ValidationEvaluation.Index(List.of("id"), true));
        for (var method : ValidationMethod.values()) {
            for (var predicate : List.of("after.items[0].amount >= 5", "5 <= after.items[0].amount")) {
                assertThat(memberFindings(predicate, method, keys)).containsExactly(new ValidationEvaluation.Finding(
                        ValidationError.FULL_MEMBER_ORDER_UNAVAILABLE.code(), Map.of("node", "chosen", "field", "items[0].amount")));
            }
            assertThat(memberFindings("after.items.exists(x, x.amount >= 5)", method, keys)).isEmpty();
            assertThat(memberFindings("after.id == 1", method, keys)).isEmpty();
        }
        for (var expression : List.of("after.tags[0].amount >= 5", "after.items[0].owner == 1",
                "after.items[0].unknown == 1", "after.items[after.id].amount > 1", "true || after.items[0].amount > 1",
                "after.items[0].amount > after.id", "after.items[0].amount + 1 > 5")) {
            assertThat(memberFindings(expression, ValidationMethod.COUNT, keys))
                    .extracting(ValidationEvaluation.Finding::code).containsExactly(ValidationError.FULL_BINDING_UNVERIFIED.code());
        }
        var single = List.of(keys.getFirst(), new ValidationEvaluation.Index(List.of("owner"), false));
        for (var observed : List.of(single, List.<ValidationEvaluation.Index>of())) {
            assertThat(memberFindings("after.items[0].amount >= 5", ValidationMethod.COUNT, observed))
                    .extracting(ValidationEvaluation.Finding::code).containsExactly(ValidationError.FULL_BINDING_UNVERIFIED.code());
        }
    }

    private static List<ValidationEvaluation.Finding> memberFindings(String predicate, ValidationMethod method,
                                                                   List<ValidationEvaluation.Index> keys) {
        return memberInspection("as: array, path: items, arrayKey: [id]", predicate, method, keys).evidence().findings();
    }

    @Test void nestPrefixPreservesThePhysicalKeyEvenWhenTheRootUsesAnotherUniqueKey() {
        for (var source : List.of("id", "amount")) {
            var original = inputs("""
                    transforms:
                      - {id: prep, from: input.orders, type: map, fields: {label: $%s}}
                      - id: assembled
                        type: nest
                        from: {o: prep, i: input.items}
                        root: {from: o, key: [uid], embed: [{from: i, on: {owner: uid}, as: array, path: items, arrayKey: [id]}]}
                    view: {id: out, from: assembled, primary_key: %s}
                    """.formatted(source, source.equals("id") ? "label" : "id"), false);
            var bound = new ValidationTaskStore.DeclarationInputs(original.selection(), original.configurationRevision(),
                    original.dependencyHashes(), original.canonicalResources(), original.parentGeneration(), "target");
            var selected = ValidationSelectedDeclarations.preflight(bound, List.of(choice("orders")));
            var draft = selected.operatorMappings().getFirst();
            var declaration = ValidationNestPreflight.declare(selected.mapping(draft.mappingId()), draft, selected.artifacts()).orElseThrow();
            var models = new LinkedHashMap<String, NativeValidationMetadata.Side>();
            declaration.inputs().forEach((alias, table) -> {
                boolean root = alias.equals("o");
                var names = root ? List.of("id", "uid", "amount") : List.of("id", "owner");
                var fields = names.stream().map(name -> new io.tapstate.spi.store.SourceField(name, "BIGINT",
                        io.tapstate.core.common.TapstateType.INT64)).toList();
                var unique = new io.tapstate.spi.store.SourceIndex("unique_uid", List.of("uid"), true);
                var model = new io.tapstate.spi.store.SourceTable(table.table(), fields, List.of("id"),
                        root ? List.of(unique) : List.of(), null, root ? List.of(unique.fields()) : List.of());
                var metadata = new io.tapstate.adapters.pdk.PdkValidationReads.Metadata(model,
                        new io.tapstate.adapters.pdk.PdkValidationReads.Binding("current", "codec"));
                models.put(alias, new NativeValidationMetadata.Side(metadata, null, "a".repeat(64)));
            });
            assertThat(ValidationNestPreflight.inspect(declaration, models, ValidationMethod.COUNT, List.of())
                    .evidence().findings()).isEmpty();
            for (var method : List.of(ValidationMethod.UNIQUE_KEY, ValidationMethod.FULL_COLUMN)) {
                var findings = ValidationNestPreflight.inspect(declaration, models, method, List.of()).evidence().findings();
                if (source.equals("id")) assertThat(findings).singleElement().satisfies(finding ->
                        assertThat(finding.params()).containsEntry("field", "nest.rootProjection"));
                else assertThat(findings).isEmpty();
            }
        }
    }

    @Test void flatIdentityIsBoundOnlyWhenTheChildKeyIsObservableOnTheTarget() {
        for (boolean visible : List.of(true, false)) {
            var compiled = flatPlan(ValidationMethod.UNIQUE_KEY, visible, false, null);
            var mapping = compiled.comparison().mappings().getFirst();
            var relation = mapping.operator().relations().getFirst();
            assertThat(relation.sourceMemberKey()).isEqualTo(relation.targetMemberKey());
            assertThat(relation.targetMemberKey().stream().map(part -> part.path()).toList())
                    .isEqualTo(visible ? List.of(List.of("item_id")) : List.of());
        }
    }

    @Test void flatPlansRequireObservedParentAndTargetModelsWhenBindingRelations() {
        assertThat(flatPlan(ValidationMethod.COUNT, true, true, null)).isNotNull();
        assertThat(flatPlan(ValidationMethod.COUNT, true, true, "out")).isNull();
        assertThat(flatPlan(ValidationMethod.UNIQUE_KEY, true, false, "o")).isNull();
        assertThat(flatPlan(ValidationMethod.UNIQUE_KEY, true, false, "out")).isNull();
    }

    @Test void parentCountsCanRebuildAnOrderedNestScanWithoutChildReads() {
        for (boolean nativeSource : List.of(true, false)) {
            var compiled = flatPlan(ValidationMethod.COUNT, false, false, nativeSource, null);
            var operator = compiled.comparison().mappings().getFirst().operator();
            assertThat(operator.source().strategy().name()).isEqualTo(nativeSource ? "NATIVE_COUNT" : "ORDERED_SCAN");
            assertThat(operator.relations()).isEmpty();
        }
    }

    private static ValidationTaskCompiler.Compiled flatPlan(ValidationMethod method, boolean visible,
            boolean filtered, String missing) {
        return flatPlan(method, visible, filtered, true, missing);
    }

    private static ValidationTaskCompiler.Compiled flatPlan(ValidationMethod method, boolean visible,
            boolean filtered, boolean nativeSource, String missing) {
        var selected = ValidationSelectedDeclarations.preflight(inputs("""
                transforms:
                  - id: assembled
                    type: nest
                    from: {o: input.orders, i: input.items}
                    root:
                      from: o
                      key: [id]
                      embed: [{from: i, key: [item_id], on: {owner: id}, as: flat}]
                %s
                """.formatted(filtered ? "  - {id: chosen, from: assembled, type: filter, expr: 'after.item_id >= 1'}\n"
                        + "serve: {from: chosen, sync: [{id: out, source: target}]}"
                        : "serve: {from: assembled, sync: [{id: out, source: target}]}"), false), List.of(choice("orders")));
        var draft = selected.operatorMappings().getFirst();
        var id = draft.mappingId();
        var declaration = ValidationNestPreflight.declare(selected.mapping(id), draft, selected.artifacts()).orElseThrow();
        var scope = org.mockito.Mockito.mock(NativeValidationMetadata.Scope.class);
        org.mockito.Mockito.when(scope.method()).thenReturn(method);
        org.mockito.Mockito.when(scope.declarations()).thenReturn(selected);
        var models = new LinkedHashMap<String, NativeValidationMetadata.Side>();
        var inputs = new ArrayList<ValidationEvaluation.Input>();
        for (var alias : List.of("o", "i", "out")) {
            boolean target = alias.equals("out");
            boolean child = alias.equals("i");
            var table = target ? draft.target() : declaration.inputs().get(alias);
            var primary = List.of(child ? "item_id" : "id");
            var columns = child ? List.of("item_id", "owner") : target && visible ? List.of("id", "item_id") : primary;
            var fields = columns.stream().map(name -> new io.tapstate.spi.store.SourceField(name, "BIGINT",
                    io.tapstate.core.common.TapstateType.INT64)).toList();
            var model = new io.tapstate.spi.store.SourceTable(table.table(), fields, primary, List.of());
            var metadata = new io.tapstate.adapters.pdk.PdkValidationReads.Metadata(model,
                    new io.tapstate.adapters.pdk.PdkValidationReads.Binding("bound", "codec"));
            var side = new NativeValidationMetadata.Side(metadata, null, (target && nativeSource ? "b" : "a").repeat(64));
            if (!target) models.put(alias, side);
            if (!alias.equals(missing)) org.mockito.Mockito.when(scope.operatorModel(table)).thenReturn(side);
            if (alias.equals("o")) org.mockito.Mockito.when(scope.operatorModel(draft.source())).thenReturn(side);
            inputs.add(new ValidationEvaluation.Input(target ? "TARGET" : child ? "DEPENDENCY" : "SOURCE",
                    table.sourceId(), table.database(), table.schema(), table.table(), side.artifactHash(),
                    true, target || nativeSource, true, false, true, true, List.of(new ValidationEvaluation.Index(primary, true)), "ORDERED_SCAN"));
        }
        var inspected = ValidationNestPreflight.inspect(declaration, models, method, inputs);
        assertThat(inspected.evidence().findings()).isEmpty();
        org.mockito.Mockito.when(scope.inputs(id)).thenReturn(inputs);
        org.mockito.Mockito.when(scope.relations(id)).thenReturn(inspected.evidence());
        var confirmed = new ValidationTaskCompiler.Confirmation(UUID.randomUUID(), List.of(new ValidationTaskCompiler.Pair("id", "id")));
        var compiled = ValidationOperatorCompiler.compile(scope,
                method == ValidationMethod.COUNT ? Map.of() : Map.of(id, confirmed), null, List.of(id));
        if (method == ValidationMethod.COUNT && !filtered && compiled != null) {
            if (nativeSource) verifySavedCountArtifacts(selected, compiled.comparison());
            else verifyOrderedRootCount(selected, compiled.comparison(), null);
        }
        return compiled;
    }

    @Test void liftedFilterRequiresOneOwnerAndOnlyTheRollupsItUses() {
        var keys = List.of(new ValidationEvaluation.Index(List.of("id"), true));
        var rollup = "as: rollup, rollup: {total: {sum: $amount, type: int64}, n: {count: true}}";
        for (var method : ValidationMethod.values()) {
            var inspection = memberInspection(rollup, "after.total > 0", method, keys);
            assertThat(inspection.evidence().findings()).isEmpty();
            var rules = inspection.contributions().values().iterator().next().rollups();
            assertThat(rules.stream().map(rule -> rule.field())).containsExactlyInAnyOrderElementsOf(
                    method == ValidationMethod.FULL_COLUMN ? List.of("n", "total") : List.of("total"));
            assertThat(memberInspection("as: flat", "after.amount > 0", method, keys).evidence().findings()).isEmpty();
            for (String field : List.of("id", "missing")) {
                assertThat(memberInspection("as: flat", "after." + field + " > 0", method, keys).evidence().findings())
                        .singleElement().satisfies(finding -> assertThat(finding.params()).containsEntry("field", "nest.filterFields"));
            }
        }
    }

    private static ValidationNestPreflight.Inspection memberInspection(String shape, String predicate, ValidationMethod method,
                                                                       List<ValidationEvaluation.Index> keys) {
        var selected = ValidationSelectedDeclarations.preflight(inputs("""
                transforms:
                  - id: assembled
                    type: nest
                    from: {o: input.orders, i: input.items}
                    root:
                      from: o
                      key: [id]
                      embed: [{from: i, key: [id], on: {owner: id}, %s}]
                  - {id: chosen, type: filter, from: assembled, expr: '%s'}
                serve: {from: chosen, sync: [{id: out, source: target}]}
                """.formatted(shape, predicate), false), List.of(choice("orders")));
        var draft = selected.operatorMappings().getFirst();
        var declaration = ValidationNestPreflight.declare(selected.mapping(draft.mappingId()), draft, selected.artifacts()).orElseThrow();
        var models = new LinkedHashMap<String, NativeValidationMetadata.Side>();
        declaration.inputs().forEach((alias, table) -> {
            var names = alias.equals("i") ? List.of("id", "owner", "amount") : List.of("id", "tags");
            var fields = names.stream().map(name -> new io.tapstate.spi.store.SourceField(name, "BIGINT",
                    io.tapstate.core.common.TapstateType.INT64)).toList();
            var model = new io.tapstate.spi.store.SourceTable(table.table(), fields, List.of("id"), List.of());
            var metadata = new io.tapstate.adapters.pdk.PdkValidationReads.Metadata(model,
                    new io.tapstate.adapters.pdk.PdkValidationReads.Binding("current", "codec"));
            models.put(alias, new NativeValidationMetadata.Side(metadata, null, "a".repeat(64)));
        });
        var input = new ValidationEvaluation.Input("DEPENDENCY", "input", "source_db", "source_schema", "items",
                "a".repeat(64), true, true, true, true, true, true, keys, "LOOKUP");
        return ValidationNestPreflight.inspect(declaration, models, method, List.of(input));
    }

    @Test void anUnboundPresentationFieldDoesNotBlockAssociationKeys() {
        var selected = mixed("after.sessions.filter(e, e.shard == 's1' && e.id == 7).map(e, e.note)");
        var declaration = ValidationNestPreflight.declare(selected.mapping(selected.operatorMappings().getFirst().mappingId()),selected.operatorMappings().getFirst(),
                selected.artifacts()).orElseThrow();
        var models = new LinkedHashMap<String,NativeValidationMetadata.Side>();
        declaration.inputs().forEach((alias, table) -> {
            var fields = List.of("id","owner").stream().map(name ->
                    new io.tapstate.spi.store.SourceField(name,"BIGINT",io.tapstate.core.common.TapstateType.INT64,null)).toList();
            var model = new io.tapstate.spi.store.SourceTable(table.table(),fields,List.of("id"),List.of());
            var metadata = new io.tapstate.adapters.pdk.PdkValidationReads.Metadata(model,
                    new io.tapstate.adapters.pdk.PdkValidationReads.Binding("bound","codec"));
            models.put(alias,new NativeValidationMetadata.Side(metadata,null,"a".repeat(64)));
        });
        var keys = ValidationNestPreflight.inspect(declaration, models, ValidationMethod.UNIQUE_KEY, List.of());
        assertThat(keys.evidence().relations()).hasSize(4);
        assertThat(keys.evidence().findings()).isEmpty();
        var full = ValidationNestPreflight.inspect(declaration, models, ValidationMethod.FULL_COLUMN, List.of());
        assertThat(full.evidence().findings()).allMatch(reason -> reason.params().get("field").endsWith("/note")).hasSize(2);
    }

    private static ValidationSelectedDeclarations.Choice choice(String table){return new ValidationSelectedDeclarations.Choice("mapping_"+table,"out","input",table);}
    private static ValidationTaskStore.DeclarationInputs inputs(String body,boolean extra){
        return inputs(body, extra, List.of(TableRef.literal("orders"),TableRef.literal("items"),TableRef.literal("more"),TableRef.literal("s0"),TableRef.literal("s1")));
    }
    private static ValidationTaskStore.DeclarationInputs inputs(String body,boolean extra,List<TableRef> tables){
        var input=new SourceResource("input",null,"fixture",Map.of("database","source_db","schema","source_schema","password","source-secret"),
                SourceMode.CDC,tables,null,null);
        var target=new SourceResource("target",null,"fixture",Map.of("database","target_db","password","target-secret"),null,null,null,null);
        var resources=new ArrayList<Resource>(List.of(input,target,new DslParser().parse("version: tapstate/v1\nkind: pipeline\nid: flow\nsource: [input]\n"+body+"\n")));
        if(extra)resources.add(new SourceResource("unrelated",null,"fixture",Map.of("password","unrelated-secret"),null,null,null,null));
        var hashes=new TreeMap<String,String>();var canonical=new TreeMap<String,String>();
        for(var resource:resources){hashes.put(resource.id(),CanonicalHash.of(resource));canonical.put(resource.id(),new CanonicalWriter().write(resource));}
        return new ValidationTaskStore.DeclarationInputs(new ValidationTaskStore.Selection("flow",List.of("out")),5,hashes,canonical,UUID.randomUUID());
    }
}
