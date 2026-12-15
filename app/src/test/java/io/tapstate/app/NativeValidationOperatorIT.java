package io.tapstate.app;

import static io.tapstate.app.NativeValidationPdkCountIT.artifact;
import static io.tapstate.app.NativeValidationPdkCountIT.runSaved;
import static io.tapstate.app.NativeValidationPdkCountIT.verifyOperators;
import static org.assertj.core.api.Assertions.assertThat;

import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.adapters.pdk.ConnectorRef;
import io.tapstate.app.NativeValidationPdkCountIT.NestFault;
import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.ValidationConfigurationService;
import io.tapstate.core.model.*;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.validation.*;
import io.tapstate.runtime.engine.validation.ValidationProcessorRegistry;
import io.tapstate.spi.store.*;
import io.tapstate.testsupport.RequiresDocker;
import java.time.Clock;
import java.util.*;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;

/** Selected saved operator checks using one isolated document database and the registered connector. */
@RequiresDocker
class NativeValidationOperatorIT {
    @Container static final MongoDBContainer MONGO = NativeValidationOwnerReservationsIT.MONGO;

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value=ValidationMethod.class, names={"COUNT","UNIQUE_KEY","FULL_COLUMN"})
    @Timeout(180)
    void isolatedInnerJoinRecomputesParticipation(ValidationMethod method) throws Exception {
        verifyOperators(method,false,"INNER");
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = ValidationMethod.class, names = {"COUNT", "UNIQUE_KEY", "FULL_COLUMN"})
    @Timeout(180)
    void isolatedNestFilterReadsCompleteSourceMembersAndKeepsTheTargetRange(ValidationMethod method) throws Exception {
        verifyOperators(method, true, null, NestFault.FILTER);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = ValidationMethod.class, names = {"UNIQUE_KEY", "FULL_COLUMN"})
    @Timeout(180)
    void isolatedFlatProblemsDoNotStopLaterRoots(ValidationMethod method) throws Exception {
        verifyOperators(method, true, null, NestFault.FLAT);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value=ValidationMethod.class, names={"COUNT","UNIQUE_KEY","FULL_COLUMN"})
    @Timeout(180)
    void isolatedUnionFiltersOnlyItsSecondBranchBeforeKeyGrouping(ValidationMethod method) throws Exception {
        verifyOperators(method, false, method == ValidationMethod.FULL_COLUMN ? "UNION_FILTER_FULL" : "UNION_FILTER");
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = ValidationMethod.class, names = {"COUNT", "UNIQUE_KEY", "FULL_COLUMN"})
    @Timeout(180)
    void isolatedTwoNestsAndStaticMapUseCurrentRowsFromBothStages(ValidationMethod method) throws Exception {
        verifyOperators(method, true, null, NestFault.TWO_NESTS_MAP);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value=ValidationMethod.class, names={"COUNT","UNIQUE_KEY","FULL_COLUMN"})
    @Timeout(180)
    void isolatedReplayUsesMapExpressionsAndScriptOutputs(ValidationMethod method) throws Exception {
        verifyOperators(method,false,"REPLAY");
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = ValidationMethod.class, names = {"COUNT", "UNIQUE_KEY", "FULL_COLUMN"})
    @Timeout(180)
    void isolatedNestRollupsUseTheirDescendantTotals(ValidationMethod method) throws Exception {
        verifyOperators(method, true, null, NestFault.DESCENDANT_ROLLUP);
    }

    @Test @Timeout(180)
    void isolatedAggregateReadsPublishedGroupsAndExactValues() throws Exception {
        verifyOperators(ValidationMethod.FULL_COLUMN,false,"AGGREGATE");
    }

    @Test @Timeout(180)
    void isolatedExpansionCountsFinalRowsAfterAnOrdinalFilter() throws Exception {
        verifyOperators(ValidationMethod.COUNT,false,"EXPAND");
    }

    @Test @Timeout(180)
    void isolatedFlatDescendantWithoutKeyRetainsTheActualTargetPosition() throws Exception {
        verifyOperators(ValidationMethod.FULL_COLUMN, true, null, NestFault.FLAT_NESTED_MISSING_KEY);
    }

    @Test @Timeout(180)
    void isolatedNestRollupEvaluatesCurrentReferencesWithoutPartialTotals() throws Exception {
        verifyOperators(ValidationMethod.FULL_COLUMN, true, null, NestFault.REFERENCE_ROLLUP);
    }

    @Test @Timeout(180)
    void isolatedNestFilterUsesAKnownMatchAlongsideAnAmbiguousMember() throws Exception {
        verifyOperators(ValidationMethod.UNIQUE_KEY, true, null, NestFault.FILTER_DUPLICATE_MEMBER);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = ValidationMethod.class, names = {"UNIQUE_KEY", "FULL_COLUMN"})
    @Timeout(180)
    void isolatedNestedMemberUnderWrongParentReportsBothPaths(ValidationMethod method) throws Exception {
        verifyOperators(method, true, null, NestFault.WRONG_PARENT);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = ValidationMethod.class, names = {"UNIQUE_KEY", "FULL_COLUMN"})
    @Timeout(180)
    void isolatedRollupOverflowAppliesOnlyToFullColumnCheck(ValidationMethod method) throws Exception {
        verifyOperators(method, true, null, NestFault.ROLLUP_OVERFLOW);
    }

    @Test @Timeout(180)
    void isolatedLeftJoinRetainsTheUnmatchedFactWithNullProjection() throws Exception {
        verifyOperators(ValidationMethod.FULL_COLUMN,false,"LEFT");
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = ValidationMethod.class, names = {"COUNT", "UNIQUE_KEY", "FULL_COLUMN"})
    @Timeout(180)
    void isolatedFilterAndStaticMapPrepareTheNestRoot(ValidationMethod method) throws Exception {
        verifyOperators(method, true, null, NestFault.NEST_PREFIX);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = ValidationMethod.class, names = {"UNIQUE_KEY", "FULL_COLUMN"})
    @Timeout(180)
    void isolatedFlatDescendantsKeepTheirVisibleMemberPath(ValidationMethod method) throws Exception {
        verifyOperators(method, true, null, NestFault.FLAT_NESTED);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = ValidationMethod.class, names = {"COUNT", "UNIQUE_KEY", "FULL_COLUMN"})
    @Timeout(180)
    void isolatedNestFilterReadsObjectFieldsWithinArrayMembers(ValidationMethod method) throws Exception {
        verifyOperators(method, true, null, NestFault.FILTER_MEMBER_OBJECT);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"UNIQUE_KEY,none", "FULL_COLUMN,none", "UNIQUE_KEY,items", "FULL_COLUMN,checked_items"})
    @Timeout(90)
    void textKeysUseIndependentOrdersForRenamedAndMappedTables(ValidationMethod method, String reversed) throws Exception {
        var artifact = artifact("mongodb");
        ConnectorProvisioner provisioner = id -> artifact;
        try (var f = new NativeValidationOwnerReservationsIT.Fixture();
             var runs = new NativeValidationRuns(f.owners, f.resources, f.process, f.timers);
             var processors = new ValidationProcessorRegistry(f.member, () -> {})) {
            var sourceDb = "text_source_" + f.suffix;
            var targetDb = "text_target_" + f.suffix;
            var input = new SourceResource("input", null, "mongodb",
                    Map.of("uri", MONGO.getReplicaSetUrl(sourceDb), "isUri", true), SourceMode.SNAPSHOT,
                    List.of(TableRef.literal("orders"), TableRef.literal("items")), null, null);
            var dest = new SourceResource("dest", null, "mongodb",
                    Map.of("uri", MONGO.getReplicaSetUrl(targetDb), "isUri", true), null, null, null, null);
            for (var db : List.of(sourceDb, targetDb)) {
                var database = f.raw.getDatabase(db);
                boolean source = db.equals(sourceDb);
                for (var table : List.of("orders", "items")) {
                    var name = source ? table : "checked_" + table;
                    // The renamed direct input always needs its existing text-order compatibility path.
                    boolean english = name.equals("orders") || name.equals(reversed);
                    if (english) database.createCollection(name, new com.mongodb.client.model.CreateCollectionOptions()
                            .collation(com.mongodb.client.model.Collation.builder().locale("en").build()));
                    var rows = database.getCollection(name);
                    for (String id : List.of("a", "B"))
                        rows.insertOne(new Document("_id", id).append(name.equals("checked_items") ? "price" : "amount", 12L));
                    assertThat(rows.find().sort(new Document("_id", 1)).map(row -> row.getString("_id")).into(new ArrayList<>()))
                            .isEqualTo(english ? List.of("a", "B") : List.of("B", "a"));
                }
            }
            var pipeline = (PipelineResource) new io.tapstate.core.dsl.DslParser().parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: input
                    transforms:
                      - {id: priced, type: map, from: input.items, fields: {price: $amount}}
                    serve: {from: [input.orders, priced], sync: [{id: out, source: dest, rename: {prefix: checked_}}]}
                    """);
            try (var permit = io.tapstate.adapters.mongostore.IsolatedValidationWrites.open(MONGO, f.suffix, f.configuration, f.cache)) {
                var service = configuration(f, input, dest, pipeline, artifact, provisioner);
                var choices = new ArrayList<ValidationConfigurationService.Choice>();
                var confirmations = new LinkedHashMap<String, ValidationConfigurationService.Confirmation>();
                for (var table : List.of("orders", "items")) {
                    choices.add(new ValidationConfigurationService.Choice(table, "out", "input", table));
                    confirmations.put(table, new ValidationConfigurationService.Confirmation(UUID.randomUUID().toString(),
                            List.of(new ValidationConfigurationService.Pair("_id", "_id"))));
                }
                var authored = new ValidationConfigurationService.Input("flow", "task", f.task.generation().toString(), "1",
                        method.name(), choices, confirmations);
                String fingerprint;
                try (var evaluation = service.evaluate(authored)) {
                    assertThat(evaluation.view().mappings()).extracting(m -> m.readiness()).containsExactly("AVAILABLE", "AVAILABLE");
                    fingerprint = evaluation.view().fingerprint();
                }
                var command = new ValidationConfigurationService.Save(authored, fingerprint, UUID.randomUUID().toString(), 10, null, false);
                assertThat(service.save("operator", command).outcome()).isEqualTo("APPLIED");
                var comparison = f.tasks.read("flow", "task").orElseThrow().comparison();
                assertThat(comparison.mappings().getFirst().operator()).isNull();
                assertThat(comparison.mappings().getLast().operator().source().strategy()).isEqualTo(ValidationOperatorBinding.Strategy.ORDERED_SCAN);
                for (var db : List.of(sourceDb, targetDb)) f.raw.getDatabase(db).runCommand(new Document("profile", 2));
                var report = runSaved(f, runs, processors, provisioner, new ValidationRunSpec(comparison, ValidationMode.FULL, method));
                if (!reversed.equals("none")) {
                    assertThat(report.terminal()).isEqualTo(ValidationRunState.FAILED);
                    assertThat(report.failure().code()).isEqualTo(ValidationError.READ_PROTOCOL_VIOLATION.code());
                    return;
                }
                assertThat(report.terminal()).as("failure: %s", report.failure()).isEqualTo(ValidationRunState.COMPLETED);
                assertThat(report.rootCount()).isZero();
                for (var db : List.of(sourceDb, targetDb)) {
                    var profile = f.raw.getDatabase(db).getCollection("system.profile");
                    String prefix = db.equals(sourceDb) ? "" : "checked_";
                    assertThat(profile.countDocuments(new Document("command.count", prefix + "orders"))).isPositive();
                    assertThat(profile.countDocuments(new Document("command.count", prefix + "items"))).isZero();
                    assertThat(profile.countDocuments(new Document("command.find", prefix + "items")
                            .append("command.sort._id", 1))).isPositive();
                }
            }
        }
    }


    private static ValidationConfigurationService configuration(NativeValidationOwnerReservationsIT.Fixture f,
            SourceResource input, SourceResource dest, PipelineResource pipeline, ConnectorRef artifact,
            ConnectorProvisioner provisioner) throws Exception {
        var store = f.configuration.artifacts();
        for (var resource : List.<Resource>of(input, pipeline))
            assertThat(store.replace(resource.id(), CanonicalHash.of(store.get(resource.id()).orElseThrow()), resource))
                    .isEqualTo(ArtifactMutation.REPLACED);
        assertThat(store.create(dest)).isEqualTo(ArtifactMutation.CREATED);
        var schemas = f.cache.schemas(f.scope, () -> {});
        for (var resource : List.of(input, dest)) {
            var discovered = new io.tapstate.adapters.pdk.PdkSchemaDiscoverer(provisioner).discoverWithArtifact(
                    new ConnectionConfig(resource.id(), resource.connector(), resource.config()));
            schemas.save(new DiscoveredSourceModel(resource.id(), resource.connector(), System.currentTimeMillis(), discovered.model()),
                    new SchemaStore.Provenance(CanonicalHash.of(resource), artifact.contentHash()), discovered.validationModels());
        }
        var metadata = new NativeValidationMetadata(f.configuration, f.resources, provisioner, Clock.systemUTC(), () -> schemas);
        f.startup = new NativeValidationStartup(org.mockito.Mockito.mock(io.tapstate.runtime.engine.Engine.class),
                org.mockito.Mockito.mock(ValidationPipelineInitials.class), f.configuration, f.cache, f.scope, () -> {}, metadata);
        return new ValidationConfigurationService("cluster", f.tasks, new NativeValidationEvaluation(metadata),
                new ValidationScheduleCalculator(), new AuditGate(event -> {}, Clock.systemUTC()), Clock.systemUTC());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = ValidationMethod.class, names = {"COUNT", "UNIQUE_KEY"})
    @Timeout(90)
    void anUnavailablePreviousValueOnlyBlocksMethodsThatNeedIt(ValidationMethod method) throws Exception {
        var artifact = artifact("mongodb");
        ConnectorProvisioner provisioner = id -> artifact;
        try (var f = new NativeValidationOwnerReservationsIT.Fixture();
             var runs = new NativeValidationRuns(f.owners, f.resources, f.process, f.timers);
             var processors = new ValidationProcessorRegistry(f.member, () -> {});
             var permit = io.tapstate.adapters.mongostore.IsolatedValidationWrites.open(MONGO, f.suffix, f.configuration, f.cache)) {
            var sourceDb = "previous_source_" + f.suffix;
            var targetDb = "previous_target_" + f.suffix;
            var input = new SourceResource("input", null, "mongodb",
                    Map.of("uri", MONGO.getReplicaSetUrl(sourceDb), "isUri", true), SourceMode.SNAPSHOT,
                    List.of(TableRef.literal("orders")), null, null);
            var dest = new SourceResource("dest", null, "mongodb",
                    Map.of("uri", MONGO.getReplicaSetUrl(targetDb), "isUri", true), null, null, null, null);
            f.raw.getDatabase(sourceDb).getCollection("orders").insertOne(new Document("_id", 1L).append("oldId", 101L));
            f.raw.getDatabase(targetDb).getCollection("orders").insertOne(new Document("_id", 2L).append("display", 101L));
            var pipeline = (PipelineResource) new io.tapstate.core.dsl.DslParser().parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: input
                    transforms:
                      - {id: priced, type: map, from: input.orders, fields: {display: '=before.oldId'}}
                    serve: {from: priced, sync: [{id: out, source: dest, match_fields: [_id]}]}
                    """);
            var service = configuration(f, input, dest, pipeline, artifact, provisioner);
            var choices = List.of(new ValidationConfigurationService.Choice("orders", "out", "input", "orders"));
            var confirmations = Map.of("orders", new ValidationConfigurationService.Confirmation(UUID.randomUUID().toString(),
                    List.of(new ValidationConfigurationService.Pair("_id", "_id"))));
            var full = new ValidationConfigurationService.Input("flow", "task", f.task.generation().toString(), "1",
                    "FULL_COLUMN", choices, confirmations);
            var expected = new ValidationConfigurationService.Finding(ValidationError.FULL_HISTORY_INPUT_UNAVAILABLE.code(),
                    Map.of("node", "priced", "field", "oldId"));
            try (var evaluation = service.evaluate(full)) {
                assertThat(evaluation.view().fingerprint()).isNull();
                assertThat(evaluation.view().mappings().getFirst().findings()).containsExactly(expected);
            }
            var refused = service.save("operator", new ValidationConfigurationService.Save(full, "a".repeat(64),
                    UUID.randomUUID().toString(), 10, null, false));
            assertThat(refused.outcome()).isEqualTo("PRECHECK_REQUIRED");
            assertThat(refused.finding()).isEqualTo(expected);
            var authored = new ValidationConfigurationService.Input("flow", "task", f.task.generation().toString(), "1",
                    method.name(), choices, method == ValidationMethod.COUNT ? Map.of() : confirmations);
            String fingerprint;
            try (var evaluation = service.evaluate(authored)) {
                assertThat(evaluation.view().mappings().getFirst().readiness()).isEqualTo("AVAILABLE");
                fingerprint = evaluation.view().fingerprint();
            }
            var command = new ValidationConfigurationService.Save(authored, fingerprint, UUID.randomUUID().toString(), 10, null, false);
            assertThat(service.save("operator", command).outcome()).isEqualTo("APPLIED");
            var comparison = f.tasks.read("flow", "task").orElseThrow().comparison();
            var report = runSaved(f, runs, processors, provisioner, new ValidationRunSpec(comparison, ValidationMode.FULL, method));
            assertThat(report.terminal()).as("failure: %s", report.failure()).isEqualTo(ValidationRunState.COMPLETED);
            if (method == ValidationMethod.UNIQUE_KEY) assertThat(report.rootCount()).isEqualTo(2);
            else assertThat(report.counts()).singleElement().satisfies(pair -> {
                assertThat(pair.sourceCount()).isOne();
                assertThat(pair.targetCount()).isOne();
            });
        }
    }

    @Test @Timeout(90)
    void anIndexedMemberFilterNeedsOrderEvenWhenBothAliasesReadTheSameTable() throws Exception {
        var artifact = artifact("mongodb");
        ConnectorProvisioner provisioner = id -> artifact;
        try (var f = new NativeValidationOwnerReservationsIT.Fixture();
             var permit = io.tapstate.adapters.mongostore.IsolatedValidationWrites.open(MONGO, f.suffix, f.configuration, f.cache)) {
            var source = "tree_source_" + f.suffix;
            var target = "tree_target_" + f.suffix;
            var input = new SourceResource("input", null, "mongodb", Map.of("uri", MONGO.getReplicaSetUrl(source),
                    "isUri", true), SourceMode.SNAPSHOT, List.of(TableRef.literal("orders")), null, null);
            var dest = new SourceResource("dest", null, "mongodb", Map.of("uri", MONGO.getReplicaSetUrl(target),
                    "isUri", true), null, null, null, null);
            f.raw.getDatabase(source).getCollection("orders").insertMany(List.of(
                    new Document("_id", 1L).append("owner", 0L).append("amount", 1L),
                    new Document("_id", 11L).append("owner", 1L).append("amount", 2L),
                    new Document("_id", 12L).append("owner", 1L).append("amount", 7L)));
            f.raw.getDatabase(target).getCollection("orders").insertOne(new Document("_id", 1L));
            var pipeline = (PipelineResource) new io.tapstate.core.dsl.DslParser().parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: input
                    transforms:
                      - id: assembled
                        type: nest
                        from: {o: input.orders, i: input.orders}
                        root:
                          from: o
                          key: [_id]
                          embed: [{from: i, key: [_id], on: {owner: _id}, as: array, path: items, arrayKey: [_id]}]
                      - {id: chosen, type: filter, from: assembled, expr: 'after.items[0].amount >= 5'}
                    serve: {from: chosen, sync: [{id: out, source: dest}]}
                    """);
            var service = configuration(f, input, dest, pipeline, artifact, provisioner);
            var choices = List.of(new ValidationConfigurationService.Choice("orders", "out", "input", "orders"));
            var keys = Map.of("orders", new ValidationConfigurationService.Confirmation(UUID.randomUUID().toString(),
                    List.of(new ValidationConfigurationService.Pair("_id", "_id"))));
            var expected = new ValidationConfigurationService.Finding(ValidationError.FULL_MEMBER_ORDER_UNAVAILABLE.code(),
                    Map.of("node", "chosen", "field", "items[0].amount"));
            for (var method : ValidationMethod.values()) {
                var request = new ValidationConfigurationService.Input("flow", "task", f.task.generation().toString(),
                        "1", method.name(), choices, method == ValidationMethod.COUNT ? Map.of() : keys);
                try (var evaluation = service.evaluate(request)) {
                    assertThat(evaluation.view().fingerprint()).isNull();
                    var mapping = evaluation.view().mappings().getFirst();
                    assertThat(mapping.readiness()).isEqualTo("UNAVAILABLE");
                    assertThat(mapping.findings()).containsExactly(expected);
                }
            }
        }
    }
}
