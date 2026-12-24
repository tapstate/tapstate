package io.tapstate.adapters.pdk;

import io.tapdata.pdk.apis.entity.ExecuteResult;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.spi.capture.SourceOperationObserver;
import io.tapstate.spi.sink.OnFullLoad;
import io.tapstate.spi.sink.TargetKeyConstraints;
import io.tapstate.spi.sink.DdlPolicy;
import io.tapstate.spi.sink.SinkConfig;
import io.tapstate.spi.sink.TargetField;
import io.tapstate.spi.sink.TargetIndex;
import io.tapstate.spi.sink.TargetKeyConstraints;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.sink.WriteMode;
import io.tapstate.spi.sink.WriteResult;
import io.tapstate.spi.sink.internal.NestDeleteWriter.Receipt;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PdkSinkKeyConstraintsTest {

    @Test
    void joinRejectsFactOnlyUniquenessEvenBeforeTheFirstRow() {
        var factOnly = new TargetKeyConstraints(List.of(List.of("order")), true, false, Map.of(), true);
        assertThat(PdkJoinWriter.compatible(factOnly, List.of("order", "line"))).isFalse();
        assertThat(PdkJoinWriter.compatible(factOnly, List.of())).isFalse();
        assertThat(PdkJoinWriter.compatible(factOnly, List.of("order"))).isTrue();
        var generated = new TargetKeyConstraints(List.of(List.of("_id")), true, true, Map.of(), true);
        assertThat(PdkJoinWriter.compatible(generated, List.of())).isTrue();
        assertThat(PdkJoinWriter.compatible(TargetKeyConstraints.unknown(), List.of())).isFalse();
    }

    @Test
    void manualJoinKeysRequireKnownConstraintsButNoMatchingPhysicalIndex() {
        var key = List.of("order");
        var unconstrained = new TargetKeyConstraints(List.of(), true, false, Map.of(), true);
        var generated = new TargetKeyConstraints(List.of(List.of("_id")), true, true, Map.of(), true);
        assertThat(PdkJoinWriter.compatible(unconstrained, key)).isTrue();
        assertThat(PdkJoinWriter.compatible(generated, key)).isTrue();
        assertThat(PdkJoinWriter.compatible(TargetKeyConstraints.unknown(), key)).isFalse();
        assertThat(PdkJoinWriter.compatible(new TargetKeyConstraints(List.of(), false, false, Map.of(), true), key))
                .isFalse();
    }

    @Test
    void primaryRoutingProofRequiresOnePhysicalIdentityIndexAndAssertsNoCollation() {
        Map<String, Object> primary = Map.of("name", "_id_", "spec", Map.of("name", "_id_", "key", Map.of("_id", 1)));
        Map<String, Object> secondary = Map.of("name", "extra", "spec", Map.of("name", "extra", "key", Map.of("code", 1)));
        var known = PdkSinkKeyConstraints.observedPrimaryOnly(List.of(primary), "_id");
        assertThat(known.uniqueKeys()).containsExactly(List.of("_id"));
        assertThat(known.exactScalarEquality()).isFalse();
        assertThat(PdkSinkKeyConstraints.observedPrimaryOnly(List.of(), "_id")).isEqualTo(TargetKeyConstraints.unknown());
        assertThat(PdkSinkKeyConstraints.observedPrimaryOnly(List.of(primary, secondary), "_id"))
                .isEqualTo(TargetKeyConstraints.unknown());
    }
    private static final TargetTable TARGET = new TargetTable("orders",
            List.of(new TargetField("id", "bigint", true, TapstateType.INT64), new TargetField("owner", "varchar", false, TapstateType.STRING)),
            List.of(new TargetIndex(List.of("owner"), true)));

    private static PdkSinkPort observingPort(ConnectorRef ref, List<String> writes) {
        return new PdkSinkPort(id -> ref).withOperationObserver(new SourceOperationObserver() {
            public void completed(Capability capability, Throwable failure) { }
            public void completed(String table, Capability capability, Throwable failure) {
                if (capability == Capability.TARGET_WRITE) writes.add(table);
            }
        });
    }

    @Test
    void refusesACollectionLostBetweenVerificationAndPreparation(@TempDir Path directory) {
        var ref = IdentityConnectorFixture.ref(directory);
        var config = new SinkConfig("mongodb-atlas", Map.of("exists", false), WriteMode.UPSERT, DdlPolicy.FAIL);
        var target = new TargetTable("orders", TARGET.fields(), TARGET.indexes(), null, List.of("owner"));
        var writes = new ArrayList<String>();
        var port = observingPort(ref, writes);
        assertThatThrownBy(() -> port.finishVerifiedPreparation(config, Map.of("stream", target),
                Map.of("stream", evidence -> {}), java.util.Set.of()))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED);
                    assertThat(failure.args()).containsEntry("table", "orders");
                });
        assertThat(writes).isEmpty();
    }

    @Test
    void invalidMatchNamesCannotTriggerPreparationOfAMissingCollection(@TempDir Path directory) {
        var ref = IdentityConnectorFixture.ref(directory);
        var config = new SinkConfig("mongodb-atlas", Map.of("exists", false), WriteMode.UPSERT, DdlPolicy.FAIL);
        var writes = new ArrayList<String>();
        var port = observingPort(ref, writes);
        for (String field : List.of("owner.number", "$number", "order\0number")) {
            var target = new TargetTable("orders", List.of(TARGET.fields().getFirst(),
                    new TargetField(field, "bigint", false, TapstateType.INT64)),
                    List.of(new TargetIndex(List.of(field), true)), null, List.of(field));
            var failure = org.assertj.core.api.Assertions.catchThrowable(() ->
                    port.verifySelectedTables(config, Map.of("orders", target), Map.of("orders", evidence -> {})));
            assertThat(writes).as("target writes for %s", field).isEmpty();
            assertThat(failure).isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, error -> {
                assertThat(error.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED);
                assertThat(error.args()).containsEntry("table", "orders");
            });
        }
    }

    @Test
    void refusesAnIncompatibleExistingKeyOrAnIncompleteTypeCheck(@TempDir Path directory) {
        var target = new TargetTable("orders", TARGET.fields(), TARGET.indexes(), null, List.of("id"));
        try (var connector = PdkConnector.open("mongodb", IdentityConnectorFixture.ref(directory), Map.of())) {
            for (var result : List.of(List.of(), List.of(Map.of("invalid", List.of(Map.of("n", 1)))), List.of(Map.of()))) {
                connector.functions().supportExecuteCommandFunction((context, command, out) ->
                        out.accept(new ExecuteResult<>().result(result)));
                assertThatThrownBy(() -> PdkSinkKeyConstraints.verifyStoredKeys(connector, List.of(target), null))
                        .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED);
                            assertThat(failure.args()).containsEntry("table", "orders");
                        });
            }
        }
    }

    @Test
    void requestsTheCompleteCollectionCatalogThroughTheExistingCommand(@TempDir Path directory) throws Throwable {
        var rows = catalog(Map.of(), List.of(index("_id_", Map.of("_id", 1), Map.of())));
        try (var connector = PdkConnector.open("mongodb", IdentityConnectorFixture.ref(directory), Map.of())) {
            connector.functions().supportExecuteCommandFunction((context, command, out) -> {
                assertThat(command.getCommand()).isEqualTo("aggregate");
                assertThat(command.getParams().get("collection")).isEqualTo("orders");
                assertThat(command.getParams().get("pipeline")).isEqualTo(List.of(Map.of("$listCatalog", Map.of()),
                        Map.of("$project", Map.of("_id", 0, "metadata", "$md", "shardFieldType", Map.of("$type", "$shard")))));
                out.accept(new ExecuteResult<>().result(rows));
            });
            assertThat(PdkSinkKeyConstraints.mongo(PdkSinkKeyConstraints.readCatalog(connector, TARGET.name()), TARGET)
                    .provesTableWideUniqueness()).isTrue();
        }
    }

    @Test
    void includesEveryActualUniqueKeyAndIdentifiesOnlyGeneratedDocumentIdentity() {
        var nonUniqueArray = index("other", Map.of("value", 1), Map.of());
        nonUniqueArray.put("multikey", true);
        var result = PdkSinkKeyConstraints.mongo(catalog(Map.of(), List.of(
                index("_id_", Map.of("_id", 1), Map.of()),
                index("owner_1", Map.of("owner", 1), Map.of("unique", true)),
                index("id_1", Map.of("id", 1), Map.of("unique", true)),
                nonUniqueArray)), TARGET);
        assertThat(result.exactScalarEquality()).isTrue();
        assertThat(result.generatedDocumentIdentity()).isTrue();
        assertThat(result.uniqueKeys()).containsExactly(List.of("_id"), List.of("owner"), List.of("id"));
        var explicit = new TargetTable("orders", List.of(new TargetField("_id", "varchar", true, TapstateType.STRING)));
        assertThat(PdkSinkKeyConstraints.mongo(catalog(Map.of(), List.of(
                index("_id_", Map.of("_id", 1), Map.of()))), explicit).generatedDocumentIdentity()).isFalse();
    }

    @Test
    void explicitRoutingCanClaimATargetOnlyIndexOnlyWithCompleteScalarOutputTypes() {
        var keys = new LinkedHashMap<String, Object>();
        keys.put("owner", 1);
        keys.put("reference", 1);
        var rows = catalog(Map.of(), List.of(
                index("_id_", Map.of("_id", 1), Map.of()),
                index("id_1", Map.of("id", 1), Map.of("unique", true)),
                index("extra", keys, Map.of("unique", true))));
        var missing = new TargetTable("orders", TARGET.fields(), TARGET.indexes(), null, List.of("id"));
        assertThat(PdkSinkKeyConstraints.mongo(rows, missing).exactScalarEquality()).isFalse();
        var fields = new ArrayList<>(TARGET.fields());
        fields.add(new TargetField("reference", "double", false, TapstateType.DOUBLE));
        var unsupported = new TargetTable("orders", fields, TARGET.indexes(), null, List.of("id"));
        assertThat(PdkSinkKeyConstraints.mongo(rows, unsupported).exactScalarEquality()).isFalse();
        fields.set(2, new TargetField("reference", "bigint", false, TapstateType.INT64));
        var target = new TargetTable("orders", fields, TARGET.indexes(), null, List.of("id"));
        var proof = PdkSinkKeyConstraints.mongo(rows, target);
        assertThat(proof.exactScalarEquality()).isTrue();
        assertThat(proof.uniqueKeys()).contains(List.of("owner", "reference"));
        assertThat(proof.fieldTypes()).containsEntry("reference", TapstateType.INT64);
        var inferred = new TargetTable("orders", fields, TARGET.indexes());
        assertThat(PdkSinkKeyConstraints.mongo(rows, inferred).exactScalarEquality()).isFalse();
    }

    @Test
    void oneShardCatalogOrAnOlderResponseCannotAttestCollectionWideUniqueness() {
        var metadata = Map.of("options", Map.of(), "indexes", List.of(
                index("_id_", Map.of("_id", 1), Map.of()), index("id_1", Map.of("id", 1), Map.of("unique", true))));
        var metadataWithShard = Map.of("options", Map.of(), "shard", "sh1RS", "indexes", List.of(
                index("_id_", Map.of("_id", 1), Map.of()), index("id_1", Map.of("id", 1), Map.of("unique", true))));
        for (var row : List.of(Map.of("metadata", metadata, "shardFieldType", "string"),
                Map.of("metadata", metadata),
                Map.of("metadata", metadataWithShard, "shardFieldType", "missing"))) {
            var result = PdkSinkKeyConstraints.mongo(List.of(row), TARGET);
            assertThat(result.exactScalarEquality()).isTrue();
            assertThat(result.uniqueKeys()).contains(List.of("id"));
            assertThat(result.provesTableWideUniqueness()).isFalse();
        }
    }

    @Test
    void streamsSharingATableEachHaveToProveCompatibleFieldTypes(@TempDir Path directory) {
        var rows = catalog(Map.of(), List.of(
                index("_id_", Map.of("_id", 1), Map.of()),
                index("id_1", Map.of("id", 1), Map.of("unique", true))));
        var ref = IdentityConnectorFixture.ref(directory);
        var port = new PdkSinkPort(id -> ref);
        var config = new SinkConfig("mongodb", Map.of("rows", rows), WriteMode.UPSERT, DdlPolicy.FAIL);
        var unsupported = new TargetTable("orders", List.of(new TargetField("id", "double", true, TapstateType.DOUBLE)));
        var streams = new LinkedHashMap<String, TargetTable>();
        streams.put("integral", TARGET);
        streams.put("double", unsupported);

        var evidence = port.inspectTargetConstraints(config, streams);

        assertThat(evidence.get("integral").exactScalarEquality()).isTrue();
        assertThat(evidence.get("double").exactScalarEquality()).isFalse();
        assertThat(port.inspectTargetConstraints(config, streams.reversed())).isEqualTo(evidence);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void refusesAnInvalidExistingOrNewTargetBeforeClearingExistingData(boolean archiveExists, @TempDir Path directory) {
        var catalog = catalog(Map.of(), List.of(index("_id_", Map.of("_id", 1), Map.of()),
                index("id_1", Map.of("id", 1), Map.of("unique", true))));
        var ref = IdentityConnectorFixture.ref(directory);
        var writes = new ArrayList<String>();
        var port = observingPort(ref, writes);
        var config = new SinkConfig("mongodb", Map.of("collections", archiveExists ? List.of("orders", "archive") : List.of("orders"),
                "rows", catalog, "missingCatalogFor", "archive"), WriteMode.UPSERT, DdlPolicy.FAIL, null, null, OnFullLoad.CLEAR, true);
        var streams = Map.of("live", TARGET, "archived", new TargetTable("archive", TARGET.fields(), TARGET.indexes()));
        var checked = new ArrayList<String>();
        var checks = new LinkedHashMap<String, Consumer<TargetKeyConstraints>>();
        for (String stream : List.of("live", "archived")) {
            checks.put(stream, evidence -> {
                checked.add(stream);
                if (!evidence.uniqueKeys().contains(List.of("id"))) throw new IllegalStateException("invalid " + stream);
            });
        }

        assertThatThrownBy(() -> port.prepare(config, streams, checks)).hasRootCauseMessage("invalid archived");
        assertThat(checked).containsExactly("live", "archived");
        assertThat(writes).doesNotContain("orders");
        if (archiveExists) assertThat(writes).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"folded-index", "folded-collection", "sparse", "partial", "building",
            "expression", "dotted", "missing-identity", "duplicate-index", "missing-options", "two-catalogs",
            "prepare-unique", "malformed-unique", "external-unique", "multikey", "missing-multikey", "malformed-multikey"})
    void refusesAnIncompleteCatalogOrUnsupportedEquality(String condition) {
        var options = new LinkedHashMap<String, Object>();
        var specOptions = new LinkedHashMap<String, Object>(Map.of("unique", true));
        Map<String, Object> fields = Map.of("owner", 1);
        switch (condition) {
            case "folded-index" -> specOptions.put("collation", Map.of("locale", "en", "strength", 2));
            case "folded-collection" -> options.put("collation", Map.of("locale", "en", "strength", 2));
            case "sparse" -> specOptions.put("sparse", true);
            case "partial" -> specOptions.put("partialFilterExpression", Map.of("owner", Map.of("$exists", true)));
            case "expression" -> fields = Map.of("owner", "hashed");
            case "dotted" -> fields = Map.of("owner.name", 1);
            case "external-unique" -> fields = Map.of("external", 1);
            case "prepare-unique" -> {
                specOptions.put("unique", false);
                specOptions.put("prepareUnique", true);
            }
            case "malformed-unique" -> specOptions.put("unique", "true");
            default -> { }
        }
        var unique = index("owner_1", fields, specOptions);
        if (condition.equals("building")) unique.put("ready", false);
        if (condition.equals("multikey")) unique.put("multikey", true);
        if (condition.equals("missing-multikey")) unique.remove("multikey");
        if (condition.equals("malformed-multikey")) unique.put("multikey", "false");
        var indexes = new ArrayList<Map<String, Object>>();
        if (!condition.equals("missing-identity")) indexes.add(index("_id_", Map.of("_id", 1), Map.of()));
        indexes.add(unique);
        if (condition.equals("duplicate-index")) indexes.add(unique);
        var rows = catalog(options, indexes);
        if (condition.equals("missing-options")) rows = List.of(Map.of("metadata", Map.of("indexes", indexes)));
        if (condition.equals("two-catalogs")) rows = List.of(rows.getFirst(), rows.getFirst());
        var result = PdkSinkKeyConstraints.mongo(rows, TARGET);
        assertThat(result.exactScalarEquality()).isFalse();
        assertThat(result.uniqueKeys()).isEmpty();
    }

    @Test
    void verifyStoredKeysRejectsUnsupportedMatchFieldTypeWithCodedError(@TempDir Path directory) {
        var target = new TargetTable("orders",
                List.of(new TargetField("score", "double", false, TapstateType.DOUBLE)),
                List.of(), null, List.of("score"));
        try (var connector = PdkConnector.open("mongodb", IdentityConnectorFixture.ref(directory), Map.of())) {
            assertThatThrownBy(() -> PdkSinkKeyConstraints.verifyStoredKeys(connector, List.of(target), null))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED);
                        assertThat(failure.args()).containsEntry("connector", "mongodb").containsEntry("table", "orders");
                    });
        }
    }

    @Test
    void validatesMongoMatchFieldNamesEvenForNonUniqueTargets() {
        for (String bad : List.of("a.b", "$owner", "a\0b")) {
            var nonUnique = new TargetTable("orders",
                    List.of(new TargetField(bad, "string", false, TapstateType.STRING)),
                    List.of(), null, List.of(bad), null, false, false);
            assertThatThrownBy(() -> PdkSinkKeyConstraints.validateMatchFieldNames("mongodb", nonUnique))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED);
                        assertThat(failure.args()).containsEntry("connector", "mongodb").containsEntry("table", "orders");
                    });
        }
        var jdbcDot = new TargetTable("orders",
                List.of(new TargetField("a.b", "varchar", false, TapstateType.STRING)),
                List.of(), null, List.of("a.b"), null, false, false);
        PdkSinkKeyConstraints.validateMatchFieldNames("postgres", jdbcDot);
    }

    @Test
    void fallsBackWhenServerRejectsListCatalogWithAtlasOrAuthorizationError(@TempDir Path directory) throws Throwable {
        var fallbackRows = catalog(Map.of(), List.of(
                index("_id_", Map.of("_id", 1), Map.of()),
                index("owner_1", Map.of("owner", 1), Map.of("unique", true))));
        var expectedSettings = Map.<String, Object>of("isUri", true, "uri", "mongodb://example.invalid/orders_db");
        List<Throwable> restrictedFailures = List.of(
                new CodedServerFailure(8000, "$listCatalog is not allowed or the syntax is incorrect"),
                new CodedServerFailure(13, "not authorized on orders_db to execute command"),
                new CodedServerFailure(40324, "Unrecognized pipeline stage name: '$listCatalog'"),
                new RuntimeException("Command failed with error 8000 (AtlasError): '$listCatalog is not allowed'"));
        try (var connector = PdkConnector.open("mongodb-atlas", IdentityConnectorFixture.ref(directory), expectedSettings)) {
            for (Throwable failure : restrictedFailures) {
                var calls = new ArrayList<String>();
                connector.functions().supportExecuteCommandFunction((context, command, out) ->
                        out.accept(new ExecuteResult<>().error(failure)));
                MongoCatalogFallback fallback = (settings, table) -> {
                    assertThat(settings).isEqualTo(expectedSettings);
                    calls.add(table);
                    return fallbackRows.stream().<Map<Object, Object>>map(LinkedHashMap::new).toList();
                };
                var rows = PdkSinkKeyConstraints.readCatalog(connector, TARGET.name(), fallback);
                var proof = PdkSinkKeyConstraints.mongo(rows, TARGET);
                assertThat(calls).containsExactly("orders");
                assertThat(proof.provesTableWideUniqueness()).isTrue();
                assertThat(proof.uniqueKeys()).containsExactly(List.of("_id"), List.of("owner"));
            }
        }
    }

    @Test
    void doesNotInvokeFallbackOnTransientFailuresOrCodedFencingErrors(@TempDir Path directory) {
        var transientErrors = List.<Throwable>of(
                new IllegalStateException("socket reset while reading reply"),
                new io.tapstate.core.common.TapstateException(ConnectorError.TARGET_IDENTITY_CHECK_FAILED,
                        Map.of("connector", "mongodb-atlas", "table", "orders", "detail", "fenced"), null));
        try (var connector = PdkConnector.open("mongodb-atlas", IdentityConnectorFixture.ref(directory), Map.of())) {
            for (Throwable error : transientErrors) {
                var invoked = new java.util.concurrent.atomic.AtomicBoolean();
                connector.functions().supportExecuteCommandFunction((context, command, out) ->
                        out.accept(new ExecuteResult<>().error(error)));
                MongoCatalogFallback fallback = (settings, table) -> {
                    invoked.set(true);
                    return List.of();
                };
                assertThatThrownBy(() -> PdkSinkKeyConstraints.readCatalog(connector, TARGET.name(), fallback))
                        .isSameAs(error);
                assertThat(invoked.get()).isFalse();
            }
        }
    }

    @Test
    void emptyOrRestrictedFallbackCatalogFailsClosed(@TempDir Path directory) throws Throwable {
        try (var connector = PdkConnector.open("mongodb-atlas", IdentityConnectorFixture.ref(directory), Map.of())) {
            connector.functions().supportExecuteCommandFunction((context, command, out) ->
                    out.accept(new ExecuteResult<>().error(new CodedServerFailure(8000, "$listCatalog is not allowed"))));
            var empty = PdkSinkKeyConstraints.readCatalog(connector, TARGET.name(), (settings, table) -> List.of());
            assertThat(PdkSinkKeyConstraints.mongo(empty, TARGET).exactScalarEquality()).isFalse();

            var shardedRow = new LinkedHashMap<Object, Object>(Map.of(
                    "shardFieldType", "object",
                    "metadata", Map.of("options", Map.of(), "indexes", List.of(
                            index("_id_", Map.of("_id", 1), Map.of()),
                            index("owner_1", Map.of("owner", 1), Map.of("unique", true))))));
            var sharded = PdkSinkKeyConstraints.readCatalog(connector, TARGET.name(), (settings, table) -> List.of(shardedRow));
            assertThat(PdkSinkKeyConstraints.mongo(sharded, TARGET).provesTableWideUniqueness()).isFalse();
        }
    }

    @Test
    void relationalSelectedKeyVerificationInspectsPostgresUniqueIndexesAndRejectsUnsupportedConnectors(
            @TempDir Path directory) throws Throwable {
        assertThat(PdkSinkPort.supportsSelectedKeyVerification("mongodb-atlas")).isTrue();
        assertThat(PdkSinkPort.supportsSelectedKeyVerification("postgres")).isTrue();
        assertThat(PdkSinkPort.supportsSelectedKeyVerification("mysql")).isTrue();
        assertThat(PdkSinkPort.supportsSelectedKeyVerification("oracle")).isFalse();
        assertThat(PdkSinkPort.supportsSelectedKeyVerification(null)).isFalse();

        var pgTarget = new TargetTable("orders", List.of(
                new TargetField("id", "bigint", true, TapstateType.INT64),
                new TargetField("order_no", "varchar", false, TapstateType.STRING)),
                List.of(), null, List.of("order_no"), "origin-hash", true, true);
        var pgValidRow = new LinkedHashMap<Object, Object>();
        pgValidRow.put("index_name", "uq_order_no");
        pgValidRow.put("is_valid", true);
        pgValidRow.put("is_ready", true);
        pgValidRow.put("predicate", null);
        pgValidRow.put("expressions", null);
        pgValidRow.put("int64_columns_json", null);
        pgValidRow.put("deterministic", true);
        pgValidRow.put("columns_json", "[\"order_no\"]");

        // 1. Existing Postgres table with valid unique index passes checkExisting, inspect (including cache hit),
        //    PdkSinkPort.prepare (skipping Mongo $expr verifyStoredKeys), and inspectTargetConstraints.
        var pgIntTarget = new TargetTable("orders", List.of(
                new TargetField("id", "bigint", true, TapstateType.INT64),
                new TargetField("order_no", "varchar", false, TapstateType.STRING)),
                List.of(), null, List.of("id"), "origin-hash", true, false);
        try (var pg = PdkConnector.open("postgres", IdentityConnectorFixture.ref(directory), Map.of())) {
            pg.functions().supportGetTableNamesFunction((ctx, size, out) -> out.accept(List.of("orders")));
            var queries = new java.util.concurrent.atomic.AtomicInteger();
            pg.functions().supportExecuteCommandFunction((ctx, cmd, out) -> {
                queries.incrementAndGet();
                out.accept(new ExecuteResult<>().result(List.of(pgValidRow)));
            });
            var checked = new java.util.ArrayList<TargetKeyConstraints>();
            var missing = PdkSinkKeyConstraints.checkExisting(pg, Map.of("orders", pgTarget),
                    Map.of("orders", checked::add), null, false);
            assertThat(missing).isEmpty();
            assertThat(checked).singleElement().satisfies(constraints -> {
                assertThat(constraints.exactScalarEquality()).isTrue();
                assertThat(constraints.provesTableWideUniqueness()).isTrue();
                assertThat(constraints.uniqueKeys()).containsExactly(List.of("order_no"));
                assertThat(constraints.fieldTypes()).containsEntry("order_no", TapstateType.STRING);
            });
            var cache = new java.util.HashMap<String, Object>();
            int beforeCache = queries.get();
            assertThat(PdkSinkKeyConstraints.inspect(pg, pgTarget, cache, null).exactScalarEquality()).isTrue();
            assertThat(PdkSinkKeyConstraints.inspect(pg, pgTarget, cache, null).exactScalarEquality()).isTrue();
            assertThat(queries.get() - beforeCache).isEqualTo(1);
        }

        // 1b. checkExisting falls back to discoverSchema on relational connectors when GetTableNamesFunction is absent,
        //     while still failing on flexible (MongoDB) connectors without GetTableNamesFunction.
        try (var pg = PdkConnector.open("postgres", IdentityConnectorFixture.ref(directory), Map.of())) {
            pg.functions().supportGetTableNamesFunction(null);
            pg.functions().supportExecuteCommandFunction((ctx, cmd, out) ->
                    out.accept(new ExecuteResult<>().result(List.of(pgValidRow))));
            var checked = new java.util.ArrayList<TargetKeyConstraints>();
            assertThat(PdkSinkKeyConstraints.checkExisting(pg, Map.of("orders", pgTarget),
                    Map.of("orders", checked::add), null, false)).isEmpty();
            assertThat(checked).singleElement().satisfies(c -> assertThat(c.exactScalarEquality()).isTrue());
        }
        try (var mongo = PdkConnector.open("mongodb-atlas", IdentityConnectorFixture.ref(directory), Map.of())) {
            mongo.functions().supportGetTableNamesFunction(null);
            assertThatThrownBy(() -> PdkSinkKeyConstraints.checkExisting(mongo, Map.of("orders", pgTarget),
                    Map.of("orders", ignored -> {}), null, false))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("target collection metadata is unavailable");
        }

        // 1c. PdkSinkPort.prepare and inspectTargetConstraints verify Postgres unique indexes end to end
        //     without invoking MongoDB $expr aggregation, and degrade to unknown on query errors.
        var pgRef = IdentityConnectorFixture.ref(directory);
        var pgPort = new PdkSinkPort(id -> pgRef);
        var pgConfig = new SinkConfig("postgres", Map.of("rows", List.of(pgValidRow)), WriteMode.UPSERT, DdlPolicy.FAIL);
        var portChecked = new java.util.ArrayList<TargetKeyConstraints>();
        pgPort.prepare(pgConfig, Map.of("orders", pgTarget), Map.of("orders", portChecked::add));
        assertThat(portChecked).singleElement().satisfies(c -> {
            assertThat(c.exactScalarEquality()).isTrue();
            assertThat(c.uniqueKeys()).containsExactly(List.of("order_no"));
        });
        assertThat(pgPort.inspectTargetConstraints(pgConfig, Map.of("orders", pgTarget)).get("orders")
                .uniqueKeys()).containsExactly(List.of("order_no"));
        var failingConfig = new SinkConfig("postgres", Map.of("rows", List.of("not-a-row")), WriteMode.UPSERT, DdlPolicy.FAIL);
        assertThat(pgPort.inspectTargetConstraints(failingConfig, Map.of("orders", pgTarget)).get("orders")
                .exactScalarEquality()).isFalse();

        // 2. Existing Postgres table without unique index on match_fields returns unknown constraints (rejected by caller).
        try (var pg = PdkConnector.open("postgres", IdentityConnectorFixture.ref(directory), Map.of())) {
            pg.functions().supportExecuteCommandFunction((ctx, cmd, out) ->
                    out.accept(new ExecuteResult<>().result(List.of())));
            var constraints = PdkSinkKeyConstraints.inspect(pg, pgTarget, new java.util.HashMap<>(), null);
            assertThat(constraints.exactScalarEquality()).isFalse();
            assertThat(constraints.uniqueKeys()).isEmpty();
        }

        // 3. Unsupported connector fails closed with unknown constraints.
        try (var oracle = PdkConnector.open("oracle", IdentityConnectorFixture.ref(directory), Map.of())) {
            var constraints = PdkSinkKeyConstraints.inspect(oracle, pgTarget, new java.util.HashMap<>(), null);
            assertThat(constraints.exactScalarEquality()).isFalse();
        }

        // 4. Relational edge cases: INT64 passes, while null/empty evidence, absent match_fields,
        //    and non-scalar field type all fail closed.
        var idEvidence = new PdkIdentityIndexes.Evidence(List.of(List.of("id")), false, Set.of("id"));
        assertThat(PdkSinkKeyConstraints.relational(idEvidence, pgIntTarget).fieldTypes())
                .containsEntry("id", TapstateType.INT64);
        assertThat(PdkSinkKeyConstraints.relational(null, pgTarget).exactScalarEquality()).isFalse();
        assertThat(PdkSinkKeyConstraints.relational(idEvidence, TARGET).exactScalarEquality()).isFalse();
        var badFieldTarget = new TargetTable("orders", List.of(
                new TargetField("id", "bigint", true, TapstateType.INT64),
                new TargetField("amount", "double", false, TapstateType.DOUBLE)),
                List.of(), null, List.of("amount"), "origin-hash", true, false);
        var evidence = new PdkIdentityIndexes.Evidence(List.of(List.of("amount")), false, Set.of());
        assertThat(PdkSinkKeyConstraints.relational(evidence, badFieldTarget).exactScalarEquality()).isFalse();
    }

    @Test
    void rootDeleteOwnershipRequiresReadsFromThePrimary() {
        assertThat(PdkNestDelete.readsPrimary(Map.of("readPreference", "primary"))).isTrue();
        assertThat(PdkNestDelete.readsPrimary(Map.of("readPreference", "secondary"))).isFalse();
        assertThat(PdkNestDelete.readsPrimary(Map.of("uri", "mongodb://localhost/orders"))).isTrue();
        assertThat(PdkNestDelete.readsPrimary(Map.of("uri", "mongodb://localhost/orders?readPreference=primary"))).isTrue();
        assertThat(PdkNestDelete.readsPrimary(Map.of("uri", "mongodb://localhost/orders?readPreference=secondary"))).isFalse();
        assertThat(PdkNestDelete.readsPrimary(Map.of("uri", "mongodb://localhost/orders?read%50reference=nearest"))).isFalse();
        assertThat(PdkNestDelete.readsPrimary(Map.of("uri", "mongodb://localhost/orders?readPreference"))).isFalse();
        assertThat(PdkNestDelete.readsPrimary(Map.of("uri", "mongodb://localhost/orders?replicaSet=rs0"))).isTrue();
        String ipv6 = "mongodb://[2001:db8::1]:27017,[2001:db8::2]:27017/orders";
        assertThat(PdkNestDelete.readsPrimary(Map.of("uri", ipv6))).isTrue();
        assertThat(PdkNestDelete.readsPrimary(Map.of("uri", ipv6 + "?replicaSet=rs0"))).isTrue();
        assertThat(PdkNestDelete.readsPrimary(Map.of("uri", ipv6 + "?replicaSet=rs0&readPreference=primary"))).isTrue();
        assertThat(PdkNestDelete.readsPrimary(Map.of("uri", ipv6 + "?replicaSet=rs0&readPreference=secondary"))).isFalse();
        assertThat(PdkNestDelete.readsPrimary(Map.of("uri", ipv6 + "?replicaSet=rs0;read%50reference=nearest"))).isFalse();
        assertThat(PdkNestDelete.readsPrimary(Map.of("uri", "  "))).isTrue();
        assertThat(PdkNestDelete.readsPrimary(Map.of("host", "localhost", "additionalString", "readPreference=secondaryPreferred"))).isFalse();
    }

    @Test
    void guardedDeleteRestoresBigIntegerOwnershipAndReplaysTheOriginalReceipt(@TempDir Path directory)
            throws Exception {
        var target = new TargetTable("orders", TARGET.fields(), TARGET.indexes(), null, List.of("owner"));
        var config = new SinkConfig("mongodb", Map.of(), WriteMode.UPSERT, DdlPolicy.FAIL, target,
                new PipelineNode("flow", "orders-sink"));
        var input = io.tapdata.entity.event.dml.TapDeleteRecordEvent.create().table("stream")
                .before(Map.of("owner", "Ada", "id", java.math.BigInteger.valueOf(Long.MAX_VALUE)));
        var row = TapEventCodec.decodeChange(input, new io.tapdata.entity.codec.TapCodecsRegistry(), Map.of())
                .withPosition(new ChainPosition(new SourceOrder(1, 1), "delete"));
        var receipt = new AtomicReference<byte[]>();
        Receipt saved = new Receipt() {
            @Override public Optional<byte[]> load(String node) { return Optional.ofNullable(receipt.get()); }
            @Override public void save(String node, byte[] bytes) { assertThat(receipt.compareAndSet(null, bytes)).isTrue(); }
        };
        var commands = new ArrayList<String>();
        try (var connector = PdkConnector.open("mongodb", IdentityConnectorFixture.ref(directory), Map.of());
             var writer = new PdkSinkWriter(connector, (context, events, table, reply) -> {
                 throw new AssertionError("unexpected unguarded delete");
             }, config, Map.of(row.src(), target), null, true)) {
            connector.functions().supportExecuteCommandFunction((context, command, out) -> {
                commands.add(command.getCommand());
                if ("aggregate".equals(command.getCommand())) {
                    var hit = Map.of("nativeType", "objectId", "identity", "0123456789abcdef01234567");
                    out.accept(new ExecuteResult<>().result(List.of(Map.of("hits", receipt.get() == null ? List.of(hit) : List.of()))));
                } else {
                    assertThat(receipt.get()).isNotNull();
                    var owner = Map.of("$eq", List.of("$owner", Map.of("$literal", "Ada")));
                    var id = Map.of("$eq", List.of("$id", Map.of("$literal", Map.of("$numberLong", "9223372036854775807"))));
                    assertThat(command.getParams()).containsEntry("filter", Map.of("$and", List.of(
                            Map.of("_id", Map.of("$oid", "0123456789abcdef01234567")),
                            Map.of("$expr", Map.of("$and", List.of(owner, id))))));
                    out.accept(new ExecuteResult<Long>().result(commands.size() == 2 ? 1L : 0L));
                }
            });
            assertThat(writer.deleteNestRoot(row, false, List.of("id"), saved).toCompletableFuture().join())
                    .isEqualTo(new WriteResult(1, 1));
            var legacy = Envelope.delete(1, "stream", Map.of("owner", "Ada", "id", Long.MAX_VALUE), null)
                    .withPositions(row.positions());
            assertThat(writer.deleteNestRoot(legacy, true, List.of("id"), saved).toCompletableFuture().join())
                    .isEqualTo(new WriteResult(0, 1));
            assertThat(commands).containsExactly("aggregate", "execute", "execute", "aggregate");
        }
    }

    @Test
    void rootDeletePersistsTheOriginalIdBeforeWritingAndReusesItAfterALostResponse(@TempDir Path directory)
            throws Throwable {
        var target = new TargetTable("orders", TARGET.fields(), TARGET.indexes(), null, List.of("owner"));
        var row = io.tapstate.core.event.Envelope.delete(1, "stream", Map.of("owner", "Ada", "id", 51L), null)
                .withPosition(new io.tapstate.core.event.ChainPosition(new io.tapstate.core.event.SourceOrder(1, 1), "delete"));
        String original = "0123456789abcdef01234567";
        var persisted = new java.util.concurrent.atomic.AtomicReference<byte[]>();
        var receipt = new io.tapstate.spi.sink.internal.NestDeleteWriter.Receipt() {
            @Override public java.util.Optional<byte[]> load(String node) {
                return java.util.Optional.ofNullable(persisted.get());
            }
            @Override public void save(String node, byte[] bytes) {
                assertThat(node).isEqualTo("orders");
                assertThat(persisted.compareAndSet(null, bytes)).isTrue();
            }
        };
        try (var connector = PdkConnector.open("mongodb", IdentityConnectorFixture.ref(directory), Map.of())) {
            var delete = new PdkNestDelete(connector, target, "orders");
            var commands = new ArrayList<String>();
            var expectLostResponse = new java.util.concurrent.atomic.AtomicBoolean(true);
            connector.functions().supportExecuteCommandFunction((context, command, out) -> {
                commands.add(command.getCommand());
                if (command.getCommand().equals("aggregate")) {
                    if (expectLostResponse.get()) {
                        out.accept(new ExecuteResult<>().result(List.of(Map.of("hits",
                                List.of(Map.of("nativeType", "objectId", "identity", original))))));
                    } else {
                        out.accept(new ExecuteResult<>().result(List.of(Map.of("hits", List.of()))));
                    }
                    return;
                }
                assertThat(persisted.get()).isNotNull();
                assertThat(command.getParams()).containsEntry("op", "delete").containsEntry("collection", "orders");
                assertThat(command.getParams()).containsEntry("filter", Map.of("$and", List.of(
                        Map.of("_id", Map.of("$oid", original)), Map.of("$expr", Map.of("$and", List.of(
                                Map.of("$eq", List.of("$owner", Map.of("$literal", "Ada"))),
                                Map.of("$eq", List.of("$id", Map.of("$literal", Map.of("$numberLong", "51"))))))))));
                if (expectLostResponse.get()) throw new IllegalStateException("lost response");
                out.accept(new ExecuteResult<Long>().result(0L));
            });
            assertThatThrownBy(() -> delete.execute(row, row.before(), false, List.of("id"), receipt))
                    .hasMessage("lost response");
            assertThat(commands).containsExactly("aggregate", "execute");
            commands.clear();
            expectLostResponse.set(false);
            assertThat(delete.execute(row, row.before(), true, List.of("id"), receipt))
                    .isEqualTo(new io.tapstate.spi.sink.WriteResult(0, 1));
            assertThat(commands).containsExactly("execute", "aggregate");

            commands.clear();
            persisted.set(null);
            assertThatThrownBy(() -> delete.execute(row, row.before(), true, List.of("id"), receipt))
                    .isInstanceOf(PdkNestDelete.Unproven.class);
            assertThat(commands).isEmpty();
        }
    }

    @Test
    void rootDeleteDoesNotWriteWhenTheLookupCannotProveOneNativeId(@TempDir Path directory) {
        var target = new TargetTable("orders", TARGET.fields(), TARGET.indexes(), null, List.of("owner"));
        var row = Envelope.delete(1, "stream", Map.of("owner", "Ada"), null)
                .withPosition(new ChainPosition(new SourceOrder(1, 1), "delete"));
        var candidate = Map.of("nativeType", "objectId", "identity", "0123456789abcdef01234567");
        List<List<Map<String, Object>>> replies = List.of(List.of(), List.of(Map.of("hits", "missing array")),
                List.of(Map.of("hits", List.of())), List.of(Map.of("hits", List.of(candidate, candidate))),
                List.of(Map.of("hits", List.of("not a document"))),
                List.of(Map.of("hits", List.of(Map.of("nativeType", "string", "identity", candidate.get("identity"))))),
                List.of(Map.of("hits", List.of(Map.of("nativeType", "objectId", "identity", 1)))),
                List.of(Map.of("hits", List.of(Map.of("nativeType", "objectId", "identity", "truncated")))));
        Receipt receipt = new Receipt() {
            @Override public Optional<byte[]> load(String node) { return Optional.empty(); }
            @Override public void save(String node, byte[] bytes) {
                throw new AssertionError("An unproven identity must not be recorded");
            }
        };
        try (var connector = PdkConnector.open("mongodb", IdentityConnectorFixture.ref(directory), Map.of())) {
            var delete = new PdkNestDelete(connector, target, "sink");
            for (var reply : replies) {
                connector.functions().supportExecuteCommandFunction((context, command, out) -> {
                    assertThat(command.getCommand()).isEqualTo("aggregate");
                    out.accept(new ExecuteResult<>().result(reply));
                });
                assertThatThrownBy(() -> delete.execute(row, row.before(), false, List.of("owner"), receipt))
                        .as("lookup reply %s", reply).isInstanceOf(PdkNestDelete.Unproven.class);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "mongodb://[2001:db8::1]:27017,[2001:db8::2]:27017/orders?replicaSet=rs0"})
    void rootDeleteWriterRefusesReplayWhenTheOriginalIdStillExistsUnderDifferentOwnership(String uri, @TempDir Path directory)
            throws Exception {
        var target = new TargetTable("orders", TARGET.fields(), TARGET.indexes(), null, List.of("owner"));
        var config = new SinkConfig("mongodb", uri.isEmpty() ? Map.of() : Map.of("uri", uri), WriteMode.UPSERT, DdlPolicy.FAIL, target,
                new PipelineNode("flow", "orders-sink"));
        var row = Envelope.delete(1, "stream", Map.of("owner", "Ada", "id", 51), null)
                .withPosition(new ChainPosition(new SourceOrder(1, 1), "delete"));
        var nativeId = "0123456789abcdef01234567";
        var saved = new AtomicReference<byte[]>();
        Receipt receipt = new Receipt() {
            @Override public Optional<byte[]> load(String node) { return Optional.ofNullable(saved.get()); }
            @Override public void save(String node, byte[] bytes) {
                assertThat(node).isEqualTo("orders-sink");
                assertThat(saved.compareAndSet(null, bytes)).isTrue();
            }
        };
        var commands = new ArrayList<String>();
        try (var connector = PdkConnector.open("mongodb", IdentityConnectorFixture.ref(directory), Map.of());
                var writer = new PdkSinkWriter(connector, (context, events, table, reply) -> {
                    throw new AssertionError("A guarded delete must not use an ordinary target write");
                }, config, Map.of(row.src(), target), null, true)) {
            connector.functions().supportExecuteCommandFunction((context, command, out) -> {
                commands.add(command.getCommand());
                if ("aggregate".equals(command.getCommand())) {
                    out.accept(new ExecuteResult<>().result(List.of(Map.of("hits",
                            List.of(Map.of("nativeType", "objectId", "identity", nativeId))))));
                } else {
                    assertThat(saved.get()).isNotNull();
                    out.accept(new ExecuteResult<Long>().result(commands.getFirst().equals("aggregate") ? 1L : 0L));
                }
            });
            assertThat(writer.deleteNestRoot(row, false, List.of("id"), receipt).toCompletableFuture().join())
                    .isEqualTo(new WriteResult(1, 1));
            assertThat(commands).containsExactly("aggregate", "execute");
            commands.clear();
            assertThatThrownBy(() -> writer.deleteNestRoot(row, true, List.of("id"), receipt).toCompletableFuture().join())
                    .cause().isInstanceOfSatisfying(TapstateException.class, error -> {
                        assertThat(error.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED);
                        assertThat(error.args().get("detail").toString()).contains("different ownership fields");
                    });
            assertThat(commands).containsExactly("execute", "aggregate");
            commands.clear();
            assertThatThrownBy(() -> writer.deleteNestRoot(row, true, List.of(), receipt).toCompletableFuture().join())
                    .cause().isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED));
            assertThat(commands).isEmpty();

            var disconnect = new IllegalStateException("target disconnected");
            connector.functions().supportExecuteCommandFunction((context, command, out) -> {
                assertThat(command.getCommand()).isEqualTo("execute");
                out.accept(new ExecuteResult<>().error(disconnect));
            });
            assertThatThrownBy(() -> writer.deleteNestRoot(row, true, List.of("id"), receipt).toCompletableFuture().join())
                    .cause().isInstanceOfSatisfying(TapstateException.class, error -> {
                        assertThat(error.code()).isEqualTo(ConnectorError.WRITE_FAILED);
                        assertThat(error).hasCause(disconnect);
                    });
            for (Object count : List.of(-1L, 2L, "unknown count")) {
                connector.functions().supportExecuteCommandFunction((context, command, out) -> {
                    assertThat(command.getCommand()).isEqualTo("execute");
                    out.accept(null);
                    out.accept(new ExecuteResult<>().result(count));
                });
                assertThatThrownBy(() -> writer.deleteNestRoot(row, true, List.of("id"), receipt).toCompletableFuture().join())
                        .cause().isInstanceOfSatisfying(TapstateException.class, error -> {
                            assertThat(error.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED);
                            assertThat(error.args().get("detail").toString()).contains("conditional delete was not confirmed");
                        });
            }
        }
    }

    private static final class CodedServerFailure extends RuntimeException {
        private final int errorCode;

        private CodedServerFailure(int errorCode, String message) {
            super(message);
            this.errorCode = errorCode;
        }

        public int getErrorCode() {
            return errorCode;
        }
    }

    private static Map<String, Object> index(String name, Map<String, Object> fields, Map<String, Object> extra) {
        var spec = new LinkedHashMap<String, Object>(extra);
        spec.put("name", name);
        spec.put("key", fields);
        return new LinkedHashMap<>(Map.of("ready", true, "multikey", false, "spec", spec));
    }

    private static List<Map<String, Object>> catalog(Map<String, Object> options, List<Map<String, Object>> indexes) {
        return List.of(Map.of("shardFieldType", "missing", "metadata", Map.of("options", options, "indexes", indexes)));
    }
}
