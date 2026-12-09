package io.tapstate.adapters.pdk;

import io.tapdata.pdk.apis.entity.ExecuteResult;
import io.tapstate.core.common.TapstateType;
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
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PdkSinkKeyConstraintsTest {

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
    void mongoKeyMoveUsesCodedErrorsAndNeverUnsetsFieldsPresentInAfter(@TempDir Path directory) throws Throwable {
        var target = new TargetTable("orders", TARGET.fields(), TARGET.indexes(), null, List.of("owner"));
        var badEvent = io.tapdata.entity.event.dml.TapUpdateRecordEvent.create()
                .table("orders").before(Map.of("owner", 1.5d)).after(Map.of("owner", "ok"));
        assertThatThrownBy(() -> PdkMongoKeyMove.changes("mongodb", target, badEvent))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED);
                    assertThat(failure.args()).containsEntry("connector", "mongodb").containsEntry("table", "orders");
                });

        var captured = new ArrayList<Map<String, Object>>();
        try (var connector = PdkConnector.open("mongodb", IdentityConnectorFixture.ref(directory), Map.of())) {
            connector.functions().supportExecuteCommandFunction((context, command, out) -> {
                captured.add(command.getParams());
                out.accept(new ExecuteResult<>().result(1L));
            });
            var presentAfter = io.tapdata.entity.event.dml.TapUpdateRecordEvent.create()
                    .table("orders")
                    .before(Map.of("owner", "old"))
                    .after(Map.of("owner", "new", "tag", "fresh"))
                    .removedFields(List.of("owner", "tag", "stale"));
            var result = PdkMongoKeyMove.execute(connector, target, presentAfter);
            assertThat(result).isEqualTo(new io.tapstate.spi.sink.WriteResult(1L, 1L));
            assertThat(captured).singleElement().satisfies(params -> {
                @SuppressWarnings("unchecked")
                var opObject = (Map<String, Object>) params.get("opObject");
                assertThat(opObject.get("$unset")).isEqualTo(Map.of("stale", 1));
            });

            connector.functions().supportExecuteCommandFunction((context, command, out) ->
                    out.accept(new ExecuteResult<>().result(0L)));
            assertThat(PdkMongoKeyMove.execute(connector, target, presentAfter))
                    .isEqualTo(new io.tapstate.spi.sink.WriteResult(0L, 0L));

            var unsetMatch = io.tapdata.entity.event.dml.TapUpdateRecordEvent.create()
                    .table("orders")
                    .before(Map.of("owner", "old"))
                    .after(Map.of("id", 1L))
                    .removedFields(List.of("owner"));
            assertThatThrownBy(() -> PdkMongoKeyMove.execute(connector, target, unsetMatch))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, failure ->
                            assertThat(failure.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED));
        }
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
