package io.tapstate.app;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.DeserializationFeature;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.dsl.EditStreamCache;
import io.tapstate.core.dsl.NodeColumns;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.SchemaStore;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** One captured source definition and physical model per connection for the entire edit or candidate. */
final class DraftModelInputs implements ArtifactStore {
    private static final ObjectMapper JSON = new ObjectMapper().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
    private final ArtifactStore artifacts;
    private final SchemaStore schemas;
    private final Map<String, Optional<Resource>> definitions = new HashMap<>();
    private final Map<String, Optional<SourceModel>> models = new HashMap<>();
    private final Map<String, Map<String, SourceTable>> tables = new HashMap<>();
    private final Map<List<String>, String> physical = new HashMap<>();
    record Materialized(TargetTable table, NodeColumns columns) {}
    private final Map<List<String>, Materialized> materialized = new HashMap<>();
    private final Map<List<String>, TargetTable> assemblies = new HashMap<>();
    record SavedOutput(NodeColumns columns, TargetTable assemblyBase) {}

    final DraftModelCheckpoints<SavedOutput> checkpoints = new DraftModelCheckpoints<>(stage -> {
        try {
            var state = JSON.readTree(stage.stateJson());
            if (state.has("assemblyBase")) {
                return new SavedOutput(null, JSON.treeToValue(state.required("assemblyBase"), TargetTable.class));
            }
            return new SavedOutput(JSON.treeToValue(state, NodeColumns.class), null);
        } catch (JsonProcessingException | IllegalArgumentException invalid) {
            return null;
        }
    });
    final EditStreamCache<NodeColumns> stages = new EditStreamCache<>();
    private final Optional<String> managedSource;

    DraftModelInputs(ArtifactStore artifacts, SchemaStore schemas) {
        this.artifacts = artifacts;
        this.schemas = schemas;
        this.managedSource = artifacts.managedDefaultSourceId();
    }

    void captureDefinitions(java.util.Set<String> ids) {
        var loaded = artifacts.getAll(ids);
        ids.forEach(id -> definitions.put(id, Optional.ofNullable(loaded.get(id))));
    }

    SourceModel model(SourceResource source) {
        return models.computeIfAbsent(source.id(), id -> Optional.ofNullable(SourceDiscovery.matched(schemas.get(id), source)))
                .orElse(null);
    }

    SourceTable table(String id, String name) {
        var source = get(id).filter(SourceResource.class::isInstance).map(SourceResource.class::cast).orElse(null);
        var model = source == null ? null : model(source);
        return model == null ? null : tableIndex(source.id(), model).get(name);
    }

    private Map<String, SourceTable> tableIndex(String sourceId, SourceModel model) {
        return tables.computeIfAbsent(sourceId, ignored -> TargetModelResolver.tablesByName(model));
    }

    SourceTableSelection.Names outputNames(SourceResource source, SourceModel model) {
        return SourceTableSelection.forIndexedOutputNames(source, model == null ? null : tableIndex(source.id(), model).keySet());
    }

    String physicalFingerprint(String source, String name) {
        return physical.computeIfAbsent(List.of(source, name), key -> {
            var table = table(source, name);
            if (table == null) return CanonicalHash.ofText(JsonWriter.write(List.of(source, name, "undiscovered")));
            var shape = new SourceTable(name, table.fields(), table.primaryKey(), table.indexes());
            return CanonicalHash.ofText(json(List.of(source, shape)));
        });
    }

    /** A downstream target rename can reuse the exact producer model already calculated in this edit. */
    Materialized materialize(String fingerprint, String stream, java.util.function.Supplier<Materialized> derive) {
        return materialized.computeIfAbsent(List.of(fingerprint, stream), ignored -> derive.get());
    }

    TargetTable assembly(String fingerprint, String stream, java.util.function.Supplier<TargetTable> derive) {
        return assemblies.computeIfAbsent(List.of(fingerprint, stream), ignored -> derive.get());
    }

    String stageJson(String fingerprint, String stream, boolean assembly) {
        var stage = materialized.get(List.of(fingerprint, stream));
        if (assembly) return json(Map.of("assemblyBase", stage.table()));
        var columns = stage.columns();
        return columns == null ? null : json(columns);
    }

    static String render(TargetTable table, String physicalFingerprint, List<String> sourceTables) {
        var model = new LinkedHashMap<String, Object>();
        model.put("table", table.name());
        model.put("fields", table.fields());
        model.put("indexes", table.indexes());
        model.put("physicalModelFingerprint", physicalFingerprint);
        model.put("sourceTables", sourceTables);
        return json(model);
    }

    private static String json(Object value) {
        try {
            return JSON.writeValueAsString(value);
        } catch (JsonProcessingException error) {
            throw new IllegalStateException("cannot encode draft model", error);
        }
    }

    @Override public Optional<String> managedDefaultSourceId() { return managedSource; }
    @Override public Optional<Resource> get(String id) { return definitions.computeIfAbsent(id, artifacts::get); }
    @Override public List<Resource> list() { throw new UnsupportedOperationException("draft models use named dependencies"); }
    @Override public void saveAll(List<Resource> ignored) { throw new UnsupportedOperationException("read-only draft model inputs"); }
}
