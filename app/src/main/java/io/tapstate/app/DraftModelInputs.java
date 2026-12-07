package io.tapstate.app;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.adapters.transform.JsOutputAnalysis;
import io.tapstate.core.dsl.JsNodeModel;
import io.tapstate.core.dsl.EditStreamCache;
import io.tapstate.core.dsl.NodeModelDerivation.StreamOutput;
import io.tapstate.core.dsl.NodeModelEvidence;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.sink.TargetField;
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
    // Older discoveries fingerprint exactly as before. A new positive observation changes the model ID.
    private interface TableJson {
        @JsonInclude(JsonInclude.Include.NON_EMPTY) List<List<String>> requiredUniqueKeys();
    }
    private interface IdentityJson {
        @JsonInclude(JsonInclude.Include.NON_DEFAULT) boolean requiredComponents();
    }
    private static final ObjectMapper JSON = new ObjectMapper()
            .addMixIn(SourceTable.class, TableJson.class)
            .addMixIn(NodeModelEvidence.SourceIdentity.class, IdentityJson.class);
    private final ArtifactStore artifacts;
    private final SchemaStore schemas;
    private final Map<String, Optional<Resource>> definitions = new HashMap<>();
    private final Map<String, Optional<SourceModel>> models = new HashMap<>();
    private final Map<String, Map<String, SourceTable>> tables = new HashMap<>();
    private final Map<List<String>, String> physical = new HashMap<>();
    record Materialized(TargetTable table, StreamOutput output) {}

    private final Map<List<String>, Materialized> materialized = new HashMap<>();
    private final JsNodeModel.Analyzer scripts = JsOutputAnalysis.forDerivation();
    private final Map<List<String>, Materialized> assemblies = new HashMap<>();
    final DraftModelCheckpoints<DraftStreamState.Restored> checkpoints = new DraftModelCheckpoints<>(DraftStreamState::restore);
    final EditStreamCache<StreamOutput> stages = new EditStreamCache<>();
    private final Optional<String> managedSource;

    DraftModelInputs(ArtifactStore artifacts, SchemaStore schemas) {
        this.artifacts = artifacts;
        this.schemas = schemas;
        this.managedSource = artifacts.managedDefaultSourceId();
    }

    List<JsNodeModel.Analysis> analyzeScript(String script, List<JsNodeModel.Event> events) {
        return scripts.analyze(script, events);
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
            var shape = new SourceTable(name, table.fields(), table.primaryKey(), table.indexes(), null, table.requiredUniqueKeys());
            // Older snapshots could trust a unique index solely because of this user-controlled name.
            if (table.indexes().stream().anyMatch(index -> index.unique() && index.name().startsWith("__t__"))) {
                return CanonicalHash.ofText(json(List.of(source, shape, "observed-index-coverage-v1")));
            }
            return CanonicalHash.ofText(json(List.of(source, shape)));
        });
    }

    /** A downstream target rename can reuse the exact producer model already calculated in this edit. */
    Materialized materialize(String fingerprint, String stream, java.util.function.Supplier<Materialized> derive) {
        return materialized.computeIfAbsent(List.of(fingerprint, stream), ignored -> derive.get());
    }

    Materialized assembly(String fingerprint, String stream, java.util.function.Supplier<Materialized> derive) {
        return assemblies.computeIfAbsent(List.of(fingerprint, stream), ignored -> derive.get());
    }

    String stageJson(String fingerprint, String stream, boolean assembly) {
        var stage = materialized.get(List.of(fingerprint, stream));
        return DraftStreamState.encode(stage.output(), assembly ? stage.table() : null);
    }

    static String render(TargetTable table, NodeModelEvidence evidence, String physicalFingerprint, List<String> sourceTables) {
        var model = new LinkedHashMap<String, Object>();
        model.put("table", table.name());
        // Nest describes embedded output properties which the physical root table does not declare.
        var fields = new LinkedHashMap<String, TargetField>();
        for (var field : table.fields()) {
            if (!evidence.scripts().isEmpty() && !evidence.fields().containsKey(field.name())) continue;
            var ev = evidence.fields().get(field.name());
            boolean typeMismatch = ev != null && (evidence.scripts().isEmpty()
                    ? field.inferredType() != null && field.inferredType() != ev.type()
                    : field.inferredType() != ev.type());
            boolean lostPrimaryKey = field.primaryKey() && ev != null
                    && (ev.presence() == NodeModelEvidence.Presence.CONDITIONAL
                    || (!evidence.scripts().isEmpty() && evidence.identities().stream().noneMatch(key ->
                            key.unavailable() == null
                                    && key.outputNames().stream().anyMatch(names -> names.contains(field.name())))));
            if (typeMismatch || lostPrimaryKey) {
                fields.put(field.name(), new TargetField(field.name(), null, false, ev.type()));
            } else {
                fields.put(field.name(), field);
            }
        }
        evidence.fields().forEach((name, field) -> fields.computeIfAbsent(name,
                ignored -> new TargetField(name, null, false, field.type())));
        model.put("fields", fields.values());
        var indexes = evidence.scripts().isEmpty() ? table.indexes()
                : table.indexes().stream().filter(index -> fields.keySet().containsAll(index.fields())
                        && (!index.unique() || evidence.identities().stream().anyMatch(key ->
                                key.unavailable() == null && key.matches(index.fields())))).toList();
        model.put("indexes", indexes);
        model.put("fieldEvidence", evidence.fields());
        model.put("candidateKeys", evidence.identities().stream().filter(key -> key.unavailable() == null).toList());
        model.put("unavailableKeys", evidence.identities().stream().filter(key -> key.unavailable() != null).toList());
        if (!evidence.scripts().isEmpty()) model.put("scriptExits", evidence.scripts());
        if (evidence.uncertainty() != null) model.put("modelUncertainty", evidence.uncertainty());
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
