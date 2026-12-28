package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslError;
import io.tapstate.core.dsl.RenameRules;
import io.tapstate.core.model.PipelineConnectorNodes;
import io.tapstate.core.dsl.NodeModelDerivation;
import io.tapstate.core.dsl.NodeModelEvidence;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.RenameSpec;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.TableRename;
import io.tapstate.spi.sink.TargetField;
import io.tapstate.spi.sink.TargetIndex;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceIndex;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import io.tapstate.spi.store.StorePort;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.Objects;
import java.util.Optional;

/**
 * Resolves a sink's write-side target model from the source model discovery persisted for a connection. The
 * table structure a sink creates and the key an upsert matches on come from the upstream source's discovered
 * model, not from the events flowing through - so a target table is built by reading the persisted model for
 * the source the sink reads and mapping the discovered {@link SourceTable} onto a {@link TargetTable}.
 *
 * <p>A source may select several tables. When a table's schema has never been discovered, it is absent from
 * the resolved map. A start that materializes either a view or a sync refuses that absence before binding.
 */
final class TargetModelResolver {

    private final ArtifactStore artifacts;
    private final java.util.function.Function<SourceResource,SourceModel> modelInputs;

    TargetModelResolver(StorePort storePort) {
        this(storePort, Objects.requireNonNull(storePort, "storePort").artifacts());
    }

    TargetModelResolver(StorePort storePort, ArtifactStore artifacts) {
        this(storePort,artifacts,source -> SourceDiscovery.model(storePort,source));
    }
    TargetModelResolver(StorePort storePort,ArtifactStore artifacts,java.util.function.Function<SourceResource,SourceModel> modelInputs) {
        this.modelInputs = Objects.requireNonNull(modelInputs,"modelInputs");
        Objects.requireNonNull(storePort, "storePort");
        this.artifacts = Objects.requireNonNull(artifacts, "artifacts");
    }

    /**
     * Requires every source model that reaches a materialized output to have been discovered. Literal table
     * selectors can still resolve without discovery while a pipeline is authored, but a write target needs
     * the discovered fields and primary key before capture or a sink can safely start.
     */
    void requireAllDiscovered(Iterable<String> sourceIds) {
        for (String sourceId : sourceIds) {
            SourceResource source = StoredArtifacts.requireSource(artifacts, sourceId);
            SourceModel discovered = modelInputs.apply(source);
            if (discovered == null) {
                throw new TapstateException(
                        ActuationError.SOURCE_SCHEMA_NOT_DISCOVERED, Map.of("source", source.id()), null);
            }
            // Preserve existing selector diagnostics for a discovered source whose literal/regex no longer
            // names a table, instead of converting that distinct error into a missing-schema refusal.
            SourceTableSelection.resolve(source, discovered);
        }
    }

    /** Resolves one target model per selected source table across the pipeline, in source and discovery order. */
    Optional<TargetTable> resolve(PipelineResource pipeline) {
        return resolveAll(pipeline).values().stream().findFirst();
    }

    /** Resolves one target model per selected source table, preserving source and discovery order. */
    Map<String, TargetTable> resolveAll(PipelineResource pipeline) {
        Map<String, TargetTable> targets = new LinkedHashMap<>();
        for (var ref : pipeline.sources()) {
            SourceResource source = StoredArtifacts.requireSource(artifacts, ref.id());
            SourceModel discovered = modelInputs.apply(source);
            resolveAll(PipelineTableSelection.resolve(pipeline, ref, source, discovered), discovered)
                    .forEach(targets::putIfAbsent);
        }
        return Collections.unmodifiableMap(new LinkedHashMap<>(targets));
    }

    /** Resolves one target model per selected table of the source that feeds a sink. */
    Map<String, TargetTable> resolveAll(String sourceId) {
        SourceResource source = StoredArtifacts.requireSource(artifacts, sourceId);
        return resolveAll(source, modelInputs.apply(source));
    }

    /** Resolves the first selected table for callers that still require a single target. */
    ResolvedTarget resolve(String sourceId) {
        SourceResource source = StoredArtifacts.requireSource(artifacts, sourceId);
        SourceModel discovered = modelInputs.apply(source);
        String table = SourceCaptureResolution.of(source, discovered).table();
        return new ResolvedTarget(table, resolveAll(source, discovered).get(table));
    }

    /**
     * One source's selected tables resolved against a model already in hand.
     *
     * <p><b>The discovery is read once, by the caller, and handed in.</b> It is stored per connection
     * and holds every table of that connection, so reading it again for each selected table asks the
     * store the same question once per table for one answer - and then walks the whole model looking
     * for a single name, which is that cost a second time. Neither shows in an answer: the resolution
     * is identical either way, and the difference only appears on a connection with many tables, which
     * is exactly where it is paid. The model is indexed by name here for the second half of it.
     */
    static Map<String, TargetTable> resolveAll(SourceResource source, SourceModel discovered) {
        return resolveAll(SourceCaptureResolution.of(source, discovered).tables(), discovered);
    }

    private static Map<String, TargetTable> resolveAll(List<String> selected, SourceModel discovered) {
        Map<String, SourceTable> byName = tablesByName(discovered);
        Map<String, TargetTable> targets = new LinkedHashMap<>();
        for (String table : selected) {
            SourceTable found = byName.get(table);
            if (found != null) {
                targets.put(table, toTargetTable(found));
            }
        }
        return Collections.unmodifiableMap(targets);
    }

    /**
     * A discovered model's tables by name, first of a repeated name winning - which is the one the
     * per-table search this replaces would have found.
     */
    static Map<String, SourceTable> tablesByName(SourceModel discovered) {
        Map<String, SourceTable> byName = new LinkedHashMap<>();
        if (discovered != null) {
            discovered.tables().forEach(table -> byName.putIfAbsent(table.name(), table));
        }
        return byName;
    }

    /** One source's table paired with the target model discovered for it, or a null model when none was. */
    record ResolvedTarget(String sourceTable, TargetTable target) {
    }

    /**
     * Maps one discovered source table onto the write-side target table a sink writes: each field carries over
     * with its source-declared type, and a field named in the table's primary key is flagged so the sink keys
     * an upsert on it. The sink keys the upsert in target-field order, so the key columns lead in the source's
     * key order and the remaining fields follow in source order.
     */
    static TargetTable toTargetTable(SourceTable source) {
        List<String> primaryKey = source.primaryKey();
        List<TargetField> fields = new ArrayList<>(source.fields().size());
        for (String keyColumn : primaryKey) {
            SourceField field = field(source, keyColumn);
            fields.add(new TargetField(field.name(), field.dataType(), true, field.type(), field.numericType(), field.stringType()));
        }
        for (SourceField field : source.fields()) {
            if (!primaryKey.contains(field.name())) {
                fields.add(new TargetField(field.name(), field.dataType(), false, field.type(), field.numericType(), field.stringType()));
            }
        }
        List<TargetIndex> indexes = new ArrayList<>();
        if (!primaryKey.isEmpty()) {
            // The one identity a source states about every row of a table: each row has it and no two
            // share it. It is the proof the discovered indexes below can rarely offer for themselves.
            indexes.add(new TargetIndex(primaryKey, true, true));
        }
        for (SourceIndex discovered : source.indexes()) {
            // The key's own index is dropped on the covered fields rather than on the whole index: a
            // source usually reports its primary key a second time as an ordinary index, and that copy
            // arrives without the proof the key itself carries, so the two no longer compare equal.
            // Keeping both would build the same index on the target twice. Every other index is matched
            // whole, which leaves a plain index beside a unique one over the same columns as discovery
            // found them.
            if (discovered.fields().isEmpty() || discovered.fields().equals(primaryKey)) {
                continue;
            }
            TargetIndex index = discoveredIndex(discovered);
            if (!indexes.contains(index)) {
                indexes.add(index);
            }
        }
        return new TargetTable(source.name(), fields, indexes);
    }

    /** Only facts in the captured physical table can establish source identity for an edited stream. */
    static NodeModelDerivation.StreamOutput capturedSourceOutput(NodeModelDerivation.SourceNode source, SourceTable physical) {
        if (!source.table().equals(physical.name())) throw new IllegalArgumentException("source model belongs to a different table");
        return new NodeModelDerivation.StreamOutput(source.model(), NodeModelEvidence.source(source, sourceConstraints(physical)));
    }

    static List<NodeModelEvidence.SourceIdentity> sourceConstraints(SourceTable physical) {
        var constraints = new ArrayList<NodeModelEvidence.SourceIdentity>();
        var seen = new java.util.LinkedHashSet<List<String>>();
        var primary = physical.primaryKey();
        if (!primary.isEmpty() && new java.util.HashSet<>(primary).size() == primary.size()) {
            constraints.add(new NodeModelEvidence.SourceIdentity(NodeModelEvidence.Kind.PRIMARY_KEY, primary, true));
            seen.add(primary);
        }
        var required = Set.copyOf(physical.requiredUniqueKeys());
        for (var index : physical.indexes()) {
            if (!index.unique() || index.fields().isEmpty()
                    || new java.util.HashSet<>(index.fields()).size() != index.fields().size()
                    || !seen.add(index.fields())) continue;
            // A database user can name an index like the Mongo connector's retained descriptor.
            // Explicit matching needs observed coverage on this physical table.
            boolean attested = required.contains(index.fields());
            constraints.add(new NodeModelEvidence.SourceIdentity(NodeModelEvidence.Kind.UNIQUE_INDEX, index.fields(),
                    attested, attested));
        }
        return List.copyOf(constraints);
    }

    /**
     * One discovered index as the target model states it: what the source claimed about it, and
     * separately whether anything here established that the claim covers every row.
     *
     * <p>The frozen PDK index type has no sparse or partial-index fields. The Mongo connector therefore
     * retains its complete index descriptor under the {@code __t__} name prefix, which is the one place
     * a qualifier survives discovery. A descriptor naming a sparse flag or a partial filter - or one
     * that cannot be read at all - describes an index that leaves rows out, so its unique bit is
     * dropped rather than carried to a target that would then enforce over rows the source never
     * constrained. A descriptor naming neither is the only uniqueness proved here.
     *
     * <p>Everywhere else the bit arrives alone and is carried unproven. A partial unique index in
     * postgres is reported exactly as a whole one, and an ordinary unique index over a nullable column
     * lets every null row past, so the claim is worth keeping for creating the index again and is
     * worth nothing for choosing what to match a write on.
     *
     * <p>Reading the descriptor here also covers models persisted before this normalization existed;
     * requiring a new discovery would leave those models unsafe after upgrade.
     */
    private static TargetIndex discoveredIndex(SourceIndex index) {
        if (!index.unique()) {
            return new TargetIndex(index.fields(), false, false);
        }
        String name = index.name();
        if (!name.startsWith("__t__")) {
            return new TargetIndex(index.fields(), true, false);
        }
        boolean everyRow = unqualifiedMongoDescriptor(name.substring(5));
        return new TargetIndex(index.fields(), everyRow, everyRow);
    }

    /** Reads only top-level qualifier members from the Mongo connector's retained JSON descriptor. */
    private static boolean unqualifiedMongoDescriptor(String descriptor) {
        int first = skipWhitespace(descriptor, 0);
        if (first >= descriptor.length() || descriptor.charAt(first) != '{') {
            return false;
        }
        Deque<Character> containers = new ArrayDeque<>();
        for (int i = first; i < descriptor.length(); i++) {
            char current = descriptor.charAt(i);
            if (current == '"') {
                int end = jsonStringEnd(descriptor, i);
                if (end < 0) {
                    return false;
                }
                if (containers.size() == 1 && containers.peek() == '{') {
                    int colon = skipWhitespace(descriptor, end + 1);
                    if (colon < descriptor.length() && descriptor.charAt(colon) == ':') {
                        String member = descriptor.substring(i + 1, end);
                        if (member.equals("partialFilterExpression")) {
                            return false;
                        }
                        if (member.equals("sparse")) {
                            int value = skipWhitespace(descriptor, colon + 1);
                            if (descriptor.startsWith("true", value)) {
                                return false;
                            }
                            if (!descriptor.startsWith("false", value)) {
                                return false;
                            }
                        }
                    }
                }
                i = end;
                continue;
            }
            if (current == '{' || current == '[') {
                containers.push(current);
                continue;
            }
            if (current == '}' || current == ']') {
                char opening = current == '}' ? '{' : '[';
                if (containers.isEmpty() || containers.pop() != opening) {
                    return false;
                }
                if (containers.isEmpty()) {
                    return skipWhitespace(descriptor, i + 1) == descriptor.length();
                }
            }
        }
        return false;
    }

    private static int jsonStringEnd(String value, int openingQuote) {
        boolean escaped = false;
        for (int i = openingQuote + 1; i < value.length(); i++) {
            char current = value.charAt(i);
            if (escaped) {
                escaped = false;
            } else if (current == '\\') {
                escaped = true;
            } else if (current == '"') {
                return i;
            }
        }
        return -1;
    }

    private static int skipWhitespace(String value, int from) {
        int cursor = from;
        while (cursor < value.length() && Character.isWhitespace(value.charAt(cursor))) {
            cursor++;
        }
        return cursor;
    }

    /**
     * The target table one sync element writes: the resolved model under the name its rename gives the source
     * table. The name a rename is applied to is the model's own rather than the stream key: a nest emits under
     * the id of the step that assembled it, while the table its documents land in is the root's, and renaming
     * the key there would name the target after the step.
     */
    static TargetTable rename(TargetTable target, RenameSpec rename) {
        Objects.requireNonNull(target, "target");
        if (rename == null) {
            return target;
        }
        return renamedTable(target, TableRename.apply(target.name(), rename));
    }

    private static TargetTable renamedTable(TargetTable target, String name) {
        if (name == null || name.isBlank()) {
            throw new TapstateException(DslError.ILLEGAL_VALUE, Map.of("path", "serve.sync.rename",
                    "value", target.name(), "expected", "a non-blank target table name"), null);
        }
        return new TargetTable(name, target.fields(), target.indexes(), target.unwindIdentity());
    }

    static boolean renamesTables(SyncElement sync) {
        return TableRename.active(sync.rename());
    }

    /** Unlike affixes, case conversion and replacement can collapse distinct source names. */
    static boolean canCollapseNames(RenameSpec rename) {
        return rename != null && (rename.caseMode() != null || rename.replace() != null);
    }

    /** Recheck names that could not be enumerated when the workspace was validated. */
    static void checkDestinations(PipelineResource pipeline, List<SyncElement> sinks, Set<String> streams,
            Map<String, TargetTable> inputs, Map<String, String> owners,
            java.util.function.BiFunction<SyncElement, String, TargetTable> resolved) {
        conflictingDestinations(pipeline, sinks, streams, inputs, owners, resolved, error -> { throw error; });
    }

    record Destination(String connection, String table) {}

    /** Catalog reads can omit just the conflicting landings. A writer rejects the entire request. */
    static Set<Destination> conflictingDestinations(PipelineResource pipeline, List<SyncElement> sinks,
            Set<String> streams, Map<String, TargetTable> inputs, Map<String, String> owners,
            java.util.function.BiFunction<SyncElement, String, TargetTable> resolved,
            java.util.function.Consumer<TapstateException> invalid) {
        var conflicts = new LinkedHashSet<Destination>();
        record Claim(int index, boolean explicit, boolean renames) {}
        boolean union = RenameRules.servesUnion(pipeline);
        var claimed = new LinkedHashMap<Destination, Claim>();
        for (int index = 0; index < sinks.size(); index++) {
            var sink = sinks.get(index);
            boolean renames = renamesTables(sink);
            for (String stream : streams) {
                var model = resolved.apply(sink, stream);
                if (model == null) continue; // An invalid single name was already diagnosed by the catalog.
                var destination = new Destination(sink.source(), model.name());
                var source = mappingKey(stream, inputs.get(stream).name(), sink.rename(), owners);
                boolean generated = owners instanceof SourceOwners scope && scope.qualifiedJoins.contains(stream);
                boolean explicit = TableRename.usesMapping(source, sink.rename(), generated)
                        && model.name().equals(sink.rename().map().get(source));
                var previous = claimed.putIfAbsent(destination, new Claim(index, explicit, renames));
                // Stored syncs without renames keep their existing writer and target-key checks.
                // Retain the first claim so a later rename cannot silently overlap either writer.
                if (previous == null || (!previous.renames() && !renames)) continue;
                if (previous.index() == index
                        && (union || RenameRules.explicitSharedTable(sink, previous.explicit(), explicit))) continue;
                if (!conflicts.add(destination)) continue;
                invalid.accept(new TapstateException(DslError.COMPOSITION,
                        Map.of("path", "serve.sync.rename",
                                "detail", "Multiple streams would write target table '" + model.name()
                                        + "' on '" + sink.source() + "' without a shared Union"), null));
            }
        }
        return conflicts;
    }

    /**
     * The same model keyed on {@code key} instead of on the table's own primary key, key columns leading in
     * the order given. What a nest's documents are matched on when they are upserted is the nest root's key,
     * which is the author's choice and need not be the root table's primary key; the rest of the model - the
     * table the documents land in and the columns they carry - is the root table's unchanged.
     *
     * <p>A key naming a column the model does not carry is left out rather than invented. It reaches the sink
     * as a key one column short, which the sink reports against the table it is writing; conjuring a column
     * would instead produce a descriptor the connector cannot create.
     */
    static TargetTable keyedOn(TargetTable model, List<String> key) {
        if (key == null || key.isEmpty()) {
            return model;
        }
        List<TargetField> fields = keyedFields(model, key);
        List<TargetIndex> indexes = new ArrayList<>(model.indexes());
        List<String> resolvedKey = fields.stream().filter(TargetField::primaryKey).map(TargetField::name).toList();
        // Left alone where the model already constrains those columns, so an index that carries a proof
        // keeps it instead of being restated as this key's own bare assertion. A plain index over the
        // same columns constrains nothing and does not stand in for the unique one the upsert needs.
        if (!resolvedKey.isEmpty() && indexes.stream()
                .noneMatch(index -> index.unique() && index.fields().equals(resolvedKey))) {
            // Unproven on purpose: this key is whoever asked for it - an assembly root's declared key,
            // or the key a published stream still carries under new names - and nothing here checked
            // that the source constrains it.
            indexes.add(new TargetIndex(resolvedKey, true, false));
        }
        return new TargetTable(model.name(), fields, indexes, model.unwindIdentity());
    }

    static List<TargetField> keyedFields(TargetTable model, List<String> key) {
        List<TargetField> fields = new ArrayList<>(model.fields().size());
        for (String column : key) {
            for (TargetField field : model.fields()) {
                if (field.name().equals(column)) {
                    fields.add(new TargetField(field.name(), field.type(), true, field.inferredType(), field.numericType(), field.stringType()));
                    break;
                }
            }
        }
        for (TargetField field : model.fields()) {
            if (!key.contains(field.name())) {
                fields.add(new TargetField(field.name(), field.type(), false, field.inferredType(), field.numericType(), field.stringType()));
            }
        }
        return fields;
    }

    /** Keep both logical streams, but freeze one model for each shared Union destination. */
    static Map<String, TargetTable> syncTargets(PipelineResource pipeline, Map<String, TargetTable> targets,
            Iterable<String> streams, SyncElement sync, Map<String, String> owners) {
        var resolved = syncTargets(targets, streams, sync, owners);
        if (resolved.size() < 2) return resolved;
        if (!RenameRules.servesUnion(pipeline)) {
            if (renamesTables(sync)) {
                checkDestinations(pipeline, List.of(sync), resolved.keySet(), targets, owners,
                        (sink, stream) -> resolved.get(stream));
            }
            return resolved;
        }
        var shared = new LinkedHashMap<String, TargetTable>();
        boolean append = sync.writeMode() == io.tapstate.core.model.WriteMode.APPEND;
        for (var target : resolved.values()) {
            shared.merge(target.name(), target, (left, right) -> unionTable(left, right, append));
        }
        var result = new LinkedHashMap<String, TargetTable>();
        resolved.forEach((stream, table) -> {
            var model = shared.get(table.name());
            // The connector decides whether a preserved source id is needed for this physical target.
            result.put(stream, Objects.equals(model.unwindIdentity(), table.unwindIdentity()) ? model
                    : new TargetTable(model.name(), model.fields(), model.indexes(), table.unwindIdentity(),
                            model.matchFields(), model.matchOriginHash(), model.uniqueMatchKey(), model.createMatchIndex()));
        });
        return Collections.unmodifiableMap(result);
    }

    private static TargetTable unionTable(TargetTable left, TargetTable right, boolean append) {
        if (left.fields().size() != right.fields().size()
                || (left.unwindIdentity() == null) != (right.unwindIdentity() == null)
                || left.unwindIdentity() != null && !left.unwindIdentity().parentKey().equals(right.unwindIdentity().parentKey())
                || left.uniqueMatchKey() != right.uniqueMatchKey() || left.createMatchIndex() != right.createMatchIndex()
                || !Objects.equals(left.matchFields(), right.matchFields())
                || !Objects.equals(left.matchOriginHash(), right.matchOriginHash())
                || !append && !left.writeKey().equals(right.writeKey())) throw incompatibleUnion(left);
        // Retain the first branch's order. Each field must have exactly one counterpart.
        var remaining = new LinkedHashMap<String, TargetField>();
        for (var field : right.fields()) {
            if (remaining.put(field.name(), field) != null) throw incompatibleUnion(left);
        }
        var fields = new ArrayList<TargetField>();
        for (var a : left.fields()) {
            var b = remaining.remove(a.name());
            if (b == null) throw incompatibleUnion(left);
            boolean sameType = Objects.equals(a.type(), b.type());
            if (a.inferredType() != b.inferredType()
                    || !sameType && (a.inferredType() == null || a.inferredType() == io.tapstate.core.common.TapstateType.UNKNOWN)
                    || !Objects.equals(a.numericType(), b.numericType()) || !Objects.equals(a.stringType(), b.stringType()))
                throw incompatibleUnion(left);
            fields.add(new TargetField(a.name(), sameType ? a.type() : null, !append && a.primaryKey(),
                    a.inferredType(), a.numericType(), a.stringType()));
        }
        var indexes = left.indexes().stream().filter(index -> !append || !index.unique())
                .filter(right.indexes()::contains).toList();
        return new TargetTable(left.name(), fields, indexes, left.unwindIdentity(), left.matchFields(), left.matchOriginHash(),
                left.uniqueMatchKey(), left.createMatchIndex());
    }

    private static TapstateException incompatibleUnion(TargetTable target) {
        return new TapstateException(io.tapstate.core.dsl.DslError.COMPOSITION,
                Map.of("path", "serve.sync", "detail", "Union branches have incompatible models for target " + target.name()), null);
    }

    /** Apply the selection to each stream after resolving its physical table name. */
    static Map<String, TargetTable> syncTargets(
            Map<String, TargetTable> targets, Iterable<String> streams, SyncElement sync,
            Map<String, String> sourceIdByTable) {
        var renamed = renameAll(targets, streams, sync.rename(), sourceIdByTable);
        boolean createMatchIndex = sync.createsMatchIndex();
        if (!sync.hasMatchFields()) {
            if (!createMatchIndex) return renamed;
            var indexed = new LinkedHashMap<String, TargetTable>();
            renamed.forEach((stream, table) -> indexed.put(stream, table.withCreateMatchIndex(true)));
            return Collections.unmodifiableMap(indexed);
        }
        String node = PipelineConnectorNodes.syncNodeId(sync);
        boolean append = sync.writeMode() == io.tapstate.core.model.WriteMode.APPEND;
        var unmatched = new LinkedHashSet<String>();
        if (sync.matchFieldsByTable() != null) unmatched.addAll(sync.matchFieldsByTable().keySet());
        var resolved = new LinkedHashMap<String, TargetTable>();
        renamed.forEach((stream, table) -> {
            unmatched.remove(table.name());
            var selected = sync.matchFieldsForTable(table.name());
            resolved.put(stream, selected.map(fields -> selectedKey(node, table, fields, createMatchIndex))
                    .orElseGet(() -> createMatchIndex ? table.withCreateMatchIndex(true) : table));
        });
        requireMatchedTables(node, unmatched);
        return reconcileSharedPhysicalTables(node, resolved, append);
    }

    /**
     * Resolves one compatible preparation model per physical target table when multiple streams write
     * into the same physical table using explicit {@code match_fields}, keeping the returned map keyed
     * by stream for routing while leaving non-{@code match_fields} streams untouched for per-stream
     * identity checks.
     */
    static Map<String, TargetTable> reconcileSharedPhysicalTables(
            String node, Map<String, TargetTable> resolved, boolean append) {
        Map<String, TargetTable> byPhysicalTable = new LinkedHashMap<>();
        boolean shared = false;
        for (TargetTable table : resolved.values()) {
            if (table.matchFields() == null) {
                continue;
            }
            TargetTable previous = byPhysicalTable.get(table.name());
            if (previous == null) {
                byPhysicalTable.put(table.name(), table);
            } else {
                shared = true;
                byPhysicalTable.put(table.name(), reconcileSharedTable(node, previous, table, append));
            }
        }
        if (!shared) {
            return Collections.unmodifiableMap(resolved);
        }
        Map<String, TargetTable> unified = new LinkedHashMap<>(resolved.size());
        resolved.forEach((stream, table) -> unified.put(stream,
                table.matchFields() == null ? table : byPhysicalTable.get(table.name())));
        return Collections.unmodifiableMap(unified);
    }

    static TargetTable reconcileSharedTable(String node, TargetTable first, TargetTable second, boolean append) {
        if (first.equals(second)) {
            return first;
        }
        String tableName = first.name();
        if (!Objects.equals(first.matchFields(), second.matchFields())
                || first.uniqueMatchKey() != second.uniqueMatchKey()
                || !Objects.equals(first.matchOriginHash(), second.matchOriginHash())
                || first.createMatchIndex() != second.createMatchIndex()
                || !Objects.equals(first.unwindIdentity(), second.unwindIdentity())
                || (!append && !first.writeKey().equals(second.writeKey()))) {
            throw incompatibleSharedTable(node, tableName, "conflicting-key-or-target-options");
        }
        Map<String, TargetField> fields = new LinkedHashMap<>();
        first.fields().forEach(field -> fields.put(field.name(), field));
        for (TargetField next : second.fields()) {
            TargetField existing = fields.get(next.name());
            if (existing == null) {
                fields.put(next.name(), next);
            } else {
                fields.put(next.name(), reconcileSharedField(node, tableName, existing, next));
            }
        }
        Set<TargetIndex> indexes = new LinkedHashSet<>(first.indexes());
        indexes.addAll(second.indexes());
        indexes.removeIf(index -> index.unique()
                && (!first.indexes().contains(index) || !second.indexes().contains(index)));
        return new TargetTable(tableName, List.copyOf(fields.values()), List.copyOf(indexes),
                first.unwindIdentity(), first.matchFields(), first.matchOriginHash(),
                first.uniqueMatchKey(), first.createMatchIndex());
    }

    private static final java.util.regex.Pattern LEGACY_DECIMAL =
            java.util.regex.Pattern.compile("(?i)decimal\\(([1-9]\\d*),(\\d+)\\)");

    private static TargetField reconcileSharedField(
            String node, String tableName, TargetField first, TargetField second) {
        if (first.equals(second)) {
            return first;
        }
        String fieldReason = "incompatible-field:" + first.name();
        if (first.isDeferredDecimal() != second.isDeferredDecimal()
                || (first.inferredType() != null && second.inferredType() != null
                        && first.inferredType() != second.inferredType())
                || (first.stringType() != null && second.stringType() != null
                        && !first.stringType().equals(second.stringType()))) {
            throw incompatibleSharedTable(node, tableName, fieldReason);
        }
        io.tapstate.core.common.TapstateType inferred =
                first.inferredType() != null ? first.inferredType() : second.inferredType();
        io.tapstate.core.common.NumericType firstNumeric = effectiveNumericType(first, inferred);
        io.tapstate.core.common.NumericType secondNumeric = effectiveNumericType(second, inferred);
        if (firstNumeric != null && secondNumeric != null && !firstNumeric.equals(secondNumeric)) {
            throw incompatibleSharedTable(node, tableName, fieldReason);
        }
        if ((inferred == null || (inferred == io.tapstate.core.common.TapstateType.DECIMAL
                        && (firstNumeric == null || secondNumeric == null)))
                && first.type() != null && second.type() != null
                && !first.type().equalsIgnoreCase(second.type())) {
            throw incompatibleSharedTable(node, tableName, fieldReason);
        }
        String declaredType = mergeDeclaredType(first.type(), second.type());
        return new TargetField(first.name(), declaredType, first.primaryKey() && second.primaryKey(), inferred,
                first.numericType() != null ? first.numericType() : second.numericType(),
                first.stringType() != null ? first.stringType() : second.stringType());
    }

    private static io.tapstate.core.common.NumericType effectiveNumericType(
            TargetField field, io.tapstate.core.common.TapstateType inferred) {
        if (field.numericType() != null) {
            return field.numericType();
        }
        if (inferred != io.tapstate.core.common.TapstateType.DECIMAL || field.type() == null) {
            return null;
        }
        var match = LEGACY_DECIMAL.matcher(field.type());
        if (!match.matches()) {
            return null;
        }
        try {
            int precision = Integer.parseInt(match.group(1));
            int scale = Integer.parseInt(match.group(2));
            if (precision > 65 || scale > 30 || scale > precision) {
                return null;
            }
            var max = java.math.BigDecimal.TEN.pow(precision).subtract(java.math.BigDecimal.ONE);
            return new io.tapstate.core.common.NumericType(null, true, null, null, max.negate(), max, precision, scale);
        } catch (NumberFormatException ignored) {
            return null;
        }
    }

    private static String mergeDeclaredType(String first, String second) {
        if (Objects.equals(first, second)) {
            return first;
        }
        if (first == null) {
            return second;
        }
        if (second == null) {
            return first;
        }
        if (first.equalsIgnoreCase(second)) {
            return first.compareTo(second) <= 0 ? first : second;
        }
        return null;
    }

    private static io.tapstate.core.dsl.DslException incompatibleSharedTable(
            String node, String tableName, String reason) {
        return io.tapstate.core.dsl.MatchFieldsRules.unavailableOutput(node, tableName, reason);
    }

    static void requireMatchedTables(String node, Set<String> unmatched) {
        if (!unmatched.isEmpty()) {
            throw new TapstateException(ActuationError.SYNC_MATCH_TABLE_UNKNOWN,
                    Map.of("node", node, "table", unmatched.iterator().next()), null);
        }
    }

    private static TargetTable selectedKey(String node, TargetTable table, List<String> fields, boolean createMatchIndex) {
        var missing = new LinkedHashSet<>(fields);
        table.fields().forEach(field -> missing.remove(field.name()));
        requireMatchedFields(node, table.name(), missing);
        // Selection names the write key. It supplies no new constraint on the output or physical table.
        // Default uniqueMatchKey to false until VerifiedMatchPlan.bind proves uniqueness.
        return new TargetTable(table.name(), table.fields(), table.indexes(), table.unwindIdentity(),
                fields, null, false, createMatchIndex);
    }

    static void requireMatchedFields(String node, String table, Set<String> missing) {
        if (!missing.isEmpty()) {
            throw new TapstateException(ActuationError.SYNC_MATCH_FIELD_UNKNOWN,
                    Map.of("node", node, "table", table, "field", missing.iterator().next()), null);
        }
    }

    /** Applies one sync element's rename rules to every source table that can reach that sink. */
    static Map<String, TargetTable> renameAll(
            Map<String, TargetTable> targets, Iterable<String> sourceTables, RenameSpec rename,
            Map<String, String> sourceIdByTable) {
        Map<String, TargetTable> renamed = new LinkedHashMap<>();
        for (String sourceTable : sourceTables) {
            TargetTable target = Objects.requireNonNull(
                    targets.get(sourceTable), "no discovered target model for served stream '" + sourceTable + "'");
            renamed.put(sourceTable, renameForStream(sourceTable, target, rename, sourceIdByTable));
        }
        return Collections.unmodifiableMap(renamed);
    }

    static TargetTable renameForStream(String stream, TargetTable target, RenameSpec rename,
            Map<String, String> sourceIdByTable) {
        if (rename == null) return target;
        if (rename.map() == null) return rename(target, rename);
        String key = mappingKey(stream, target.name(), rename, sourceIdByTable);
        boolean generated = sourceIdByTable instanceof SourceOwners resolved && resolved.qualifiedJoins.contains(stream);
        return renamedTable(target, TableRename.apply(key, rename, generated));
    }

    /** Source identity lookup with separate physical-name evidence for resolved graphs. */
    static final class SourceOwners extends java.util.AbstractMap<String, String> {
        private final Map<String, String> owners;
        private final Set<String> physical;
        private final Set<String> qualifiedJoins;

        SourceOwners(Map<String, String> owners, Set<String> physical, Set<String> qualifiedJoins) {
            this.qualifiedJoins = Set.copyOf(qualifiedJoins);
            this.owners = Collections.unmodifiableMap(owners);
            this.physical = Set.copyOf(physical);
        }

        @Override public Set<Entry<String, String>> entrySet() { return owners.entrySet(); }
        @Override public String get(Object key) { return owners.get(key); }
        @Override public boolean containsKey(Object key) { return owners.containsKey(key); }
    }

    /** Keep writer selection, collision checks and catalog identity on the same mapping entry. */
    static String mappingKey(String stream, String table, RenameSpec rename, Map<String, String> sourceIdByTable) {
        if (rename == null || rename.map() == null || rename.map().containsKey(table)) return table;
        // A literal sibling named binding.table owns that spelling. Qualified stream identities
        // used to distinguish two sources of the same table still select their own legacy aliases.
        String sourceId = sourceIdByTable.getOrDefault(stream, sourceIdByTable.get(table));
        Set<String> physical = sourceIdByTable instanceof SourceOwners resolved ? resolved.physical
                : stream.equals(table) ? sourceIdByTable.keySet() : Set.of();
        return TableRename.mappingKey(table, sourceId, rename, physical);
    }

    /** The discovered field a key column names; a key naming no discovered field is a broken source model. */
    private static SourceField field(SourceTable source, String name) {
        for (SourceField field : source.fields()) {
            if (field.name().equals(name)) {
                return field;
            }
        }
        throw new IllegalStateException(
                "primary key column '" + name + "' is not among the fields of discovered table '" + source.name() + "'");
    }
}
