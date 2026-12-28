package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.ValidationDeclarations;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.TableRef;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.validation.ValidationOperatorBinding;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationTaskSpec;
import io.tapstate.spi.store.SourceTable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

/**
 * Resolves fixed direct mappings against independently obtained table metadata. This compiler does
 * not certify native ordering, codec/model versions, driver budgets or run authority: the actual
 * reader factory must establish those before opening each query. COUNT may supply name-only table
 * metadata from table enumeration; no business value model or production state is required here.
 */
final class ValidationDirectMappings {
    private ValidationDirectMappings() {}

    record Mapping(ValidationTaskSpec.Mapping original, SourceResource source, SourceResource target,
                   SourceTable sourceModel, SourceTable targetModel) {
        @Override public String toString() { return "DirectValidationMapping[id=" + original.mappingId() + "]"; }
    }

    record Declared(ValidationTaskSpec.Mapping mapping, SourceResource source, SourceResource target,
            io.tapstate.core.model.SyncElement sync, List<ValidationDeclarations.Route> sourceRoutes,
            ValidationDeclarations.Inspection output) {
        boolean selectsSourceTable(String name) {
            return SourceTableSelection.selectsTableName(source, name)
                    && sourceRoutes.stream().anyMatch(route -> route.table() == null || route.table().equals(name));
        }

        @Override public String toString(){return "DirectValidationDeclaration[id="+mapping.mappingId()+"]";}
    }

    static List<Mapping> compile(ValidationSavedDeclarations saved,
            Function<ValidationTaskSpec.Table, SourceTable> independentMetadata) {
        Objects.requireNonNull(saved); Objects.requireNonNull(independentMetadata);
        var declarations=declare(saved);
        var compiled = new ArrayList<Mapping>();
        for (var declaration : declarations) {
            var mapping = declaration.mapping();
            var sourceModel = model(mapping.source(), independentMetadata);
            var targetModel = model(mapping.target(), independentMetadata);
            requireSourceTable(declaration,sourceModel);
            compiled.add(new Mapping(mapping, declaration.source(), declaration.target(), sourceModel, targetModel));
        }
        return List.copyOf(compiled);
    }

    /** Static direct declarations only. Native table existence and selection are still read obligations. */
    static List<Declared> declare(ValidationSavedDeclarations saved) {
        Objects.requireNonNull(saved);
        return declare(saved.artifacts(),saved.original().task().comparison().mappings(),mapping->saved.mapping(mapping.mappingId()));
    }

    /** Server-derived candidates and saved definitions share the same direct-path restrictions. */
    static List<Declared> declare(io.tapstate.spi.store.ArtifactStore artifacts,List<ValidationTaskSpec.Mapping> mappings,
            Function<ValidationTaskSpec.Mapping,ValidationDeclarations.Inspection> inspections){
        Objects.requireNonNull(artifacts);Objects.requireNonNull(mappings);Objects.requireNonNull(inspections);
        var declarations = new ArrayList<Declared>();
        var targets=new java.util.HashSet<List<Object>>();
        var resources=new java.util.HashMap<String,SourceResource>();
        for (var mapping : mappings) {
            var selected = Objects.requireNonNull(inspections.apply(mapping));
            if (mapping.outputKind() == ValidationTaskSpec.OutputKind.VIEW && mapping.operator()!=null) {
                var source=StoredArtifacts.requireSource(artifacts,mapping.source().sourceId());
                var target=StoredArtifacts.requireSource(artifacts,mapping.target().sourceId());
                var destination=ViewTargetResolver.resolve(selected.view(),artifacts.managedDefaultSourceId().orElseThrow(()->invalid("viewStore")));
                if(!target.id().equals(destination.sourceId()) || !mapping.target().table().equals(destination.collection())
                        || !mapping.target().nodeId().equals(mapping.outputId()) || !mapping.source().nodeId().equals(source.id()))throw invalid("viewBinding");
                var declared=new Declared(mapping,source,target,null,selected.routes().stream().filter(route->route.source().equals(source.id())).toList(), selected);
                if(!declared.selectsSourceTable(mapping.source().table()))throw invalid("sourceTableScope");
                requireUniqueTarget(targets,mapping,target);
                declarations.add(declared);
                continue;
            }
            if (mapping.outputKind() != ValidationTaskSpec.OutputKind.SYNC || selected.sync() == null
                    || selected.view() != null) throw unsupported(mapping.outputId(), "from", "direct.source-to-destination-required");
            if (!selected.steps().isEmpty() && mapping.operator() == null) {
                var step = selected.steps().values().stream().sorted(java.util.Comparator.comparing(value -> value.id())).findFirst().orElseThrow();
                throw unsupported(step.id(), "type", "direct.transform-" + step.body().type());
            }
            // A selected pending reference with downstream operators must not bypass this gate.
            for (var pending : selected.pending()) if (!pending.downstreamSteps().isEmpty())
                throw unsupported(pending.downstreamSteps().getFirst().id(), "type", "direct.transform-required");
            if (!selected.pending().isEmpty())
                throw unsupported(mapping.outputId(), "from", "direct.table-scope-unknown");
            // These are private, read-only declarations. Native reads decode their own settings.
            var source = resources.computeIfAbsent(mapping.source().sourceId(),id->StoredArtifacts.requireSource(artifacts,id));
            var target = resources.computeIfAbsent(mapping.target().sourceId(),id->StoredArtifacts.requireSource(artifacts,id));
            if (!mapping.source().nodeId().equals(source.id()) || !mapping.target().nodeId().equals(mapping.outputId()))
                throw invalid("nodeBinding");
            if (!ValidationSelectedDeclarations.syncTable(selected, source.id(), mapping.source().table()).equals(mapping.target().table()))
                throw invalid("targetTableScope");
            // Lookup inputs feed the Join, not a second writer. Keep any independent
            // route from the same table in scope, including during native enumeration.
            var published = selected.routes().stream()
                    .filter(route -> !joinLookup(mapping, route)).toList();
            var declaration = new Declared(mapping, source, target, selected.sync(),
                    published.stream().filter(route -> route.source().equals(source.id())).toList(), selected);
            // The output scope includes routes omitted from the user's comparison selection.
            for (var route : published) {
                if (route.table() == null) {
                    if (!route.source().equals(source.id()))
                        throw unsupported(mapping.outputId(), "from", "direct.table-scope-unknown");
                    var rename = selected.sync().rename();
                    if (TargetModelResolver.canCollapseNames(rename)
                            || rename != null && rename.map() != null && !rename.map().isEmpty()) {
                        if (source.tables() == null || source.tables().stream().anyMatch(TableRef.Regex.class::isInstance))
                            throw unsupported(mapping.outputId(), "from", "direct.table-scope-unknown");
                        for (var selector : source.tables()) {
                            String name = selector instanceof TableRef.Literal literal ? literal.name() : ((TableRef.Spec) selector).name();
                            requireObservedSourceTable(declaration, name);
                        }
                    }
                    continue;
                }
                if (route.source().equals(source.id()) && route.table().equals(mapping.source().table())) continue;
                if (mapping.operator()!=null && mapping.operator().branches().stream().anyMatch(branch->
                        branch.table().sourceId().equals(route.source()) && branch.table().table().equals(route.table()))) continue;
                if (selected.destination(route, route.table()).equals(mapping.target().table()))
                    throw unsupported(mapping.outputId(), "table", "direct.target-fan-in");
            }
            requireUniqueTarget(targets,mapping,target);
            declarations.add(declaration);
        }
        return List.copyOf(declarations);
    }

    private static boolean joinLookup(ValidationTaskSpec.Mapping mapping, ValidationDeclarations.Route route) {
        if (mapping.operator() == null || route.table() == null
                || route.steps().stream().noneMatch(step -> step.body() instanceof TransformBody.Join)) return false;
        if (route.source().equals(mapping.source().sourceId()) && route.table().equals(mapping.source().table())) return false;
        return mapping.operator().relations().stream().anyMatch(relation ->
                relation.shape() == ValidationOperatorBinding.Shape.JOIN
                        && relation.source().sourceId().equals(route.source())
                        && relation.source().table().equals(route.table()));
    }

    private static void requireUniqueTarget(java.util.Set<List<Object>> targets,ValidationTaskSpec.Mapping mapping,SourceResource target){
        var table=mapping.target();
        var database=table.database()!=null?table.database():target.config().get("database");
        var schema=table.schema()!=null?table.schema():target.config().get("schema");
        if(!targets.add(java.util.Arrays.asList(target.id(),database,schema,table.table())))
            throw unsupported(mapping.outputId(),"table","direct.target-fan-in");
    }
    static void requireSourceTable(Declared declaration,SourceTable actual) {
        requireSourceTable(declaration, actual.name());
    }

    private static void requireSourceTable(Declared declaration, String name) {
        if (!name.equals(declaration.mapping().source().table()) || !declaration.selectsSourceTable(name))
            throw invalid("sourceTableScope");
    }

    /** Other observed namespaces may reveal a rename collision even when the task selects one table. */
    static void requireObservedSourceTable(Declared declaration,String nativeName){
        if(nativeName.equals(declaration.mapping().source().table())){requireSourceTable(declaration,nativeName);return;}
        if(declaration.selectsSourceTable(nativeName)
                &&declaration.output().destination(declaration.source().id(), nativeName, nativeName).equals(declaration.mapping().target().table()))
            throw unsupported(declaration.mapping().outputId(),"table","direct.target-fan-in");
    }

    private static SourceTable model(ValidationTaskSpec.Table table, Function<ValidationTaskSpec.Table, SourceTable> metadata) {
        var model = Objects.requireNonNull(metadata.apply(table), "independent table metadata");
        if (!model.name().equals(table.table())) throw invalid("modelTableScope");
        return model;
    }
    private static TapstateException unsupported(String node, String field, String rule) {
        return new TapstateException(ValidationError.RULE_UNSUPPORTED, Map.of("node", node, "field", field, "rule", rule), null);
    }
    private static TapstateException invalid(String field) {
        return new TapstateException(ValidationError.INVALID_CONTRACT, Map.of("field", "direct." + field), null);
    }
}
