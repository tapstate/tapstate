package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.pdk.*;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.RollupFold;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.validation.*;
import io.tapstate.spi.store.*;
import io.tapstate.runtime.probe.ValidationEvaluation;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;

/** Pre-owner independent metadata over selected CONFIG declarations; no task, count result or Job is created. */
final class NativeValidationMetadata {
    // Resolution, initialization and physical cleanup of both sides share one deadline.
    private static final Duration COUNT_PREPARATION = Duration.ofSeconds(30);
    private static final String METADATA_TABLE = "metadata";
    private static final ValidationValues.Limits ROW=new ValidationValues.Limits(64L*1024,8192,32);
    record Projection(List<String> source,List<String> target){
        Projection{source=fields(source);target=fields(target);if(source.size()!=target.size())throw invalid("keyArity");}
        private static List<String> fields(List<String> fields){
            if(fields==null||fields.size()>ValidationKey.MAX_COMPONENTS)throw invalid("keyFields");
            var unique=new HashSet<String>();for(var field:fields){if(field==null||!field.matches("[A-Za-z_][A-Za-z0-9_]*")||field.length()>512||!unique.add(field))throw invalid("keyField");}
            return List.copyOf(fields);
        }
    }
    record Side(PdkValidationReads.Metadata model,PdkValidationCounts.Operation countOperation,String artifactHash,
                PdkValidationCounts.Capabilities countCapabilities){
        Side(PdkValidationReads.Metadata model,PdkValidationCounts.Operation countOperation,String artifactHash){
            this(model,countOperation,artifactHash,null);
        }
        Side {
            if(model!=null&&(countOperation!=null||countCapabilities!=null)
                    ||model==null&&countOperation==null&&countCapabilities==null
                    ||artifactHash==null||!artifactHash.matches("[a-f0-9]{64}"))throw invalid("side");
        }
    }
    record Mapping(String id,Side source,Side target){}
    private final MongoConfigurationDomain configuration;
    private final ValidationMemberResources.Member member;
    private final ConnectorProvisioner provisioner;
    private final Clock clock;
    private final java.util.function.Supplier<SchemaStore> schemas;
    NativeValidationMetadata(MongoConfigurationDomain configuration,ValidationMemberResources.Member member,ConnectorProvisioner provisioner,Clock clock){
        this(configuration,member,provisioner,clock,null);
    }
    NativeValidationMetadata(MongoConfigurationDomain configuration,ValidationMemberResources.Member member,
                             ConnectorProvisioner provisioner, Clock clock, java.util.function.Supplier<SchemaStore> schemas){
        this.schemas=schemas;
        this.configuration=Objects.requireNonNull(configuration);this.member=Objects.requireNonNull(member);
        this.provisioner=Objects.requireNonNull(provisioner);this.clock=Objects.requireNonNull(clock);
    }
    Scope inspect(ValidationTaskStore.Selection selection,List<ValidationSelectedDeclarations.Choice> choices,
            ValidationMethod method,Map<String,Projection> projections,Instant deadline){
        return inspect(selection,choices,method,projections,deadline,true);
    }
    Scope inspect(ValidationTaskStore.Selection selection,List<ValidationSelectedDeclarations.Choice> choices,
            ValidationMethod method,Map<String,Projection> projections,Instant deadline,boolean inspectMetadata){
        return inspect(selection, choices, method, projections, deadline, inspectMetadata, false);
    }
    Scope inspectSaved(ValidationTaskStore.Selection selection, List<ValidationSelectedDeclarations.Choice> choices,
            ValidationMethod method, Map<String,Projection> projections, Instant deadline) {
        return inspect(selection, choices, method, projections, deadline, false, true);
    }
    private Scope inspect(ValidationTaskStore.Selection selection, List<ValidationSelectedDeclarations.Choice> choices,
            ValidationMethod method, Map<String,Projection> projections, Instant deadline, boolean inspectMetadata, boolean savedRead) {
        Objects.requireNonNull(selection);Objects.requireNonNull(method);Objects.requireNonNull(projections);
        if(deadline==null||!deadline.isAfter(clock.instant())||deadline.isAfter(clock.instant().plusSeconds(60)))throw invalid("deadline");
        if(!method.supports(ValidationMode.FULL)||method==ValidationMethod.COUNT&&!projections.isEmpty()||projections.size()>ValidationTaskSpec.MAX_MAPPINGS)throw invalid("method");
        var frame = savedRead ? member.admitSavedReadMetadata(clock, deadline) : member.admitWorkMetadata();
        var scope=new Scope(frame,deadline,method);
        try{
            scope.require();
            for(var entry:projections.entrySet())if(entry.getKey()==null||entry.getValue()==null)throw invalid("projectionMapping");
            projections=Map.copyOf(projections);scope.projections=projections;
            var inputs=configuration.validationTasks(scope::require).declarations(selection);
            scope.selected=ValidationSelectedDeclarations.preflight(inputs,choices);
            scope.artifactStore=scope.selected.artifacts();
            var known=new HashSet<String>();for(var mapping:scope.selected.mappings())known.add(mapping.mapping().mappingId());
            for(var mapping:scope.selected.operatorMappings())known.add(mapping.mappingId());
            if(!known.containsAll(projections.keySet()))throw invalid("projectionMapping");
            if (inspectMetadata && method == ValidationMethod.COUNT) scope.inspectDirectCounts(scope.selected.mappings());
            var sharedModels=new HashMap<ValidationTaskSpec.Table,Side>();
            for(var declared:scope.selected.mappings()){
                scope.require();
                if(method!=ValidationMethod.COUNT)NativeValidationPdkRows.requireStaticScope(scope.selected.mapping(declared.mapping().mappingId()),declared);
                if (!inspectMetadata || method == ValidationMethod.COUNT) continue;
                var projection=projections.get(declared.mapping().mappingId());
                var source=scope.read(declared.mapping().source(),declared,projection==null?List.of():projection.source());
                var target=scope.read(declared.mapping().target(),null,projection==null?List.of():projection.target());
                scope.results.add(new Mapping(declared.mapping().mappingId(),source,target));
                if(method==ValidationMethod.FULL_COLUMN||projection==null){
                    if(source.model()!=null)sharedModels.put(physical(declared.mapping().source()),source);
                    if(target.model()!=null)sharedModels.put(physical(declared.mapping().target()),target);
                }
            }
            if(inspectMetadata)scope.inspectOperators(sharedModels);
            scope.require();return scope;
        }catch(RuntimeException|Error failed){scope.record(failed);scope.close();throw failed;}
    }

    private ValidationMemberResources.Metadata borrowStartupMetadata(ValidationMemberResources.Metadata retained) {
        if (retained == null) throw invalid("startupMetadata");
        retained.requireRetained(member);
        return retained.retainIfAlive();
    }

    private void requireOperators(ValidationSavedDeclarations saved, ValidationMethod method,
                                  ValidationMemberResources.Metadata retained, NativeValidationOwnerReservations.StartupCheck original) {
        var task = saved.original().task();
        var comparison = task.comparison();
        var selections = new ArrayList<ValidationSelectedDeclarations.Choice>();
        var confirmations = new LinkedHashMap<String,ValidationTaskCompiler.Confirmation>();
        for (var mapping : comparison.mappings()) {
            selections.add(new ValidationSelectedDeclarations.Choice(mapping.mappingId(),mapping.outputId(),
                    mapping.source().sourceId(),mapping.source().table()));
            if (method == ValidationMethod.COUNT) continue;
            var keys = ValidationOperatorProgram.keys(mapping);
            var pairs = new ArrayList<ValidationTaskCompiler.Pair>();
            for (int i=0;i<keys.sourcePaths().size();i++)
                pairs.add(new ValidationTaskCompiler.Pair(keys.sourcePaths().get(i).getFirst(),keys.targetPaths().get(i).getFirst()));
            var id = mapping.operator()==null ? UUID.fromString(keys.confirmationId())
                    : ValidationOperatorProgram.confirmation(mapping.operator());
            confirmations.put(mapping.mappingId(),new ValidationTaskCompiler.Confirmation(id,pairs));
        }
        var selection = new ValidationTaskStore.Selection(comparison.pipelineId(),selections.stream()
                .map(ValidationSelectedDeclarations.Choice::outputId).distinct().toList());
        var inputs = new ValidationTaskStore.DeclarationInputs(selection,saved.original().configurationRevision(),
                comparison.dependencyHashes(),saved.original().canonicalResources(),task.task().generation(),saved.artifacts().managedDefaultSourceId().orElse(null));
        var borrowed = borrowStartupMetadata(retained);
        if (borrowed==null) throw invalid("startupMetadata");
        try (var scope=new Scope(borrowed,clock.instant().plusSeconds(4),method,original)) {
            scope.selected=ValidationSelectedDeclarations.preflight(inputs,selections);
            scope.artifactStore=scope.selected.artifacts();
            if(method==ValidationMethod.COUNT)scope.inspectDirectCounts(scope.selected.mappings());
            scope.inspectOperators(Map.of());
            var current=ValidationOperatorCompiler.compile(scope,confirmations,comparison,
                    selections.stream().map(ValidationSelectedDeclarations.Choice::mappingId).toList());
            if (current==null || !comparison.equals(current.comparison()))
                throw new TapstateException(ValidationError.FULL_BINDING_UNVERIFIED,
                        Map.of("node",comparison.pipelineId(),"field","startup"),null);
            saved.bindJoins(scope.joins);
            saved.aggregates.putAll(scope.aggregates);
            saved.nestContributions.putAll(scope.nestContributions);
        }
    }

    void requireSavedFull(ValidationSavedDeclarations saved,ValidationMethod method,ValidationMemberResources.Metadata retained,
                          NativeValidationOwnerReservations.StartupCheck original){
        var declarations=ValidationDirectMappings.declare(saved);
        if(saved.original().task().comparison().hasOperatorBindings()) {
            requireOperators(saved,method,retained,original);
            declarations=declarations.stream().filter(item->item.mapping().operator()==null).toList();
            if(declarations.isEmpty())return;
        }
        if(method!=ValidationMethod.COUNT){
            for(var mapping:declarations)NativeValidationPdkRows.requireStaticScope(saved.mapping(mapping.mapping().mappingId()),mapping);
            return;
        }
        // Share the reservation's retained definitions while the separate native probe is alive.
        // An independent outer frame here would compete with the entry's progress response.
        var borrowed = borrowStartupMetadata(retained);
        if(borrowed==null)throw new IllegalStateException("startup metadata retired");
        try(var scope=new Scope(borrowed,clock.instant().plus(COUNT_PREPARATION),method,original)){
            scope.artifactStore=saved.artifacts();
            scope.inspectDirectCounts(declarations);
            for (int i = 0; i < declarations.size(); i++) {
                var mapping = declarations.get(i).mapping();
                requireNativeCount(mapping.source(), scope.results.get(i).source());
                requireNativeCount(mapping.target(), scope.results.get(i).target());
            }
        }
    }

    private static void requireNativeCount(ValidationTaskSpec.Table table,Side observed){
        if(observed.countOperation()==null)throw new TapstateException(ValidationError.FULL_NATIVE_COUNT_REQUIRED,
                Map.of("node",table.nodeId(),"table",table.table()),null);
    }

    private static ValidationTaskSpec.Table physical(ValidationTaskSpec.Table table){
        return new ValidationTaskSpec.Table(table.sourceId(),table.sourceId(),table.database(),table.schema(),table.table(),null,null);
    }

    /** Borrowed definitions/models stay owned here until the consuming operation explicitly closes the scope. */
    final class Scope implements AutoCloseable {
        private final ValidationMemberResources.Metadata frame;private final Instant deadline;private final ValidationMethod method;
        private final Set<ValidationMemberResources.Probe> active=new HashSet<>();
        private final ValidationFailureLatch failure=new ValidationFailureLatch();private final CompletableFuture<Void> released=new CompletableFuture<>();
        private ValidationSelectedDeclarations selected;
        private ArtifactStore artifactStore;
        private Map<String,Projection> projections=Map.of();
        private final Map<String,ConnectorRef> artifacts=new HashMap<>();private final List<Mapping> results=new ArrayList<>();
        private final Map<String,ValidationRelationEvidence> relations=new HashMap<>();
        final Map<String,io.tapstate.core.dsl.aggregate.AggregateStepSpec> aggregates=new HashMap<>();
        private final Map<String,io.tapstate.core.sql.JoinPlan> joins=new HashMap<>();
        private final Map<String, Map<List<String>, io.tapstate.runtime.engine.validation.ValidationNestTree.Contribution>>
                nestContributions = new HashMap<>();
        io.tapstate.core.sql.JoinPlan join(String id) { return joins.get(id); }
        private final Map<ValidationTaskSpec.Table,Optional<SchemaStore.TableObservation>> cachedModels = new HashMap<>();
        private final Map<ValidationTaskSpec.Table, List<ValidationEvaluation.Index>> currentIndexes = new HashMap<>();
        private final Map<String,List<ValidationEvaluation.Input>> operatorInputs = new HashMap<>();
        List<ValidationEvaluation.Input> inputs(String id) { require(); return operatorInputs.getOrDefault(id,List.of()); }
        private long artifactBytes,modelBytes,relationshipBytes;private boolean closed,returned;
        private final NativeValidationOwnerReservations.StartupCheck startup;
        private Scope(ValidationMemberResources.Metadata frame, Instant deadline, ValidationMethod method) {
            this(frame, deadline, method, null);
        }
        private Scope(ValidationMemberResources.Metadata frame, Instant deadline, ValidationMethod method, NativeValidationOwnerReservations.StartupCheck startup) {
            this.frame = frame;
            this.deadline = deadline;
            this.method = method;
            this.startup = startup;
        }
        void require(){
            frame.requireRetained(member);synchronized(this){if(closed)throw invalid("scopeClosed");}
            throwFailure();
            if (startup != null) startup.active().run();
            if(!clock.instant().isBefore(deadline))throw new TapstateException(ValidationError.READ_CANCELLED,Map.of("table",METADATA_TABLE),null);
        }
        ValidationSelectedDeclarations declarations(){require();return selected;}
        ValidationMethod method(){require();return method;}
        Projection projection(String mapping){require();return projections.get(mapping);}
        List<Mapping> mappings(){require();return List.copyOf(results);}
        ValidationRelationEvidence relations(String mapping){require();return relations.get(mapping);}
        private void retainRelations(String mapping,ValidationRelationEvidence evidence){
            long bytes=evidence.retainedBytes();
            if(bytes>8L*1024*1024-relationshipBytes)throw limit("operatorRelationships");
            relationshipBytes+=bytes;
            relations.put(mapping,evidence);
        }
        private void inspectOperators(Map<ValidationTaskSpec.Table,Side> shared){
            inspectOperatorInputs();
            // Model discovery can sample rows. Only explicit metadata functions may probe an operator input.
            for(var mapping:selected.operatorMappings()){
                require();
                var output=selected.mapping(mapping.mappingId());
                if(method==ValidationMethod.COUNT && ValidationOperatorProgram.countViewParents(output,mapping))continue;
                var nest=ValidationNestPreflight.declare(output,mapping,artifactStore);
                if(nest.isPresent()){
                    var declared=nest.orElseThrow();
                    var inputs=observations(declared.inputs(),shared);
                    if (inputs.size() == declared.inputs().size()) {
                        var inspected = ValidationNestPreflight.inspect(declared, inputs, method, inputs(mapping.mappingId()));
                        retainRelations(mapping.mappingId(), inspected.evidence());
                        nestContributions.put(mapping.mappingId(), inspected.contributions());
                    } else {
                        retainRelations(mapping.mappingId(), withDiscovery(ValidationNestPreflight.declarations(declared), declared.inputs()));
                    }
                    continue;
                }
                var step=ValidationSelectedDeclarations.singleOperator(output).orElse(null);
                if(step==null||!(step.body() instanceof io.tapstate.core.model.TransformBody.Join))continue;
                var aliases=ValidationSelectedDeclarations.physicalAliases(output,step,artifactStore);
                if(aliases.isEmpty())continue;
                var tables=aliases.orElseThrow();
                var inputs = new LinkedHashMap<String,ValidationJoinPreflight.Model>();
                for (var entry : tables.entrySet()) {
                    var live = shared.get(physical(entry.getValue()));
                    if(live==null && writesEnabled())live=operatorModel(entry.getValue());
                    if (live != null) {
                        var metadata = live.model();
                        inputs.put(entry.getKey(), new ValidationJoinPreflight.Model(metadata.model(), metadata.binding().modelVersion(),
                                metadata.binding().codecBinding(), live.artifactHash(), true));
                    } else if (schemas != null) {
                        cachedModel(entry.getValue()).ifPresent(found -> inputs.put(entry.getKey(),
                                new ValidationJoinPreflight.Model(found.table(), "discovery:" + found.generation(), null,
                                        found.provenance().artifactHash(), false)));
                    }
                }
                var evidence = inputs.size() == tables.size() ? ValidationJoinPreflight.inspect(step, mapping, tables, inputs, plan->joins.put(mapping.mappingId(),plan))
                        : withDiscovery(ValidationJoinPreflight.declarations(step, tables), tables);
                retainRelations(mapping.mappingId(),evidence);
            }
            RollupFold.Validation.requireProgramLimit(nestContributions.values().stream()
                    .flatMap(contributions -> contributions.values().stream())
                    .flatMap(contribution -> contribution.rollups().stream()));
        }
        private void inspectOperatorInputs() {
            var groups = new LinkedHashMap<String,Set<String>>();
            var byMapping = new LinkedHashMap<String,List<ValidationTaskSpec.Table>>();
            long bytes = 0;
            var candidates=new ArrayList<>(selected.operatorMappings());
            if(writesEnabled() && method==ValidationMethod.COUNT){
                for(var direct:selected.mappings()) {
                    var id=direct.mapping().mappingId();
                    if (results.stream().noneMatch(result->result.id().equals(id) && result.source().countOperation()!=null
                            && result.target().countOperation()!=null))candidates.add(direct.mapping());
                }
            }
            for (var mapping : candidates) {
                var output = selected.mapping(mapping.mappingId());
                if (!writesEnabled() && output.steps().values().stream().anyMatch(step -> step.body() instanceof io.tapstate.core.model.TransformBody.Js)) continue;
                var tables = new LinkedHashSet<ValidationTaskSpec.Table>();
                tables.add(physical(mapping.source()));
                boolean parentsOnly=method==ValidationMethod.COUNT && ValidationOperatorProgram.countViewParents(output,mapping);
                for (var route : output.routes()) {
                    if (parentsOnly || route.table() == null || output.steps().isEmpty()) continue;
                    var resource = StoredArtifacts.requireSource(artifactStore,route.source());
                    tables.add(physical(ValidationSelectedDeclarations.table(resource.id(),resource,route.table())));
                }
                var ordered = new ArrayList<>(tables);
                ordered.add(physical(mapping.target()));
                for (var table : ordered) {
                    bytes += 512L + 2L * (table.sourceId().length() + table.table().length());
                    if (bytes > 4L * 1024 * 1024) throw limit("operatorInputs");
                    groups.computeIfAbsent(table.sourceId(), ignored -> new LinkedHashSet<>()).add(table.table());
                }
                byMapping.put(mapping.mappingId(), ordered);
            }
            var observed = new HashMap<String,PdkValidationCounts.Inputs>();
            for (var group : groups.entrySet()) {
                require();
                if (group.getValue().size() > ValidationTaskSpec.MAX_MAPPINGS) throw limit("operatorTables");
                var resource = StoredArtifacts.requireSource(artifactStore,group.getKey());
                var facts = probeInputs(resource, group.getValue(), null);
                for (var table : facts.tables().values()) for (var index : table.declaredKeys()) {
                    for (var field : index.fields()) bytes += 128L + 2L*field.length();
                }
                if (bytes > 4L * 1024 * 1024) throw limit("operatorInputs");
                observed.put(group.getKey(),facts);
            }
            for (var entry : byMapping.entrySet()) {
                var inputs = new ArrayList<ValidationEvaluation.Input>();
                for (var table : entry.getValue()) {
                    var facts = observed.get(table.sourceId());
                    var item = facts.tables().get(table.table());
                    var resource = StoredArtifacts.requireSource(artifactStore,table.sourceId());
                    var keys = item.declaredKeys().stream().map(index -> new ValidationEvaluation.Index(index.fields(),index.primary())).toList();
                    currentIndexes.put(table, keys);
                    String role = inputs.size() == entry.getValue().size()-1 ? "TARGET" : inputs.isEmpty() ? "SOURCE" : "DEPENDENCY";
                    for (var index : keys) for (var field : index.fields()) bytes += 128L + 2L*field.length();
                    if (bytes > 8L * 1024 * 1024) throw limit("operatorInputs");
                    inputs.add(new ValidationEvaluation.Input(role,table.sourceId(),table.database(),table.schema(),table.table(),
                            artifact(resource).contentHash(),item.present(),facts.partitionCount(),facts.batchCount(),
                            facts.batchRead(),facts.advancedQuery(),facts.indexQuery(),keys,
                            ValidationInputPlan.candidate(method,role,item.present(),facts)));
                }
                operatorInputs.put(entry.getKey(), List.copyOf(inputs));
            }
        }

        private void inspectDirectCounts(List<ValidationDirectMappings.Declared> declarations) {
            var groups = new LinkedHashMap<String,Set<String>>();
            var selectors = new HashMap<String,List<ValidationDirectMappings.Declared>>();
            for (var declared : declarations) {
                var mapping = declared.mapping();
                selectors.computeIfAbsent(mapping.source().sourceId(),key -> new ArrayList<>()).add(declared);
                for (var table : List.of(mapping.source(),mapping.target())) {
                    groups.computeIfAbsent(table.sourceId(),key -> new LinkedHashSet<>()).add(table.table());
                }
            }
            var sides = new HashMap<String,Side>();
            for (var group : groups.entrySet()) {
                require();
                var resource = StoredArtifacts.requireSource(artifactStore,group.getKey());
                var selectedSources = selectors.getOrDefault(group.getKey(),List.of());
                var facts = probeInputs(resource,group.getValue(),selectedSources);
                var operation = facts.partitionCount() ? PdkValidationCounts.Operation.PARTITION_FILTER : null;
                var capabilities = new PdkValidationCounts.Capabilities(operation,facts.batchRead(),facts.advancedQuery());
                sides.put(group.getKey(),new Side(null,operation,artifact(resource).contentHash(),capabilities));
            }
            for (var declared : declarations) {
                var mapping = declared.mapping();
                results.add(new Mapping(mapping.mappingId(),sides.get(mapping.source().sourceId()),sides.get(mapping.target().sourceId())));
            }
        }

        private PdkValidationCounts.Inputs probeInputs(SourceResource resource, Set<String> tables,
                                                      List<ValidationDirectMappings.Declared> directSources) {
            var ref = artifact(resource);
            var connection = new ConnectionConfig(resource.id(), resource.connector(), resource.config());
            // COUNT observes its original cancellation but retains ordinary probe admission.
            var probe = startup == null || method == ValidationMethod.COUNT ? member.admitProbe()
                    : member.admitStartupProbe(clock, deadline, startup.original(), this::require);
            synchronized(this){if(closed){probe.close();throw invalid("scopeClosed");}active.add(probe);}
            observeRelease(probe);
            try {
                return inspectRetained(probe, new PdkValidationCounts(connection, ref,
                        new PdkValidationCounts.Request(tables.iterator().next()), () -> { require(); probe.require(); }, name -> {
                            if (directSources != null) {
                                for (var declared : directSources) ValidationDirectMappings.requireObservedSourceTable(declared, name);
                            }
                        }), tables, directSources != null);
            } finally {
                probe.close();
                await(probe.released().toCompletableFuture());
            }
        }

        private void observeRelease(ValidationMemberResources.Probe probe) {
            probe.released().whenComplete((ignored, failed) -> {
                if (failed != null) record(failed);
                synchronized (Scope.this) { active.remove(probe); }
                releaseIfDone();
            });
        }

        /** Transfer cleanup to the probe before submission. Closing the scope waits for physical exit. */
        private PdkValidationCounts.Inputs inspectRetained(ValidationMemberResources.Probe probe, PdkValidationCounts reader,
                                                         Set<String> tables, boolean direct) {
            var drained = new CompletableFuture<Void>();
            try {
                probe.retain(() -> {
                    try { reader.close(); } finally { if (reader.drained()) drained.complete(null); }
                }, reader.callExited(), drained);
            } catch (RuntimeException | Error refused) {
                closeUnsubmitted(reader, refused);
                throw refused;
            }
            return await(probe.queryExecutor().submit(() -> {
                try {
                    return direct ? reader.inspectRequiredTables(tables)
                            : reader.inspectInputs(tables, method != ValidationMethod.COUNT || writesEnabled());
                } finally {
                    if (reader.drained()) drained.complete(null);
                }
            }));
        }
        private ValidationRelationEvidence withDiscovery(ValidationRelationEvidence declaration, Map<String,ValidationTaskSpec.Table> tables) {
            if (schemas == null) return declaration;
            var result = new ArrayList<ValidationEvaluation.Relation>();
            for (var relation : declaration.relations()) {
                var child = cachedModel(tables.get(relation.alias()));
                if (child.isEmpty()) {
                    result.add(relation);
                    continue;
                }
                var observation = child.get();
                var table = relation.source();
                var source = new ValidationEvaluation.RelationInput(table.sourceId(), table.database(),
                        table.schema(), table.table(), "discovery:" + observation.generation(), null, observation.provenance().artifactHash());
                var lookup = relation.lookup();
                if (!lookup.isEmpty() && relation.parentAlias() != null) {
                    var parent = cachedModel(tables.get(relation.parentAlias()));
                    if (parent.isPresent()) {
                        var parentFields = ValidationKeyMetadata.describe(parent.get().table()).fields();
                        var childFields = ValidationKeyMetadata.describe(observation.table()).fields();
                        lookup = lookup.stream().map(pair -> {
                            var left = parentFields.get(pair.parentField());
                            var right = childFields.get(pair.sourceField());
                            String domain = left != null && right != null && left.domain() == right.domain()
                                    && left.numericPolicy() == right.numericPolicy() && left.logicalTypes().equals(right.logicalTypes())
                                    ? left.domain().name() : null;
                            return new ValidationEvaluation.RelationKey(pair.parentField(),pair.sourceField(),domain);
                        }).toList();
                    }
                }
                result.add(new ValidationEvaluation.Relation(relation.node(), relation.alias(),
                        relation.parentAlias(), relation.path(), relation.shape(), relation.direction(), source, lookup,
                        relation.physicalIdentity(), relation.memberIdentity()));
            }
            return new ValidationRelationEvidence(result, declaration.findings());
        }

        boolean writesEnabled() { return configuration.operatorValidationWritesEnabled(); }
        Side operatorModel(ValidationTaskSpec.Table table) {
            if (schemas == null) return null;
            var found = cachedModel(table).orElse(null);
            if (found == null || found.modelVersion() == null) return null;
            var resource = StoredArtifacts.requireSource(artifactStore,table.sourceId());
            var ref = artifact(resource);
            var binding = PdkValidationReads.discoveredBinding(ref,found.provenance().configurationHash(),found.modelVersion());
            return new Side(new PdkValidationReads.Metadata(found.table(),binding),null,ref.contentHash());
        }
        Optional<SchemaStore.TableObservation> modelFor(ValidationTaskSpec.Table table) {
            if (schemas == null || method == ValidationMethod.COUNT) return Optional.empty();
            return cachedModel(table);
        }
        private Optional<SchemaStore.TableObservation> cachedModel(ValidationTaskSpec.Table table) {
            require();
            return cachedModels.computeIfAbsent(physical(table), key -> {
                var source = StoredArtifacts.requireSource(artifactStore, key.sourceId());
                var selectedArtifact = artifact(source);
                var expected = new SchemaStore.Provenance(CanonicalHash.of(source), selectedArtifact.contentHash());
                require();
                var remaining = Duration.between(clock.instant(), deadline);
                if (remaining.isNegative() || remaining.isZero()) throw new TapstateException(ValidationError.READ_CANCELLED,Map.of("table",METADATA_TABLE),null);
                var found = schemas.get().observedTable(key.sourceId(), key.table(), expected, remaining);
                require();
                found.ifPresent(value -> charge(value.table()));
                return found.map(value -> withCurrentIndexes(value, currentIndexes.getOrDefault(key, List.of())));
            });
        }
        private Map<String,Side> observations(Map<String,ValidationTaskSpec.Table> inputs,Map<ValidationTaskSpec.Table,Side> shared){
            var observed=new LinkedHashMap<String,Side>();
            inputs.forEach((alias,table)->{
                var model=shared.get(physical(table));
                if(model==null && writesEnabled()) model=operatorModel(table);
                if(model!=null)observed.put(alias,model);
            });
            return observed;
        }
        CompletionStage<Void> released(){return released.minimalCompletionStage();}
        private ConnectorRef artifact(SourceResource source){
            require();var found=artifacts.get(source.connector());if(found!=null)return found;
            var current=Objects.requireNonNull(provisioner.resolve(source.connector()),"connector reference");
            if(current.contentHash()==null)throw invalid("artifactIdentity");
            var retained=Objects.requireNonNull(provisioner.resolve(source.connector(),current.contentHash()),"retained connector");
            if(!current.contentHash().equals(retained.contentHash()))throw invalid("artifactIdentity");
            artifactBytes+=512L+2L*retained.className().length()+(retained.spec()==null?0:2L*retained.spec().length());
            for(var path:retained.classpath())artifactBytes+=128L+2L*path.toString().length();
            if(artifactBytes>4L*1024*1024)throw limit("connectorMetadata");
            require();artifacts.put(source.connector(),retained);return retained;
        }
        // Probe takes each original handle and its retry/drain receipts before worker submission.
        @SuppressWarnings("java:S2095")
        private Side read(ValidationTaskSpec.Table side,ValidationDirectMappings.Declared selectedSource,List<String> fields){
            require();
            var resource=StoredArtifacts.requireSource(artifactStore,side.sourceId());var artifact=artifact(resource);
            var connection=NativeValidationPdkRows.rowConnection(resource,artifact);
            var probe=member.admitProbeWithConsumer();
            synchronized(this){if(closed){probe.close();throw invalid("scopeClosed");}active.add(probe);}
            observeRelease(probe);
            try{
                var projection=method==ValidationMethod.FULL_COLUMN?List.<String>of():fields;
                var reader=PdkValidationReads.inspect(connection,artifact,CanonicalHash.of(resource),side.table(),projection,
                        PdkValidationReads.ModelScope.STRUCTURAL,()->{require();probe.require();},probe.queryExecutor(),probe.decodeExecutor(),ROW);
                try{probe.retain(reader,reader.workersExited(),CompletableFuture.allOf(
                        reader.rowsReleased().toCompletableFuture(),reader.cleanupCompleted().toCompletableFuture()));}
                catch(RuntimeException|Error refused){closeUnsubmitted(reader,refused);throw refused;}
                var model=await(probe.consumerExecutor().submit(reader::result));require();
                if(selectedSource!=null)ValidationDirectMappings.requireSourceTable(selectedSource,model.model());
                if(method==ValidationMethod.FULL_COLUMN)for(var field:model.model().fields()){
                    if(field.type()==io.tapstate.core.common.TapstateType.UNKNOWN)throw new TapstateException(ValidationError.RULE_UNSUPPORTED,
                            Map.of("node",side.nodeId(),"field",field.name(),"rule","field-model-unknown"),null);
                    if(PdkValidationReads.boundedPostgresPages(artifact)&&(field.type()==io.tapstate.core.common.TapstateType.ARRAY||field.type()==io.tapstate.core.common.TapstateType.MAP))
                        throw new TapstateException(ValidationError.RULE_UNSUPPORTED,Map.of("node",side.nodeId(),"field",field.name(),"rule","native-nested-codec-expansion-unproven"),null);
                }
                charge(model.model());return new Side(model,null,artifact.contentHash());
            }catch(RuntimeException|Error failed){record(failed);throw failed;}
            finally{
                probe.close();
                // Returning a model transfers its portable ownership to the still-admitted outer frame.
                // An unresolved native worker keeps both frames charged after cancellation or timeout.
                await(probe.released().toCompletableFuture());
            }
        }
        private <T>T await(Future<T> future){
            try{
                while(true){require();try{return future.get(50,TimeUnit.MILLISECONDS);}catch(TimeoutException waiting){/* Recheck this original deadline and member. */}}
            }catch(InterruptedException interrupted){Thread.currentThread().interrupt();throw new TapstateException(ValidationError.READ_CANCELLED,Map.of("table",METADATA_TABLE),interrupted);}
            catch(ExecutionException failed){record(failed.getCause());throwFailure();throw new IllegalStateException("failed metadata lifetime has no diagnosis");}
        }
        private void closeUnsubmitted(AutoCloseable reader,Throwable original){
            // Both constructors are deferred: no native invocation can precede retained ownership.
            record(original);try{reader.close();}catch(Throwable cleanup){record(cleanup);}throwFailure();
        }
        private void charge(SourceTable model){
            long bytes=modelBytes(model);if(bytes>4L*1024*1024-modelBytes)throw limit("modelMetadata");modelBytes+=bytes;
        }
        private void record(Throwable reported){
            while(reported instanceof CompletionException&&reported.getCause()!=null)reported=reported.getCause();
            failure.record(reported);
        }
        private void throwFailure(){
            var failed=failure.get();if(failed instanceof Error fatal)throw fatal;if(failed instanceof TapstateException coded)throw coded;
            if(failed!=null)throw new TapstateException(ValidationError.READ_FAILED,Map.of("table",METADATA_TABLE),failed);
        }
        @Override public void close(){
            List<ValidationMemberResources.Probe> retiring;synchronized(this){if(closed)return;closed=true;retiring=List.copyOf(active);}
            retiring.forEach(ValidationMemberResources.Probe::close);releaseIfDone();
        }
        private void releaseIfDone(){
            boolean release;synchronized(this){release=closed&&!returned&&active.isEmpty();if(release){returned=true;selected=null;artifactStore=null;projections=Map.of();artifacts.clear();results.clear();relations.clear();cachedModels.clear();currentIndexes.clear();operatorInputs.clear();}}
            if(release){frame.close();var failed=failure.get();if(failed==null)released.complete(null);else released.completeExceptionally(failed);}
        }
    }
    static SchemaStore.TableObservation withCurrentIndexes(SchemaStore.TableObservation observed,
            List<ValidationEvaluation.Index> indexes) {
        var table = observed.table();
        if (table.requiredUniqueKeys().isEmpty()) return observed;
        var current = table.requiredUniqueKeys().stream()
                .filter(key -> indexes.stream().anyMatch(index -> index.fields().equals(key))).toList();
        if (current.size() == table.requiredUniqueKeys().size()) return observed;
        var filtered = new SourceTable(table.name(), table.fields(), table.primaryKey(), table.indexes(),
                table.approximateRowCount(), current);
        return new SchemaStore.TableObservation(filtered, observed.generation(), observed.provenance(), observed.modelVersion());
    }

    static long modelBytes(SourceTable model){
        long bytes=256L+2L*model.name().length();
        if(model.fields().size()>4096||model.primaryKey().size()>4096||model.indexes().size()>128)throw limit("modelMetadata");
        for(var field:model.fields()){
            bytes+=256L+2L*field.name().length()+(field.dataType()==null?0:2L*field.dataType().length())+(field.unknownBecause()==null?0:2L*field.unknownBecause().length());
            if(field.numericType()!=null){var numeric=field.numericType();bytes+=512;
                if(numeric.minValue()!=null)bytes+=((long)numeric.minValue().unscaledValue().bitLength()+7)/8;
                if(numeric.maxValue()!=null)bytes+=((long)numeric.maxValue().unscaledValue().bitLength()+7)/8;
            }
            if(field.stringType()!=null)bytes+=256;modelBound(bytes);
        }
        for(var key:model.primaryKey()){bytes+=64L+2L*key.length();modelBound(bytes);}
        for(var index:model.indexes()){
            if(index.fields().size()>4096)throw limit("modelMetadata");bytes+=128L+2L*index.name().length();modelBound(bytes);
            for(var field:index.fields()){bytes+=64L+2L*field.length();modelBound(bytes);}
        }
        for (var key : model.requiredUniqueKeys()) {
            bytes += 64L;
            for (var field : key) bytes += 64L + 2L * field.length();
        }
        modelBound(bytes);return bytes;
    }
    private static void modelBound(long bytes){if(bytes>4L*1024*1024)throw limit("modelMetadata");}
    private static TapstateException invalid(String field){return new TapstateException(ValidationError.INVALID_CONTRACT,Map.of("field","metadata."+field),null);}
    private static TapstateException limit(String field){return new TapstateException(ValidationError.VALUE_LIMIT_EXCEEDED,Map.of("limit","validation."+field),null);}
}
