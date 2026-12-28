package io.tapstate.control.core;

import io.tapstate.core.catalog.ConnectorForm;
import io.tapstate.core.catalog.TapstateCatalog;
import io.tapstate.core.common.AggregateErrorDefinitions;
import io.tapstate.core.common.CaptureErrorDefinitions;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.StoreErrorDefinitions;
import io.tapstate.core.common.TapstateErrorCode;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.CapabilityRules;
import io.tapstate.core.dsl.DiscoveredTable;
import io.tapstate.core.dsl.DslError;
import io.tapstate.core.dsl.DslException;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.dsl.NestTopologyRules;
import io.tapstate.core.dsl.ReferenceGraph;
import io.tapstate.core.dsl.RowExpressionTypeRules;
import io.tapstate.core.dsl.SharedReplicaInputs;
import io.tapstate.core.dsl.TargetConnectorRules;
import io.tapstate.core.dsl.Workspace;
import io.tapstate.core.dsl.WriteKeyRules;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.ServeResource;
import io.tapstate.core.model.SourceMode;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.TableRef;
import io.tapstate.core.model.TransformResource;
import io.tapstate.core.model.ViewBlock;
import io.tapstate.core.model.ViewResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.CanonicalWriter;
import io.tapstate.runtime.probe.ConnectionProbe;
import io.tapstate.spi.store.ArtifactBatchWrite;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.ArtifactWrite;
import io.tapstate.spi.store.ConnectionConfig;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.SchemaStore;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceIndex;
import io.tapstate.spi.store.SourceTable;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * The resource-type-agnostic apply pipeline. {@link #plan} is the front half — validate -> canonical
 * -> hash: it parses each draft (structural + expression checks), validates the submitted batch as one
 * closure (duplicate ids, reference closure, mode rules, and the connector capability matrix against
 * the catalog), judges the batch's row expressions against the columns of the tables its sources were
 * discovered to hold, then emits each resource's canonical form and content hash. It writes nothing. It reads the
 * schema store — an observation of what discovery found, never the config truth layer, which apply is
 * the one writer of. Typed online writes additionally read the artifact truth layer so validation can
 * include only the relevant dependency/referrer closure; offline {@link #plan} keeps the historical
 * contract that the submitted batch itself is the closure. A partial Source draft also reads the
 * stored Source and retains omitted top-level fields, including its connector config; an explicitly
 * supplied config replaces the config map and keeps a saved CDC preImage value when omitted.
 * New Sources may get that default at write time from the connection probe. A draft carrying a precondition reads its stored
 * version to report a stale edit before the atomic write check; a pipeline reads back the srs
 * switches it has already recorded so that an unedited file re-applies as a no-op.
 * {@link #apply} runs a plan and then upserts each artifact into the store by its id, skipping the
 * write when the stored artifact's content hash is unchanged (a no-op).
 *
 * <p>The row-expression type check is the one layer that cannot run offline: the columns' types exist
 * only once a connection has been discovered, so an expression the data cannot survive is refused
 * here rather than at the offline check, which has nothing to judge it against.
 *
 * <p>Any validation failure aborts with the first coded {@code dsl.*} diagnostic before any upsert, and a
 * draft whose precondition has gone stale aborts the same way with {@code artifact.version-conflict};
 * nothing is written on either. The refusal is of the whole submitted batch, never of the offending
 * draft alone — a batch is one closure, so letting half of it land would store a state nothing ever
 * validated. For typed online writes, the stored workspace is used only to select the validation
 * dependency/referrer closure and to guard those exact resources against concurrent drift.
 *
 * <p>The catalog is supplied per plan rather than fixed, so the online path validates against the live
 * capability view — the bundled snapshot with registered rows overlaid — and a connector registered at
 * runtime is honoured without a restart.
 *
 * <p>The no-op is keyed by the content hash over the canonical form, so re-applying identical content
 * — even with different raw key order — writes nothing. Apply writes the changed set — the created and
 * updated artifacts — as one atomic batch, so a mid-batch write failure rolls the whole batch back and
 * no partial batch is stored, matching the validation-failure guarantee on the write side.
 *
 * <p>A declared version, or the version a partial Source copied omitted fields from, is enforced
 * <em>inside</em> that batch write, not only compared beforehand. The comparison in {@link #plan}
 * produces a diagnostic an author can read; it is not what makes the edit safe, because validation
 * runs between it and the write and a second author lands in that window. Handing these versions
 * to the store makes the comparison and the write one
 * indivisible operation, so the losing author is refused with {@code artifact.version-conflict}
 * rather than silently overwriting the winner.
 */
public final class ApplyService {

    private static boolean storeMarked(SourceResource source) {
        return source.metadata() != null && "true".equals(source.metadata().labels().get("store"));
    }

    private final Supplier<TapstateCatalog> catalog;
    private final java.util.function.Function<String, ConnectorDetail> connectorDetail;
    private final ConnectionProbe connectionProbe;
    private final ArtifactStore store;
    private final AuditGate auditGate;
    private final SchemaStore schemas;
    private final PlanAdvisories advisories;
    private final SchemaDerivation derivation;
    private final ResourceAttributionPolicy attribution;
    private final StateDatabasePolicy stateDatabasePolicy;

    /**
     * The reading of which pipelines are up, or null when the caller supplied none -- see the same field
     * on the Source service. Apply is the path most edits actually arrive on, so a guard that covered
     * only the other one would be a guard in name.
     */
    private final LivePipelines live;
    private final DeploymentProfile deploymentProfile;
    private final DslParser parser = new DslParser();
    private final CanonicalWriter writer = new CanonicalWriter();
    private Consumer<PipelineResource> pipelineCreated = ignored -> {};
    private java.util.function.BiFunction<AnalyticsContext, PipelineResource, PipelineDraftService.FirstPublicationAttempt>
            pipelineCreation = (context, pipeline) -> null;
    // These pre-commit domain refusals prove that the whole artifact write was rejected.
    private static final Set<String> CONFIRMED_WRITE_REFUSALS = Set.of(
            ControlError.AUDIT_BLOCKED.code(), ArtifactError.VERSION_CONFLICT.code(),
            StoreErrorDefinitions.PIPELINE_RETIREMENT_REQUIRED.code(), StoreErrorDefinitions.SOURCE_CONFIG_KEYRING_INVALID.code(),
            IoError.PIPELINE_INTENT_FENCED.code(), IoError.CLEARING_PIPELINE_INPUT_CONFLICT.code(),
            IoError.PIPELINE_CLEAR_UNPROVEN.code(), IoError.NOTE_SCOPE_UNAVAILABLE.code(),
            IoError.DOCUMENT_UNREADABLE.code(), IoError.DOCUMENT_TOO_LARGE.code());
    private static final String REASON = "reason";
    private static final Set<String> SOURCE_PATCH_FIELDS = Set.of(
            "metadata", "config", "mode", "tables", "srs", "execution", "experimental");
    private static final String PRE_IMAGE = "preImage";

    public ApplyService(
            Supplier<TapstateCatalog> catalog, ArtifactStore store, AuditGate auditGate, SchemaStore schemas,
            PlanAdvisories advisories, SchemaDerivation derivation) {
        this(catalog, store, auditGate, schemas, advisories, derivation, null,
                ResourceAttributionPolicy.onPrem());
    }

    public ApplyService(
            Supplier<TapstateCatalog> catalog, ArtifactStore store, AuditGate auditGate, SchemaStore schemas,
            PlanAdvisories advisories, SchemaDerivation derivation, LivePipelines live) {
        this(catalog, store, auditGate, schemas, advisories, derivation, live,
                ResourceAttributionPolicy.onPrem());
    }

    public ApplyService(
            Supplier<TapstateCatalog> catalog, ArtifactStore store, AuditGate auditGate, SchemaStore schemas,
            PlanAdvisories advisories, SchemaDerivation derivation, LivePipelines live,
            DeploymentProfile deploymentProfile) {
        this(catalog, store, auditGate, schemas, advisories, derivation, live,
                ResourceAttributionPolicy.onPrem(), StateDatabasePolicy.ON_PREM, deploymentProfile);
    }

    public ApplyService(
            Supplier<TapstateCatalog> catalog, ArtifactStore store, AuditGate auditGate, SchemaStore schemas,
            PlanAdvisories advisories, SchemaDerivation derivation, LivePipelines live,
            ResourceAttributionPolicy attribution) {
        this(catalog, store, auditGate, schemas, advisories, derivation, live, attribution,
                StateDatabasePolicy.ON_PREM);
    }

    public ApplyService(
            Supplier<TapstateCatalog> catalog, ArtifactStore store, AuditGate auditGate, SchemaStore schemas,
            PlanAdvisories advisories, SchemaDerivation derivation, LivePipelines live,
            ResourceAttributionPolicy attribution, StateDatabasePolicy stateDatabasePolicy) {
        this(catalog, store, auditGate, schemas, advisories, derivation, live, attribution,
                stateDatabasePolicy, stateDatabasePolicy == StateDatabasePolicy.CLOUD
                        ? DeploymentProfile.CLOUD : DeploymentProfile.ON_PREM);
    }

    public ApplyService(
            Supplier<TapstateCatalog> catalog, ArtifactStore store, AuditGate auditGate, SchemaStore schemas,
            PlanAdvisories advisories, SchemaDerivation derivation, LivePipelines live,
            ResourceAttributionPolicy attribution, StateDatabasePolicy stateDatabasePolicy,
            DeploymentProfile deploymentProfile) {
        this(catalog, store, auditGate, schemas, advisories, derivation, live, attribution,
                stateDatabasePolicy, deploymentProfile, id -> null);
    }

    public ApplyService(
            Supplier<TapstateCatalog> catalog, ArtifactStore store, AuditGate auditGate, SchemaStore schemas,
            PlanAdvisories advisories, SchemaDerivation derivation, LivePipelines live,
            ResourceAttributionPolicy attribution, StateDatabasePolicy stateDatabasePolicy,
            DeploymentProfile deploymentProfile, java.util.function.Function<String, ConnectorDetail> connectorDetail) {
        this(catalog, store, auditGate, schemas, advisories, derivation, live, attribution,
                stateDatabasePolicy, deploymentProfile, connectorDetail, null);
    }

    public ApplyService(
            Supplier<TapstateCatalog> catalog, ArtifactStore store, AuditGate auditGate, SchemaStore schemas,
            PlanAdvisories advisories, SchemaDerivation derivation, LivePipelines live,
            ResourceAttributionPolicy attribution, StateDatabasePolicy stateDatabasePolicy,
            DeploymentProfile deploymentProfile, java.util.function.Function<String, ConnectorDetail> connectorDetail,
            ConnectionProbe connectionProbe) {
        this.live = live;
        this.connectorDetail = Objects.requireNonNull(connectorDetail, "connectorDetail");
        this.connectionProbe = connectionProbe;
        this.deploymentProfile = Objects.requireNonNull(deploymentProfile, "deploymentProfile");
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.store = Objects.requireNonNull(store, "store");
        this.auditGate = Objects.requireNonNull(auditGate, "auditGate");
        this.schemas = Objects.requireNonNull(schemas, "schemas");
        // Named rather than defaulted: a service that quietly reported "nothing to advise" for every batch
        // would be indistinguishable from one whose rules all passed, so an assembly with no rules yet
        // states that by handing over PlanAdvisories.none().
        this.advisories = Objects.requireNonNull(advisories, "advisories");
        // Named for the same reason the advisories are: an apply that quietly re-derived nothing reads
        // exactly like one whose pipelines were all up to date, and the case this exists for is the one
        // where nothing was written either.
        this.derivation = Objects.requireNonNull(derivation, "derivation");
        this.attribution = Objects.requireNonNull(attribution, "attribution");
        this.stateDatabasePolicy = Objects.requireNonNull(stateDatabasePolicy, "stateDatabasePolicy");
    }

    /**
     * Validates and canonicalizes {@code drafts} as one batch, returning the artifacts an apply
     * would upsert together with the advisory findings over them. Throws the first {@link DslException}
     * (a coded, user-facing diagnostic) on any structural / reference / mode / capability violation.
     *
     * <p>The advisory pass runs last, over a batch every gate above it has already accepted — so a rule
     * reads resources that are known good, and a refusal is never buried under advice about a batch that
     * is not going anywhere.
     */
    public ApplyPlan plan(List<ArtifactDraft> drafts) {
        return planCandidateWorkspace(drafts).plan();
    }

    /**
     * Validates and canonicalizes the candidate workspace without writing it. The prepared artifacts in
     * {@link CandidateWorkspacePlan#plan()} are the submitted resources; {@link CandidateWorkspacePlan#resources()}
     * also retains the stored resources that completed their reference closure.
     */
    public CandidateWorkspacePlan planCandidateWorkspace(List<ArtifactDraft> drafts) {
        return planCandidateWorkspace(drafts, ValidationScope.OFFLINE, true);
    }

    private ApplyPlan planArtifactBatch(List<ArtifactDraft> drafts, boolean resolveStored) {
        // Use the online dependency closure with the same publication proof checks as a regular apply.
        return resolveStored ? planImportWorkspace(drafts).plan() : plan(drafts);
    }

    /**
     * Validates a preview candidate against its persisted dependency closure without writing it. A
     * Pipeline draft commonly references Sources already created through the typed Source API; those
     * stored resources must participate in preview compilation even when the request carries only the
     * unsaved Pipeline candidate.
     */
    public CandidateWorkspacePlan planPreviewWorkspace(List<ArtifactDraft> drafts) {
        return planCandidateWorkspace(drafts, ValidationScope.ONLINE_SOURCE, false);
    }

    /**
     * Validates a configuration import batch under the online source capability gate while also
     * enforcing explicit target match-field proofs before admission.
     */
    CandidateWorkspacePlan planImportWorkspace(List<ArtifactDraft> drafts) {
        return planCandidateWorkspace(drafts, ValidationScope.ONLINE_SOURCE, true);
    }

    private CandidateWorkspacePlan planCandidateWorkspace(
            List<ArtifactDraft> drafts, ValidationScope scope, boolean verifyMatchFields) {
        Objects.requireNonNull(drafts, "drafts");
        List<Resource> resources = new ArrayList<>();
        List<Set<String>> declaredFields = new ArrayList<>();
        for (ArtifactDraft draft : drafts) {
            DslParser.ParsedResource parsed = parseWithDeclaredFields(draft);
            resources.add(parsed.resource());
            declaredFields.add(parsed.declaredFields());
        }
        // Preconditions are judged once every draft has parsed, so a malformed document is reported as
        // malformed rather than as a version conflict, and before the batch is validated, so an author
        // editing a version that has moved on is told that instead of being handed diagnostics about
        // content they are about to rewrite. Each one declared is kept under the id it was declared
        // against: this is the only point at which a draft and the id it parses to are both in hand.
        // A partial Source also carries the version of the stored fields it copied, unless the caller
        // supplied an explicit version, so concurrent changes cannot be overwritten by that copy.
        Map<String, String> preconditions = new LinkedHashMap<>();
        for (int index = 0; index < drafts.size(); index++) {
            ArtifactDraft draft = drafts.get(index);
            Resource parsed = resources.get(index);
            requireCurrentVersion(draft, parsed);
            if (draft.expectedContentHash() != null) {
                preconditions.put(parsed.id(), draft.expectedContentHash());
            }
            if (parsed instanceof SourceResource source) {
                MergedSource merged = mergeSource(source, declaredFields.get(index));
                resources.set(index, merged.resource());
                if (merged.storedHash() != null && draft.expectedContentHash() == null) {
                    preconditions.put(source.id(), merged.storedHash());
                }
            }
        }
        if (scope == ValidationScope.ONLINE_SOURCE && resources.size() == 1
                && resources.getFirst() instanceof PipelineResource pipeline) {
            // A standalone Pipeline preview can use the same persisted dependencies as draft compilation.
            var inventory = store.draftPublicationInventory(pipeline);
            if (inventory.isPresent()) {
                return planResourcesAndWorkspace(resources, preconditions, scope,
                        publicationReads(pipeline, inventory.orElseThrow(), true), verifyMatchFields);
            }
        }
        return planResourcesAndWorkspace(resources, preconditions, scope, null, verifyMatchFields);
    }

    private MergedSource mergeSource(SourceResource submitted, Set<String> fields) {
        boolean complete = fields.containsAll(SOURCE_PATCH_FIELDS);
        if (complete && !omitsCdcPreImage(submitted)) {
            return new MergedSource(submitted, null);
        }
        Resource found = store.get(submitted.id()).orElse(null);
        if (!(found instanceof SourceResource existing)) {
            return new MergedSource(submitted, null);
        }
        if (complete) {
            SourceResource merged = inheritSourcePreImage(submitted, existing);
            return new MergedSource(merged, merged == submitted ? null : storedHash(existing));
        }
        if (!existing.connector().equals(submitted.connector()) && !fields.contains("config")) {
            throw new TapstateException(ControlError.MALFORMED_REQUEST,
                    Map.of(REASON, "changing a Source connector requires an explicit config"), null);
        }
        SourceResource merged = new SourceResource(
                submitted.id(),
                fields.contains("metadata") ? submitted.metadata() : existing.metadata(),
                submitted.connector(),
                fields.contains("config") ? submitted.config() : existing.config(),
                fields.contains("mode") ? submitted.mode() : existing.mode(),
                fields.contains("tables") ? submitted.tables() : existing.tables(),
                fields.contains("srs") ? submitted.srs() : existing.srs(),
                fields.contains("execution") ? submitted.execution() : existing.execution(),
                fields.contains("experimental") ? submitted.experimental() : existing.experimental());
        return new MergedSource(inheritSourcePreImage(merged, existing), storedHash(existing));
    }

    private record MergedSource(SourceResource resource, String storedHash) {
    }

    /**
     * Plans one or more already-built resources through the same candidate-workspace validation path
     * used by parsed drafts. Typed control faces call this entry after their input mapper has built a
     * resource; they do not serialize it to YAML or recreate validation beside apply.
     */
    private ApplyPlan planResources(
            List<Resource> submitted, Map<String, String> preconditions, ValidationScope validationScope) {
        return planResourcesAndWorkspace(submitted, preconditions, validationScope).plan();
    }

    private CandidateWorkspacePlan planResourcesAndWorkspace(
            List<Resource> submitted, Map<String, String> preconditions, ValidationScope validationScope) {
        return planResourcesAndWorkspace(submitted, preconditions, validationScope, null);
    }

    private record PublicationReads(ArtifactStore.ReadableInventory inventory, Resource previous,
            Optional<String> managedSource, Map<String, Optional<DiscoveredSourceModel>> models) {}

    private CandidateWorkspacePlan planResourcesAndWorkspace(
            List<Resource> submitted, Map<String, String> preconditions, ValidationScope validationScope,
            PublicationReads publication) {
        return planResourcesAndWorkspace(submitted, preconditions, validationScope, publication, true);
    }

    private CandidateWorkspacePlan planResourcesAndWorkspace( // NOSONAR java:S3776 — method predates this PR; one-line connector-condition edit did not change its structure.
            List<Resource> requested, Map<String, String> preconditions, ValidationScope validationScope,
            PublicationReads publication, boolean verifyMatchFields) {
        Objects.requireNonNull(requested, "submitted");
        Objects.requireNonNull(preconditions, "preconditions");
        Objects.requireNonNull(validationScope, "validationScope");
        List<Resource> submitted = requested.stream().map(NestTrackingDefaults::apply).toList();
        for (Resource resource : submitted) {
            if (resource instanceof SourceResource source
                    && SourceReadProjection.containsDisplayMarker(source)) {
                throw new TapstateException(ControlError.MALFORMED_REQUEST,
                        Map.of(REASON, "redacted Source settings cannot be applied; provide complete credentials"),
                        null);
            }
        }
        var managedSource = publication == null ? store.managedDefaultSourceId() : publication.managedSource();
        validateManagedInputs(submitted, managedSource);
        Set<String> submittedIds = submitted.stream().map(Resource::id).collect(java.util.stream.Collectors.toSet());
        List<Resource> storedResources = publication == null ? store.listReadable()
                : publication.inventory().resources();
        List<Resource> candidate = new ArrayList<>();
        for (Resource stored : storedResources) {
            if (!submittedIds.contains(stored.id())) {
                candidate.add(stored);
            }
        }
        candidate.addAll(submitted);
        List<SourceResource> markedStores = candidate.stream()
                .filter(SourceResource.class::isInstance).map(SourceResource.class::cast)
                .filter(source -> source.metadata() != null
                        && "true".equals(source.metadata().labels().get("store"))).toList();
        if (markedStores.size() > 1 || markedStores.stream().anyMatch(source ->
                deploymentProfile != DeploymentProfile.CLOUD
                        || !Set.of("mongodb", "mongodb-atlas").contains(source.connector())
                        || source.mode() != null || source.tables() != null)) {
            throw new TapstateException(ControlError.MALFORMED_REQUEST,
                    Map.of(REASON, "Cloud allows exactly one MongoDB state store without capture settings"),
                    null);
        }
        TapstateCatalog liveCatalog = publication == null ? catalog.get()
                : publication.inventory().connectorCatalog().orElseGet(catalog);
        List<Resource> validationResources = validationResources(candidate, submitted, validationScope);
        stateDatabasePolicy.validate(validationResources);
        Workspace workspace = Workspace.of(validationResources, liveCatalog);
        if (validationScope == ValidationScope.ONLINE_SOURCE) {
            for (Resource resource : submitted) {
                if (resource instanceof SourceResource source) {
                    CapabilityRules.validateOnline(source, liveCatalog);
                }
            }
        }
        // Read once and handed to both: the gate judges the batch against it, then the advisory pass
        // advises on the same reading rather than paying a second round trip for a possibly different one.
        var observedModels = publication == null ? new LinkedHashMap<String, Optional<DiscoveredSourceModel>>() : publication.models();
        Map<String, List<DiscoveredTable>> discovered = discoveredTables(validationResources, observedModels);
        RowExpressionTypeRules.validate(validationResources, discovered);
        WriteKeyRules.validate(validationResources, discovered, (pipeline, definitions) ->
                derivation.writesJoinOutput(pipeline, new SchemaDerivation.PublishedInputs(
                        definitions, observedModels, managedSource)));
        NestTopologyRules.validate(validationResources, discovered);
        // Judged over the submitted resources and resolved against the whole candidate workspace.
        // The two differ on both sides here: the typed path's validation set is a reference closure
        // that reaches stored referrers, which must not be refused for an edit they were pulled into,
        // and a write target is a connection document normally filed by an earlier batch, which has
        // to be resolvable or every sync whose target was not resubmitted would pass unjudged. The
        // stored set is what tells a source whose connector the batch changes from one it only edits:
        // a stored referrer is judged for the first, on the elements writing to it, and never the second.
        TargetConnectorRules.validate(submitted, candidate, storedResources, liveCatalog,
                deploymentProfile == DeploymentProfile.CLOUD);
        List<Resource> validated = List.copyOf(workspace.resources());
        Map<String, String> workspacePreconditions = new LinkedHashMap<>();
        for (Resource resource : validated) {
            if (!submittedIds.contains(resource.id())) {
                workspacePreconditions.put(resource.id(), storedHash(resource));
            }
        }
        Map<String, Resource> validatedById = new LinkedHashMap<>();
        Map<String, SourceResource> batchSources = new LinkedHashMap<>();
        for (Resource resource : validated) {
            validatedById.put(resource.id(), resource);
            if (resource instanceof SourceResource source) {
                batchSources.put(source.id(), source);
            }
        }
        Map<String, Resource> candidateById = new LinkedHashMap<>();
        candidate.forEach(resource -> candidateById.put(resource.id(), resource));
        if (verifyMatchFields) {
            var consumers = changedMatchFieldConsumers(submitted, storedResources, submittedIds, candidateById);
            var proofInputs = new ArrayList<PipelineResource>();
            for (Resource value : validated) {
                if (value instanceof PipelineResource pipeline && submittedIds.contains(pipeline.id())
                        && SchemaDerivation.needsMatchFieldProof(pipeline, validatedById)) {
                    proofInputs.add(pipeline);
                }
            }
            if (!consumers.isEmpty()) {
                // Resolve each changed shared definition in its consuming pipeline. Fence the
                // consumer and its dependencies with the same write as the proposed change.
                for (Resource dependency : validationResources(candidate, consumers, ValidationScope.ONLINE_SOURCE)) {
                    validatedById.putIfAbsent(dependency.id(), dependency);
                    if (!submittedIds.contains(dependency.id())) {
                        workspacePreconditions.computeIfAbsent(dependency.id(), ignored -> storedHash(dependency));
                    }
                }
                for (var pipeline : consumers) {
                    pipeline.sourceIds().forEach(id -> observedModels.computeIfAbsent(id, schemas::get));
                    proofInputs.add(pipeline);
                }
            }
            if (!proofInputs.isEmpty()) {
                includeViewStores(proofInputs, candidate, submittedIds, managedSource, validatedById, workspacePreconditions);
                var captured = new SchemaDerivation.PublishedInputs(validatedById, observedModels, managedSource);
                for (var pipeline : proofInputs) derivation.validateMatchFields(pipeline, captured);
            }
        }
        Set<String> replacedConnectors = submitted.stream()
                .filter(resource -> resource instanceof SourceResource source
                        && connectorChanged(storedResources, source))
                .map(Resource::id).collect(java.util.stream.Collectors.toSet());
        for (Resource resource : candidate) {
            if (!(resource instanceof PipelineResource pipeline)) {
                continue;
            }
            boolean submittedPipeline = submittedIds.contains(pipeline.id());
            for (SourceRef ref : pipeline.sources()) {
                if (!ref.nodeConfig().isEmpty() && (submittedPipeline || replacedConnectors.contains(ref.id()))) {
                    SourceNodeConfigRules.validate(batchSources.get(ref.id()), ref.nodeConfig(), connectorDetail);
                    if (!submittedPipeline && !workspacePreconditions.containsKey(pipeline.id())) {
                        workspacePreconditions.put(pipeline.id(), storedHash(pipeline));
                    }
                }
            }
        }
        List<PreparedArtifact> prepared = new ArrayList<>();
        for (Resource submittedResource : submitted) {
            Resource resource = validatedById.get(submittedResource.id());
            Resource recorded = resource instanceof PipelineResource pipeline
                    ? withOwnSrsSwitches(pipeline, batchSources, publication == null
                            ? store.get(pipeline.id()).orElse(null) : publication.previous()) : resource;
            String canonicalForm = writer.write(recorded);
            prepared.add(new PreparedArtifact(recorded, canonicalForm, CanonicalHash.of(recorded)));
        }
        prepared.forEach(artifact -> candidateById.put(artifact.id(), artifact.resource()));
        prepared.stream().map(PreparedArtifact::resource).filter(PipelineResource.class::isInstance)
                .map(PipelineResource.class::cast)
                .forEach(pipeline -> SharedReplicaInputs.requireSharedReading(pipeline, candidateById));
        ApplyPlan plan = new ApplyPlan(
                prepared, advisories.review(validated, discovered), preconditions, workspacePreconditions);
        return new CandidateWorkspacePlan(plan, List.copyOf(candidateById.values()));
    }

    private void includeViewStores(List<PipelineResource> proofInputs, List<Resource> candidate,
            Set<String> submittedIds, Optional<String> managedSource, Map<String, Resource> validatedById,
            Map<String, String> workspacePreconditions) {
        if (proofInputs.stream().noneMatch(pipeline -> pipeline.view() != null)) return;
        for (Resource resource : candidate) {
            if (resource instanceof SourceResource source
                    && (managedSource.map(source.id()::equals).orElse(false) || storeMarked(source)
                            || "atlas-store".equals(source.id()))) {
                validatedById.putIfAbsent(source.id(), source);
                if (!submittedIds.contains(source.id())) {
                    workspacePreconditions.computeIfAbsent(source.id(), ignored -> storedHash(source));
                }
            }
        }
    }

    private record ChangedDefinitions(Set<String> serves, Set<String> transforms, Set<String> views,
            Map<String, SourceResource> connections) {
        boolean isEmpty() {
            return serves.isEmpty() && transforms.isEmpty() && views.isEmpty() && connections.isEmpty();
        }
    }

    private static ChangedDefinitions changedDefinitions(List<Resource> submitted, List<Resource> stored,
            Set<String> submittedIds, Map<String, Resource> candidate) {
        var serves = new LinkedHashSet<String>();
        var transforms = new LinkedHashSet<String>();
        var views = new LinkedHashSet<String>();
        for (var resource : submitted) {
            switch (resource) {
                case ServeResource serve -> {
                    if (serve.sync() != null && serve.sync().stream().anyMatch(SyncElement::hasMatchFields)) {
                        serves.add(serve.id());
                    }
                }
                case TransformResource transform -> transforms.add(transform.id());
                case ViewResource view -> views.add(view.id());
                default -> { }
            }
        }
        var editedConnections = new LinkedHashMap<String, SourceResource>();
        for (var previous : stored) {
            if (!submittedIds.contains(previous.id())) continue;
            pruneUnchangedDefinition(previous, candidate.get(previous.id()), serves, transforms, views, editedConnections);
        }
        return new ChangedDefinitions(serves, transforms, views, editedConnections);
    }

    private static void pruneUnchangedDefinition(Resource previous, Resource next, Set<String> serves,
            Set<String> transforms, Set<String> views, Map<String, SourceResource> editedConnections) {
        if (previous instanceof SourceResource prior && next instanceof SourceResource replacement
                && (!prior.connector().equals(replacement.connector()) || !prior.config().equals(replacement.config()))) {
            editedConnections.put(prior.id(), prior);
        } else if (previous instanceof ServeResource prior && next instanceof ServeResource serve
                && Objects.equals(prior.sync(), serve.sync())) {
            serves.remove(prior.id());
        } else if (previous instanceof TransformResource prior && next instanceof TransformResource transform
                && prior.body().equals(transform.body())) {
            transforms.remove(prior.id());
        } else if (previous instanceof ViewResource prior && next instanceof ViewResource view
                && Objects.equals(prior.primaryKey(), view.primaryKey())
                && Objects.equals(prior.storage(), view.storage())) {
            views.remove(prior.id());
        }
    }

    private List<PipelineResource> changedMatchFieldConsumers(List<Resource> submitted, List<Resource> stored,
            Set<String> submittedIds, Map<String, Resource> candidate) {
        var changed = changedDefinitions(submitted, stored, submittedIds, candidate);
        if (changed.isEmpty()) return List.of();
        // Resolve each edited destination at most once, and only for pipelines with competing writers.
        var moved = new LinkedHashMap<String, Boolean>();
        java.util.function.Predicate<String> movedTarget = id -> changed.connections().containsKey(id)
                && moved.computeIfAbsent(id, key -> !derivation.sameTargetDatabase(
                        changed.connections().get(key), (SourceResource) candidate.get(key)));
        var consumers = new ArrayList<PipelineResource>();
        for (var resource : stored) {
            if (!(resource instanceof PipelineResource pipeline) || submittedIds.contains(pipeline.id())) continue;
            var sync = SchemaDerivation.syncTargets(pipeline, candidate);
            if (sync.stream().noneMatch(SyncElement::hasMatchFields)) continue;
            boolean competingWriters = sync.size() > 1 || pipeline.view() != null;
            if (usesChangedDefinition(pipeline, changed)
                    || competingWriters && sync.stream().map(SyncElement::source).anyMatch(movedTarget)) {
                consumers.add(pipeline);
            }
        }
        return consumers;
    }

    private static boolean usesChangedDefinition(PipelineResource pipeline, ChangedDefinitions changed) {
        if (pipeline.serve() instanceof ServeBlock.Use use && changed.serves().contains(use.use())) return true;
        if (pipeline.view() instanceof ViewBlock.Use use && changed.views().contains(use.use())) return true;
        return !changed.transforms().isEmpty() && pipeline.transforms() != null && pipeline.transforms().stream()
                .anyMatch(step -> step instanceof Step.Use use && changed.transforms().contains(use.use()));
    }

    private static boolean connectorChanged(List<Resource> stored, SourceResource replacement) {
        SourceResource previous = storedSource(stored, replacement.id());
        return previous != null && !previous.connector().equals(replacement.connector());
    }

    void validateDraftSourceNodeConfigs(Map<String, String> inputs, Map<String, Map<String, Object>> configs) {
        configs.forEach((id, config) -> {
            String sourceId = inputs.get(id);
            SourceResource source = sourceId == null ? null : store.get(sourceId).filter(SourceResource.class::isInstance)
                    .map(SourceResource.class::cast).orElse(null);
            SourceNodeConfigRules.validate(source, config, connectorDetail);
        });
    }

    /**
     * Records this pipeline's own srs switch for each source it reads. A switch the author wrote wins;
     * failing that, the value this pipeline already recorded for that source is kept; failing that,
     * the reference is new and the source's own switch is taken once -- here, and never again.
     *
     * <p>Why it is per pipeline at all: the switch decides whether a source is read through the shared
     * replay store, and editing it on the source moved every pipeline reading that source at once -- a
     * consent none of them could give individually. Recorded here, moving one pipeline is an edit to
     * that one pipeline.
     *
     * <p>"First" is judged per source, not per pipeline: a source added to an existing pipeline has no
     * recorded value, so it takes that source's, while the references beside it keep theirs.
     *
     * <p>This runs before the canonical form is written, and therefore before the content hash. After
     * it, a draft that omits the switch would hash differently from the stored artifact that carries
     * one, so every apply of an unedited file would read as a change: rewrite without the switch,
     * materialize again, one revision per apply on a file nobody touched.
     */
    private PipelineResource withOwnSrsSwitches(
            PipelineResource pipeline, Map<String, SourceResource> batchSources, Resource existing) {
        Map<String, SourceRef.Spec> previousBindings = new LinkedHashMap<>();
        Map<String, Boolean> previousSources = new LinkedHashMap<>();
        if (existing instanceof PipelineResource stored) {
            for (SourceRef ref : stored.sources()) {
                if (ref instanceof SourceRef.Spec spec) {
                    previousBindings.put(spec.binding(), spec);
                    previousSources.putIfAbsent(spec.id(), spec.srs());
                }
            }
        }
        List<SourceRef> refs = new ArrayList<>();
        boolean anyRecorded = false;
        for (SourceRef ref : pipeline.sources()) {
            if (ref instanceof SourceRef.Spec spec && spec.srs() != null) {
                refs.add(ref);
                anyRecorded = true;
                continue;
            }
            SourceRef.Spec previous = previousBindings.get(ref.binding());
            Boolean own = previous != null && previous.id().equals(ref.id())
                    ? previous.srs() : previousSources.get(ref.id());
            if (own == null) {
                // The source is read from the batch alone, because the batch is the closure: a pipeline
                // referencing a source that is not in it is refused before this runs. A reference left
                // bare here therefore cannot happen; if that closure rule is ever widened, the capture
                // side names the pipeline and the source rather than guessing a value.
                SourceResource declaring = batchSources.get(ref.id());
                own = declaring == null ? null : declaring.srsEnabled();
            }
            refs.add(own == null ? ref : new SourceRef.Spec(ref.id(), own, ref.nodeConfig(), ref.alias(), ref.startFrom()));
            anyRecorded |= own != null;
        }
        return anyRecorded
                ? new PipelineResource(pipeline.id(), pipeline.metadata(), refs, pipeline.transforms(),
                        pipeline.view(), pipeline.serve(), pipeline.settings(), pipeline.experimental())
                : pipeline;
    }

    /**
     * Chooses the resource set that semantic validation and discovered-schema gates inspect.
     *
     * <p>Offline apply/validate preserves the original contract: the submitted batch is the closure, so
     * only submitted resources are validated and unrelated stored artifacts cannot reject or warn on it.
     * Typed online Source/Pipeline writes additionally select the stored dependency/referrer closure they
     * actually read for validation. That closure is also the only set guarded against concurrent drift;
     * the rest of the store is neither revalidated nor used as a global optimistic lock.
     */
    private static List<Resource> validationResources(
            List<Resource> candidate, List<? extends Resource> submitted, ValidationScope scope) {
        if (scope == ValidationScope.OFFLINE) {
            return List.copyOf(submitted);
        }
        Set<String> submittedSourceIds = new LinkedHashSet<>();
        Set<String> selectedIds = new LinkedHashSet<>();
        for (Resource resource : submitted) {
            selectedIds.add(resource.id());
            if (resource instanceof SourceResource) {
                submittedSourceIds.add(resource.id());
            }
        }

        ReferenceGraph graph = ReferenceGraph.of(candidate);
        ArrayDeque<String> pending = new ArrayDeque<>(submittedSourceIds);
        while (!pending.isEmpty()) {
            String id = pending.removeFirst();
            for (ReferenceGraph.Edge referrer : graph.referencedBy(id)) {
                if (selectedIds.add(referrer.id())) {
                    pending.addLast(referrer.id());
                }
            }
        }

        pending.addAll(selectedIds);
        while (!pending.isEmpty()) {
            String id = pending.removeFirst();
            for (ReferenceGraph.Edge dependency : graph.references(id)) {
                if (selectedIds.add(dependency.id())) {
                    pending.addLast(dependency.id());
                }
            }
        }
        return candidate.stream().filter(resource -> selectedIds.contains(resource.id())).toList();
    }

    /** Applies one typed resource only while its id is absent. */
    public ArtifactWriteResult create(String principal, Resource resource) {
        return create(principal, resource, ControlOperations.ARTIFACT_APPLY);
    }

    ArtifactWriteResult create(String principal, Resource resource, Operation operation) {
        return create(principal, resource, operation, (AnalyticsContext) null);
    }

    ArtifactWriteResult create(String principal, Resource resource, Operation operation, AnalyticsRetry retry) {
        return create(principal, resource, operation, AnalyticsContext.of(retry, null));
    }

    ArtifactWriteResult create(String principal, Resource resource, Operation operation, AnalyticsContext context) {
        return writeTyped(principal, resource, ArtifactWrite.Intent.CREATE_ONLY, null, operation, context);
    }

    /** Applies one typed resource only while its stored canonical hash equals {@code expectedContentHash}. */
    public ArtifactWriteResult replace(String principal, Resource resource, String expectedContentHash) {
        Objects.requireNonNull(expectedContentHash, "expectedContentHash");
        return replace(principal, resource, expectedContentHash, ControlOperations.ARTIFACT_APPLY);
    }

    ArtifactWriteResult replace(
            String principal, Resource resource, String expectedContentHash, Operation operation) {
        Objects.requireNonNull(expectedContentHash, "expectedContentHash");
        return writeTyped(principal, resource, ArtifactWrite.Intent.REPLACE_ONLY, expectedContentHash, operation, null);
    }

    private ArtifactWriteResult writeTyped(
            String principal,
            Resource resource,
            ArtifactWrite.Intent intent,
            String expectedContentHash,
            Operation operation,
            AnalyticsContext context) {
        Objects.requireNonNull(principal, "principal");
        Objects.requireNonNull(resource, "resource");
        Objects.requireNonNull(operation, "operation");
        var creating = intent == ArtifactWrite.Intent.CREATE_ONLY && resource instanceof PipelineResource pipeline
                ? pipelineCreation.apply(context, pipeline) : null;
        ApplyPlan plan;
        try {
            plan = planTypedWrite(principal, resource, intent, operation);
        } catch (TapstateException refusal) {
            if (creating != null) creating.failed(refusal.code(),
                    PipelineDraftService.FirstPublicationAttempt.Phase.REQUEST_VALIDATION, (PipelineResource) resource);
            throw refusal;
        }
        PreparedArtifact prepared = plan.artifacts().getFirst();
        ArtifactWrite write = (switch (intent) {
            case CREATE_ONLY -> ArtifactWrite.createOnly(prepared.resource());
            case REPLACE_ONLY -> ArtifactWrite.replaceOnly(prepared.resource(), expectedContentHash);
            case UPSERT -> throw new IllegalArgumentException("typed writes must be conditional");
        }).guardedBy(plan.workspacePreconditions());
        ArtifactBatchWrite outcome;
        try {
            outcome = auditGate.dispatchAll(operation,
                    List.of(new AuditContext(principal, prepared.id(), expectedContentHash)),
                    () -> store.writeAll(List.of(write)));
        } catch (TapstateException refusal) {
            if (creating != null && confirmsArtifactWriteRefusal(refusal.code())) {
                creating.failed(refusal.code(), PipelineDraftService.FirstPublicationAttempt.Phase.ARTIFACT_WRITE,
                        (PipelineResource) prepared.resource());
            }
            throw refusal;
        }
        if (prepared.resource() instanceof PipelineResource pipeline && intent == ArtifactWrite.Intent.CREATE_ONLY) {
            if (outcome.appliedSuccessfully()) {
                if (creating == null) pipelineCreated.accept(pipeline);
                else creating.created(pipeline);
            } else if (creating != null) {
                var code = switch (outcome.refusal()) {
                    case ALREADY_EXISTS -> PipelineError.ALREADY_EXISTS;
                    case NOT_FOUND -> PipelineError.NOT_FOUND;
                    case VERSION_CONFLICT -> pipeline.id().equals(outcome.refusedId())
                            ? PipelineError.VERSION_CONFLICT : ArtifactError.VERSION_CONFLICT;
                    default -> null;
                };
                if (code != null) creating.failed(code, PipelineDraftService.FirstPublicationAttempt.Phase.ARTIFACT_WRITE, pipeline);
            }
        }
        return new ArtifactWriteResult(prepared, outcome);
    }

    static boolean confirmsArtifactWriteRefusal(TapstateErrorCode code) {
        return CONFIRMED_WRITE_REFUSALS.contains(code.code());
    }

    private ApplyPlan planTypedWrite(String principal, Resource resource, ArtifactWrite.Intent intent, Operation operation) {
        Resource existing = store.get(resource.id()).orElse(null);
        Resource attributed = attribution.attribute(principal, resource, existing);
        if (attributed instanceof SourceResource source
                && (storeMarked(source)
                    || existing instanceof SourceResource stored && storeMarked(stored))
                && operation != ControlOperations.STATE_STORE_CONNECT) {
            throw new TapstateException(ControlError.MALFORMED_REQUEST,
                    Map.of(REASON, "the state store must be configured through its dedicated setup API"), null);
        }
        if (attributed instanceof SourceResource source) {
            attributed = intent == ArtifactWrite.Intent.CREATE_ONLY && existing == null
                    ? defaultSourcePreImage(source) : inheritSourcePreImage(source, existing);
        }
        ApplyPlan plan = planResources(List.of(attributed), Map.of(), ValidationScope.ONLINE_SOURCE);
        PreparedArtifact prepared = plan.artifacts().getFirst();
        if (live != null) {
            ReadableArtifactInventory.Snapshot inventory = ReadableArtifactInventory.scan(store);
            List<Resource> stored = inventory.resources();
            if (prepared.resource() instanceof SourceResource replacement) {
                live.refuseBufferingChangeWhileLive(
                        storedSource(stored, replacement.id()), replacement, stored,
                        inventory.unreadablePipelineIds());
            }
            if (prepared.resource() instanceof PipelineResource replacement) {
                live.refuseBufferingChangeWhileLive(
                        storedPipeline(stored, replacement.id()), replacement);
            }
        }
        return plan;
    }

    /** Validates and plans a batch while performing no store or audit write. */
    public ArtifactValidationResult validate(List<ArtifactDraft> drafts) {
        return validate(drafts, false);
    }

    public ArtifactValidationResult validate(List<ArtifactDraft> drafts, boolean resolveStored) {
        final ApplyPlan planned;
        try {
            planned = planArtifactBatch(drafts, resolveStored);
            for (PreparedArtifact artifact : planned.artifacts()) {
                attribution.validate(artifact.resource(), store.get(artifact.id()).orElse(null));
            }
        } catch (TapstateException diagnostic) {
            return new ArtifactValidationResult(
                    false,
                    List.of(),
                    List.of(new ValidationDiagnostic(diagnostic.code().code(), diagnostic.args())),
                    List.of());
        }
        List<ArtifactOutcome> outcomes = new ArrayList<>();
        for (PreparedArtifact prepared : planned.artifacts()) {
            outcomes.add(outcome(prepared));
        }
        List<String> sourceReadModeHintIds = planned.artifacts().stream()
                .allMatch(prepared -> prepared.resource() instanceof SourceResource)
                ? planned.artifacts().stream()
                        .map(PreparedArtifact::resource)
                        .map(SourceResource.class::cast)
                        .filter(source -> source.mode() == null)
                        .map(SourceResource::id)
                        .toList()
                : List.of();
        return new ArtifactValidationResult(true, outcomes, List.of(), planned.warnings(), sourceReadModeHintIds);
    }

    /** Validates one typed resource against the stored workspace without writing or auditing it. */
    public ArtifactValidationResult validateTyped(Resource resource) {
        Objects.requireNonNull(resource, "resource");
        final ApplyPlan planned;
        try {
            planned = planResources(List.of(resource), Map.of(), ValidationScope.ONLINE_SOURCE);
        } catch (TapstateException diagnostic) {
            return new ArtifactValidationResult(false, List.of(),
                    List.of(new ValidationDiagnostic(diagnostic.code().code(), diagnostic.args())), List.of());
        }
        List<ArtifactOutcome> outcomes = planned.artifacts().stream().map(this::outcome).toList();
        return new ArtifactValidationResult(true, outcomes, List.of(), planned.warnings());
    }

    record DraftDefinitionCheck(Map<String, String> dependencyVersions, List<ValidationDiagnostic> findings) {}

    private static final Set<String> DRAFT_CONFIGURATION_CONFLICTS = Set.of(
            DslError.UNWIND_NEEDS_AN_UPSERT_TARGET.code(),
            AggregateErrorDefinitions.REBUILD_NEEDS_CLEAR.code(),
            CaptureErrorDefinitions.PIPELINE_SHARED_SRS_REQUIRED.code(),
            CaptureErrorDefinitions.PIPELINE_SOURCE_SRS_DISABLED.code());

    private static void validateManagedInputs(List<Resource> submitted, Optional<String> managedSource) {
        managedSource.ifPresent(managed -> {
            for (Resource resource : submitted) {
                if (resource instanceof PipelineResource pipeline && pipeline.sourceIds().contains(managed)
                        || resource instanceof SourceResource source && storeMarked(source))
                    throw new TapstateException(ControlError.MALFORMED_REQUEST,
                            Map.of(REASON, "the managed default target is not an authored input source"), null);
            }
        });
    }

    /** Uses the authored dependency slice without deriving schemas or requesting runtime proof. */
    DraftDefinitionCheck checkDraftDefinition(PipelineResource pipeline, PipelineResource previous) {
        return checkDraftDefinition(pipeline, previous, null);
    }

    DraftDefinitionCheck checkDraftDefinition(PipelineResource authored, PipelineResource previous, PipelineDraft draft) {
        var inventory = store.draftPublicationInventory(authored);
        var dependencies = inventory.map(ArtifactStore.ReadableInventory::resources)
                .orElseGet(() -> readDraftDependencies(authored));
        var managedSource = store.managedDefaultSourceId();
        PipelineResource resolved;
        try {
            resolved = draft == null ? authored : resolveRetainedKeys(authored, draft,
                    new PublicationReads(inventory.orElseGet(() -> new ArtifactStore.ReadableInventory(
                            dependencies, Optional.empty(), managedSource)), previous, managedSource, new LinkedHashMap<>()), true);
        } catch (UncapturedDraftScope unavailable) {
            resolved = authored;
        } catch (TapstateException refusal) {
            throw PipelineDraftService.invalidDefinition(authored.id(), refusal);
        }
        final PipelineResource pipeline = resolved;
        List<Resource> candidate = new ArrayList<>();
        candidate.add(pipeline);
        dependencies.stream().filter(resource -> !resource.id().equals(pipeline.id()))
                .forEach(candidate::add);
        List<Resource> inputs = validationResources(candidate, List.of(pipeline), ValidationScope.ONLINE_SOURCE);
        Map<String, String> versions = new LinkedHashMap<>();
        Map<String, SourceResource> sources = new LinkedHashMap<>();
        Map<String, Resource> definitions = new LinkedHashMap<>();
        for (Resource resource : inputs) {
            definitions.put(resource.id(), resource);
            if (resource instanceof SourceResource source) sources.put(source.id(), source);
            if (!resource.id().equals(pipeline.id())) versions.put(resource.id(), storedHash(resource));
        }
        // Refuse malformed overrides even if the workspace also has a reportable configuration conflict.
        for (SourceRef ref : pipeline.sources()) {
            if (!ref.nodeConfig().isEmpty()) {
                SourceNodeConfigRules.validate(sources.get(ref.id()), ref.nodeConfig(), connectorDetail);
            }
        }
        validateManagedInputs(List.of(pipeline), managedSource);
        stateDatabasePolicy.validate(inputs);
        var liveCatalog = inventory.flatMap(ArtifactStore.ReadableInventory::connectorCatalog).orElseGet(catalog);
        try {
            Workspace.of(inputs, liveCatalog);
            var effective = withOwnSrsSwitches(pipeline, sources, previous);
            SharedReplicaInputs.requireSharedReading(effective, definitions);
        } catch (TapstateException refusal) {
            String code = refusal.code().code();
            if (!DRAFT_CONFIGURATION_CONFLICTS.contains(code)) {
                throw PipelineDraftService.invalidDefinition(pipeline.id(), refusal);
            }
            return new DraftDefinitionCheck(Map.copyOf(versions), List.of(new ValidationDiagnostic(code, refusal.args())));
        }
        TargetConnectorRules.validate(List.of(pipeline), candidate, liveCatalog, deploymentProfile == DeploymentProfile.CLOUD);
        return new DraftDefinitionCheck(Map.copyOf(versions), List.of());
    }

    private List<Resource> readDraftDependencies(PipelineResource pipeline) {
        Set<String> directIds = new LinkedHashSet<>();
        ReferenceGraph.declaredReferences(pipeline).forEach(reference -> directIds.add(reference.id()));
        Map<String, Resource> direct = store.getAll(directIds);
        // A named Serve can refer to additional destination Sources.
        Set<String> targetIds = new LinkedHashSet<>();
        direct.values().forEach(resource -> ReferenceGraph.declaredReferences(resource)
                .forEach(reference -> targetIds.add(reference.id())));
        targetIds.removeAll(directIds);
        List<Resource> resources = new ArrayList<>(direct.values());
        if (!targetIds.isEmpty()) resources.addAll(store.getAll(targetIds).values());
        return resources;
    }

    PipelineResource prepareDraft(PipelineResource pipeline, PipelineDraft draft) {
        var reads = capturePublicationReads(pipeline);
        var selected = resolveRetainedKeys(pipeline, draft, reads);
        return (PipelineResource) planResourcesAndWorkspace(List.of(selected), Map.of(), ValidationScope.ONLINE_SOURCE,
                reads).plan().artifacts().getFirst().resource();
    }

    private PipelineResource resolveRetainedKeys(PipelineResource pipeline, PipelineDraft draft, PublicationReads reads) {
        return resolveRetainedKeys(pipeline, draft, reads, false);
    }

    /** Internal fallback when an offline check cannot capture the scope requested by the compiler. */
    private static final class UncapturedDraftScope extends RuntimeException {}

    private PipelineResource resolveRetainedKeys(PipelineResource pipeline, PipelineDraft draft, PublicationReads reads,
            boolean availableOnly) {
        var names = new LinkedHashMap<String, Optional<Set<String>>>();
        return PipelineDraftCompiler.resolveRetainedKeys(draft, pipeline,
                reads.previous() instanceof PipelineResource previous ? previous : null,
                id -> reads.inventory().resources().stream().filter(resource -> resource instanceof SourceResource
                        && resource.id().equals(id)).map(SourceResource.class::cast).findFirst().orElse(null),
                id -> {
                    var captured = names.computeIfAbsent(id, key -> {
                        for (var resource : reads.inventory().resources()) {
                            if (!(resource instanceof SourceResource source) || !source.id().equals(key)) continue;
                            return reads.models().computeIfAbsent(key, schemas::get)
                                    .filter(model -> model.connectorId().equals(source.connector()))
                                    .map(model -> {
                                        validateSourceTableSelectors(source);
                                        return SourceTableScope.select(source, model.model().tables()).stream()
                                                .map(SourceTable::name).collect(java.util.stream.Collectors.toSet());
                                    });
                        }
                        return Optional.empty();
                    });
                    if (availableOnly && captured.isEmpty()) throw new UncapturedDraftScope();
                    return captured;
                });
    }

    private static void validateSourceTableSelectors(SourceResource source) {
        if (source.tables() == null) return;
        for (var selector : source.tables()) {
            if (!(selector instanceof TableRef.Regex regex)) continue;
            try {
                Pattern.compile(regex.pattern());
            } catch (PatternSyntaxException invalid) {
                throw new TapstateException(ControlError.MALFORMED_REQUEST,
                        Map.of(REASON, "source.tables contains an invalid regex"), invalid);
            }
        }
    }

    /** Validates and materializes one typed resource against the stored workspace without writing it. */
    public Resource prepareTyped(Resource resource) {
        Objects.requireNonNull(resource, "resource");
        if (resource instanceof PipelineResource pipeline) return prepareDraft(pipeline, null);
        return planResources(List.of(resource), Map.of(), ValidationScope.ONLINE_SOURCE)
                .artifacts().getFirst().resource();
    }

    /** Validates a Pipeline draft for publication, including the same live-buffering guard as artifact writes. */
    public ApplyPlan planDraftPublication(Resource resource) {
        Objects.requireNonNull(resource, "resource");
        ApplyPlan plan = planResources(List.of(resource), Map.of(), ValidationScope.ONLINE_SOURCE);
        Resource prepared = plan.artifacts().getFirst().resource();
        if (live != null && prepared instanceof PipelineResource replacement) {
            ReadableArtifactInventory.Snapshot inventory = ReadableArtifactInventory.scan(store);
            live.refuseBufferingChangeWhileLive(storedPipeline(inventory.resources(), replacement.id()), replacement);
        }
        return plan;
    }

    /** Prepares a publication with the verified publisher's server-managed resource attribution. */
    public ApplyPlan planDraftPublication(String principal, Resource resource) {
        return captureDraftPublication(principal, resource).plan();
    }

    record DraftPublicationPlan(ApplyPlan plan, SchemaDerivation.PublishedInputs inputs) {}

    DraftPublicationPlan captureDraftPublication(String principal, Resource resource) {
        return captureDraftPublication(principal, resource, null);
    }

    DraftPublicationPlan captureDraftPublication(String principal, Resource resource, PipelineDraft draft) {
        Objects.requireNonNull(principal, "principal");
        Objects.requireNonNull(resource, "resource");
        var reads = capturePublicationReads(resource);
        if (draft != null && resource instanceof PipelineResource pipeline)
            resource = resolveRetainedKeys(pipeline, draft, reads);
        var previous = Optional.ofNullable(reads.previous());
        var planned = planResourcesAndWorkspace(List.of(resource), Map.of(), ValidationScope.ONLINE_SOURCE, reads);
        var plan = planned.plan();
        var prepared = plan.artifacts().getFirst();
        if (live != null && prepared.resource() instanceof PipelineResource replacement) {
            live.refuseBufferingChangeWhileLive(
                    previous.filter(PipelineResource.class::isInstance).map(PipelineResource.class::cast).orElse(null),
                    replacement);
        }
        Resource attributed = attribution.attribute(principal, prepared.resource(), previous.orElse(null));
        var publishedPlan = new ApplyPlan(List.of(new PreparedArtifact(attributed, writer.write(attributed), CanonicalHash.of(attributed))),
                plan.warnings(), plan.preconditions(), plan.workspacePreconditions());
        var definitions = new LinkedHashMap<String, Resource>();
        for (Resource value : planned.resources()) {
            if (plan.workspacePreconditions().containsKey(value.id())) definitions.put(value.id(), value);
        }
        definitions.put(attributed.id(), attributed);
        return new DraftPublicationPlan(publishedPlan,
                new SchemaDerivation.PublishedInputs(definitions, reads.models(), reads.managedSource()));
    }

    /** Preview and publication validate the same captured dependency closure. */
    private PublicationReads capturePublicationReads(Resource resource) {
        var dependencySlice = resource instanceof PipelineResource pipeline
                ? store.draftPublicationInventory(pipeline) : Optional.<ArtifactStore.ReadableInventory>empty();
        var inventory = dependencySlice.orElseGet(store::readableInventory);
        return publicationReads(resource, inventory, dependencySlice.isPresent());
    }

    private PublicationReads publicationReads(
            Resource resource, ArtifactStore.ReadableInventory inventory, boolean includesPrevious) {
        var previous = includesPrevious || inventory.exactLookupIds().contains(resource.id())
                ? inventory.resources().stream().filter(value -> value.id().equals(resource.id())).findFirst()
                : store.get(resource.id());
        return new PublicationReads(inventory, previous.orElse(null), store.managedDefaultSourceId(),
                new LinkedHashMap<>());
    }

    /** Re-derives the published pipeline's schema after the artifact transaction has committed. */
    public List<ValidationDiagnostic> refreshPublishedPipeline(String pipelineId,
            SchemaDerivation.PublishedInputs inputs, long stateGeneration) {
        Objects.requireNonNull(pipelineId, "pipelineId");
        try {
            derivation.derivePublishedDraft(pipelineId, inputs, stateGeneration);
            return List.of();
        } catch (TapstateException failure) {
            return List.of(new ValidationDiagnostic(ControlError.SCHEMA_DERIVATION_INCOMPLETE.code(),
                    Map.of("pipeline", pipelineId, "causeCode", failure.code().code(),
                            "causeParams", failure.args())));
        }
    }

    void publishedNewPipeline(PipelineResource pipeline) {
        pipelineCreated.accept(pipeline);
    }

    public ApplyService onPipelineCreationAttempt(
            java.util.function.BiFunction<AnalyticsRetry, PipelineResource, PipelineDraftService.FirstPublicationAttempt> observer) {
        Objects.requireNonNull(observer);
        pipelineCreation = (context, pipeline) -> observer.apply(context == null ? null : context.retry(), pipeline);
        return this;
    }

    public ApplyService onPipelineCreationContextAttempt(
            java.util.function.BiFunction<AnalyticsContext, PipelineResource, PipelineDraftService.FirstPublicationAttempt> observer) {
        pipelineCreation = Objects.requireNonNull(observer);
        return this;
    }

    public ApplyService onPipelineCreated(Runnable listener) {
        Objects.requireNonNull(listener);
        return onPipelineCreatedWithDefinition(ignored -> listener.run());
    }

    public ApplyService onPipelineCreatedWithDefinition(Consumer<PipelineResource> listener) {
        pipelineCreated = Objects.requireNonNull(listener);
        return this;
    }

    /**
     * Validates the batch (via {@link #plan}), then writes the changed set — created and updated
     * artifacts — into the store as one atomic batch, returning one outcome per artifact in submission
     * order. An artifact whose stored content hash already equals the applied one is a no-op and is left
     * out of the batch. A validation failure throws the first {@link DslException} before any write, and
     * a store write failure rolls the whole batch back, so nothing is stored on an invalid or a failed
     * batch.
     *
     * <p>Apply is an audited write: the changed set passes the audit gate under {@code principal}, one
     * record per changed artifact attributed by its own id and carrying the version its draft declared
     * it was editing, before any of it is stored. A no-op leaves no record because it changes nothing,
     * and an audit-write failure refuses the whole apply ({@code control.audit-blocked}) with the store
     * untouched.
     */
    public ApplyResult apply(String principal, List<ArtifactDraft> drafts) {
        return apply(principal, drafts, false);
    }

    public ApplyResult apply(String principal, List<ArtifactDraft> drafts, boolean resolveStored) {
        return apply(principal, drafts, resolveStored, null);
    }

    public ApplyResult apply(String principal, List<ArtifactDraft> drafts, boolean resolveStored, String analyticsActorId) {
        Objects.requireNonNull(principal, "principal");
        AnalyticsContext analytics = AnalyticsContext.of(null, analyticsActorId);
        AttributedPlan attributed = attributedWithSnapshots(principal, planArtifactBatch(drafts, resolveStored));
        ApplyPlan plan = attributed.plan();
        List<ArtifactOutcome> outcomes = new ArrayList<>();
        List<Resource> toWrite = new ArrayList<>();
        List<AuditContext> audited = new ArrayList<>();
        Map<PipelineResource, PipelineDraftService.FirstPublicationAttempt> creationAttempts = new LinkedHashMap<>();
        Map<String, String> enforced = new LinkedHashMap<>(plan.workspacePreconditions());
        // Read once for the refusal below, and only when there is a reading to judge against.
        ReadableArtifactInventory.Snapshot inventory = live == null
                ? null : ReadableArtifactInventory.scan(store);
        List<Resource> stored = inventory == null ? List.of() : inventory.resources();
        List<String> unreadablePipelineIds = inventory == null
                ? List.of() : inventory.unreadablePipelineIds();
        for (PreparedArtifact prepared : plan.artifacts()) {
            if (prepared.resource() instanceof SourceResource source
                    && (storeMarked(source)
                        || store.get(source.id()).filter(SourceResource.class::isInstance)
                                .map(SourceResource.class::cast).map(ApplyService::storeMarked).orElse(false))) {
                throw new TapstateException(ControlError.MALFORMED_REQUEST,
                        Map.of(REASON, "artifact apply cannot change the state store"), null);
            }
            ArtifactOutcome outcome = outcome(prepared);
            if (outcome.change() != ArtifactOutcome.Change.UNCHANGED) {
                if (live != null && prepared.resource() instanceof SourceResource replacement) {
                    live.refuseBufferingChangeWhileLive(
                            storedSource(stored, replacement.id()), replacement, stored,
                            unreadablePipelineIds);
                }
                if (live != null && prepared.resource() instanceof PipelineResource replacement) {
                    live.refuseBufferingChangeWhileLive(
                            storedPipeline(stored, replacement.id()), replacement);
                }
                toWrite.add(prepared.resource());
                String declared = plan.precondition(prepared.id());
                audited.add(new AuditContext(principal, prepared.id(), declared));
                if (declared != null) {
                    enforced.put(prepared.id(), declared);
                }
            }
            outcomes.add(outcome);
        }
        for (int index = 0; index < outcomes.size(); index++) {
            if (outcomes.get(index).change() == ArtifactOutcome.Change.CREATED
                    && plan.artifacts().get(index).resource() instanceof PipelineResource pipeline) {
                var attempt = pipelineCreation.apply(analytics, pipeline);
                if (attempt != null) creationAttempts.put(pipeline, attempt);
            }
        }
        // The changed set is audited per artifact, then written as one atomic batch: all of it lands or,
        // on a write failure, none does.
        //
        // The explicit or implicit versions are handed to the write rather than only to plan(). plan()'s comparison
        // happens before a whole workspace validation and a schema-store read, so a second author
        // editing the same id inside that window passes the same comparison and both writes land — the
        // first author's edit is gone, and nothing anywhere reports it. Passing them here makes the
        // comparison and the write one store operation, which is the only form of the check that
        // survives a concurrent writer.
        ApplyResult result;
        try {
            result = auditGate.dispatchAll(ControlOperations.ARTIFACT_APPLY, audited, () -> {
                String conflicted;
                if (toWrite.isEmpty()) {
                    return new ApplyResult(outcomes, plan.warnings());
                }
                if (attributed.hasWriteFences()) {
                    List<ArtifactWrite> writes = new ArrayList<>(toWrite.stream().map(attributed::write).toList());
                    writes.set(0, writes.getFirst().guardedBy(enforced));
                    conflicted = store.writeAll(writes).refusedId();
                } else {
                    conflicted = store.saveAll(toWrite, enforced).orElse(null);
                }
                if (conflicted != null) {
                    throw new TapstateException(ArtifactError.VERSION_CONFLICT, Map.of("id", conflicted), null);
                }
                return new ApplyResult(outcomes, plan.warnings());
            });
        } catch (TapstateException refusal) {
            if (confirmsArtifactWriteRefusal(refusal.code())) {
                creationAttempts.forEach((pipeline, attempt) -> attempt.failed(refusal.code(),
                        PipelineDraftService.FirstPublicationAttempt.Phase.ARTIFACT_WRITE, pipeline));
            }
            throw refusal;
        }
        for (int index = 0; index < result.outcomes().size(); index++) {
            if (result.outcomes().get(index).change() == ArtifactOutcome.Change.CREATED
                    && plan.artifacts().get(index).resource() instanceof PipelineResource pipeline) {
                var attempt = creationAttempts.get(pipeline);
                if (attempt == null) pipelineCreated.accept(pipeline);
                else attempt.created(pipeline);
            }
        }
        // Every pipeline in the batch, whether or not this apply wrote it. An unchanged pipeline is
        // precisely the case that needs re-deriving: its content hash covers the pipeline document and
        // nothing else, so a source that moved under it leaves the hash byte-identical and the write
        // skipped. Keying this on the write would leave it silent in the one case it is here for.
        List<ValidationDiagnostic> warnings = new ArrayList<>(result.warnings());
        for (PreparedArtifact prepared : plan.artifacts()) {
            if (prepared.resource() instanceof PipelineResource) {
                try {
                    derivation.derive(prepared.id());
                } catch (TapstateException failure) {
                    // The artifact transaction has committed. A skipped or partial model refresh must
                    // not report that write as refused, or prevent later pipelines from refreshing.
                    warnings.add(new ValidationDiagnostic(ControlError.SCHEMA_DERIVATION_INCOMPLETE.code(),
                            Map.of("pipeline", prepared.id(), "causeCode", failure.code().code(),
                                    "causeParams", failure.args())));
                }
            }
        }
        return new ApplyResult(result.outcomes(), warnings);
    }

    private AttributedPlan attributedWithSnapshots(String principal, ApplyPlan planned) {
        List<PreparedArtifact> attributed = new ArrayList<>();
        Map<String, String> existingHashes = new LinkedHashMap<>();
        Set<String> absentIds = new LinkedHashSet<>();
        for (PreparedArtifact prepared : planned.artifacts()) {
            Resource existing = store.get(prepared.id()).orElse(null);
            Resource resource = attribution.attribute(principal, prepared.resource(), existing);
            Resource effective = resource;
            if (resource instanceof SourceResource source) {
                effective = existing == null ? defaultSourcePreImage(source) : inheritSourcePreImage(source, existing);
            }
            if (attribution.requiresSnapshotFence() || effective != resource) {
                if (existing == null) absentIds.add(prepared.id());
                else existingHashes.put(prepared.id(), storedHash(existing));
            }
            attributed.add(new PreparedArtifact(effective, writer.write(effective), CanonicalHash.of(effective)));
        }
        return new AttributedPlan(new ApplyPlan(
                attributed, planned.warnings(), planned.preconditions(), planned.workspacePreconditions()),
                Map.copyOf(existingHashes), Set.copyOf(absentIds));
    }

    private record AttributedPlan(ApplyPlan plan, Map<String, String> existingHashes, Set<String> absentIds) {
        boolean hasWriteFences() {
            return !existingHashes.isEmpty() || !absentIds.isEmpty();
        }

        ArtifactWrite write(Resource resource) {
            // A default chosen for an absent Source is valid only if it is still absent at commit.
            if (absentIds.contains(resource.id())) return ArtifactWrite.createOnly(resource);
            String existingHash = existingHashes.get(resource.id());
            return existingHash == null ? ArtifactWrite.upsert(resource) : ArtifactWrite.replaceOnly(resource, existingHash);
        }
    }

    private static boolean omitsCdcPreImage(SourceResource source) {
        return source.mode() == SourceMode.CDC && !source.config().containsKey(PRE_IMAGE);
    }

    private static SourceResource inheritSourcePreImage(SourceResource source, Resource existing) {
        return omitsCdcPreImage(source) && existing instanceof SourceResource saved
                && saved.connector().equals(source.connector()) && saved.config().containsKey(PRE_IMAGE)
                ? withPreImage(source, saved.config().get(PRE_IMAGE)) : source;
    }

    private SourceResource defaultSourcePreImage(SourceResource source) {
        return connectionProbe != null && omitsCdcPreImage(source) && !storeMarked(source)
                && connectionSupportsPreImage(source) ? withPreImage(source, true) : source;
    }

    private static SourceResource withPreImage(SourceResource source, Object preImage) {
        var config = new LinkedHashMap<>(source.config());
        config.put(PRE_IMAGE, preImage);
        return new SourceResource(source.id(), source.metadata(), source.connector(), config, source.mode(),
                source.tables(), source.srs(), source.execution(), source.experimental());
    }

    private boolean connectionSupportsPreImage(SourceResource source) {
        try {
            ConnectorDetail connector = connectorDetail.apply(source.connector());
            String spec = connector == null || connector.spec() == null ? null : connector.spec().text();
            if (spec == null || !(JsonReader.parse(spec) instanceof Map<?, ?> root)) return false;
            Map<?, ?> field = ConnectorForm.NODE.itemsIn(root).get(PRE_IMAGE);
            if (field == null || !"boolean".equals(field.get("type"))) return false;
            return connectionProbe.probe(new ConnectionConfig(source.id(), source.connector(), source.config()))
                    .supportsSourcePreImage();
        } catch (TapstateException unavailable) {
            return false;
        }
    }

    private static PipelineResource storedPipeline(List<Resource> stored, String id) {
        return stored.stream()
                .filter(PipelineResource.class::isInstance)
                .map(PipelineResource.class::cast)
                .filter(pipeline -> pipeline.id().equals(id))
                .findFirst()
                .orElse(null);
    }

    private static SourceResource storedSource(List<Resource> stored, String id) {
        return stored.stream()
                .filter(SourceResource.class::isInstance)
                .map(SourceResource.class::cast)
                .filter(source -> source.id().equals(id))
                .findFirst()
                .orElse(null);
    }

    private enum ValidationScope {
        OFFLINE,
        ONLINE_SOURCE
    }

    private Map<String, List<DiscoveredTable>> discoveredTables(List<Resource> resources,
            Map<String, Optional<DiscoveredSourceModel>> observedModels) {
        Map<String, List<DiscoveredTable>> bySource = new LinkedHashMap<>();
        if (resources.stream().noneMatch(PipelineResource.class::isInstance)) {
            return bySource;
        }
        for (Resource resource : resources) {
            if (!(resource instanceof SourceResource source)) {
                continue;
            }
            var observed = observedModels.computeIfAbsent(source.id(), schemas::get);
            observed
                    .filter(discovered -> discovered.connectorId().equals(source.connector()))
                    .ifPresent(discovered -> {
                        List<DiscoveredTable> tables = new ArrayList<>();
                        for (SourceTable table : SourceTableScope.select(source, discovered.model().tables())) {
                            tables.add(toDiscoveredTable(table));
                        }
                        bySource.put(source.id(), tables);
                    });
        }
        return bySource;
    }

    private static DiscoveredTable toDiscoveredTable(SourceTable table) {
        Map<String, TapstateType> columns = new LinkedHashMap<>();
        for (SourceField field : table.fields()) {
            columns.put(field.name(), field.type());
        }
        List<List<String>> uniqueIndexes = new ArrayList<>();
        for (SourceIndex index : table.indexes()) {
            if (index.unique() && !index.fields().isEmpty()) {
                uniqueIndexes.add(index.fields());
            }
        }
        return new DiscoveredTable(
                table.name(), columns, table.primaryKey(), uniqueIndexes,
                table.approximateRowCount());
    }

    private ArtifactOutcome outcome(PreparedArtifact prepared) {
        Optional<Resource> existing = store.get(prepared.id());
        ArtifactOutcome.Change change = existing.isEmpty()
                ? ArtifactOutcome.Change.CREATED
                : storedHash(existing.get()).equals(prepared.contentHash())
                        ? ArtifactOutcome.Change.UNCHANGED
                        : ArtifactOutcome.Change.UPDATED;
        return new ArtifactOutcome(prepared.id(), prepared.kind(), change, prepared.contentHash());
    }

    /** The content hash of a stored artifact, recomputed over its canonical structure. */
    private String storedHash(Resource stored) {
        return CanonicalHash.of(stored);
    }

    private void requireCurrentVersion(ArtifactDraft draft, Resource parsed) {
        String expected = draft.expectedContentHash();
        if (expected == null) {
            return;
        }
        String id = parsed.id();
        Resource stored = store.get(id).orElseThrow(() ->
                new TapstateException(ArtifactError.NOT_FOUND, Map.of("id", id), null));
        if (!storedHash(stored).equals(expected)) {
            throw new TapstateException(ArtifactError.VERSION_CONFLICT, Map.of("id", id), null);
        }
    }

    private DslParser.ParsedResource parseWithDeclaredFields(ArtifactDraft draft) {
        try {
            return parser.parseWithDeclaredFields(draft.content());
        } catch (DslException e) {
            throw draft.source() != null ? e.withSource(draft.source()) : e;
        }
    }
}
