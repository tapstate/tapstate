package io.tapstate.control.core;

import io.tapstate.core.common.TapstateErrorCode;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslError;
import io.tapstate.core.dsl.DslException;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.OnFullLoad;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.ViewBlock;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.CanonicalWriter;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.PipelineDraftMutation;
import io.tapstate.spi.store.PipelineDraftStore;
import io.tapstate.spi.store.PipelineDraftSummary;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/** Application service for durable draft CAS, preview compilation, and atomic publication. */
public final class PipelineDraftService {
    public static final String MAP_MARKER_WHITESPACE_REASON = "softDelete must not start or end with whitespace";
    private static final String REASON = "reason";
    private static final String MARKER_WHITESPACE = "[\\p{Z}\\u0009-\\u000D\\uFEFF]";
    private static final Pattern MARKER_PADDING = Pattern.compile(
            "(?:\\A" + MARKER_WHITESPACE + ")|(?:" + MARKER_WHITESPACE + "\\z)");

    private final PipelineDraftStore store;
    private final PipelineDraftCompiler compiler;
    private final CanonicalWriter writer;
    private final DslParser parser = new DslParser();
    private final Clock clock;
    private final AuditGate auditGate;
    private final ApplyService validation;
    private final ArtifactQueryService artifacts;
    private Function<AnalyticsContext, FirstPublicationAttempt> firstPublication = ignored -> null;

    public interface FirstPublicationAttempt {
        enum Phase { REQUEST_VALIDATION, ARTIFACT_WRITE }

        void created(PipelineResource definition);
        void failed(TapstateErrorCode code, Phase phase, PipelineResource definition);
    }

    public PipelineDraftService onFirstPublicationAttempt(Function<AnalyticsRetry, FirstPublicationAttempt> observer) {
        Objects.requireNonNull(observer);
        firstPublication = context -> observer.apply(context == null ? null : context.retry());
        return this;
    }

    public PipelineDraftService onFirstPublicationContextAttempt(Function<AnalyticsContext, FirstPublicationAttempt> observer) {
        firstPublication = Objects.requireNonNull(observer);
        return this;
    }

    public PipelineDraftService(PipelineDraftStore store) {
        this(store, new PipelineDraftCompiler(), new CanonicalWriter(), Clock.systemUTC(), null, null, null);
    }

    PipelineDraftService(PipelineDraftStore store, PipelineDraftCompiler compiler,
            CanonicalWriter writer, Clock clock) {
        this(store, compiler, writer, clock, null, null, null);
    }

    public PipelineDraftService(PipelineDraftStore store, AuditGate auditGate) {
        this(store, new PipelineDraftCompiler(), new CanonicalWriter(), Clock.systemUTC(), auditGate, null, null);
    }

    public PipelineDraftService(PipelineDraftStore store, AuditGate auditGate, ApplyService validation) {
        this(store, new PipelineDraftCompiler(), new CanonicalWriter(), Clock.systemUTC(), auditGate, validation, null);
    }

    public PipelineDraftService(PipelineDraftStore store, ArtifactQueryService artifacts,
            AuditGate auditGate, ApplyService validation) {
        this(store, new PipelineDraftCompiler(), new CanonicalWriter(), Clock.systemUTC(), auditGate,
                validation, artifacts);
    }

    PipelineDraftService(PipelineDraftStore store, PipelineDraftCompiler compiler,
            CanonicalWriter writer, Clock clock, AuditGate auditGate) {
        this(store, compiler, writer, clock, auditGate, null, null);
    }

    PipelineDraftService(PipelineDraftStore store, PipelineDraftCompiler compiler,
            CanonicalWriter writer, Clock clock, AuditGate auditGate, ApplyService validation) {
        this(store, compiler, writer, clock, auditGate, validation, null);
    }

    private PipelineDraftService(PipelineDraftStore store, PipelineDraftCompiler compiler,
            CanonicalWriter writer, Clock clock, AuditGate auditGate, ApplyService validation,
            ArtifactQueryService artifacts) {
        this.store = Objects.requireNonNull(store, "store");
        this.compiler = Objects.requireNonNull(compiler, "compiler");
        this.writer = Objects.requireNonNull(writer, "writer");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.auditGate = auditGate;
        this.validation = validation;
        this.artifacts = artifacts;
    }

    /** Observes a new Pipeline ID without reserving it or inspecting an occupied definition. */
    public boolean idAvailable(String pipelineId) {
        if (pipelineId == null || pipelineId.isBlank()) {
            throw new TapstateException(ControlError.MALFORMED_REQUEST, Map.of(REASON, "id must be non-blank"), null);
        }
        DslParser.idCharacterRequirement(pipelineId).ifPresent(required -> {
            throw new TapstateException(ControlError.MALFORMED_REQUEST, Map.of(REASON, "id must be " + required), null);
        });
        return !store.idOccupied(pipelineId).orElseGet(() -> {
            // Portable stores can supply their own exact reads instead of the native combined observation.
            if (artifacts == null) throw new IllegalStateException("artifact store is not configured");
            return store.get(pipelineId).isPresent() || artifacts.getResource(pipelineId).isPresent();
        });
    }

    public Optional<PipelineDraft> find(String pipelineId) {
        return store.get(Objects.requireNonNull(pipelineId, "pipelineId"));
    }

    public Optional<PipelineDraftSummary> findSummary(String pipelineId) {
        return store.findSummary(Objects.requireNonNull(pipelineId, "pipelineId"));
    }

    public List<PipelineDraft> list() {
        return store.list();
    }

    public List<PipelineDraft> list(int offset, int limit) {
        return store.list(offset, limit);
    }

    public List<PipelineDraftSummary> listSummaries() {
        return store.listSummaries();
    }

    public List<PipelineDraftSummary> listSummaries(int offset, int limit) {
        return store.listSummaries(offset, limit);
    }

    public PipelineDraftMutation create(PipelineDraft draft) {
        return createOwned(draft).mutation();
    }

    private WriteResult createOwned(PipelineDraft draft) {
        Objects.requireNonNull(draft, "draft");
        Instant now = Instant.now(clock);
        StoredResource existing = artifacts == null ? null
                : artifacts.getResource(draft.pipelineId()).orElse(null);
        if (existing != null && !(existing.resource() instanceof PipelineResource)) {
            return new WriteResult(PipelineDraftMutation.ARTIFACT_CONFLICT, null);
        }
        String baseArtifactHash = existing == null ? null : existing.contentHash();
        if (!Objects.equals(draft.baseArtifactHash(), baseArtifactHash)) {
            return new WriteResult(PipelineDraftMutation.ARTIFACT_CONFLICT, null);
        }
        validateDraftEdit(null, draft);
        validateSourceNodeConfigs(draft);
        PipelineDraft created = new PipelineDraft(draft.pipelineId(), draft.schemaVersion(), 1, draft.mode(),
                draft.name(), draft.description(), draft.graph(), draft.wizard(), baseArtifactHash, null, null,
                now, now, draft.updatedBy(), draft.settings());
        PipelineDraftStore.Created committed = store.createWithDraft(created);
        return new WriteResult(committed.mutation(), committed.draft());
    }

    public PipelineDraftMutation create(String principal, PipelineDraft draft) {
        return createDraft(principal, draft).mutation();
    }

    public WriteResult createDraft(String principal, PipelineDraft draft) {
        return audited(ControlOperations.PIPELINE_DRAFT_CREATE, principal, draft.pipelineId(),
                () -> createOwned(withActor(draft, principal)));
    }

    public PipelineDraftMutation save(String pipelineId, long expectedRevision, PipelineDraft replacement) {
        return saveOwned(pipelineId, expectedRevision, replacement, replacement.updatedBy(), true).mutation();
    }

    public PipelineDraftMutation save(String principal, String pipelineId, long expectedRevision,
            PipelineDraft replacement) {
        return saveDraft(principal, pipelineId, expectedRevision, replacement).mutation();
    }

    public WriteResult saveDraft(String principal, String pipelineId, long expectedRevision,
            PipelineDraft replacement) {
        return saveDraft(principal, pipelineId, expectedRevision, replacement, true);
    }

    public WriteResult saveDraft(String principal, String pipelineId, long expectedRevision,
            PipelineDraft replacement, boolean settingsProvided) {
        return audited(ControlOperations.PIPELINE_DRAFT_REPLACE, principal, pipelineId,
                () -> saveOwned(pipelineId, expectedRevision, replacement, principal, settingsProvided));
    }

    private WriteResult saveOwned(String pipelineId, long expectedRevision,
            PipelineDraft replacement, String principal, boolean settingsProvided) {
        Objects.requireNonNull(pipelineId, "pipelineId");
        Objects.requireNonNull(replacement, "replacement");
        PipelineDraft current = store.get(pipelineId).orElse(null);
        if (current == null) {
            return new WriteResult(PipelineDraftMutation.NOT_FOUND, null);
        }
        if (current.mode() != replacement.mode()) {
            return new WriteResult(PipelineDraftMutation.MODE_CONFLICT, null);
        }
        if (current.revision() != expectedRevision) {
            return new WriteResult(PipelineDraftMutation.REVISION_CONFLICT, null);
        }
        validateDraftEdit(current, replacement);
        validateSourceNodeConfigs(replacement);
        PipelineDraft serverOwned = new PipelineDraft(pipelineId, replacement.schemaVersion(),
                expectedRevision + 1, current.mode(), replacement.name(), replacement.description(),
                replacement.graph(), replacement.wizard(), current.baseArtifactHash(),
                current.publishedDraftRevision(), current.publishedArtifactHash(), current.createdAt(),
                Instant.now(clock), requirePrincipal(principal), editorSettings(current, replacement, settingsProvided));
        PipelineDraftMutation outcome = store.replace(pipelineId, expectedRevision, serverOwned);
        return new WriteResult(outcome, outcome == PipelineDraftMutation.REPLACED ? serverOwned : null);
    }

    private static void validateDraftEdit(PipelineDraft saved, PipelineDraft next) {
        validateNewWizardMarkers(saved == null ? null : saved.wizard(), next.wizard());
        if (next.graph() == null || !hasProcessing(next.graph())) return;
        boolean existing = saved != null && saved.graph() != null && hasProcessing(saved.graph());
        for (var node : next.graph().nodes()) {
            if (!"target".equals(node.type()) || !(node.config().get("rename") instanceof Map<?, ?> rules)
                    || rules.entrySet().stream().allMatch(entry -> emptyRule(entry.getKey(), entry.getValue()))) continue;
            // Keep legacy transformed drafts editable without allowing new rules on them.
            if (existing && saved.graph().nodes().stream().anyMatch(old -> old.id().equals(node.id())
                    && "target".equals(old.type()) && rules.equals(old.config().get("rename")))) continue;
            throw new TapstateException(ControlError.MALFORMED_REQUEST, Map.of(REASON,
                    "Clear table naming rules before adding a transform or view"), null);
        }
    }

    private static boolean emptyRule(Object key, Object value) {
        return key instanceof String name && switch (name) {
            case "map" -> value == null || value instanceof Map<?, ?> map && map.isEmpty();
            case "prefix", "suffix" -> value == null || "".equals(value);
            case "case", "replace" -> value == null;
            case "literalTables" -> value == null || value instanceof List<?> list && list.isEmpty();
            default -> false;
        };
    }

    private static boolean hasProcessing(PipelineDraft.Graph graph) {
        return graph.nodes().stream().anyMatch(node -> !"source".equals(node.type()) && !"target".equals(node.type()));
    }

    private record WizardMarker(String nodeId, String stepId, String column) { }

    private static void validateNewWizardMarkers(PipelineDraft.Wizard previous, PipelineDraft.Wizard replacement) {
        if (replacement == null) return;
        Set<WizardMarker> existing = wizardMarkers(previous);
        for (WizardMarker marker : wizardMarkers(replacement)) {
            if (!existing.contains(marker) && MARKER_PADDING.matcher(marker.column()).find()) {
                throw new TapstateException(ControlError.MALFORMED_REQUEST, Map.of(
                        REASON, MAP_MARKER_WHITESPACE_REASON, "field", "softDelete"), null);
            }
        }
    }

    private static Set<WizardMarker> wizardMarkers(PipelineDraft.Wizard wizard) {
        if (wizard == null) return Set.of();
        Set<WizardMarker> markers = new HashSet<>();
        addWizardMarkers(markers, null, wizard.transforms());
        if (wizard.root() != null) {
            addWizardMarkers(markers, wizard.root().id(), wizard.root().preTransforms());
        }
        wizard.related().forEach(node -> addWizardMarkers(markers, node.id(), node.preTransforms()));
        return markers;
    }

    private static void addWizardMarkers(Set<WizardMarker> markers, String nodeId, List<PipelineDraft.Transform> transforms) {
        for (PipelineDraft.Transform transform : transforms) {
            if (transform.softDelete() != null) {
                markers.add(new WizardMarker(nodeId, transform.id(), transform.softDelete()));
            }
        }
    }

    private void validateSourceNodeConfigs(PipelineDraft draft) {
        if (validation != null) {
            Map<String, String> inputs = new java.util.LinkedHashMap<>();
            Map<String, Map<String, Object>> configs;
            if (draft.graph() != null) {
                draft.graph().nodes().stream().filter(node -> "source".equals(node.type()))
                        .forEach(node -> inputs.put(node.id(), node.sourceId()));
                configs = draft.graph().sourceNodeConfigs();
            } else {
                var wizard = draft.wizard();
                if (wizard.root() != null) inputs.put(wizard.root().id(), wizard.root().sourceId());
                wizard.related().forEach(node -> inputs.put(node.id(), node.sourceId()));
                configs = wizard.sourceNodeConfigs();
            }
            validation.validateDraftSourceNodeConfigs(inputs, configs);
        }
    }

    public PipelineDraftMutation discard(String principal, String pipelineId, long expectedRevision) {
        return audited(ControlOperations.PIPELINE_DRAFT_DELETE, principal, pipelineId,
                () -> store.delete(Objects.requireNonNull(pipelineId, "pipelineId"), expectedRevision));
    }

    /** Explicitly adopts the artifact version the caller has just read after a publish conflict. */
    public PipelineDraftMutation rebase(String principal, String pipelineId, long expectedRevision,
            String expectedArtifactHash) {
        return audited(ControlOperations.PIPELINE_DRAFT_REBASE, principal, pipelineId,
                () -> rebaseOwned(pipelineId, expectedRevision, expectedArtifactHash, principal));
    }

    private PipelineDraftMutation rebaseOwned(String pipelineId, long expectedRevision,
            String expectedArtifactHash, String principal) {
        PipelineDraft current = store.get(Objects.requireNonNull(pipelineId, "pipelineId")).orElse(null);
        if (current == null) {
            return PipelineDraftMutation.NOT_FOUND;
        }
        if (current.revision() != expectedRevision) {
            return PipelineDraftMutation.REVISION_CONFLICT;
        }
        StoredResource artifact = artifacts == null ? null : artifacts.getResource(pipelineId).orElse(null);
        if (artifact != null && !(artifact.resource() instanceof PipelineResource)) {
            return PipelineDraftMutation.ARTIFACT_CONFLICT;
        }
        String actualHash = artifact == null ? null : artifact.contentHash();
        if (!Objects.equals(expectedArtifactHash, actualHash)) {
            return PipelineDraftMutation.ARTIFACT_CONFLICT;
        }
        PipelineDraft rebased = new PipelineDraft(current.pipelineId(), current.schemaVersion(),
                expectedRevision + 1, current.mode(), current.name(), current.description(), current.graph(),
                current.wizard(), actualHash, current.publishedDraftRevision(), current.publishedArtifactHash(),
                current.createdAt(), Instant.now(clock), requirePrincipal(principal), current.settings());
        return store.rebase(pipelineId, expectedRevision, current.baseArtifactHash(), rebased);
    }

    /** Compiles the requested revision without writing an Artifact or publication marker. */
    public PipelineResource preview(String pipelineId, long expectedRevision) {
        PipelineDraft draft = store.get(Objects.requireNonNull(pipelineId, "pipelineId"))
                .orElseThrow(() -> new TapstateException(
                        PipelineDraftError.NOT_FOUND, java.util.Map.of("id", pipelineId), null));
        if (draft.revision() != expectedRevision) {
            throw new TapstateException(
                    PipelineDraftError.REVISION_CONFLICT, java.util.Map.of("id", pipelineId), null);
        }
        PipelineResource candidate = compile(pipelineId, draft, requireMatchingExistingPipeline(draft));
        return validateAndPrepare(pipelineId, candidate);
    }

    public record ConfigurationCheck(Map<String, String> dependencyVersions, List<ConfigurationFinding> findings,
            PipelineDraft.Settings settings) {}

    public record ConfigurationFinding(ValidationDiagnostic diagnostic, String nodeId) {}

    /** Checks the exact saved revision or a transient editor candidate against stored definitions. */
    public ConfigurationCheck checkConfiguration(String pipelineId, long revision, PipelineDraft candidate) {
        return checkConfiguration(pipelineId, revision, candidate, candidate != null && candidate.settings() != null);
    }

    public ConfigurationCheck checkConfiguration(String pipelineId, long revision, PipelineDraft candidate,
            boolean settingsProvided) {
        PipelineDraft draft = modelCandidate(pipelineId, revision, candidate, settingsProvided);
        PipelineResource previous = requireMatchingExistingPipeline(draft);
        PipelineResource definition = compilePreview(draft, previous).validationCopy();
        if (validation == null) {
            throw new TapstateException(PipelineDraftError.INVALID,
                    Map.of("id", pipelineId, REASON, "configuration check unavailable"), null);
        }
        var checked = validation.checkDraftDefinition(definition, previous);
        var findings = checked.findings().stream()
                .map(diagnostic -> authoringFinding(draft, previous, diagnostic)).toList();
        return new ConfigurationCheck(checked.dependencyVersions(), findings, draft.settings());
    }

    private static ConfigurationFinding authoringFinding(PipelineDraft draft, PipelineResource previous,
            ValidationDiagnostic diagnostic) {
        String nodeId = PipelineDraftCompiler.authoringNode(draft, previous, diagnostic);
        if (draft.wizard() != null && nodeId != null && diagnostic.params().containsKey("step")) {
            var params = new java.util.LinkedHashMap<>(diagnostic.params());
            params.put("step", nodeId);
            return new ConfigurationFinding(new ValidationDiagnostic(diagnostic.code(), params), nodeId);
        }
        return new ConfigurationFinding(diagnostic, nodeId);
    }

    /** Reads the saved authoring revision once and applies the same candidate-mode and marker checks as preview. */
    public PipelineDraft modelCandidate(String id, long revision, PipelineDraft candidate) {
        return modelCandidate(id, revision, candidate, candidate != null && candidate.settings() != null);
    }

    public PipelineDraft modelCandidate(String id, long revision, PipelineDraft candidate, boolean settingsProvided) {
        var saved = find(id).orElseThrow(() -> new TapstateException(PipelineDraftError.NOT_FOUND, Map.of("id", id), null));
        if (saved.revision() != revision || candidate != null && candidate.revision() != revision) {
            throw new TapstateException(PipelineDraftError.REVISION_CONFLICT, Map.of("id", id), null);
        }
        return candidate == null ? saved : transientDraft(saved, candidate, settingsProvided);
    }

    private static PipelineDraft transientDraft(PipelineDraft saved, PipelineDraft candidate, boolean settingsProvided) {
        String id = saved.pipelineId();
        if (!id.equals(candidate.pipelineId()) || candidate.mode() != saved.mode()) {
            throw new TapstateException(PipelineDraftError.MODE_CONFLICT, Map.of("id", id), null);
        }
        validateDraftEdit(saved, candidate);
        var settings = editorSettings(saved, candidate, settingsProvided);
        return new PipelineDraft(id, saved.schemaVersion(), saved.revision(), saved.mode(), candidate.name(),
                candidate.description(), candidate.graph(), candidate.wizard(), saved.baseArtifactHash(),
                saved.publishedDraftRevision(), saved.publishedArtifactHash(), saved.createdAt(), saved.updatedAt(),
                saved.updatedBy(), settings);
    }

    private static PipelineDraft.Settings editorSettings(PipelineDraft saved, PipelineDraft candidate,
            boolean settingsProvided) {
        // Explicit null or {} drops saved settings. Normalization still honors a legacy wizard.readMode.
        if (settingsProvided || saved.settings() == null) return candidate.settings();
        var current = saved.settings();
        var legacyMode = candidate.wizard() == null ? null : candidate.wizard().readMode();
        return legacyMode == null ? current
                : new PipelineDraft.Settings(legacyMode, current.startFrom(), current.sourceStartFrom());
    }

    /** Compiles an in-process proposal whose revision metadata is not a client precondition. */
    public PipelineResource previewCandidate(String pipelineId, PipelineDraft candidate) {
        Objects.requireNonNull(candidate, "candidate");
        var saved = find(pipelineId).orElseThrow(() -> new TapstateException(
                PipelineDraftError.NOT_FOUND, Map.of("id", pipelineId), null));
        return previewTransient(transientDraft(saved, candidate, true));
    }

    /** Checks the requested revision before inheriting any saved settings for an editor preview. */
    public PipelineResource previewCandidate(String pipelineId, long revision, PipelineDraft candidate,
            boolean settingsProvided) {
        Objects.requireNonNull(candidate, "candidate");
        return previewTransient(modelCandidate(pipelineId, revision, candidate, settingsProvided));
    }

    private PipelineResource previewTransient(PipelineDraft transientDraft) {
        PipelineResource existing = requireMatchingExistingPipeline(transientDraft);
        var preview = compilePreview(transientDraft, existing);
        var prepared = validateAndPrepare(transientDraft.pipelineId(), preview.validationCopy());
        return preview.partial() == null ? prepared : preview.partial();
    }

    private static final String TABLE = "table";

    private record PreviewDefinition(PipelineResource validationCopy, PipelineResource partial) {}

    private PreviewDefinition compilePreview(PipelineDraft draft, PipelineResource existing) {
        if (draft.mode() != PipelineDraft.Mode.WIZARD || draft.wizard() == null
                || !PipelineDraftCompiler.isIncompleteWizardOutput(draft.wizard().output())) {
            return new PreviewDefinition(compile(draft.pipelineId(), draft, existing), null);
        }
        try {
            var partial = compiler.compileCandidate(draft, existing);
            var validationCopy = withTemporaryValidationView(partial, draft);
            parser.parse(writer.write(validationCopy));
            return new PreviewDefinition(validationCopy, partial);
        } catch (DslException | IllegalArgumentException error) {
            throw new TapstateException(PipelineDraftError.INVALID,
                    Map.of("id", draft.pipelineId(), REASON, error.getMessage() == null
                            ? "candidate cannot be compiled" : error.getMessage()), error);
        }
    }

    private static PipelineResource withTemporaryValidationView(
            PipelineResource candidate, PipelineDraft draft) {
        // A wizard without compiled steps has only the root input. Use its compiled binding.
        String upstream = candidate.transforms() == null || candidate.transforms().isEmpty()
                ? candidate.sources().getFirst().binding() + "." + draft.wizard().root().table()
                : candidate.transforms().getLast().id();
        boolean hasAggregate = candidate.transforms() != null && candidate.transforms().stream()
                .anyMatch(step -> step instanceof Step.Inline inline
                        && inline.body() instanceof TransformBody.Aggregate);
        // The DSL requires a view or serve block. This disposable view exists only on the validation copy;
        // unfinished drafts have not configured a destination policy yet, so aggregate candidates validate with clear.
        String validationViewId = "assistant_validation_" + UUID.randomUUID().toString().replace("-", "");
        ViewBlock view = new ViewBlock.Inline(validationViewId,
                FromRef.literal(upstream), "assistant_validation_key", null,
                null, hasAggregate ? OnFullLoad.CLEAR : null);
        return new PipelineResource(candidate.id(), candidate.metadata(), candidate.sources(),
                candidate.transforms(), view, candidate.serve(), candidate.settings(), candidate.experimental());
    }

    /**
     * Compiles and hands one conditional publication to the store. The store owns the transaction that
     * advances the Artifact and the draft markers; this service never performs a split write.
     */
    public PublishResult publish(String pipelineId, long expectedDraftRevision,
            String expectedArtifactHash, String updatedBy) {
        return publish(pipelineId, expectedDraftRevision, expectedArtifactHash, updatedBy, (AnalyticsContext) null);
    }

    public PublishResult publish(String pipelineId, long expectedDraftRevision,
            String expectedArtifactHash, String updatedBy, AnalyticsRetry retry) {
        return publish(pipelineId, expectedDraftRevision, expectedArtifactHash, updatedBy,
                AnalyticsContext.of(retry, null));
    }

    public PublishResult publish(String pipelineId, long expectedDraftRevision,
            String expectedArtifactHash, String updatedBy, AnalyticsContext context) {
        return audited(ControlOperations.PIPELINE_DRAFT_PUBLISH, updatedBy, pipelineId,
                () -> publishUnchecked(pipelineId, expectedDraftRevision, expectedArtifactHash, false, updatedBy, context));
    }

    /** Publishes a draft only when creating the Pipeline artifact for the first time. */
    public PublishResult publishFirst(String pipelineId, long expectedDraftRevision, String updatedBy) {
        return audited(ControlOperations.PIPELINE_DRAFT_PUBLISH, updatedBy, pipelineId,
                () -> publishUnchecked(pipelineId, expectedDraftRevision, null, true, updatedBy, null));
    }

    private PublishResult publishUnchecked(String pipelineId, long expectedDraftRevision,
            String expectedArtifactHash, boolean firstPublishOnly, String updatedBy, AnalyticsContext context) {
        PipelineDraft draft = store.get(Objects.requireNonNull(pipelineId, "pipelineId"))
                .orElse(null);
        if (draft == null) {
            return new PublishResult(PipelineDraftMutation.NOT_FOUND, null, null);
        }
        boolean creating = draft.baseArtifactHash() == null;
        var attempt = creating ? firstPublication.apply(context) : null;
        if (draft.revision() != expectedDraftRevision) {
            return publicationRefusal(PipelineDraftMutation.REVISION_CONFLICT, attempt,
                    FirstPublicationAttempt.Phase.REQUEST_VALIDATION, null);
        }
        if (artifactMismatch(draft, expectedArtifactHash, firstPublishOnly)) {
            return publicationRefusal(PipelineDraftMutation.ARTIFACT_CONFLICT, attempt,
                    FirstPublicationAttempt.Phase.REQUEST_VALIDATION, null);
        }
        ExistingPipeline existing = resolveExistingPipeline(draft);
        if (existing.conflict()) {
            return publicationRefusal(PipelineDraftMutation.ARTIFACT_CONFLICT, attempt,
                    FirstPublicationAttempt.Phase.REQUEST_VALIDATION, null);
        }
        PreparedPublication prepared = preparePublication(pipelineId, draft, existing.resource(), updatedBy, attempt);
        ApplyPlan plan = prepared.planned() == null ? null : prepared.planned().plan();
        PipelineResource artifact = plan == null ? prepared.candidate()
                : (PipelineResource) plan.artifacts().getFirst().resource();
        String artifactHash = CanonicalHash.of(artifact);
        PipelineDraft.Publication publication = new PipelineDraft.Publication(
                pipelineId, expectedDraftRevision, draft.baseArtifactHash(), artifact, artifactHash,
                Instant.now(clock), updatedBy, plan == null ? java.util.Map.of() : plan.workspacePreconditions());
        PipelineDraftStore.Published written = writePublication(publication, artifact, attempt);
        PipelineDraftMutation outcome = written.mutation();
        if (outcome != PipelineDraftMutation.PUBLISHED) {
            return publicationRefusal(outcome, attempt, FirstPublicationAttempt.Phase.ARTIFACT_WRITE, artifact);
        }
        notifyPublished(creating, artifact, attempt);
        List<ValidationDiagnostic> warnings = prepared.planned() == null ? List.of()
                : validation.refreshPublishedPipeline(pipelineId, prepared.planned().inputs(), written.stateGeneration());
        return new PublishResult(outcome, artifact, artifactHash, warnings);
    }

    private record PreparedPublication(PipelineResource candidate, ApplyService.DraftPublicationPlan planned) { }

    private PreparedPublication preparePublication(String pipelineId, PipelineDraft draft,
            PipelineResource existing, String updatedBy, FirstPublicationAttempt attempt) {
        try {
            PipelineResource candidate = compile(pipelineId, draft, existing);
            if (validation == null && SchemaDerivation.needsMatchFieldProof(candidate, Map.of())) {
                throw new TapstateException(PipelineDraftError.INVALID,
                        Map.of("id", pipelineId, REASON, "target match-field verification unavailable"), null);
            }
            ApplyService.DraftPublicationPlan planned = validation == null ? null
                    : validation.captureDraftPublication(updatedBy, candidate);
            return new PreparedPublication(candidate, planned);
        } catch (TapstateException refusal) {
            if (attempt != null) attempt.failed(refusal.code(), FirstPublicationAttempt.Phase.REQUEST_VALIDATION, null);
            throw refusal;
        }
    }

    private PipelineDraftStore.Published writePublication(PipelineDraft.Publication publication,
            PipelineResource artifact, FirstPublicationAttempt attempt) {
        try {
            return store.publishWithGeneration(publication);
        } catch (TapstateException refusal) {
            if (attempt != null && ApplyService.confirmsArtifactWriteRefusal(refusal.code())) {
                attempt.failed(refusal.code(), FirstPublicationAttempt.Phase.ARTIFACT_WRITE, artifact);
            }
            throw refusal;
        }
    }

    private void notifyPublished(boolean creating, PipelineResource artifact, FirstPublicationAttempt attempt) {
        if (attempt != null) {
            attempt.created(artifact);
        } else if (creating && validation != null) {
            validation.publishedNewPipeline(artifact);
        }
    }

    private static boolean artifactMismatch(PipelineDraft draft, String expectedArtifactHash,
            boolean firstPublishOnly) {
        return (firstPublishOnly && draft.baseArtifactHash() != null)
                || (expectedArtifactHash != null && !Objects.equals(expectedArtifactHash, draft.baseArtifactHash()));
    }

    private static PublishResult publicationRefusal(PipelineDraftMutation outcome, FirstPublicationAttempt attempt,
            FirstPublicationAttempt.Phase phase, PipelineResource definition) {
        if (attempt != null) attempt.failed(refusalError(outcome), phase, definition);
        return new PublishResult(outcome, null, null);
    }

    public static PipelineDraftError refusalError(PipelineDraftMutation outcome) {
        return switch (outcome) {
            case NOT_FOUND -> PipelineDraftError.NOT_FOUND;
            case ALREADY_EXISTS -> PipelineDraftError.ALREADY_EXISTS;
            case REVISION_CONFLICT -> PipelineDraftError.REVISION_CONFLICT;
            case MODE_CONFLICT -> PipelineDraftError.MODE_CONFLICT;
            case ARTIFACT_CONFLICT -> PipelineDraftError.ARTIFACT_CONFLICT;
            default -> throw new IllegalStateException("unexpected draft mutation: " + outcome);
        };
    }

    private PipelineResource compile(String pipelineId, PipelineDraft draft, PipelineResource existing) {
        try {
            PipelineResource candidate = compiler.compile(draft, existing);
            parser.parse(writer.write(candidate));
            return candidate;
        } catch (DslException diagnostic) {
            throw invalidDefinition(pipelineId, diagnostic);
        } catch (TapstateException diagnostic) {
            if (diagnostic.code() != ControlError.MALFORMED_REQUEST) throw diagnostic;
            throw new TapstateException(PipelineDraftError.INVALID,
                    Map.of("id", pipelineId, REASON, diagnostic.args().get(REASON)), diagnostic);
        } catch (IllegalArgumentException error) {
            throw new TapstateException(PipelineDraftError.INVALID,
                    java.util.Map.of("id", pipelineId,
                            REASON, error.getMessage() == null ? "draft cannot be compiled" : error.getMessage()),
                    error);
        }
    }

    private record ExistingPipeline(PipelineResource resource, boolean conflict) {
        private static final ExistingPipeline NONE = new ExistingPipeline(null, false);
        private static final ExistingPipeline CONFLICTED = new ExistingPipeline(null, true);
    }

    private ExistingPipeline resolveExistingPipeline(PipelineDraft draft) {
        if (artifacts == null || draft.baseArtifactHash() == null) {
            return ExistingPipeline.NONE;
        }
        StoredResource stored = artifacts.getResource(draft.pipelineId()).orElse(null);
        if (stored == null || !(stored.resource() instanceof PipelineResource pipeline)
                || !Objects.equals(draft.baseArtifactHash(), stored.contentHash())) {
            return ExistingPipeline.CONFLICTED;
        }
        return new ExistingPipeline(pipeline, false);
    }

    private PipelineResource requireMatchingExistingPipeline(PipelineDraft draft) {
        ExistingPipeline existing = resolveExistingPipeline(draft);
        if (existing.conflict()) {
            throw new TapstateException(PipelineDraftError.ARTIFACT_CONFLICT,
                    java.util.Map.of("id", draft.pipelineId()), null);
        }
        return existing.resource();
    }

    private PipelineResource validateAndPrepare(String pipelineId, PipelineResource candidate) {
        if (validation == null) {
            return candidate;
        }
        try {
            return (PipelineResource) validation.prepareTyped(candidate);
        } catch (TapstateException error) {
            // A failed schema read says nothing about the validity of the submitted draft.
            if (error.code() instanceof IoError) throw error;
            throw invalidDefinition(pipelineId, error);
        }
    }

    static TapstateException invalidDefinition(String pipelineId, TapstateException error) {
        String reason = validationReason(new ValidationDiagnostic(error.code().code(), error.args()));
        return new TapstateException(PipelineDraftError.INVALID, Map.of("id", pipelineId, REASON, reason), error);
    }

    private static final List<String> NEST_REASON_CONTEXT_KEYS = List.of(
            TABLE, "fields", "parentKey", "rootAlias", "candidates", "children",
            "occupiedBy", "parentPath", "alias", "embedPathA", "embedPathB",
            "field", "level", "other");

    static String validationReason(ValidationDiagnostic diagnostic) {
        // Other malformed-request reasons can contain user input. Only copy fixed preparation diagnostics.
        if (ControlError.MALFORMED_REQUEST.code().equals(diagnostic.code())
                && diagnostic.params().get(REASON) instanceof String safe
                && ("source.tables contains an invalid regex".equals(safe)
                    || "target table requires exactly one upstream source table".equals(safe))) {
            return diagnostic.code() + ": " + safe;
        }
        Object detail = diagnostic.params().get("detail");
        if (detail instanceof String message && !message.isBlank()) {
            return diagnostic.code() + ": " + message;
        }
        StringBuilder reason = new StringBuilder(diagnostic.code());
        Object path = diagnostic.params().get("path");
        boolean hasPath = path instanceof String value && !value.isBlank();
        if (hasPath) {
            reason.append(" at ").append(path);
        }
        // Only carry the known rule expectation into the draft error. The value can be a private source name.
        if (DslError.ILLEGAL_VALUE.code().equals(diagnostic.code()) && path instanceof String location
                && location.endsWith(".rename") && "a non-blank target table name".equals(diagnostic.params().get("expected"))) {
            reason.append(" (expected ").append(diagnostic.params().get("expected")).append(')');
        }
        if (DslError.UPSERT_NEEDS_KEY.code().equals(diagnostic.code())) {
            Object source = diagnostic.params().get("source");
            Object table = diagnostic.params().get(TABLE);
            if (source instanceof String sourceId && table instanceof String tableName) {
                reason.append(" (source: ").append(sourceId).append(", table: ").append(tableName).append(')');
            }
        }
        if (diagnostic.code().startsWith("TS049")) {
            appendNestContext(reason, diagnostic, hasPath);
        }
        Object ref = diagnostic.params().get("ref");
        if (ref instanceof String value && !value.isBlank()) {
            reason.append(" (ref: ").append(value).append(')');
        }
        return reason.toString();
    }

    private static void appendNestContext(StringBuilder reason, ValidationDiagnostic diagnostic, boolean hasPath) {
        if (!hasPath) {
            Object embedPath = diagnostic.params().get("embedPath");
            if (embedPath instanceof String value && !value.isBlank()) {
                reason.append(" at ").append(value);
            }
        }
        List<String> parts = new ArrayList<>();
        for (String key : NEST_REASON_CONTEXT_KEYS) {
            Object raw = diagnostic.params().get(key);
            if (raw instanceof String value && !value.isBlank()) {
                parts.add(key + ": " + value);
            }
        }
        if (!parts.isEmpty()) {
            reason.append(" (").append(String.join(", ", parts)).append(')');
        }
    }

    private static PipelineDraft withActor(PipelineDraft draft, String principal) {
        return new PipelineDraft(draft.pipelineId(), draft.schemaVersion(), draft.revision(), draft.mode(),
                draft.name(), draft.description(), draft.graph(), draft.wizard(), draft.baseArtifactHash(),
                draft.publishedDraftRevision(), draft.publishedArtifactHash(), draft.createdAt(),
                draft.updatedAt(), requirePrincipal(principal), draft.settings());
    }

    private static String requirePrincipal(String principal) {
        if (principal == null || principal.isBlank()) {
            throw new IllegalArgumentException("authenticated principal must not be blank");
        }
        return principal;
    }

    private <T> T audited(Operation operation, String principal, String pipelineId,
            java.util.function.Supplier<T> action) {
        if (auditGate == null) {
            return action.get();
        }
        return auditGate.dispatch(operation, new AuditContext(principal, pipelineId), action);
    }

    public record WriteResult(PipelineDraftMutation mutation, PipelineDraft draft) { }

    public record PublishResult(PipelineDraftMutation mutation, PipelineResource artifact, String artifactHash,
            List<ValidationDiagnostic> warnings) {
        public PublishResult {
            warnings = warnings == null ? List.of() : List.copyOf(warnings);
        }

        public PublishResult(PipelineDraftMutation mutation, PipelineResource artifact, String artifactHash) {
            this(mutation, artifact, artifactHash, List.of());
        }

        public boolean published() {
            return mutation == PipelineDraftMutation.PUBLISHED;
        }
    }
}
