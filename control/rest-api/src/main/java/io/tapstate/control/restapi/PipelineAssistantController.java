package io.tapstate.control.restapi;

import static io.tapstate.control.restapi.AssistantSchemaContext.*;

import io.tapstate.control.core.AiProviderService;
import io.tapstate.control.core.AiProviderClient;

import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.ConversationState;
import io.tapstate.control.core.ConversationState.Reference;
import io.tapstate.control.core.PipelineDraftCompiler;
import io.tapstate.control.core.PipelineDraftError;
import io.tapstate.control.core.PipelineDraftService;
import io.tapstate.control.core.SourceProjectionService;
import io.tapstate.control.core.SourceError;
import io.tapstate.control.core.SchemaReport;
import io.tapstate.control.core.SourceSchemaQueryService;
import io.tapstate.control.core.SourceSchemaQueryService.DiscoveryRead;
import io.tapstate.control.core.SourceView;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.TapstateErrorCode;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.canonical.CanonicalWriter;
import io.tapstate.spi.store.PipelineDraft;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.CacheControl;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody;
import jakarta.servlet.http.HttpServletResponse;
import tools.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Semaphore;
import java.util.function.Predicate;

/** Produces transient proposals only; existing draft CAS remains the sole Apply write. */
@RestController
class PipelineAssistantController implements io.tapstate.control.core.ConversationAssistant {
    private static final String ERROR = "error";
    private static final String DATA_STATUS = "data-status";
    private static final String STATE = "state";
    private static final String STATUS = "status";
    private static final String FINISH = "finish";
    private static final String FINISH_REASON = "finishReason";
    private static final String VALID = "valid";
    private static final String VALIDATION = "validation";
    private static final String DIAGNOSTICS = "diagnostics";
    private static final String TRANSFORMS = "transforms";
    private static final String PRE_TRANSFORMS = "preTransforms";
    private static final String FIELDS = "fields";
    private static final String WIZARD = "wizard";
    private static final String CANDIDATE_WIZARD = "candidateWizard";
    private static final String NODE_ID = "nodeId";
    private static final String ERROR_TEXT = "errorText";
    private static final String REASON = "reason";
    private static final String REASON_ID = "reasonId";
    private static final String MESSAGE = "message";
    private static final String SOLUTION = "solution";
    private static final String TABLE = "table";
    private static final String RELATED = "related";
    private static final String UNION = "union";
    private static final int MAX_AUTO_SOURCES = 3;
    private static final int MAX_WORKING_WIZARD_BYTES = 32 * 1024;
    private static final int MAX_LAST_VALIDATION_DIAGNOSTICS = 8;
    private static final String REDACTED_PROBE = "\u0000tapstate-redacted\u0000";
    private static final Semaphore CAPACITY = new Semaphore(4);
    private final ObjectProvider<PipelineDraftService> drafts;
    private final ObjectProvider<SourceProjectionService> sources;
    private final ObjectProvider<SourceSchemaQueryService> schemas;
    private final AiProviderController providers;
    private final ObjectMapper json;
    private final AiProviderClient client;
    private final io.tapstate.messages.MessageCatalog catalog;
    PipelineAssistantController(ObjectProvider<PipelineDraftService> drafts,
            ObjectProvider<SourceProjectionService> sources, ObjectProvider<SourceSchemaQueryService> schemas,
            AiProviderController providers, AiProviderClient client, ObjectMapper json) {
        this(drafts, sources, schemas, providers, client, json, io.tapstate.messages.MessageCatalog.bundled());
    }
    @org.springframework.beans.factory.annotation.Autowired
    PipelineAssistantController(ObjectProvider<PipelineDraftService> drafts,
            ObjectProvider<SourceProjectionService> sources, ObjectProvider<SourceSchemaQueryService> schemas,
            AiProviderController providers, AiProviderClient client, ObjectMapper json,
            io.tapstate.messages.MessageCatalog catalog) {
        this.drafts = drafts; this.sources = sources; this.schemas = schemas; this.providers = providers;
        this.client = client; this.json = json; this.catalog = catalog;
    }
    @Verb("pipeline-draft.assistant")
    @PostMapping(value = "/pipelines/{id}/draft:assistant", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    ResponseEntity<StreamingResponseBody> assistant(@PathVariable("id") String id,
            @RequestBody Map<String, Object> body, HttpServletRequest request, HttpServletResponse response) {
        var workspace = providers.workspace(request);
        String owner = workspace.owner();
        var route = providers.assistantRoute(owner, client);
        workspace.requireActive().run();
        long revision = revision(body.get("revision"));
        PipelineDraft base = current(id, revision);
        List<Map<String, String>> messages = messages(body.get("messages"));
        var locale = ApiExceptionHandler.localeFor(request);
        StreamingResponseBody stream = output -> {
            AssistantStream streamEvents = new AssistantStream(output, response::flushBuffer);
            if (!CAPACITY.tryAcquire()) {
                streamEvents.failure(ApiError.render(ControlError.AI_OVERLOADED, Map.of(), Map.of(), catalog, locale));
                return;
            }
            String textId = UUID.randomUUID().toString();
            Thread worker = Thread.currentThread();
            var heartbeat = java.util.concurrent.Executors.newSingleThreadScheduledExecutor(Thread.ofVirtual().factory());
            heartbeat.scheduleAtFixedRate(() -> {
                try { streamEvents.heartbeat(); }
                catch (UncheckedIOException disconnected) { worker.interrupt(); }
            }, 5, 5, java.util.concurrent.TimeUnit.SECONDS);
            try {
                workspace.requireActive().run();
                streamEvents.event(Map.of("type", "start", "messageId", UUID.randomUUID().toString()));
                streamEvents.status("connecting");
                Map<String, Object> context = context(base, focus(base, body.get("focus")),
                        body.get(WORKING_WIZARD), body.get(LAST_VALIDATION_DIAGNOSTICS),
                        value -> route.client().proposalRequestFits(route.settings(), messages, value));
                streamEvents.event(Map.of("type", "text-start", "id", textId));
                streamEvents.status("streaming");
                Optional<Map<String, Object>> candidate = propose(route, messages, context,
                        workspace.requireActive(), streamEvents, textId);
                workspace.requireActive().run();
                streamEvents.event(Map.of("type", "text-end", "id", textId));
                completeCandidate(base, id, candidate, context, locale, workspace.requireActive(), streamEvents);
            } catch (UncheckedIOException disconnected) {
                // A cancelled request consumes its interrupt before returning the pooled thread.
                if (disconnected.getCause() instanceof java.io.InterruptedIOException) Thread.interrupted();
            } catch (TapstateException failure) {
                streamEvents.failure(ApiError.from(failure, catalog, locale));
            } finally { heartbeat.shutdownNow(); CAPACITY.release(); }
        };
        return ResponseEntity.ok().cacheControl(CacheControl.noStore())
                .header("x-vercel-ai-ui-message-stream", "v1").header("X-Accel-Buffering", "no")
                .contentType(MediaType.TEXT_EVENT_STREAM).body(stream);
    }

    AiProviderController.Route captureRoute(HttpServletRequest request) {
        var workspace = providers.workspace(request);
        workspace.requireActive().run();
        return providers.assistantRoute(workspace.owner(), client);
    }

    Map<String, Object> authorizedContext(PipelineDraft base,
            List<Map<String, Object>> effectiveRequirements, Map<String, Object> necessaryClarification,
            Map<String, Object> workingCandidate) {
        return authorizedContext(base, effectiveRequirements, necessaryClarification, workingCandidate, List.of());
    }

    @Override public List<Reference> selectedInputs(Map<String,Object> candidate, List<Reference> selections) {
        var tables = wireSelectedTables(AssistantWizardJson.wire(candidate, Map.of()));
        return selections.stream().filter(ref -> tables.getOrDefault(ref.sourceId(), Set.of()).contains(ref.table())).toList();
    }

    @Override public void checkReferences(PipelineDraft base, List<Reference> refs,
            Map<String, SourceSchemaQueryService.DiscoveryBinding> discovery) {
        if (refs.isEmpty()) return;
        requireTableBudget(selectedInputScope(base, refs));
        var ids = refs.stream().map(Reference::sourceId).collect(java.util.stream.Collectors.toSet());
        var remaining = new LinkedHashMap<String, Set<String>>();
        for (var ref : refs)
            remaining.computeIfAbsent(ref.sourceId(), ignored -> new LinkedHashSet<>()).add(ref.table());
        var read = discovery.isEmpty() ? SchemaRead.CURRENT : new SchemaRead(true, new DiscoveryRead(discovery));
        for (var source : discoverSchemas(ids, read)) {
            var names = remaining.get(source.sourceId());
            for (var table : source.schema().tables()) names.remove(table.name());
        }
        if (remaining.values().stream().anyMatch(names -> !names.isEmpty())) throw ConversationState.missing();
    }

    Map<String, Object> authorizedContext(PipelineDraft base,
            List<Map<String, Object>> effectiveRequirements, Map<String, Object> necessaryClarification,
            Map<String, Object> workingCandidate, List<Reference> refs) {
        return authorizedContext(base, effectiveRequirements, necessaryClarification, workingCandidate, refs, new DiscoveryRead(Map.of()));
    }

    @Override public Map<String,Object> workingProjection(PipelineDraft base, Map<String,Object> candidate,
            Map<String,Object> context) {
        // The pending Wizard was already validated. Rebuild only its evidence, without
        // treating a newly referenced, same-named table as a change to its selections.
        var current = readCandidate(base, AssistantWizardJson.wire(candidate, wizard(base)));
        return Map.of(CANDIDATE_WIZARD, candidate,
                "outputFields", AssistantModelEvidence.outputFields(null, current.wizard(), context));
    }

    private PipelineDraft readCandidate(PipelineDraft base, Map<String,Object> wire) {
        var input = new LinkedHashMap<>(PipelineDraftJson.write(json, base));
        input.put(WIZARD, wire);
        return PipelineDraftJson.read(json, input, base.pipelineId(), base.revision(), base.updatedBy());
    }

    @Override public Map<String,Object> inputEvidence(Map<String,Object> validated, Map<String,Object> context) {
        var selected = wireSelectedTables(AssistantWizardJson.wire(
                AssistantWizardJson.object(validated.get(CANDIDATE_WIZARD)), Map.of()));
        var evidence = new java.util.TreeMap<String,Object>();
        for (var item : AssistantWizardJson.list(context.get(SOURCES))) {
            var source = AssistantWizardJson.object(item);
            String id = AssistantWizardJson.text(source.get(SOURCE_ID));
            var used = selected.getOrDefault(id, Set.of());
            var tables = new java.util.TreeMap<String,Object>();
            for (var row : AssistantWizardJson.list(source.get(TABLES))) {
                var table = AssistantWizardJson.object(row);
                String name = AssistantWizardJson.text(table.get("name"));
                if (used.contains(name)) tables.put(name, table);
            }
            if (!tables.isEmpty()) evidence.put(id, tables);
        }
        return evidence;
    }

    @Override public Map<String, Object> reviewContext(PipelineDraft base, Map<String, Object> candidate,
            ConversationState.Proposal original) {
        return authorizedContext(base, List.of(), Map.of(), candidate, original.selections(), new DiscoveryRead(original.discovery()));
    }

    @Override public Map<String, Object> authorizedContext(PipelineDraft base,
            List<Map<String, Object>> effectiveRequirements, Map<String, Object> necessaryClarification,
            Map<String, Object> workingCandidate, List<Reference> refs, DiscoveryRead discovery) {
        if (AssistantWizardSafety.sensitive(wizard(base))) throw ConversationState.invalid();
        var inventory = new LinkedHashSet<>(io.tapstate.control.core.ConversationClarification.inventory(necessaryClarification, refs));
        // Only the authorized server-side proposal may extend discovery. Its tables are
        // evidence for validation, not new user selections resolving ambiguous names.
        if (!workingCandidate.isEmpty()) {
            var working = AssistantWizardJson.wire(workingCandidate, wizard(base));
            wireSelectedTables(working).forEach((source, tables) ->
                    tables.forEach(table -> inventory.add(new Reference(source, table))));
        }
        Map<String, Object> result = new LinkedHashMap<>(context(base, Map.of(),
                workingCandidate.isEmpty() ? null : workingCandidate, null, ignored -> true, new SchemaRead(true, discovery), List.copyOf(inventory)));
        if (!refs.isEmpty()) {
            result.put("references", refs.stream().map(r -> Map.of(SOURCE_ID, r.sourceId(), TABLE, r.table())).toList());
        }
        // These values are loaded and authorized by the conversation service, never from a browser.
        if (!effectiveRequirements.isEmpty()) result.put("effectiveRequirements", List.copyOf(effectiveRequirements));
        if (!necessaryClarification.isEmpty()) result.put("necessaryClarification", Map.copyOf(necessaryClarification));
        if (result.containsKey(WORKING_WIZARD) && Objects.equals(
                AssistantWizardJson.workingView(wizard(base)), result.get(WORKING_WIZARD))) result.remove(WORKING_WIZARD);
        return Map.copyOf(result);
    }

    @Override public Set<String> dependencies(PipelineDraft base, Map<String, Object> context) {
        // Discovery may omit an input that is still present in the saved Wizard sent to the model.
        Set<String> ids = new LinkedHashSet<>(selectedInputScope(base).sourceIds());
        ids.addAll(sourceTables(context).keySet());
        // A selection request exposes only its reason and origin, not the optional discovery catalog.
        if (!Boolean.TRUE.equals(context.get(SCOPE_SELECTION_REQUIRED))) {
            for (var entry : AssistantWizardJson.list(context.get(AVAILABLE_SOURCES))) {
                String id = AssistantWizardJson.text(AssistantWizardJson.object(entry).get(SOURCE_ID));
                if (!id.isBlank()) ids.add(id);
            }
        }
        Map<String, Object> currentWizard = AssistantWizardJson.object(context.get("currentWizard"));
        String target = AssistantWizardJson.text(currentWizard.get("destinationSourceId"));
        if (!target.isBlank()) ids.add(target);
        var tables = new LinkedHashMap<String, Set<String>>();
        selectedInputScope(base).tables().forEach((id, names) -> tables.put(id, new LinkedHashSet<>(names)));
        sourceTables(context).forEach((id, names) -> tables.computeIfAbsent(id, ignored -> new LinkedHashSet<>()).addAll(names));
        if (context.containsKey(WORKING_WIZARD)) {
            var working = AssistantWizardJson.wire(AssistantWizardJson.object(context.get(WORKING_WIZARD)), wizard(base));
            wireSelectedTables(working).forEach((id, names) -> tables.computeIfAbsent(id, ignored -> new LinkedHashSet<>()).addAll(names));
        }
        return io.tapstate.control.core.ConversationDependencies.capture(ids, tables);
    }

    @Override public io.tapstate.control.core.ConversationDependencies.Snapshot sourceSnapshot() {
        SourceProjectionService projection = sources.getIfAvailable();
        return projection == null ? io.tapstate.control.core.ConversationDependencies.visibility(Map.of())
                : projection.conversationVisibility();
    }

    @Override public Map<String, Object> validateAuthorized(PipelineDraft base, Map<String, Object> candidate,
            Map<String, Object> authorizedContext, Locale locale) {
        Map<String, Object> validated = validate(base, base.pipelineId(), base.revision(), candidate, authorizedContext, locale);
        if (!Boolean.TRUE.equals(validated.get(VALID))) return validated;
        var original = wizard(base);
        var wire = AssistantWizardJson.wire(AssistantWizardJson.object(validated.get(CANDIDATE_WIZARD)), original);
        if (AssistantWizardSafety.sensitive(original) || AssistantWizardSafety.sensitive(wire)) {
            return invalid(List.of(diagnosticEntry(ControlError.AI_INVALID_PROPOSAL, Map.of(), null, null,
                    base.pipelineId(), locale)));
        }
        var normalized = readCandidate(base, wire);
        var clarification = AssistantModelEvidence.ambiguity(selectedInputScope(normalized).tables(),
                selectedInputScope(base).tables(), authorizedContext);
        if (!clarification.isEmpty()) return Map.of(VALID, false, "clarification", clarification);
        var settings = normalized.effectiveSettings();
        if (!AssistantModelEvidence.supports(normalized.wizard(), authorizedContext, base.wizard(),
                settings == null ? null : settings.readMode())) {
            return invalid(List.of(diagnosticEntry(ControlError.AI_INVALID_PROPOSAL, Map.of(), null, null,
                    base.pipelineId(), locale)));
        }
        String output = PipelineDraftCompiler.wizardModelTarget(normalized.wizard());
        var result = new LinkedHashMap<>(validated);
        if (output != null) result.put("modelQuery", Map.of("revision", base.revision(), "nodeIds", List.of(output)));
        // Display the change from the last pending model. The review and write still use the persisted draft.
        var comparison = base.wizard();
        boolean fromProposal = authorizedContext.containsKey(WORKING_WIZARD);
        result.put("comparisonBase", fromProposal ? "proposal" : "draft");
        if (fromProposal) {
            var prior = AssistantWizardJson.object(authorizedContext.get(WORKING_WIZARD));
            comparison = readCandidate(base, AssistantWizardJson.wire(prior, original)).wizard();
        }
        var fields = AssistantModelEvidence.outputFields(comparison, normalized.wizard(), authorizedContext);
        if (!fields.isEmpty()) result.put("outputFields", fields);
        return Map.copyOf(result);
    }

    static Map<String,Object> progress(String stage, String state) {
        return io.tapstate.control.core.ConversationAssistant.progress(stage, state);
    }

    @Override
    public Map<String,Object> localizedFailure(String code, Map<String,Object> params, Locale locale) {
        var rendered = catalog.renderAvailable(code, params, locale);
        if (rendered.isEmpty()) return Map.of();
        var text = rendered.orElseThrow();
        return text.solution() == null ? Map.of("message", text.message())
                : Map.of("message", text.message(), "solution", text.solution());
    }

    void generateTurn(PipelineDraft base, AiProviderController.Route route,
            List<List<Map<String, String>>> authorizedHistoryGroups, String latestInput,
            Map<String, Object> context, Locale locale, Runnable guard,
            java.util.function.Consumer<Map<String, Object>> events) {
        guard.run();
        if (latestInput == null || latestInput.isBlank() || latestInput.length() > 24000) {
            throw malformed("text must contain 1 to 24000 UTF-16 code units");
        }
        String textId = UUID.randomUUID().toString();
        events.accept(progress("design", "started"));
        events.accept(Map.of("type", "text-start", "id", textId));
        Optional<Map<String, Object>> candidate;
        try (var text = GuardedAssistantText.conversation(guard,
                delta -> events.accept(Map.of("type", "text-delta", "id", textId, "delta", delta)))) {
            try {
                AiProviderClient.Output visible = text::accept;
                candidate = route.client().proposeBudgeted(route.settings(), authorizedHistoryGroups, latestInput, context, visible);
            } catch (RuntimeException failed) {
                text.throwIfFailed();
                throw failed;
            }
            text.finish();
        }
        guard.run();
        events.accept(Map.of("type", "text-end", "id", textId));
        if (candidate.isPresent()) {
            events.accept(progress("design", "completed"));
            events.accept(progress("validation", "started"));
            var validated = validateAuthorized(base, candidate.orElseThrow(), context, locale);
            guard.run();
            if (Boolean.TRUE.equals(validated.get(VALID))) {
                events.accept(progress("validation", "completed"));
                var proposal = new LinkedHashMap<>(validated);
                proposal.put("baseRevision", base.revision());
                events.accept(Map.of("type", "data-proposal", "data", proposal));
            } else if (validated.containsKey("clarification")) {
                events.accept(Map.of("type", DATA_STATUS, "data", validated.get("clarification")));
            } else {
                var feedback = new LinkedHashMap<String, Object>();
                feedback.put(STATE, "needs-input");
                feedback.put(STATUS, "needs-input");
                feedback.put(DIAGNOSTICS, diagnostics(validated));
                var prior = AssistantWizardJson.object(context.get("necessaryClarification"));
                if (prior.containsKey("originTurnId")) feedback.put("originTurnId", prior.get("originTurnId"));
                io.tapstate.control.core.ConversationClarification.retainInputs(feedback, prior, context.get("references"));
                events.accept(Map.of("type", DATA_STATUS, "data", feedback));
            }
        }
        guard.run();
        events.accept(Map.of("type", FINISH, FINISH_REASON, "stop"));
    }

    private Optional<Map<String, Object>> propose(AiProviderController.Route route, List<Map<String, String>> messages,
            Map<String, Object> context, Runnable guard, AssistantStream events, String textId) {
        try (var text = new GuardedAssistantText(guard, delta ->
                events.event(Map.of("type", "text-delta", "id", textId, "delta", delta)),
                part -> reasoning(events, part))) {
            Optional<Map<String, Object>> candidate = invokeProvider(route, messages, context, text);
            text.finish();
            return candidate;
        }
    }

    private static void reasoning(AssistantStream events, AiProviderClient.Reasoning part) {
        String type = "reasoning-" + part.phase().name().toLowerCase(java.util.Locale.ROOT);
        if (part.phase() == AiProviderClient.Reasoning.Phase.DELTA) {
            events.event(Map.of("type", type, "id", part.id(), "delta", part.text()));
        } else events.event(Map.of("type", type, "id", part.id()));
    }

    private Optional<Map<String, Object>> invokeProvider(AiProviderController.Route route, List<Map<String, String>> messages,
            Map<String, Object> context, GuardedAssistantText text) {
        try { return route.client().propose(route.settings(), messages, context, text); }
        catch (RuntimeException failed) { text.throwIfFailed(); throw failed; }
    }

    private void completeCandidate(PipelineDraft base, String id,
            Optional<Map<String, Object>> candidate, Map<String, Object> context, Locale locale, Runnable guard,
            AssistantStream events) {
        if (candidate.isEmpty()) {
            events.status("complete");
        } else {
            events.status("validating");
            Map<String, Object> validated = validate(base, id, base.revision(), candidate.orElseThrow(), context, locale);
            guard.run();
            if (!Boolean.TRUE.equals(validated.get(VALID))) {
                List<Map<String, Object>> diagnostics = diagnostics(validated);
                String code = diagnostics.isEmpty()
                        ? ControlError.AI_INVALID_PROPOSAL.code()
                        : AssistantWizardJson.text(diagnostics.getFirst().get("code"));
                events.needsInput(code, diagnostics);
                return;
            }
            Map<String, Object> proposal = new LinkedHashMap<>(validated);
            proposal.put("baseRevision", base.revision());
            guard.run();
            events.event(Map.of("type", "data-proposal", "data", proposal));
            events.status("ready");
        }
        events.event(Map.of("type", FINISH, FINISH_REASON, "stop"));
        events.done();
    }
    @Verb("pipeline-draft.assistant-validate")
    @PostMapping("/pipelines/{id}/draft:assistant-validate")
    ResponseEntity<Map<String, Object>> validate(@PathVariable("id") String id,
            @RequestBody Map<String, Object> body, HttpServletRequest request) {
        var workspace = providers.workspace(request);
        Object raw = body.get(CANDIDATE_WIZARD);
        if (!(raw instanceof Map<?, ?>)) throw malformed("candidateWizard must be an object");
        var result = validate(id, revision(body.get("revision")), AssistantWizardJson.object(raw),
                ApiExceptionHandler.localeFor(request));
        workspace.requireActive().run();
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(result);
    }
    Map<String, Object> validate(String id, long revision, Map<String, Object> view) {
        return validate(id, revision, view, Locale.ENGLISH);
    }
    Map<String, Object> validate(String id, long revision, Map<String, Object> view, Locale locale) {
        PipelineDraft base = current(id, revision);
        return validate(base, id, revision, view, null, locale);
    }
    private Map<String, Object> validate(PipelineDraft base, String id, long revision,
            Map<String, Object> view, Map<String, Object> scopeContext, Locale locale) {
        try {
            if (!view.keySet().containsAll(Set.of("root", "relations", TRANSFORMS, "destinationTable", "destinationSourceId", "destinationWriteMode"))) {
                throw new IllegalArgumentException("candidateWizard is incomplete");
            }
            AssistantWizardJson.validateViewShape(view);
            Map<String, Object> before = wizard(base);
            Map<String, Object> wire = AssistantWizardJson.wire(view, before);
            enforceScope(base, wire, scopeContext == null ? context(base) : scopeContext);
            Map<String, Object> input = new LinkedHashMap<>(PipelineDraftJson.write(json, base));
            input.put(WIZARD, wire);
            PipelineDraft candidate = PipelineDraftJson.read(json, input, id, revision, base.updatedBy());
            String afterDsl = new CanonicalWriter().write(service().previewCandidate(id, candidate));
            String beforeDsl = previewBefore(id, revision);
            List<Map<String, Object>> changes = new ArrayList<>();
            diff(WIZARD, before, wizard(candidate), changes);
            current(id, revision);
            Map<String, Object> candidateView = AssistantWizardJson.candidateView(wizard(candidate));
            if (JsonWriter.write(candidateView).getBytes(StandardCharsets.UTF_8).length > MAX_WORKING_WIZARD_BYTES) {
                return invalid(List.of(diagnosticEntry(ControlError.AI_INVALID_PROPOSAL, Map.of(), null, null, id, locale)));
            }
            return Map.of(VALID, true, CANDIDATE_WIZARD, candidateView,
                    VALIDATION, Map.of(VALID, true, DIAGNOSTICS, List.of()),
                    "diff", Map.of("before", beforeDsl, "after", afterDsl, "changes", changes));
        } catch (AssistantWizardJson.InvalidField invalid) {
            return invalid(List.of(
                    diagnosticEntry(ControlError.AI_INVALID_PROPOSAL, Map.of(), null, null, id, locale),
                    diagnosticEntry(ControlError.MALFORMED_REQUEST, Map.of(REASON, invalid.safeReason()),
                            invalid.path(), invalid.reasonId(), id, locale)));
        } catch (IllegalArgumentException malformed) {
            return invalid(List.of(diagnosticEntry(ControlError.AI_INVALID_PROPOSAL, Map.of(), null, null, id, locale)));
        } catch (TapstateException invalid) {
            return tapstateDiagnostic(invalid, id, locale);
        }
    }

    private Map<String, Object> tapstateDiagnostic(TapstateException invalid, String id, Locale locale) {
        if (invalid.code() == PipelineDraftError.REVISION_CONFLICT || invalid.code() == PipelineDraftError.NOT_FOUND) {
            throw invalid;
        }
        TapstateException diagnostic = nestedDiagnostic(invalid);
        Map<String, Object> params = new LinkedHashMap<>(safeDiagnosticParams(diagnostic.args()));
        String path = params.get("path") instanceof String text ? text : null;
        String reasonId = null;
        if (diagnostic.code() == PipelineDraftError.INVALID) {
            PipelineDraftCompiler.WizardFailure wizardFailure = findWizardFailure(invalid);
            if (wizardFailure != null) {
                params.put(REASON, wizardFailure.safeReason());
                if (!wizardFailure.path().isBlank()) path = wizardFailure.path();
                reasonId = wizardFailure.reasonId();
            }
        }
        return invalid(List.of(diagnosticEntry(diagnostic.code(), Map.copyOf(params), path, reasonId, id, locale)));
    }
    private String previewBefore(String id, long revision) {
        try {
            return new CanonicalWriter().write(service().preview(id, revision));
        } catch (TapstateException incompleteBase) {
            return "";
        }
    }
    static Map<String, Object> focus(PipelineDraft base, Object raw) {
        if (!(raw instanceof Map<?, ?> input)) return Map.of();
        String kind = AssistantWizardJson.text(input.get("kind"));
        if (!Set.of("root", "relation", TRANSFORMS).contains(kind)) return Map.of();
        String node = AssistantWizardJson.text(input.get(NODE_ID));
        if (node.length() > 200) return Map.of();
        if (kind.equals("root") && node.equals("root")) return Map.of("kind", kind, NODE_ID, node);
        if (kind.equals(TRANSFORMS) && node.equals("doc_process")) return Map.of("kind", kind, NODE_ID, node);
        if (kind.equals("relation") && base.wizard().related().stream().anyMatch(related -> related.id().equals(node))) {
            return Map.of("kind", kind, NODE_ID, node);
        }
        return Map.of("kind", kind);
    }
    private record SchemaRead(boolean persistent, DiscoveryRead discovery) {
        static final SchemaRead LEGACY = new SchemaRead(false, null);
        static final SchemaRead CURRENT = new SchemaRead(true, null);

        Optional<SchemaReport> find(SourceSchemaQueryService service, String id) {
            return persistent ? service.findForCurrentConfiguration(id, discovery) : service.find(id);
        }
    }

    private Map<String, Object> context(PipelineDraft base) {
        return context(base, Map.of(), null, null, ignored -> true);
    }

    private Map<String, Object> context(PipelineDraft base, Map<String, Object> focus,
            Object rawWorkingWizard, Object rawLastValidationDiagnostics,
            Predicate<Map<String, Object>> fitsRequest) {
        return context(base, focus, rawWorkingWizard, rawLastValidationDiagnostics, fitsRequest, SchemaRead.LEGACY, List.of());
    }

    private Map<String, Object> context(PipelineDraft base, Map<String, Object> focus,
            Object rawWorkingWizard, Object rawLastValidationDiagnostics,
            Predicate<Map<String, Object>> fitsRequest, SchemaRead read, List<Reference> refs) {
        boolean persistent = read.persistent();
        var currentWizard = AssistantWizardJson.view(wizard(base));
        var diagnostics = sanitizeLastValidationDiagnostics(rawLastValidationDiagnostics);
        SelectedInputScope selection = selectedInputScope(base, refs);
        boolean pending = !selection.rootTableSelected() && refs.isEmpty();
        var context = new AssistantSchemaContext(currentWizard, pending, diagnostics, focus, fitsRequest);
        Set<String> sourceIds = inputSources(selection);
        if (selection.sourceIds().isEmpty() && sourceIds.size() > MAX_AUTO_SOURCES)
            return context.chooseSources(sourceIds);
        if (persistent) requireTableBudget(selection);
        List<SourceSchemaInventory> discovered = discoverSchemas(sourceIds, read);
        long tableCount = discovered.stream().mapToLong(source -> source.schema().tables().size()).sum();
        if (countSelectedTables(selection.tables()) > MAX_AUTO_TABLES || (pending && tableCount > MAX_AUTO_TABLES))
            return context.chooseTables(discovered);
        boolean selectedOnly = !refs.isEmpty() || tableCount > MAX_AUTO_TABLES;
        var scope = Map.<String, Object>of(SOURCES, sourceInventory(discovered, Map.of(), false), PROPOSAL_ENABLED, true);
        // A server-held Wizard can outlive a table. Report stale discovery before validating
        // the input, where an unknown table in a client-supplied Wizard is a malformed request.
        if (persistent && !refs.isEmpty()) {
            var allowed = sourceTables(scope);
            for (var ref : refs) {
                if (!allowed.getOrDefault(ref.sourceId(), Set.of()).contains(ref.table())) throw ConversationState.changed();
            }
        }
        ValidatedWorkingWizard workingWizard = discovered.isEmpty()
                ? ValidatedWorkingWizard.EMPTY : validateWorkingWizard(base, rawWorkingWizard, scope);
        Map<String, Set<String>> activeTables = mergeSelectedTables(selection.tables(), workingWizard.tables());
        if (selectedOnly && countSelectedTables(activeTables) > MAX_AUTO_TABLES) {
            activeTables = selection.tables();
            workingWizard = ValidatedWorkingWizard.EMPTY;
        }
        return context.withSchema(discovered, activeTables, selectedOnly, workingWizard.view(), persistent);
    }

    private record ValidatedWorkingWizard(Map<String, Object> view, Map<String, Set<String>> tables) {
        private static final ValidatedWorkingWizard EMPTY = new ValidatedWorkingWizard(Map.of(), Map.of());
    }

    private ValidatedWorkingWizard validateWorkingWizard(PipelineDraft base, Object raw,
            Map<String, Object> scopeContext) {
        if (raw == null) return ValidatedWorkingWizard.EMPTY;
        if (!(raw instanceof Map<?, ?>)) throw malformed("workingWizard must be an object");
        Map<String, Object> candidate = AssistantWizardJson.object(raw);
        if (JsonWriter.write(candidate).getBytes(StandardCharsets.UTF_8).length > MAX_WORKING_WIZARD_BYTES) {
            throw malformed("workingWizard exceeds the maximum size");
        }
        if (!candidate.keySet().containsAll(Set.of("root", "relations", TRANSFORMS,
                "destinationTable", "destinationSourceId", "destinationWriteMode"))) {
            throw malformed("workingWizard is incomplete");
        }
        try {
            AssistantWizardJson.validateViewShape(candidate);
            Map<String, Object> wire = AssistantWizardJson.wire(candidate, wizard(base));
            enforceScope(base, wire, scopeContext);
            return new ValidatedWorkingWizard(AssistantWizardJson.workingView(wire), wireSelectedTables(wire));
        } catch (AssistantWizardJson.InvalidField invalid) {
            throw malformed("workingWizard: " + invalid.safeReason());
        } catch (IllegalArgumentException invalid) {
            throw malformed("workingWizard has an invalid shape");
        } catch (TapstateException invalid) {
            if (invalid.code() == ControlError.MALFORMED_REQUEST
                    && invalid.args().get(REASON) instanceof String reason) {
                throw malformed(reason.replace("candidate ", "workingWizard "));
            }
            throw malformed("workingWizard references invalid or out-of-scope inputs");
        }
    }

    private static Map<String, Set<String>> mergeSelectedTables(Map<String, Set<String>> primary,
            Map<String, Set<String>> additional) {
        if (additional.isEmpty()) return primary;
        Map<String, Set<String>> merged = new LinkedHashMap<>();
        primary.forEach((sourceId, tables) -> merged.put(sourceId, new LinkedHashSet<>(tables)));
        additional.forEach((sourceId, tables) ->
                merged.computeIfAbsent(sourceId, ignored -> new LinkedHashSet<>()).addAll(tables));
        return merged;
    }

    private static Map<String, Set<String>> wireSelectedTables(Map<String, Object> wire) {
        Set<String> sourceIds = new LinkedHashSet<>();
        Map<String, Set<String>> tables = new LinkedHashMap<>();
        Map<String, Object> root = AssistantWizardJson.object(wire.get("root"));
        addSelectedInput(AssistantWizardJson.text(root.get(SOURCE_ID)),
                AssistantWizardJson.text(root.get(TABLE)), sourceIds, tables);
        addWireUnionTables(root.get(PRE_TRANSFORMS), sourceIds, tables);
        for (Object rawRelation : AssistantWizardJson.list(wire.get(RELATED))) {
            Map<String, Object> relation = AssistantWizardJson.object(rawRelation);
            addSelectedInput(AssistantWizardJson.text(relation.get(SOURCE_ID)),
                    AssistantWizardJson.text(relation.get(TABLE)), sourceIds, tables);
            addWireUnionTables(relation.get(PRE_TRANSFORMS), sourceIds, tables);
        }
        addWireUnionTables(wire.get(TRANSFORMS), sourceIds, tables);
        return tables;
    }

    private static void addWireUnionTables(Object rawTransforms, Set<String> sourceIds,
            Map<String, Set<String>> tables) {
        for (Object rawTransform : AssistantWizardJson.list(rawTransforms)) {
            Map<String, Object> transform = AssistantWizardJson.object(rawTransform);
            if (!UNION.equals(transform.get("type"))) continue;
            Object rawInputs = AssistantWizardJson.object(transform.get(FIELDS)).get("from");
            if (rawInputs instanceof List<?> inputs) {
                for (Object rawInput : inputs) addQualifiedTableRef(rawInput, sourceIds, tables);
            }
        }
    }

    private static List<Map<String, Object>> sanitizeLastValidationDiagnostics(Object raw) {
        if (raw == null) return List.of();
        if (!(raw instanceof List<?> items) || items.size() > MAX_LAST_VALIDATION_DIAGNOSTICS) {
            throw malformed("lastValidationDiagnostics must be a list of at most " + MAX_LAST_VALIDATION_DIAGNOSTICS + " entries");
        }
        List<Map<String, Object>> sanitized = new ArrayList<>();
        for (Object item : items) {
            sanitized.add(sanitizeDiagnosticEntry(item));
        }
        return List.copyOf(sanitized);
    }

    private static Map<String, Object> sanitizeDiagnosticEntry(Object item) {
        if (!(item instanceof Map<?, ?>)) throw malformed("lastValidationDiagnostics must contain objects");
        Map<String, Object> entry = AssistantWizardJson.object(item);
        String code = safeDiagnosticText(entry.get("code"), 64);
        if (code == null || !code.matches("[A-Za-z0-9._-]{1,64}")) {
            throw malformed("lastValidationDiagnostics entries require a valid code");
        }
        Map<String, Object> clean = new LinkedHashMap<>();
        clean.put("code", code);
        putDiagnosticField(clean, "path", entry.get("path"));
        putDiagnosticField(clean, REASON_ID, entry.get(REASON_ID));
        String reason = safeDiagnosticText(entry.get(REASON), 256);
        if (reason == null && entry.get("params") instanceof Map<?, ?> params) {
            reason = safeDiagnosticText(params.get(REASON), 256);
        }
        if (reason != null) clean.put(REASON, reason);
        return Map.copyOf(clean);
    }

    private static void putDiagnosticField(Map<String, Object> target, String key, Object raw) {
        String value = safeDiagnosticText(raw, 256);
        if (value != null) target.put(key, value);
    }

    private static String safeDiagnosticText(Object raw, int maxLength) {
        if (!(raw instanceof String text)) return null;
        String stripped = text.strip();
        if (stripped.isEmpty() || stripped.length() > maxLength
                || stripped.chars().anyMatch(ch -> Character.isISOControl(ch) && ch != ' ')) {
            return null;
        }
        return stripped;
    }

    private record SelectedInputScope(Set<String> sourceIds, Map<String, Set<String>> tables,
            boolean rootTableSelected) { }

    private List<SourceSchemaInventory> discoverSchemas(Set<String> sourceIds, SchemaRead read) {
        List<SourceSchemaInventory> discovered = new ArrayList<>();
        if (schemas.getIfAvailable() == null) return discovered;
        for (String sourceId : sourceIds) {
            var schema = findSchemaIfSourceExists(sourceId, read).orElse(null);
            if (schema == null || schema.tables().isEmpty()) continue;
            String connector = schema.connectorId().toLowerCase(java.util.Locale.ROOT);
            if (!connector.contains("postgres") && !connector.contains("mysql")) continue;
            discovered.add(new SourceSchemaInventory(sourceId, schema));
        }
        return discovered;
    }

    private void enforceScope(PipelineDraft base, Map<String, Object> candidate, Map<String, Object> scopeContext) {
        if (!Boolean.TRUE.equals(scopeContext.get(PROPOSAL_ENABLED))) {
            throw malformed("select an input Source and table before proposing a pipeline for a large schema");
        }
        Map<String, Set<String>> allowedTables = sourceTables(scopeContext);
        List<Map<String, Object>> inputs = new ArrayList<>(); inputs.add(AssistantWizardJson.object(candidate.get("root")));
        inputs.addAll(AssistantWizardJson.list(candidate.get(RELATED)).stream().map(AssistantWizardJson::object).toList());
        for (var input : inputs) {
            String source = AssistantWizardJson.text(input.get(SOURCE_ID));
            if (!allowedTables.containsKey(source)) throw malformed("candidate references an unselected Source");
            if (!allowedTables.get(source).contains(AssistantWizardJson.text(input.get(TABLE)))) {
                throw malformed("candidate references an unknown table");
            }
        }
        var beforeOutput = AssistantWizardJson.object(AssistantWizardJson.object(wizard(base).get("output")).get("config"));
        var output = AssistantWizardJson.object(AssistantWizardJson.object(candidate.get("output")).get("config"));
        if (!AssistantWizardJson.text(beforeOutput.get(SOURCE_ID))
                .equals(AssistantWizardJson.text(output.get(SOURCE_ID)))) {
            throw malformed("candidate may not change the selected destination Source");
        }
        validateUnionInputs(base, candidate, allowedTables);
    }

    private static Map<String, Set<String>> sourceTables(Map<String, Object> context) {
        Map<String, Set<String>> result = new LinkedHashMap<>();
        for (Object rawSource : AssistantWizardJson.list(context.get(SOURCES))) {
            Map<String, Object> source = AssistantWizardJson.object(rawSource);
            String sourceId = AssistantWizardJson.text(source.get(SOURCE_ID));
            if (sourceId.isBlank()) continue;
            Set<String> tableNames = result.computeIfAbsent(sourceId, ignored -> new LinkedHashSet<>());
            for (Object rawTable : AssistantWizardJson.list(source.get(TABLES))) {
                String tableName = AssistantWizardJson.text(AssistantWizardJson.object(rawTable).get("name"));
                if (!tableName.isBlank()) tableNames.add(tableName);
            }
        }
        return result;
    }

    private void validateUnionInputs(PipelineDraft base, Map<String, Object> candidate,
            Map<String, Set<String>> allowedTables) {
        List<Map<String, Object>> transforms = new ArrayList<>();
        Map<String, Object> root = AssistantWizardJson.object(candidate.get("root"));
        transforms.addAll(AssistantWizardJson.list(root.get(PRE_TRANSFORMS)).stream()
                .map(AssistantWizardJson::object).toList());
        for (Object rawRelation : AssistantWizardJson.list(candidate.get(RELATED))) {
            Map<String, Object> relation = AssistantWizardJson.object(rawRelation);
            transforms.addAll(AssistantWizardJson.list(relation.get(PRE_TRANSFORMS)).stream()
                    .map(AssistantWizardJson::object).toList());
        }
        transforms.addAll(AssistantWizardJson.list(candidate.get(TRANSFORMS)).stream()
                .map(AssistantWizardJson::object).toList());
        for (Map<String, Object> transform : transforms) {
            if (!UNION.equals(transform.get("type"))) continue;
            Map<String, Object> fields = AssistantWizardJson.object(transform.get(FIELDS));
            Object rawInputs = fields.get("from");
            if (!(rawInputs instanceof List<?> inputs) || inputs.isEmpty()) {
                throw invalidUnionDraft(base, "wizard union requires at least one additional input");
            }
            for (Object rawInput : inputs) {
                if (!(rawInput instanceof String input) || !input.equals(input.trim())) {
                    throw invalidUnionDraft(base,
                            "wizard union input must be a source-qualified table reference");
                }
                int separator = input.indexOf('.');
                if (separator < 1 || separator == input.length() - 1
                        || input.substring(0, separator).isBlank() || input.substring(separator + 1).isBlank()) {
                    throw invalidUnionDraft(base,
                            "wizard union input must be a source-qualified table reference");
                }
                String sourceId = input.substring(0, separator);
                String tableName = input.substring(separator + 1);
                if (!allowedTables.containsKey(sourceId)) {
                    throw invalidUnionDraft(base,
                            "wizard union input must reference a table in a selected Source schema");
                }
                if (!allowedTables.get(sourceId).contains(tableName)) {
                    throw invalidUnionDraft(base,
                            "wizard union input must reference a table in a selected Source schema");
                }
            }
        }
    }

    private static TapstateException invalidUnionDraft(PipelineDraft base, String reason) {
        return new TapstateException(PipelineDraftError.INVALID,
                Map.of("id", base.pipelineId(), REASON, reason), null);
    }
    private Set<String> inputSources(SelectedInputScope selection) {
        if (!selection.sourceIds().isEmpty()) return selection.sourceIds();
        Set<String> available = new LinkedHashSet<>();
        SourceProjectionService projection = sources.getIfAvailable();
        if (projection == null) return available;
        for (SourceView source : projection.list()) {
            String connector = source.connector().toLowerCase(java.util.Locale.ROOT);
            if (!connector.contains("postgres") && !connector.contains("mysql")) continue;
            available.add(source.id());
            if (available.size() == MAX_AVAILABLE_SOURCES) break;
        }
        return available;
    }
    private Optional<SchemaReport> findSchemaIfSourceExists(String sourceId, SchemaRead read) {
        try {
            return read.find(schemas.getObject(), sourceId);
        } catch (TapstateException missing) {
            if (missing.code() == SourceError.NOT_FOUND) return Optional.empty();
            throw missing;
        }
    }
    private static void requireTableBudget(SelectedInputScope selection) {
        if (countSelectedTables(selection.tables()) > MAX_AUTO_TABLES)
            throw AiProviderService.error(ControlError.AI_CONTEXT_TOO_LARGE);
    }

    private static SelectedInputScope selectedInputScope(PipelineDraft draft, List<Reference> refs) {
        var selection = selectedInputScope(draft);
        for (var ref : refs) addSelectedInput(ref.sourceId(), ref.table(), selection.sourceIds(), selection.tables());
        return selection;
    }

    private static SelectedInputScope selectedInputScope(PipelineDraft draft) {
        Set<String> sourceIds = new LinkedHashSet<>();
        Map<String, Set<String>> tables = new LinkedHashMap<>();
        boolean rootTableSelected = false;
        PipelineDraft.Root root = draft.wizard().root();
        if (root != null) {
            addSelectedInput(root.sourceId(), root.table(), sourceIds, tables);
            rootTableSelected = hasText(root.sourceId()) && hasText(root.table());
            addUnionTables(root.preTransforms(), sourceIds, tables);
        }
        for (var related : draft.wizard().related()) {
            addSelectedInput(related.sourceId(), related.table(), sourceIds, tables);
            addUnionTables(related.preTransforms(), sourceIds, tables);
        }
        addUnionTables(draft.wizard().transforms(), sourceIds, tables);
        return new SelectedInputScope(sourceIds, tables, rootTableSelected);
    }

    private static void addSelectedInput(String sourceId, String tableName,
            Set<String> sourceIds, Map<String, Set<String>> tables) {
        if (!hasText(sourceId)) return;
        sourceIds.add(sourceId);
        if (hasText(tableName)) tables.computeIfAbsent(sourceId, ignored -> new LinkedHashSet<>()).add(tableName);
    }

    private static boolean hasText(String value) {
        return value != null && !value.isBlank();
    }

    private static void addUnionTables(List<PipelineDraft.Transform> transforms,
            Set<String> sourceIds, Map<String, Set<String>> tables) {
        for (PipelineDraft.Transform transform : transforms) {
            if (!UNION.equals(transform.type())) continue;
            Object rawInputs = transform.fields().get("from");
            if (rawInputs instanceof List<?> inputs) {
                for (Object rawInput : inputs) addQualifiedTableRef(rawInput, sourceIds, tables);
            }
        }
    }

    private static void addQualifiedTableRef(Object rawInput, Set<String> sourceIds,
            Map<String, Set<String>> tables) {
        if (!(rawInput instanceof String input) || !input.equals(input.trim())) return;
        int separator = input.indexOf('.');
        if (separator < 1 || separator == input.length() - 1) return;
        String sourceId = input.substring(0, separator);
        String tableName = input.substring(separator + 1);
        if (!sourceId.isBlank() && !tableName.isBlank()) {
            addSelectedInput(sourceId, tableName, sourceIds, tables);
        }
    }
    private PipelineDraft current(String id, long revision) {
        PipelineDraft draft = service().find(id).orElseThrow(() -> new TapstateException(PipelineDraftError.NOT_FOUND, Map.of("id", id), null));
        if (draft.revision() != revision) throw new TapstateException(PipelineDraftError.REVISION_CONFLICT, Map.of("id", id), null);
        if (draft.mode() != PipelineDraft.Mode.WIZARD) throw new TapstateException(PipelineDraftError.MODE_CONFLICT, Map.of("id", id), null);
        return draft;
    }
    private PipelineDraftService service() { return drafts.getObject(); }
    private Map<String, Object> wizard(PipelineDraft draft) { return AssistantWizardJson.object(PipelineDraftJson.write(json, draft).get(WIZARD)); }
    private Map<String, Object> diagnosticEntry(TapstateErrorCode errorCode, Map<String, Object> safeParams,
            String path, String reasonId, String pipelineId, Locale locale) {
        Map<String, Object> entry = new LinkedHashMap<>();
        entry.put("code", errorCode.code());
        entry.put("params", safeParams);
        if (path != null && !path.isBlank()) entry.put("path", path);
        if (reasonId != null && !reasonId.isBlank()) entry.put(REASON_ID, reasonId);
        Map<String, Object> renderArgs = renderArgs(errorCode, safeParams, pipelineId);
        var rendered = catalog.renderAvailable(errorCode.code(), renderArgs, locale);
        if (rendered.isPresent()) {
            entry.put(MESSAGE, rendered.get().message());
            String solution = rendered.get().solution();
            if (solution != null && !solution.isBlank()) entry.put(SOLUTION, solution);
            return Map.copyOf(entry);
        }
        populateRedactedFallback(entry, errorCode, renderArgs, path, pipelineId, locale);
        return Map.copyOf(entry);
    }

    private static Map<String, Object> renderArgs(TapstateErrorCode errorCode, Map<String, Object> safeParams,
            String pipelineId) {
        Map<String, Object> args = new LinkedHashMap<>();
        for (String name : errorCode.placeholders()) {
            if (safeParams.containsKey(name)) args.put(name, safeParams.get(name));
            else if ("id".equals(name) && pipelineId != null && !pipelineId.isBlank()) args.put("id", pipelineId);
        }
        return args;
    }

    private void populateRedactedFallback(Map<String, Object> entry, TapstateErrorCode errorCode,
            Map<String, Object> renderArgs, String path, String pipelineId, Locale locale) {
        Map<String, Object> probeArgs = new LinkedHashMap<>(renderArgs);
        for (String name : errorCode.placeholders()) {
            probeArgs.putIfAbsent(name, REDACTED_PROBE);
        }
        var probed = catalog.renderAvailable(errorCode.code(), probeArgs, locale);
        String summary = (path != null && !path.isBlank()) ? errorCode.code() + " at " + path : errorCode.code();
        var fallback = catalog.renderAvailable(PipelineDraftError.INVALID.code(),
                Map.of("id", pipelineId == null ? "" : pipelineId, REASON, summary), locale);
        fallback.ifPresent(value -> entry.put(MESSAGE, value.message()));
        String probedSolution = probed.map(io.tapstate.messages.MessageCatalog.Rendered::solution)
                .filter(text -> !text.isBlank() && !text.contains(REDACTED_PROBE))
                .orElse(null);
        if (probedSolution != null) {
            entry.put(SOLUTION, probedSolution);
            return;
        }
        fallback.map(io.tapstate.messages.MessageCatalog.Rendered::solution)
                .filter(text -> !text.isBlank())
                .ifPresent(value -> entry.put(SOLUTION, value));
    }

    private static PipelineDraftCompiler.WizardFailure findWizardFailure(Throwable failure) {
        Throwable cause = failure;
        while (cause != null) {
            if (cause instanceof PipelineDraftCompiler.WizardFailure wizardFailure) return wizardFailure;
            cause = cause.getCause();
        }
        return null;
    }

    private static Map<String, Object> invalid(List<Map<String, Object>> diagnostics) {
        return Map.of(VALID, false, VALIDATION, Map.of(VALID, false, DIAGNOSTICS, diagnostics),
                "diff", Map.of("changes", List.of()));
    }
    private static List<Map<String, Object>> diagnostics(Map<String, Object> validationResult) {
        Map<String, Object> validation = AssistantWizardJson.object(validationResult.get(VALIDATION));
        List<Map<String, Object>> result = new ArrayList<>();
        for (Object raw : AssistantWizardJson.list(validation.get(DIAGNOSTICS))) {
            if (raw instanceof Map<?, ?>) result.add(AssistantWizardJson.object(raw));
        }
        return result;
    }
    private static TapstateException nestedDiagnostic(TapstateException failure) {
        Throwable cause = failure.getCause();
        while (cause != null) {
            if (cause instanceof TapstateException diagnostic) return diagnostic;
            cause = cause.getCause();
        }
        return failure;
    }
    private static Map<String, Object> safeDiagnosticParams(Map<String, Object> params) {
        Set<String> safeNames = Set.of("path", "field", "ref", "source", TABLE);
        Map<String, Object> safe = new LinkedHashMap<>();
        for (String name : safeNames) {
            Object value = params.get(name);
            if (value instanceof String text && !text.isBlank() && text.length() <= 256) safe.put(name, text);
        }
        Object reason = params.get(REASON);
        if (reason instanceof String text && Set.of(
                "wizard union requires at least one additional input",
                "wizard union input must be a source-qualified table reference",
                "wizard union inputs must be unique",
                "wizard union input duplicates an existing pipeline input",
                "wizard union input must reference a table in a selected Source schema",
                PipelineDraftService.MAP_MARKER_WHITESPACE_REASON).contains(text)) {
            safe.put(REASON, text);
        }
        return Map.copyOf(safe);
    }
    private static void diff(String path, Object before, Object after, List<Map<String, Object>> changes) {
        if (Objects.equals(before, after)) return;
        if (before instanceof Map<?, ?> left && after instanceof Map<?, ?> right) {
            Set<Object> keys = new LinkedHashSet<>(left.keySet()); keys.addAll(right.keySet());
            for (Object key : keys) diff(path + "." + key, left.get(key), right.get(key), changes);
        } else {
            Map<String, Object> change = new LinkedHashMap<>(); change.put("path", path); change.put("before", before); change.put("after", after); changes.add(change);
        }
    }
    private static List<Map<String, String>> messages(Object raw) {
        if (!(raw instanceof List<?> items) || items.isEmpty() || items.size() > 24) throw malformed("messages must contain 1 to 24 turns");
        List<Map<String, String>> messages = new ArrayList<>(); int length = 0;
        for (Object item : items) {
            if (!(item instanceof Map<?, ?>)) throw malformed("messages must contain objects");
            var message = AssistantWizardJson.object(item); String role = AssistantWizardJson.text(message.get("role"));
            String text = AssistantWizardJson.text(message.get("text")); length += text.length();
            if (!List.of("user", "assistant").contains(role) || text.isBlank() || length > 24000) throw malformed("messages contain unsupported or excessive content");
            messages.add(Map.of("role", role, "content", text));
        }
        return messages;
    }
    private static long revision(Object value) {
        if (!(value instanceof Number)) throw malformed("revision must be a positive integer");
        try {
            long revision = new BigDecimal(value.toString()).longValueExact();
            if (revision < 1) {
                throw new ArithmeticException();
            }
            return revision;
        }
        catch (ArithmeticException | NumberFormatException error) { throw malformed("revision must be a positive integer"); }
    }
    private static TapstateException malformed(String reason) { return new TapstateException(ControlError.MALFORMED_REQUEST, Map.of(REASON, reason), null); }
    static final class AssistantStream {
        private final OutputStream output;
        private final EventFlush flush;
        private final Object lock = new Object();
        private boolean finished;
        private boolean done;

        AssistantStream(OutputStream output, EventFlush flush) {
            this.output = output;
            this.flush = flush;
        }

        private void status(String state) {
            event(Map.of("type", DATA_STATUS, "data", Map.of(STATE, state, STATUS, state)));
        }

        void event(Map<String, Object> value) {
            synchronized (lock) {
                if (finished) return;
                write("data: " + JsonWriter.write(value) + "\n\n");
                if (FINISH.equals(value.get("type"))) finished = true;
            }
        }

        private void done() {
            synchronized (lock) {
                if (done) return;
                finished = true;
                done = true;
                write("data: [DONE]\n\n");
            }
        }

        private void heartbeat() {
            synchronized (lock) { if (!finished) write(": heartbeat\n\n"); }
        }

        private void needsInput(String code, List<Map<String, Object>> diagnostics) {
            Map<String, Object> data = new LinkedHashMap<>();
            data.put(STATE, "needs-input");
            data.put(STATUS, "needs-input");
            data.put("code", code);
            Map<String, Object> primary = primaryDiagnostic(code, diagnostics);
            String message = AssistantWizardJson.text(primary.get(MESSAGE));
            String solution = AssistantWizardJson.text(primary.get(SOLUTION));
            if (!message.isBlank()) data.put(MESSAGE, message);
            if (!solution.isBlank()) data.put(SOLUTION, solution);
            data.put(DIAGNOSTICS, diagnostics);
            event(Map.of("type", DATA_STATUS, "data", data));
            event(Map.of("type", FINISH, FINISH_REASON, "stop"));
            done();
        }

        private static Map<String, Object> primaryDiagnostic(String code, List<Map<String, Object>> diagnostics) {
            if (diagnostics.isEmpty()) return Map.of();
            if (diagnostics.size() > 1 && ControlError.AI_INVALID_PROPOSAL.code().equals(code)) {
                return diagnostics.get(1);
            }
            return diagnostics.getFirst();
        }

        void failure(ApiError failure) {
            synchronized (lock) {
            try {
                var status = new LinkedHashMap<>(failure.fields());
                status.put(STATE, ERROR);
                status.put(STATUS, ERROR);
                event(Map.of("type", DATA_STATUS, "data", status));
                event(Map.of("type", ERROR, ERROR_TEXT, failure.code()));
                event(Map.of("type", FINISH, FINISH_REASON, ERROR));
                done();
            } catch (UncheckedIOException disconnected) {
                // A canceled client needs no further terminal event.
            }
            }
        }

        private void write(String frame) {
            try {
                synchronized (lock) {
                    output.write(frame.getBytes(StandardCharsets.UTF_8));
                    flush.flush();
                }
            } catch (IOException error) {
                throw new UncheckedIOException(error);
            }
        }
    }
    @FunctionalInterface interface EventFlush { void flush() throws IOException; }
}
