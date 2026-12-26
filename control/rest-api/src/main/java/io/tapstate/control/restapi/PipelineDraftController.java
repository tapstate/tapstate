package io.tapstate.control.restapi;

import io.tapstate.control.core.AnalyticsContext;
import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.DraftNodeModels;
import io.tapstate.control.core.PipelineDraftError;
import io.tapstate.control.core.PipelineDraftService;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.CanonicalWriter;
import io.tapstate.messages.MessageCatalog;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.PipelineDraftMutation;
import io.tapstate.spi.store.PipelineDraftSummary;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.util.UriComponentsBuilder;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.net.URI;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.List;
import java.util.Objects;

/** HTTP projection for durable Pipeline authoring drafts. */
@RestController
class PipelineDraftController {
    private static final String PIPELINE_ID = "pipelineId";
    private static final String ARTIFACT_HASH = "artifactHash";
    private static final String REVISION = "revision";
    private static final String CANDIDATE = "candidate";
    private static final String SOURCE = "source";
    private static final String TARGET = "target";

    private final ObjectProvider<PipelineDraftService> service;
    private final ObjectMapper json;
    private final ObjectProvider<DraftNodeModels> models;
    private final MessageCatalog catalog;
    private final ConversationRequests conversations;

    PipelineDraftController(ObjectProvider<PipelineDraftService> service, ObjectMapper json,
            ObjectProvider<DraftNodeModels> models, MessageCatalog catalog, ConversationRequests conversations) {
        this.conversations = Objects.requireNonNull(conversations, "conversations");
        this.models = models;
        this.service = Objects.requireNonNull(service, "service");
        this.json = Objects.requireNonNull(json, "json");
        this.catalog = Objects.requireNonNull(catalog, "catalog");
    }

    @Verb("pipeline.id-availability")
    @GetMapping("/pipelines:id-availability")
    ResponseEntity<Map<String, Boolean>> idAvailability(@RequestParam(name = "id", required = false) String id) {
        return ResponseEntity.ok().cacheControl(CacheControl.noStore())
                .body(Map.of("available", service().idAvailable(id)));
    }

    @Verb("pipeline-draft.list")
    @GetMapping("/pipeline-drafts")
    Map<String, Object> list(
            @RequestParam(name = "limit", required = false) Integer limit,
            @RequestParam(name = "offset", required = false) Integer offset) {
        ListWindow.Window window = ListWindow.window(limit, offset);
        List<Map<String, Object>> items = service().listSummaries(window.offset(), window.limit()).stream()
                .map(PipelineDraftController::summaryJson).toList();
        return Map.of("items", items);
    }

    @Verb("pipeline-draft.get")
    @GetMapping("/pipelines/{id}/draft")
    ResponseEntity<Map<String, Object>> get(@PathVariable("id") String id,
            @RequestHeader(name = HttpHeaders.IF_NONE_MATCH, required = false) String ifNoneMatch) {
        if (ifNoneMatch != null && !ifNoneMatch.isBlank()) {
            var summary = service().findSummary(id);
            if (summary.isPresent()) {
                String currentEtag = DraftEntityTag.format(summary.orElseThrow());
                if (etagMatches(ifNoneMatch, currentEtag)) {
                    return ResponseEntity.status(HttpStatus.NOT_MODIFIED)
                            .cacheControl(CacheControl.noStore().noTransform())
                            .eTag(currentEtag)
                            .build();
                }
            }
        }
        PipelineDraft draft = service().find(id).orElseThrow(() -> error(PipelineDraftError.NOT_FOUND, id));
        return response(draft);
    }

    @Verb("pipeline-draft.create")
    @PostMapping("/pipelines/{id}/draft")
    ResponseEntity<Map<String, Object>> create(@PathVariable("id") String id,
            @RequestBody Map<String, Object> body) {
        String actor = AuthenticatedCaller.subject();
        PipelineDraft draft = parse(body, id, 1, actor);
        PipelineDraftMutation outcome = service().create(actor, draft);
        refuse(outcome, id);
        PipelineDraft created = service().find(id).orElseThrow(() -> error(PipelineDraftError.NOT_FOUND, id));
        URI location = UriComponentsBuilder.fromPath("/api/pipelines/{id}/draft")
                .buildAndExpand(id).encode().toUri();
        return ConditionalHttpHeaders.created(location, DraftEntityTag.format(created),
                PipelineDraftJson.write(json, created));
    }

    @Verb("pipeline-draft.replace")
    @PutMapping("/pipelines/{id}/draft")
    ResponseEntity<Map<String, Object>> replace(@PathVariable("id") String id,
            @RequestHeader(name = HttpHeaders.IF_MATCH, required = false) String ifMatch,
            @RequestHeader(name = "X-AI-Review", required = false) String review,
            @RequestHeader(name = "X-AI-Action-Key", required = false) String action,
            @RequestBody Map<String, Object> body, HttpServletRequest request) {
        if (review == null && action == null) return replace(id, ifMatch, body);
        if (review == null || action == null)
            throw io.tapstate.control.core.ConversationState.invalid();
        var a = conversations.retainedAccess(id, request);
        long revision = DraftEntityTag.parsePrecondition(id, ifMatch).revision();
        PipelineDraft replacement = parse(body, id, revision + 1, a.actor());
        var result = a.audit(io.tapstate.control.core.ControlOperations.PIPELINE_DRAFT_REPLACE,
                () -> new io.tapstate.control.core.ConversationReview(a).apply(ifMatch, review, action, body, replacement));
        return result.saved() != null ? response(result.saved())
                : ConditionalHttpHeaders.ok((String)result.receipt().get("draftETag"), result.receipt());
    }

    ResponseEntity<Map<String, Object>> replace(String id, String ifMatch, Map<String, Object> body) {
        long expected = expectedRevision(id, ifMatch);
        String actor = AuthenticatedCaller.subject();
        PipelineDraft replacement = parse(body, id, expected + 1, actor);
        PipelineDraftMutation outcome = service().saveDraft(actor, id, expected, replacement, hasSettings(body)).mutation();
        refuse(outcome, id);
        return response(service().find(id).orElseThrow(() -> error(PipelineDraftError.NOT_FOUND, id)));
    }

    @Verb("pipeline-draft.delete")
    @DeleteMapping("/pipelines/{id}/draft")
    ResponseEntity<Void> delete(@PathVariable("id") String id,
            @RequestHeader(name = HttpHeaders.IF_MATCH, required = false) String ifMatch) {
        long expected = expectedRevision(id, ifMatch);
        PipelineDraftMutation outcome = service().discard(AuthenticatedCaller.subject(), id, expected);
        refuse(outcome, id);
        return ResponseEntity.noContent().build();
    }

    @Verb("pipeline-draft.preview")
    @PostMapping("/pipelines/{id}/draft:preview")
    Map<String, Object> preview(@PathVariable("id") String id,
            @RequestBody(required = false) Map<String, Object> body) {
        long expected = body == null ? currentRevision(id) : number(body.get(REVISION), REVISION);
        PipelineDraft candidate = body != null && body.containsKey(CANDIDATE)
                ? parseCandidate(id, expected, body.get(CANDIDATE)) : null;
        boolean settingsProvided = candidate != null && hasSettings(body.get(CANDIDATE));
        if (body != null && Boolean.TRUE.equals(body.get("configurationCheck"))) {
            var result = service().checkConfiguration(id, expected, candidate, settingsProvided);
            return configurationCheck(id, expected, body.get(CANDIDATE), result);
        }
        PipelineResource artifact = candidate == null ? service().preview(id, expected)
                : service().previewCandidate(id, expected, candidate, settingsProvided);
        return Map.of(PIPELINE_ID, id, REVISION, expected, "artifact", artifact,
                "dsl", new CanonicalWriter().write(artifact));
    }

    private Map<String, Object> configurationCheck(String id, long revision, Object candidate,
            PipelineDraftService.ConfigurationCheck result) {
        return Map.of(PIPELINE_ID, id, REVISION, revision,
                "candidateFingerprint", draftFingerprint(id, revision, candidate, result.settings()),
                "dependencyVersions", result.dependencyVersions(),
                "findings", result.findings().stream().map(this::configurationFinding).toList());
    }

    private Map<String, Object> configurationFinding(PipelineDraftService.ConfigurationFinding finding) {
        var diagnostic = finding.diagnostic();
        var rendered = ApiError.render(diagnostic.code(), diagnostic.params(), Map.of(),
                catalog, ApiExceptionHandler.requestLocale());
        Map<String, Object> subject = new LinkedHashMap<>();
        if (diagnostic.params().containsKey(SOURCE)) {
            subject.put(SOURCE, diagnostic.params().get(SOURCE));
            subject.put("operator", diagnostic.params().get("operator"));
        } else if (diagnostic.params().containsKey("policy")) {
            subject.put("step", diagnostic.params().get("step"));
            subject.put(TARGET, diagnostic.params().get(TARGET));
            subject.put("path", "on_full_load");
        } else {
            subject.put("step", diagnostic.params().get("step"));
            subject.put(TARGET, diagnostic.params().get("sync"));
            subject.put("path", diagnostic.params().get("path"));
        }
        if (finding.nodeId() != null) subject.put("nodeId", finding.nodeId());
        var response = rendered.fields();
        response.put("subject", subject);
        response.put("behavior", "BLOCK");
        return response;
    }

    @Verb("pipeline-draft.node-models")
    @PostMapping("/pipelines/{id}/draft:node-models")
    DraftNodeModels.Answer nodeModels(@PathVariable("id") String id, @RequestBody Map<String, Object> body) {
        long revision = number(body.get(REVISION), REVISION);
        if (!(body.get("nodeIds") instanceof List<?> values) || values.isEmpty() || values.size() > 1024) {
            throw malformed("nodeIds must select between 1 and 1024 nodes");
        }
        var ids = new java.util.LinkedHashSet<String>();
        for (var value : values) {
            if (!(value instanceof String node) || node.isBlank() || node.length() > 512) throw malformed("invalid node id");
            ids.add(node);
        }
        String table = null;
        if (body.get("table") != null) {
            if (!(body.get("table") instanceof String name) || name.isBlank()) throw malformed("table must be a nonblank name");
            table = name;
        }
        boolean unsaved = body.get(CANDIDATE) != null;
        var candidate = unsaved ? parseCandidate(id, revision, body.get(CANDIDATE)) : null;
        var draft = service().modelCandidate(id, revision, candidate, hasSettings(body.get(CANDIDATE)));
        String fingerprint = draftFingerprint(id, revision, body.get(CANDIDATE), draft.settings());
        return unsaved ? models.getObject().candidate(draft, ids, fingerprint, table) : models.getObject().saved(draft, ids, fingerprint, table);
    }

    private String draftFingerprint(String id, long revision, Object candidate, PipelineDraft.Settings settings) {
        var identity = new LinkedHashMap<String, Object>();
        identity.put(PIPELINE_ID, id);
        identity.put(REVISION, revision);
        if (candidate != null) {
            identity.put(CANDIDATE, candidate);
            identity.put("settings", settings);
        }
        return CanonicalHash.ofText(json.writer()
                .with(tools.jackson.databind.SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS).writeValueAsString(identity));
    }

    private static boolean hasSettings(Object candidate) {
        return candidate instanceof Map<?, ?> raw && raw.containsKey("settings");
    }

    private PipelineDraft parseCandidate(String id, long revision, Object value) {
        if (!(value instanceof Map<?, ?> raw)) throw malformed("candidate must be a draft object");
        Map<String, Object> candidate = new java.util.LinkedHashMap<>();
        raw.forEach((key, fieldValue) -> {
            if (!(key instanceof String field)) throw malformed("candidate field names must be strings");
            candidate.put(field, fieldValue);
        });
        return parse(candidate, id, revision, AuthenticatedCaller.subject());
    }

    private static TapstateException malformed(String reason) {
        return new TapstateException(ControlError.MALFORMED_REQUEST, Map.of("reason", reason), null);
    }

    @Verb("pipeline-draft.publish")
    @PostMapping("/pipelines/{id}/draft:publish")
    Map<String, Object> publish(@PathVariable("id") String id, @RequestBody Map<String, Object> body, HttpServletRequest http) {
        long expected = number(body.get(REVISION), REVISION);
        String artifactHash = body.get(ARTIFACT_HASH) instanceof String value ? value : null;
        PipelineDraftService.PublishResult result = service().publish(
                id, expected, artifactHash, AuthenticatedCaller.subject(),
                AnalyticsContext.of(AnalyticsRetryHeaders.read(http), CloudAnalyticsActor.resolve(http)));
        refuse(result.mutation(), id);
        return Map.of(PIPELINE_ID, id, REVISION, expected, ARTIFACT_HASH, result.artifactHash(),
                "published", true, "warnings", result.warnings());
    }

    @Verb("pipeline-draft.rebase")
    @PostMapping("/pipelines/{id}/draft:rebase")
    ResponseEntity<Map<String, Object>> rebase(@PathVariable("id") String id,
            @RequestBody Map<String, Object> body) {
        long expected = number(body.get(REVISION), REVISION);
        if (!body.containsKey(ARTIFACT_HASH)) {
            throw new TapstateException(ControlError.MALFORMED_REQUEST,
                    Map.of("reason", "artifactHash must be provided, as a string or null"), null);
        }
        Object hash = body.get(ARTIFACT_HASH);
        if (hash != null && !(hash instanceof String)) {
            throw new TapstateException(ControlError.MALFORMED_REQUEST,
                    Map.of("reason", "artifactHash must be a string or null"), null);
        }
        PipelineDraftMutation outcome = service().rebase(
                AuthenticatedCaller.subject(), id, expected, (String) hash);
        refuse(outcome, id);
        PipelineDraft rebased = service().find(id).orElseThrow(() -> error(PipelineDraftError.NOT_FOUND, id));
        return ConditionalHttpHeaders.ok(DraftEntityTag.format(rebased), PipelineDraftJson.write(json, rebased));
    }

    private ResponseEntity<Map<String, Object>> response(PipelineDraft draft) {
        return ConditionalHttpHeaders.ok(DraftEntityTag.format(draft), PipelineDraftJson.write(json, draft));
    }

    private static Map<String, Object> summaryJson(PipelineDraftSummary draft) {
        Map<String, Object> result = new java.util.LinkedHashMap<>();
        result.put(PIPELINE_ID, draft.pipelineId());
        result.put("mode", draft.mode().name().toLowerCase(java.util.Locale.ROOT));
        result.put("name", draft.name());
        result.put("description", draft.description());
        result.put(REVISION, draft.revision());
        result.put("baseArtifactHash", draft.baseArtifactHash());
        result.put("publishedDraftRevision", draft.publishedDraftRevision());
        result.put("publishedArtifactHash", draft.publishedArtifactHash());
        result.put("createdAt", draft.createdAt());
        result.put("updatedAt", draft.updatedAt());
        result.put("updatedBy", draft.updatedBy());
        return result;
    }

    private PipelineDraftService service() {
        PipelineDraftService value = service.getIfAvailable();
        if (value == null) {
            throw new IllegalStateException("pipeline draft service is not configured");
        }
        return value;
    }

    private PipelineDraft parse(Map<String, Object> body, String id, long defaultRevision, String actor) {
        try {
            return PipelineDraftJson.read(json, body, id, defaultRevision, actor);
        } catch (RuntimeException error) {
            throw new TapstateException(ControlError.MALFORMED_REQUEST,
                    Map.of("reason", error.getMessage() == null ? "invalid draft" : error.getMessage()), error);
        }
    }

    private long currentRevision(String id) {
        return service().find(id).map(PipelineDraft::revision)
                .orElseThrow(() -> error(PipelineDraftError.NOT_FOUND, id));
    }

    private long expectedRevision(String id, String ifMatch) {
        DraftEntityTag.Parsed parsed = DraftEntityTag.parsePrecondition(id, ifMatch);
        if (parsed.composite()) {
            var summary = service().findSummary(id);
            if (summary.isPresent() && !ifMatch.equals(DraftEntityTag.format(summary.orElseThrow()))) {
                throw error(PipelineDraftError.REVISION_CONFLICT, id);
            }
        }
        return parsed.revision();
    }

    private static long number(Object value, String field) {
        if (!(value instanceof Number number)) {
            throw new TapstateException(ControlError.MALFORMED_REQUEST,
                    Map.of("reason", field + " must be a positive integer"), null);
        }
        try {
            long result = new BigDecimal(number.toString()).longValueExact();
            if (result < 1) {
                throw new ArithmeticException("integer must be positive");
            }
            return result;
        } catch (NumberFormatException | ArithmeticException error) {
            throw new TapstateException(ControlError.MALFORMED_REQUEST,
                    Map.of("reason", field + " must be a positive integer in range"), error);
        }
    }

    private static boolean etagMatches(String header, String expected) {
        for (String candidate : splitEntityTags(header)) {
            if ("*".equals(candidate) || expected.equals(candidate) || ("W/" + expected).equals(candidate)) {
                return true;
            }
        }
        return false;
    }

    private static List<String> splitEntityTags(String header) {
        List<String> tags = new java.util.ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean inQuotes = false;
        for (int i = 0; i < header.length(); i++) {
            char ch = header.charAt(i);
            if (ch == '"') {
                inQuotes = !inQuotes;
                current.append(ch);
            } else if (ch == ',' && !inQuotes) {
                addTrimmedTag(tags, current);
                current.setLength(0);
            } else {
                current.append(ch);
            }
        }
        addTrimmedTag(tags, current);
        return tags;
    }

    private static void addTrimmedTag(List<String> tags, StringBuilder current) {
        String token = current.toString().trim();
        if (!token.isEmpty()) {
            tags.add(token);
        }
    }

    private static void refuse(PipelineDraftMutation outcome, String id) {
        if (outcome == PipelineDraftMutation.CREATED || outcome == PipelineDraftMutation.REPLACED
                || outcome == PipelineDraftMutation.DELETED || outcome == PipelineDraftMutation.PUBLISHED) {
            return;
        }
        throw error(PipelineDraftService.refusalError(outcome), id);
    }

    private static TapstateException error(PipelineDraftError error, String id) {
        return new TapstateException(error, Map.of("id", id), null);
    }
}
