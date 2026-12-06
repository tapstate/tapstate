package io.tapstate.hostedmcp;

import io.tapstate.control.core.AuditContext;
import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.ControlOperations;
import io.tapstate.control.core.ListBounds;
import io.tapstate.control.core.Operation;
import io.tapstate.control.core.PipelineDraftError;
import io.tapstate.control.core.PipelineDraftService;
import io.tapstate.control.core.PipelineView;
import io.tapstate.control.core.PipelineViewService;
import io.tapstate.control.core.Scope;
import io.tapstate.control.core.SourceInput;
import io.tapstate.control.core.SourceProjectionService;
import io.tapstate.control.core.SourceView;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.Metadata;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.canonical.CanonicalWriter;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.PipelineDraftMutation;
import io.tapstate.spi.store.PipelineDraftSummary;
import java.math.BigDecimal;
import java.time.Clock;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import tools.jackson.databind.json.JsonMapper;

/** Executes hosted MCP read and narrow authoring operations over the existing control services. */
public final class HostedMcpOperations implements HostedMcpAccess {

    private static final System.Logger LOG = System.getLogger(HostedMcpOperations.class.getName());
    private static final Set<String> LIST_KEYS = Set.of("limit", "offset");
    private static final Set<String> SOURCE_CREATE_KEYS = Set.of("id", "profileId", "mode", "description");
    private static final Set<String> PIPELINE_GET_KEYS = Set.of("id");
    private static final Set<String> DRAFT_GET_KEYS = Set.of("pipelineId");
    private static final Set<String> DRAFT_PREVIEW_KEYS = Set.of("pipelineId", "revision");
    private static final Set<String> DRAFT_PUBLISH_KEYS = Set.of("pipelineId", "revision", "expectedArtifactHash");
    private static final Pattern SAFE_CONSOLE_ID = Pattern.compile("[A-Za-z0-9._-]+");

    private final SourceProjectionService sources;
    private final PipelineViewService pipelines;
    private final PipelineDraftService drafts;
    private final AuditGate audit;
    private final HostedMcpSourceProfiles profiles;
    private final Clock clock;
    private final JsonMapper json;
    private final Runnable beforeWriteDispatch;

    public HostedMcpOperations(SourceProjectionService sources, PipelineViewService pipelines,
            PipelineDraftService drafts, AuditGate audit, HostedMcpSourceProfiles profiles, Clock clock) {
        this(sources, pipelines, drafts, audit, profiles, clock, JsonMapper.builder().build(), () -> { });
    }

    HostedMcpOperations(SourceProjectionService sources, PipelineViewService pipelines,
            PipelineDraftService drafts, AuditGate audit, HostedMcpSourceProfiles profiles, Clock clock,
            JsonMapper json, Runnable beforeWriteDispatch) {
        this.sources = sources;
        this.pipelines = pipelines;
        this.drafts = drafts;
        this.audit = Objects.requireNonNull(audit, "audit");
        this.profiles = Objects.requireNonNull(profiles, "profiles");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.json = Objects.requireNonNull(json, "json");
        this.beforeWriteDispatch = Objects.requireNonNull(beforeWriteDispatch, "beforeWriteDispatch");
    }

    @Override
    public Object execute(HostedMcpCredentialVerifier.VerifiedRequest request, Operation operation,
            Map<String, Object> arguments) {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(operation, "operation");
        Map<String, Object> args = arguments == null ? Map.of() : arguments;
        if (operation.scope() == Scope.WRITE) {
            return executeWrite(request, operation, args);
        }
        return executeRead(request, operation, args);
    }

    private Object executeRead(HostedMcpCredentialVerifier.VerifiedRequest request, Operation operation,
            Map<String, Object> args) {
        return audit.dispatch(operation, new AuditContext(request.subject(), request.clusterId()), () -> {
            if (operation == ControlOperations.SOURCE_LIST) {
                rejectUnknownKeys(args, LIST_KEYS);
                int offset = bound(args, "offset", 0, 0, Integer.MAX_VALUE);
                int limit = bound(args, "limit", ListBounds.DEFAULT_LIMIT, 1, ListBounds.MAX_LIMIT);
                return Map.of("items", sources.list().stream().skip(offset).limit(limit)
                        .map(source -> Map.of("id", source.id(), "connector", source.connector())).toList());
            }
            if (operation == HostedMcpTools.SOURCE_PROFILE_LIST) {
                rejectUnknownKeys(args, Set.of());
                return Map.of("items", profiles.summaries());
            }
            if (operation == ControlOperations.PIPELINE_LIST) {
                rejectUnknownKeys(args, LIST_KEYS);
                int offset = bound(args, "offset", 0, 0, Integer.MAX_VALUE);
                int limit = bound(args, "limit", ListBounds.DEFAULT_LIMIT, 1, ListBounds.MAX_LIMIT);
                return Map.of("items", pipelines.list(offset, limit).stream()
                        .map(pipeline -> Map.of("id", pipeline.id(), "contentHash", pipeline.contentHash())).toList());
            }
            if (operation == ControlOperations.PIPELINE_GET) {
                rejectUnknownKeys(args, PIPELINE_GET_KEYS);
                String id = requiredText(args, "id");
                return pipelineSummary(pipelines.get(id));
            }
            if (operation == ControlOperations.PIPELINE_DRAFT_LIST) {
                rejectUnknownKeys(args, LIST_KEYS);
                int offset = bound(args, "offset", 0, 0, Integer.MAX_VALUE);
                int limit = bound(args, "limit", ListBounds.DEFAULT_LIMIT, 1, ListBounds.MAX_LIMIT);
                return Map.of("items", drafts.listSummaries(offset, limit).stream()
                        .map(HostedMcpOperations::draftSummary).toList());
            }
            if (operation == ControlOperations.PIPELINE_DRAFT_GET) {
                rejectUnknownKeys(args, DRAFT_GET_KEYS);
                String pipelineId = requiredText(args, "pipelineId");
                PipelineDraft draft = drafts.find(pipelineId)
                        .orElseThrow(() -> draftError(PipelineDraftError.NOT_FOUND, pipelineId));
                Map<String, Object> body = HostedMcpDraftJson.write(json, draft);
                putConsolePath(body, draft.pipelineId());
                return body;
            }
            if (operation == ControlOperations.PIPELINE_DRAFT_PREVIEW) {
                rejectUnknownKeys(args, DRAFT_PREVIEW_KEYS);
                String pipelineId = requiredText(args, "pipelineId");
                long revision = positiveLong(args, "revision");
                PipelineResource artifact = drafts.preview(pipelineId, revision);
                Map<String, Object> body = new LinkedHashMap<>();
                body.put("pipelineId", pipelineId);
                body.put("revision", revision);
                body.put("dsl", new CanonicalWriter().write(artifact));
                putConsolePath(body, pipelineId);
                return body;
            }
            throw new IllegalStateException("Unsupported hosted read operation: " + operation.id());
        });
    }

    private Object executeWrite(HostedMcpCredentialVerifier.VerifiedRequest request, Operation operation,
            Map<String, Object> args) {
        if (!request.hasScope(HostedMcpCredentialVerifier.WRITE_SCOPE)) {
            throw new TapstateException(ControlError.FORBIDDEN, Map.of(), null);
        }
        if (operation == ControlOperations.SOURCE_CREATE) {
            return createSource(request, args);
        }
        if (operation == ControlOperations.PIPELINE_DRAFT_CREATE) {
            return createDraft(request, args);
        }
        if (operation == ControlOperations.PIPELINE_DRAFT_REPLACE) {
            return replaceDraft(request, args);
        }
        if (operation == ControlOperations.PIPELINE_DRAFT_PUBLISH) {
            return publishDraft(request, args);
        }
        throw new IllegalStateException("Unsupported hosted write operation: " + operation.id());
    }

    private Map<String, Object> createSource(HostedMcpCredentialVerifier.VerifiedRequest request,
            Map<String, Object> args) {
        rejectUnknownKeys(args, SOURCE_CREATE_KEYS);
        String id = requiredText(args, "id");
        String profileId = requiredText(args, "profileId");
        String mode = optionalText(args, "mode");
        if (mode != null && !"snapshot".equals(mode)) {
            throw malformed("hosted source creation supports snapshot mode only");
        }
        String description = optionalText(args, "description");
        HostedMcpSourceProfile profile = profiles.find(profileId)
                .orElseThrow(() -> malformed("unknown hosted source profile"));
        Metadata metadata = description == null ? null : new Metadata(Map.of(), description);
        SourceInput input = new SourceInput(id, metadata, profile.connector(), profile.config(), "snapshot",
                null, null, null, null, null, List.of());

        enforceWriteDeadline(request);
        try {
            SourceView created = sources.create(request.subject(), input);
            auditLog(request, ControlOperations.SOURCE_CREATE, created.id(), "created");
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("id", created.id());
            body.put("connector", created.connector());
            body.put("mode", "snapshot");
            body.put("profileId", profile.id());
            body.put("contentHash", created.contentHash());
            body.put("callId", request.callId());
            return body;
        } catch (TapstateException failure) {
            auditLog(request, ControlOperations.SOURCE_CREATE, id, failure.code().code());
            throw failure;
        }
    }

    private Map<String, Object> createDraft(HostedMcpCredentialVerifier.VerifiedRequest request,
            Map<String, Object> args) {
        PipelineDraft draft = HostedMcpDraftJson.readForCreate(json, args, request.subject());
        enforceWriteDeadline(request);
        try {
            PipelineDraftMutation outcome = drafts.create(request.subject(), draft);
            refuse(outcome, draft.pipelineId());
            PipelineDraft created = drafts.find(draft.pipelineId())
                    .orElseThrow(() -> draftError(PipelineDraftError.NOT_FOUND, draft.pipelineId()));
            auditLog(request, ControlOperations.PIPELINE_DRAFT_CREATE, created.pipelineId(), "created");
            return draftMutationBody(created, request.callId());
        } catch (TapstateException failure) {
            auditLog(request, ControlOperations.PIPELINE_DRAFT_CREATE, draft.pipelineId(), failure.code().code());
            throw failure;
        }
    }

    private Map<String, Object> replaceDraft(HostedMcpCredentialVerifier.VerifiedRequest request,
            Map<String, Object> args) {
        String pipelineId = requiredText(args, "pipelineId");
        long expectedRevision = positiveLong(args, "expectedRevision");
        PipelineDraft replacement = HostedMcpDraftJson.readForReplace(
                json, args, pipelineId, expectedRevision + 1, request.subject());
        enforceWriteDeadline(request);
        try {
            PipelineDraftMutation outcome = drafts.save(request.subject(), pipelineId, expectedRevision, replacement);
            refuse(outcome, pipelineId);
            PipelineDraft updated = drafts.find(pipelineId)
                    .orElseThrow(() -> draftError(PipelineDraftError.NOT_FOUND, pipelineId));
            auditLog(request, ControlOperations.PIPELINE_DRAFT_REPLACE, updated.pipelineId(), "replaced");
            return draftMutationBody(updated, request.callId());
        } catch (TapstateException failure) {
            auditLog(request, ControlOperations.PIPELINE_DRAFT_REPLACE, pipelineId, failure.code().code());
            throw failure;
        }
    }

    private Map<String, Object> publishDraft(HostedMcpCredentialVerifier.VerifiedRequest request,
            Map<String, Object> args) {
        rejectUnknownKeys(args, DRAFT_PUBLISH_KEYS);
        String pipelineId = requiredText(args, "pipelineId");
        long revision = positiveLong(args, "revision");
        String expectedArtifactHash = optionalNullableString(args, "expectedArtifactHash");
        enforceWriteDeadline(request);
        try {
            PipelineDraftService.PublishResult result = drafts.publish(
                    pipelineId, revision, expectedArtifactHash, request.subject());
            refuse(result.mutation(), pipelineId);
            auditLog(request, ControlOperations.PIPELINE_DRAFT_PUBLISH, pipelineId, "published");
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("pipelineId", pipelineId);
            body.put("revision", revision);
            body.put("artifactHash", result.artifactHash());
            body.put("published", true);
            body.put("state", "stopped");
            body.put("warnings", result.warnings().stream().map(w -> Map.of("code", w.code())).toList());
            body.put("callId", request.callId());
            putConsolePath(body, pipelineId);
            return body;
        } catch (TapstateException failure) {
            auditLog(request, ControlOperations.PIPELINE_DRAFT_PUBLISH, pipelineId, failure.code().code());
            throw failure;
        }
    }

    private void enforceWriteDeadline(HostedMcpCredentialVerifier.VerifiedRequest request) {
        beforeWriteDispatch.run();
        if (!clock.instant().isBefore(request.expiresAt())) {
            throw new TapstateException(ControlError.UNAUTHENTICATED, Map.of(), null);
        }
    }

    private static void auditLog(HostedMcpCredentialVerifier.VerifiedRequest request, Operation operation,
            String resourceId, String outcome) {
        LOG.log(System.Logger.Level.INFO,
                "Hosted MCP write: callId={0}, subject={1}, organizationId={2}, clusterId={3}, operation={4}, resourceId={5}, outcome={6}",
                request.callId(), request.subject(), request.organizationId(), request.clusterId(),
                operation.id(), resourceId, outcome);
    }

    private static Map<String, Object> pipelineSummary(PipelineView view) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("id", view.id());
        body.put("contentHash", view.contentHash());
        body.put("sources", view.sources().stream().map(source -> {
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("id", source.id());
            if (source.connector() != null) {
                entry.put("connector", source.connector());
            }
            return entry;
        }).toList());
        body.put("state", view.status() == null
                ? "stopped"
                : view.status().state().name().toLowerCase(Locale.ROOT));
        putConsolePath(body, view.id());
        return body;
    }

    private static Map<String, Object> draftSummary(PipelineDraftSummary draft) {
        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("pipelineId", draft.pipelineId());
        summary.put("mode", draft.mode().name().toLowerCase(Locale.ROOT));
        summary.put("revision", draft.revision());
        if (draft.publishedDraftRevision() != null) {
            summary.put("publishedDraftRevision", draft.publishedDraftRevision());
        }
        return summary;
    }

    private static Map<String, Object> draftMutationBody(PipelineDraft draft, String callId) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("pipelineId", draft.pipelineId());
        body.put("mode", draft.mode().name().toLowerCase(Locale.ROOT));
        body.put("revision", draft.revision());
        if (draft.baseArtifactHash() != null) {
            body.put("baseArtifactHash", draft.baseArtifactHash());
        }
        if (draft.publishedDraftRevision() != null) {
            body.put("publishedDraftRevision", draft.publishedDraftRevision());
        }
        if (draft.publishedArtifactHash() != null) {
            body.put("publishedArtifactHash", draft.publishedArtifactHash());
        }
        body.put("updatedAt", draft.updatedAt().toString());
        body.put("updatedBy", draft.updatedBy());
        body.put("callId", callId);
        putConsolePath(body, draft.pipelineId());
        return body;
    }

    private static void putConsolePath(Map<String, Object> body, String pipelineId) {
        if (pipelineId != null && SAFE_CONSOLE_ID.matcher(pipelineId).matches()) {
            body.put("consolePath", "/pipelines/" + pipelineId + "/build");
        }
    }

    private static void refuse(PipelineDraftMutation outcome, String pipelineId) {
        if (outcome == PipelineDraftMutation.CREATED || outcome == PipelineDraftMutation.REPLACED
                || outcome == PipelineDraftMutation.DELETED || outcome == PipelineDraftMutation.PUBLISHED) {
            return;
        }
        PipelineDraftError error = switch (outcome) {
            case NOT_FOUND -> PipelineDraftError.NOT_FOUND;
            case ALREADY_EXISTS -> PipelineDraftError.ALREADY_EXISTS;
            case REVISION_CONFLICT -> PipelineDraftError.REVISION_CONFLICT;
            case MODE_CONFLICT -> PipelineDraftError.MODE_CONFLICT;
            case ARTIFACT_CONFLICT -> PipelineDraftError.ARTIFACT_CONFLICT;
            default -> throw new IllegalStateException("Unexpected draft mutation outcome: " + outcome);
        };
        throw draftError(error, pipelineId);
    }

    private static TapstateException draftError(PipelineDraftError error, String pipelineId) {
        return new TapstateException(error, Map.of("id", pipelineId), null);
    }

    private static void rejectUnknownKeys(Map<String, Object> arguments, Set<String> allowed) {
        for (String key : arguments.keySet()) {
            if (!allowed.contains(key)) {
                throw malformed("unsupported argument: " + key);
            }
        }
    }

    private static String requiredText(Map<String, Object> arguments, String field) {
        Object value = arguments.get(field);
        if (!(value instanceof String text) || text.isBlank()) {
            throw malformed(field + " must be non-blank");
        }
        return text;
    }

    private static String optionalText(Map<String, Object> arguments, String field) {
        Object value = arguments.get(field);
        if (value == null) {
            return null;
        }
        if (!(value instanceof String text) || text.isBlank()) {
            throw malformed(field + " must be a non-blank string");
        }
        return text;
    }

    private static String optionalNullableString(Map<String, Object> arguments, String field) {
        Object value = arguments.get(field);
        if (value == null) {
            return null;
        }
        if (!(value instanceof String text) || text.isBlank()) {
            throw malformed(field + " must be a non-blank string or null");
        }
        return text;
    }

    private static long positiveLong(Map<String, Object> arguments, String field) {
        Object value = arguments.get(field);
        if (!(value instanceof Number number)) {
            throw malformed(field + " must be a positive integer");
        }
        try {
            long parsed = new BigDecimal(number.toString()).longValueExact();
            if (parsed < 1) {
                throw malformed(field + " must be a positive integer");
            }
            return parsed;
        } catch (NumberFormatException | ArithmeticException invalid) {
            throw new TapstateException(ControlError.MALFORMED_REQUEST,
                    Map.of("reason", field + " must be a positive integer"), invalid);
        }
    }

    private static int bound(Map<String, Object> arguments, String name, int fallback, int minimum, int maximum) {
        Object value = arguments.get(name);
        if (value == null) {
            return fallback;
        }
        if (!(value instanceof Number number) || number.doubleValue() != number.longValue()
                || number.longValue() < minimum || number.longValue() > maximum) {
            throw malformed(name + " is outside its supported range");
        }
        return number.intValue();
    }

    private static TapstateException malformed(String reason) {
        return new TapstateException(ControlError.MALFORMED_REQUEST, Map.of("reason", reason), null);
    }
}
