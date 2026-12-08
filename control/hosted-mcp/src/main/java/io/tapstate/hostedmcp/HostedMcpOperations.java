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
import io.tapstate.control.core.SourceError;
import io.tapstate.control.core.SourceInput;
import io.tapstate.control.core.SourceProjectionService;
import io.tapstate.control.core.SourceTableDraft;
import io.tapstate.control.core.SourceTableView;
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
import java.util.ArrayList;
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
    private static final String LIMIT = "limit";
    private static final String OFFSET = "offset";
    private static final String PROFILE_ID = "profileId";
    private static final String PIPELINE_ID = "pipelineId";
    private static final String REVISION = "revision";
    private static final String ITEMS = "items";
    private static final String CONNECTOR = "connector";
    private static final String CONTENT_HASH = "contentHash";
    private static final String SNAPSHOT = "snapshot";
    private static final String CALL_ID = "callId";
    private static final String DESCRIPTION = "description";
    private static final String TABLES = "tables";
    private static final String EXPECTED_CONTENT_HASH = "expectedContentHash";
    private static final String STOPPED = "stopped";
    private static final String MUST_BE_POSITIVE_INT = " must be a positive integer";
    private static final Set<String> LIST_KEYS = Set.of(LIMIT, OFFSET);
    private static final Set<String> ID_ONLY_KEYS = Set.of("id");
    private static final Set<String> SOURCE_CREATE_KEYS = Set.of("id", PROFILE_ID, "mode", DESCRIPTION, TABLES);
    private static final Set<String> SOURCE_UPDATE_KEYS =
            Set.of("id", EXPECTED_CONTENT_HASH, PROFILE_ID, "mode", DESCRIPTION, TABLES);
    private static final Set<String> TABLE_ENTRY_KEYS = Set.of("type", "name", "pattern", "filter", "pk");
    private static final Set<String> DRAFT_GET_KEYS = Set.of(PIPELINE_ID);
    private static final Set<String> DRAFT_PREVIEW_KEYS = Set.of(PIPELINE_ID, REVISION);
    private static final Set<String> DRAFT_PUBLISH_KEYS = Set.of(PIPELINE_ID, REVISION);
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
        this(sources, pipelines, drafts, audit, profiles, clock, () -> { });
    }

    HostedMcpOperations(SourceProjectionService sources, PipelineViewService pipelines,
            PipelineDraftService drafts, AuditGate audit, HostedMcpSourceProfiles profiles, Clock clock,
            Runnable beforeWriteDispatch) {
        this.sources = sources;
        this.pipelines = pipelines;
        this.drafts = drafts;
        this.audit = Objects.requireNonNull(audit, "audit");
        this.profiles = Objects.requireNonNull(profiles, "profiles");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.json = HostedMcpDraftJson.strictMapper();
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
        return audit.dispatch(operation, new AuditContext(request.subject(), request.clusterId()),
                () -> dispatchRead(operation, args));
    }

    private Object dispatchRead(Operation operation, Map<String, Object> args) {
        if (operation == ControlOperations.SOURCE_LIST) {
            return listSources(args);
        }
        if (operation == ControlOperations.SOURCE_GET) {
            rejectUnknownKeys(args, ID_ONLY_KEYS);
            return sourceSummary(sources.get(requiredText(args, "id")));
        }
        if (operation == HostedMcpTools.SOURCE_PROFILE_LIST) {
            rejectUnknownKeys(args, Set.of());
            return Map.of(ITEMS, profiles.summaries());
        }
        if (operation == ControlOperations.PIPELINE_LIST) {
            return listPipelines(args);
        }
        if (operation == ControlOperations.PIPELINE_GET) {
            rejectUnknownKeys(args, ID_ONLY_KEYS);
            return pipelineSummary(pipelines.get(requiredText(args, "id")));
        }
        if (operation == ControlOperations.PIPELINE_DRAFT_LIST) {
            return listDrafts(args);
        }
        if (operation == ControlOperations.PIPELINE_DRAFT_GET) {
            return getDraft(args);
        }
        if (operation == ControlOperations.PIPELINE_DRAFT_PREVIEW) {
            return previewDraft(args);
        }
        throw new IllegalStateException("Unsupported hosted read operation: " + operation.id());
    }

    private Map<String, Object> listSources(Map<String, Object> args) {
        rejectUnknownKeys(args, LIST_KEYS);
        int offset = bound(args, OFFSET, 0, 0, Integer.MAX_VALUE);
        int limit = bound(args, LIMIT, ListBounds.DEFAULT_LIMIT, 1, ListBounds.MAX_LIMIT);
        return Map.of(ITEMS, sources.list().stream().skip(offset).limit(limit)
                .map(source -> Map.of("id", source.id(), CONNECTOR, source.connector())).toList());
    }

    private Map<String, Object> listPipelines(Map<String, Object> args) {
        rejectUnknownKeys(args, LIST_KEYS);
        int offset = bound(args, OFFSET, 0, 0, Integer.MAX_VALUE);
        int limit = bound(args, LIMIT, ListBounds.DEFAULT_LIMIT, 1, ListBounds.MAX_LIMIT);
        return Map.of(ITEMS, pipelines.list(offset, limit).stream()
                .map(pipeline -> Map.of("id", pipeline.id(), CONTENT_HASH, pipeline.contentHash())).toList());
    }

    private Map<String, Object> listDrafts(Map<String, Object> args) {
        rejectUnknownKeys(args, LIST_KEYS);
        int offset = bound(args, OFFSET, 0, 0, Integer.MAX_VALUE);
        int limit = bound(args, LIMIT, ListBounds.DEFAULT_LIMIT, 1, ListBounds.MAX_LIMIT);
        return Map.of(ITEMS, drafts.listSummaries(offset, limit).stream()
                .map(HostedMcpOperations::draftSummary).toList());
    }

    private Map<String, Object> getDraft(Map<String, Object> args) {
        rejectUnknownKeys(args, DRAFT_GET_KEYS);
        String pipelineId = requiredText(args, PIPELINE_ID);
        PipelineDraft draft = drafts.find(pipelineId)
                .orElseThrow(() -> draftError(PipelineDraftError.NOT_FOUND, pipelineId));
        Map<String, Object> body = HostedMcpDraftJson.write(json, draft);
        putConsolePath(body, draft.pipelineId());
        return body;
    }

    private Map<String, Object> previewDraft(Map<String, Object> args) {
        rejectUnknownKeys(args, DRAFT_PREVIEW_KEYS);
        String pipelineId = requiredText(args, PIPELINE_ID);
        long revision = positiveLong(args, REVISION);
        PipelineResource artifact = drafts.preview(pipelineId, revision);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put(PIPELINE_ID, pipelineId);
        body.put(REVISION, revision);
        body.put("dsl", new CanonicalWriter().write(artifact));
        putConsolePath(body, pipelineId);
        return body;
    }

    private Object executeWrite(HostedMcpCredentialVerifier.VerifiedRequest request, Operation operation,
            Map<String, Object> args) {
        if (!request.hasScope(HostedMcpCredentialVerifier.WRITE_SCOPE)) {
            throw new TapstateException(ControlError.FORBIDDEN, Map.of(), null);
        }
        if (operation == ControlOperations.SOURCE_CREATE) {
            return createSource(request, args);
        }
        if (operation == ControlOperations.SOURCE_UPDATE) {
            return updateSource(request, args);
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
        String profileId = requiredText(args, PROFILE_ID);
        String mode = optionalText(args, "mode");
        if (mode != null && !SNAPSHOT.equals(mode)) {
            throw malformed("hosted source creation supports snapshot mode only");
        }
        String description = optionalText(args, DESCRIPTION);
        List<SourceTableDraft> tables = args.containsKey(TABLES) ? parseTables(args.get(TABLES)) : null;
        HostedMcpSourceProfile profile = profiles.find(profileId)
                .orElseThrow(() -> malformed("unknown hosted source profile"));
        Metadata metadata = description == null ? null : new Metadata(Map.of(), description);
        SourceInput input = new SourceInput(id, metadata, profile.connector(), profile.config(), SNAPSHOT,
                tables, null, null, null, null, List.of());

        enforceWriteDeadline(request);
        try {
            SourceView created = sources.create(request.subject(), input);
            auditLog(request, ControlOperations.SOURCE_CREATE, created.id(), "created");
            return sourceMutationBody(created, profile.id(), request.callId());
        } catch (TapstateException failure) {
            auditLog(request, ControlOperations.SOURCE_CREATE, id, failure.code().code());
            throw failure;
        }
    }

    private Map<String, Object> updateSource(HostedMcpCredentialVerifier.VerifiedRequest request,
            Map<String, Object> args) {
        rejectUnknownKeys(args, SOURCE_UPDATE_KEYS);
        String id = requiredText(args, "id");
        String expectedContentHash = requiredText(args, EXPECTED_CONTENT_HASH);
        String profileId = optionalText(args, PROFILE_ID);
        String requestedMode = optionalText(args, "mode");
        if (requestedMode != null && !SNAPSHOT.equals(requestedMode)) {
            throw malformed("hosted source updates support snapshot mode only");
        }
        List<SourceTableDraft> requestedTables = args.containsKey(TABLES) ? parseTables(args.get(TABLES)) : null;
        HostedMcpSourceProfile profile = profileId == null ? null : profiles.find(profileId)
                .orElseThrow(() -> malformed("unknown hosted source profile"));

        enforceWriteDeadline(request);
        try {
            SourceView current = sources.get(id);
            if (!expectedContentHash.equals(current.contentHash())) {
                throw new TapstateException(SourceError.VERSION_CONFLICT, Map.of("id", id), null);
            }
            SourceInput input = buildUpdatedSourceInput(id, args, current, profile, requestedTables);
            checkWriteDeadline(request);
            SourceView updated = sources.replace(request.subject(), id, expectedContentHash, input);
            auditLog(request, ControlOperations.SOURCE_UPDATE, updated.id(), "updated");
            return sourceMutationBody(updated, profileId, request.callId());
        } catch (TapstateException failure) {
            auditLog(request, ControlOperations.SOURCE_UPDATE, id, failure.code().code());
            throw failure;
        }
    }

    private SourceInput buildUpdatedSourceInput(String id, Map<String, Object> args, SourceView current,
            HostedMcpSourceProfile profile, List<SourceTableDraft> requestedTables) {
        if (!SNAPSHOT.equals(current.mode())) {
            throw malformed("hosted source updates support snapshot Sources only");
        }
        String connector;
        Map<String, Object> config;
        List<String> clearSecrets;
        if (profile != null) {
            connector = profile.connector();
            config = profile.config();
            clearSecrets = connector.equals(current.connector())
                    ? secretsMissingFromProfile(current.configuredSecrets(), config)
                    : List.of();
        } else {
            connector = current.connector();
            config = current.config();
            clearSecrets = List.of();
        }
        Metadata metadata = resolveUpdatedMetadata(current.metadata(), args);
        List<SourceTableDraft> tables = args.containsKey(TABLES) ? requestedTables : toTableDrafts(current.tables());
        return new SourceInput(id, metadata, connector, config, SNAPSHOT, tables, null,
                current.srs(), current.execution(), current.experimental(), clearSecrets);
    }

    private static Metadata resolveUpdatedMetadata(Metadata current, Map<String, Object> args) {
        if (!args.containsKey(DESCRIPTION)) {
            return current;
        }
        String description = optionalText(args, DESCRIPTION);
        if (current == null) {
            return description == null ? null : new Metadata(Map.of(), description);
        }
        return new Metadata(current.labels(), description, current.cloud(), current.userId());
    }

    private static List<String> secretsMissingFromProfile(List<String> configuredSecrets, Map<String, Object> config) {
        return configuredSecrets.stream()
                .filter(secret -> !hasConfigPath(config, secret))
                .toList();
    }

    private static boolean hasConfigPath(Map<String, Object> config, String dottedPath) {
        Object cursor = config;
        for (String segment : dottedPath.split("\\.")) {
            if (!(cursor instanceof Map<?, ?> map) || !map.containsKey(segment) || map.get(segment) == null) {
                return false;
            }
            cursor = map.get(segment);
        }
        return true;
    }

    private Map<String, Object> createDraft(HostedMcpCredentialVerifier.VerifiedRequest request,
            Map<String, Object> args) {
        PipelineDraft draft = HostedMcpDraftJson.readForCreate(json, args, request.subject());
        enforceWriteDeadline(request);
        try {
            PipelineDraftService.WriteResult outcome = drafts.createDraft(request.subject(), draft);
            refuse(outcome.mutation(), draft.pipelineId());
            PipelineDraft created = Objects.requireNonNull(outcome.draft(), "created draft");
            auditLog(request, ControlOperations.PIPELINE_DRAFT_CREATE, created.pipelineId(), "created");
            return draftMutationBody(created, request.callId());
        } catch (TapstateException failure) {
            auditLog(request, ControlOperations.PIPELINE_DRAFT_CREATE, draft.pipelineId(), failure.code().code());
            throw failure;
        }
    }

    private Map<String, Object> replaceDraft(HostedMcpCredentialVerifier.VerifiedRequest request,
            Map<String, Object> args) {
        String pipelineId = requiredText(args, PIPELINE_ID);
        long expectedRevision = positiveLong(args, "expectedRevision");
        long candidateRevision = expectedRevision == Long.MAX_VALUE ? expectedRevision : expectedRevision + 1;
        PipelineDraft replacement = HostedMcpDraftJson.readForReplace(
                json, args, pipelineId, candidateRevision, request.subject());
        enforceWriteDeadline(request);
        try {
            PipelineDraftService.WriteResult outcome = drafts.saveDraft(
                    request.subject(), pipelineId, expectedRevision, replacement);
            refuse(outcome.mutation(), pipelineId);
            PipelineDraft updated = Objects.requireNonNull(outcome.draft(), "updated draft");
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
        String pipelineId = requiredText(args, PIPELINE_ID);
        long revision = positiveLong(args, REVISION);
        enforceWriteDeadline(request);
        try {
            PipelineDraftService.PublishResult result = drafts.publishFirst(
                    pipelineId, revision, request.subject());
            refuse(result.mutation(), pipelineId);
            auditLog(request, ControlOperations.PIPELINE_DRAFT_PUBLISH, pipelineId, "published");
            Map<String, Object> body = new LinkedHashMap<>();
            body.put(PIPELINE_ID, pipelineId);
            body.put(REVISION, revision);
            body.put("artifactHash", result.artifactHash());
            body.put("published", true);
            body.put("state", STOPPED);
            body.put("warnings", result.warnings().stream().map(w -> Map.of("code", w.code())).toList());
            body.put(CALL_ID, request.callId());
            putConsolePath(body, pipelineId);
            return body;
        } catch (TapstateException failure) {
            auditLog(request, ControlOperations.PIPELINE_DRAFT_PUBLISH, pipelineId, failure.code().code());
            throw failure;
        }
    }

    private void enforceWriteDeadline(HostedMcpCredentialVerifier.VerifiedRequest request) {
        beforeWriteDispatch.run();
        checkWriteDeadline(request);
    }

    private void checkWriteDeadline(HostedMcpCredentialVerifier.VerifiedRequest request) {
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

    private static Map<String, Object> sourceSummary(SourceView view) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("id", view.id());
        body.put(CONNECTOR, view.connector());
        if (view.mode() != null) {
            body.put("mode", view.mode());
        }
        if (view.metadata() != null && view.metadata().description() != null) {
            body.put(DESCRIPTION, view.metadata().description());
        }
        if (view.tables() != null) {
            body.put(TABLES, view.tables().stream().map(HostedMcpOperations::tableSummary).toList());
        }
        body.put(CONTENT_HASH, view.contentHash());
        return body;
    }

    private static Map<String, Object> sourceMutationBody(SourceView view, String profileId, String callId) {
        Map<String, Object> body = sourceSummary(view);
        if (profileId != null) {
            body.put(PROFILE_ID, profileId);
        }
        body.put(CALL_ID, callId);
        return body;
    }

    private static Map<String, Object> tableSummary(SourceTableView table) {
        Map<String, Object> item = new LinkedHashMap<>();
        item.put("type", table.type());
        if (table.name() != null) {
            item.put("name", table.name());
        }
        if (table.pattern() != null) {
            item.put("pattern", table.pattern());
        }
        if (table.filter() != null) {
            item.put("filter", table.filter());
        }
        if (table.pk() != null) {
            item.put("pk", table.pk());
        }
        return item;
    }

    private static List<SourceTableDraft> toTableDrafts(List<SourceTableView> tables) {
        if (tables == null) {
            return null;
        }
        return tables.stream()
                .map(t -> new SourceTableDraft(t.type(), t.name(), t.pattern(), t.filter(), t.pk(), t.options()))
                .toList();
    }

    private static List<SourceTableDraft> parseTables(Object raw) {
        if (raw == null) {
            return null;
        }
        if (!(raw instanceof List<?> items)) {
            throw malformed("tables must be an array or null");
        }
        List<SourceTableDraft> parsed = new ArrayList<>(items.size());
        for (Object item : items) {
            parsed.add(parseTableEntry(item));
        }
        return List.copyOf(parsed);
    }

    @SuppressWarnings("unchecked")
    private static SourceTableDraft parseTableEntry(Object item) {
        if (!(item instanceof Map<?, ?> rawMap)) {
            throw malformed("each table selector must be an object");
        }
        Map<String, Object> entry = (Map<String, Object>) rawMap;
        rejectUnknownKeys(entry, TABLE_ENTRY_KEYS);
        String type = requiredText(entry, "type");
        String name = optionalText(entry, "name");
        String pattern = optionalText(entry, "pattern");
        String filter = optionalText(entry, "filter");
        List<String> pk = parsePk(entry.get("pk"));
        return new SourceTableDraft(type, name, pattern, filter, pk, null);
    }

    private static List<String> parsePk(Object rawPk) {
        if (rawPk == null) {
            return null;
        }
        if (!(rawPk instanceof List<?> pkItems)) {
            throw malformed("table pk must be an array of column names");
        }
        List<String> columns = new ArrayList<>(pkItems.size());
        for (Object col : pkItems) {
            if (!(col instanceof String text) || text.isBlank()) {
                throw malformed("table pk entries must be non-blank strings");
            }
            columns.add(text);
        }
        return List.copyOf(columns);
    }

    private static String lifecycleState(PipelineView view) {
        return view.status() == null
                ? STOPPED
                : view.status().state().name().toLowerCase(Locale.ROOT);
    }

    private static Map<String, Object> pipelineSummary(PipelineView view) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("id", view.id());
        body.put(CONTENT_HASH, view.contentHash());
        body.put("sources", view.sources().stream().map(source -> {
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("id", source.id());
            if (source.connector() != null) {
                entry.put(CONNECTOR, source.connector());
            }
            return entry;
        }).toList());
        body.put("state", lifecycleState(view));
        putConsolePath(body, view.id());
        return body;
    }

    private static Map<String, Object> draftSummary(PipelineDraftSummary draft) {
        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put(PIPELINE_ID, draft.pipelineId());
        summary.put("mode", draft.mode().name().toLowerCase(Locale.ROOT));
        summary.put(REVISION, draft.revision());
        if (draft.publishedDraftRevision() != null) {
            summary.put("publishedDraftRevision", draft.publishedDraftRevision());
        }
        return summary;
    }

    private static Map<String, Object> draftMutationBody(PipelineDraft draft, String callId) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put(PIPELINE_ID, draft.pipelineId());
        body.put("mode", draft.mode().name().toLowerCase(Locale.ROOT));
        body.put(REVISION, draft.revision());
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
        body.put(CALL_ID, callId);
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

    private static long positiveLong(Map<String, Object> arguments, String field) {
        Object value = arguments.get(field);
        if (!(value instanceof Number number)) {
            throw malformed(field + MUST_BE_POSITIVE_INT);
        }
        try {
            long parsed = new BigDecimal(number.toString()).longValueExact();
            if (parsed < 1) {
                throw malformed(field + MUST_BE_POSITIVE_INT);
            }
            return parsed;
        } catch (NumberFormatException | ArithmeticException invalid) {
            throw new TapstateException(ControlError.MALFORMED_REQUEST,
                    Map.of("reason", field + MUST_BE_POSITIVE_INT), invalid);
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
