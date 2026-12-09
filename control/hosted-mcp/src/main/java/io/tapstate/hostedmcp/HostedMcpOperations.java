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
import io.tapstate.control.core.SourceDraft;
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
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;
import tools.jackson.databind.json.JsonMapper;

/** Executes hosted MCP read and narrow authoring operations over the existing control services. */
public final class HostedMcpOperations implements HostedMcpAccess {

    private static final System.Logger LOG = System.getLogger(HostedMcpOperations.class.getName());
    private static final String LIMIT = "limit";
    private static final String OFFSET = "offset";
    private static final String PIPELINE_ID = "pipelineId";
    private static final String REVISION = "revision";
    private static final String ITEMS = "items";
    private static final String CONNECTOR = "connector";
    private static final String CONFIG = "config";
    private static final String MODE = "mode";
    private static final String METADATA = "metadata";
    private static final String CONTENT_HASH = "contentHash";
    private static final String CALL_ID = "callId";
    private static final String DESCRIPTION = "description";
    private static final String TABLES = "tables";
    private static final String OPTIONS = "options";
    private static final String SRS = "srs";
    private static final String EXECUTION = "execution";
    private static final String EXPERIMENTAL = "experimental";
    private static final String CLEAR_SECRETS = "clearSecrets";
    private static final String EXPECTED_CONTENT_HASH = "expectedContentHash";
    private static final String STOPPED = "stopped";
    private static final String MUST_BE_POSITIVE_INT = " must be a positive integer";
    private static final Set<String> LIST_KEYS = Set.of(LIMIT, OFFSET);
    private static final Set<String> ID_ONLY_KEYS = Set.of("id");
    private static final Set<String> SOURCE_CREATE_KEYS = Set.of(
            "id", METADATA, CONNECTOR, CONFIG, MODE, TABLES, OPTIONS, SRS, EXECUTION, EXPERIMENTAL, CLEAR_SECRETS);
    private static final Set<String> SOURCE_UPDATE_KEYS = Set.of(
            "id", EXPECTED_CONTENT_HASH, METADATA, CONNECTOR, CONFIG, MODE, TABLES,
            OPTIONS, SRS, EXECUTION, EXPERIMENTAL, CLEAR_SECRETS);
    private static final Set<String> METADATA_KEYS = Set.of("labels", DESCRIPTION);
    private static final Set<String> TABLE_ENTRY_KEYS = Set.of("type", "name", "pattern", "filter", "pk", OPTIONS);
    private static final Set<String> SRS_KEYS = Set.of("key", "retention", "schemaEvolution", "queryable", "enabled");
    private static final Set<String> DRAFT_GET_KEYS = Set.of(PIPELINE_ID);
    private static final Set<String> DRAFT_PREVIEW_KEYS = Set.of(PIPELINE_ID, REVISION);
    private static final Set<String> DRAFT_PUBLISH_KEYS = Set.of(PIPELINE_ID, REVISION);
    private static final Pattern SAFE_CONSOLE_ID = Pattern.compile("[A-Za-z0-9._-]+");

    private final SourceProjectionService sources;
    private final PipelineViewService pipelines;
    private final PipelineDraftService drafts;
    private final AuditGate audit;
    private final Clock clock;
    private final JsonMapper json;
    private final Runnable beforeWriteDispatch;

    public HostedMcpOperations(SourceProjectionService sources, PipelineViewService pipelines,
            PipelineDraftService drafts, AuditGate audit, Clock clock) {
        this(sources, pipelines, drafts, audit, clock, () -> { });
    }

    HostedMcpOperations(SourceProjectionService sources, PipelineViewService pipelines,
            PipelineDraftService drafts, AuditGate audit, Clock clock,
            Runnable beforeWriteDispatch) {
        this.sources = sources;
        this.pipelines = pipelines;
        this.drafts = drafts;
        this.audit = Objects.requireNonNull(audit, "audit");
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
        String connector = requiredText(args, CONNECTOR);
        Map<String, Object> config = requiredObject(args, CONFIG);
        String mode = optionalText(args, MODE);
        Metadata metadata = args.containsKey(METADATA) ? parseMetadata(args.get(METADATA), null) : null;
        List<SourceTableDraft> tables = args.containsKey(TABLES) ? parseTables(args.get(TABLES)) : null;
        Map<String, Object> options = args.containsKey(OPTIONS) ? optionalObject(args.get(OPTIONS), OPTIONS) : null;
        SourceDraft.SourceSrs srs = args.containsKey(SRS) ? parseSrs(args.get(SRS)) : null;
        Map<String, Object> execution = args.containsKey(EXECUTION)
                ? optionalObject(args.get(EXECUTION), EXECUTION) : null;
        Map<String, Object> experimental = args.containsKey(EXPERIMENTAL)
                ? optionalObject(args.get(EXPERIMENTAL), EXPERIMENTAL) : null;
        List<String> clearSecrets = args.containsKey(CLEAR_SECRETS)
                ? parseStringList(args.get(CLEAR_SECRETS), CLEAR_SECRETS) : List.of();
        SourceInput input = buildSourceInput(
                id, metadata, connector, config, mode, tables, options, srs, execution, experimental, clearSecrets);

        enforceWriteDeadline(request);
        try {
            SourceView created = sources.create(request.subject(), input);
            auditLog(request, ControlOperations.SOURCE_CREATE, created.id(), "created");
            return sourceMutationBody(created, request.callId());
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
        String requestedConnector = args.containsKey(CONNECTOR) ? requiredText(args, CONNECTOR) : null;
        Map<String, Object> requestedConfig = args.containsKey(CONFIG) ? requiredObject(args, CONFIG) : null;
        String requestedMode = args.containsKey(MODE) ? optionalText(args, MODE) : null;
        if (args.containsKey(METADATA)) {
            parseMetadata(args.get(METADATA), null);
        }
        List<SourceTableDraft> requestedTables = args.containsKey(TABLES) ? parseTables(args.get(TABLES)) : null;
        Map<String, Object> requestedOptions = args.containsKey(OPTIONS)
                ? optionalObject(args.get(OPTIONS), OPTIONS) : null;
        SourceDraft.SourceSrs requestedSrs = args.containsKey(SRS) ? parseSrs(args.get(SRS)) : null;
        Map<String, Object> requestedExecution = args.containsKey(EXECUTION)
                ? optionalObject(args.get(EXECUTION), EXECUTION) : null;
        Map<String, Object> requestedExperimental = args.containsKey(EXPERIMENTAL)
                ? optionalObject(args.get(EXPERIMENTAL), EXPERIMENTAL) : null;
        List<String> clearSecrets = args.containsKey(CLEAR_SECRETS)
                ? parseStringList(args.get(CLEAR_SECRETS), CLEAR_SECRETS) : List.of();

        enforceWriteDeadline(request);
        try {
            SourceView current = sources.get(id);
            if (!expectedContentHash.equals(current.contentHash())) {
                throw new TapstateException(SourceError.VERSION_CONFLICT, Map.of("id", id), null);
            }
            requireConfigWhenChangingConnector(requestedConnector, requestedConfig, current);
            String connector = requestedConnector != null ? requestedConnector : current.connector();
            Map<String, Object> config = requestedConfig != null ? requestedConfig : current.config();
            String mode = args.containsKey(MODE) ? requestedMode : current.mode();
            Metadata metadata = args.containsKey(METADATA)
                    ? parseMetadata(args.get(METADATA), current.metadata())
                    : current.metadata();
            List<SourceTableDraft> tables = args.containsKey(TABLES)
                    ? requestedTables : toTableDrafts(current.tables());
            SourceDraft.SourceSrs srs = args.containsKey(SRS) ? requestedSrs : current.srs();
            Map<String, Object> execution = args.containsKey(EXECUTION) ? requestedExecution : current.execution();
            Map<String, Object> experimental = args.containsKey(EXPERIMENTAL)
                    ? requestedExperimental : current.experimental();
            SourceInput input = buildSourceInput(id, metadata, connector, config, mode, tables,
                    requestedOptions, srs, execution, experimental, clearSecrets);
            checkWriteDeadline(request);
            SourceView updated = sources.replace(request.subject(), id, expectedContentHash, input);
            auditLog(request, ControlOperations.SOURCE_UPDATE, updated.id(), "updated");
            return sourceMutationBody(updated, request.callId());
        } catch (TapstateException failure) {
            auditLog(request, ControlOperations.SOURCE_UPDATE, id, failure.code().code());
            throw failure;
        }
    }

    private static void requireConfigWhenChangingConnector(
            String requestedConnector, Map<String, Object> requestedConfig, SourceView current) {
        if (requestedConnector != null
                && !requestedConnector.equals(current.connector())
                && requestedConfig == null) {
            throw malformed("changing connector requires supplying config");
        }
    }

    private static SourceInput buildSourceInput(
            String id, Metadata metadata, String connector, Map<String, Object> config, String mode,
            List<SourceTableDraft> tables, Map<String, Object> options, SourceDraft.SourceSrs srs,
            Map<String, Object> execution, Map<String, Object> experimental, List<String> clearSecrets) {
        try {
            return new SourceInput(id, metadata, connector, config, mode, tables, options, srs,
                    execution, experimental, clearSecrets);
        } catch (IllegalArgumentException invalid) {
            throw new TapstateException(ControlError.MALFORMED_REQUEST,
                    Map.of("reason", invalid.getMessage() == null ? "invalid source input" : invalid.getMessage()),
                    invalid);
        }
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
        if (view.metadata() != null) {
            Map<String, Object> metadata = metadataSummary(view.metadata());
            if (!metadata.isEmpty()) {
                body.put(METADATA, metadata);
            }
        }
        body.put(CONNECTOR, view.connector());
        body.put(CONFIG, view.config());
        body.put("configuredSecrets", view.configuredSecrets());
        if (view.mode() != null) {
            body.put(MODE, view.mode());
        }
        if (view.tables() != null) {
            body.put(TABLES, view.tables().stream().map(HostedMcpOperations::tableSummary).toList());
        }
        if (view.srs() != null) {
            body.put(SRS, srsSummary(view.srs()));
        }
        if (view.execution() != null) {
            body.put(EXECUTION, view.execution());
        }
        if (view.experimental() != null && !view.experimental().isEmpty()) {
            body.put(EXPERIMENTAL, view.experimental());
        }
        body.put(CONTENT_HASH, view.contentHash());
        return body;
    }

    private static Map<String, Object> sourceMutationBody(SourceView view, String callId) {
        Map<String, Object> body = sourceSummary(view);
        body.put(CALL_ID, callId);
        return body;
    }

    private static Map<String, Object> metadataSummary(Metadata metadata) {
        Map<String, Object> out = new LinkedHashMap<>();
        if (metadata.labels() != null && !metadata.labels().isEmpty()) {
            out.put("labels", metadata.labels());
        }
        if (metadata.description() != null) {
            out.put(DESCRIPTION, metadata.description());
        }
        return out;
    }

    private static Map<String, Object> srsSummary(SourceDraft.SourceSrs srs) {
        Map<String, Object> out = new LinkedHashMap<>();
        if (srs.key() != null) {
            out.put("key", srs.key());
        }
        if (srs.retention() != null) {
            out.put("retention", srs.retention());
        }
        if (srs.schemaEvolution() != null) {
            out.put("schemaEvolution", srs.schemaEvolution());
        }
        if (srs.queryable() != null) {
            out.put("queryable", srs.queryable());
        }
        if (srs.enabled() != null) {
            out.put("enabled", srs.enabled());
        }
        return out;
    }

    private static Metadata parseMetadata(Object raw, Metadata current) {
        if (raw == null) {
            if (current != null && (current.cloud() != null || current.userId() != null)) {
                return new Metadata(Map.of(), null, current.cloud(), current.userId());
            }
            return null;
        }
        if (!(raw instanceof Map<?, ?> rawMap)) {
            throw malformed("metadata must be an object or null");
        }
        Map<String, Object> entry = stringKeyMap(rawMap, METADATA);
        rejectUnknownKeys(entry, METADATA_KEYS);
        Map<String, String> labels = entry.containsKey("labels")
                ? parseLabels(entry.get("labels"))
                : currentLabels(current);
        String description = entry.containsKey(DESCRIPTION)
                ? parseDescription(entry.get(DESCRIPTION))
                : currentDescription(current);
        if (current != null && (current.cloud() != null || current.userId() != null)) {
            return new Metadata(labels, description, current.cloud(), current.userId());
        }
        return new Metadata(labels, description);
    }

    private static Map<String, String> currentLabels(Metadata current) {
        return current == null ? Map.of() : current.labels();
    }

    private static String currentDescription(Metadata current) {
        return current == null ? null : current.description();
    }

    private static String parseDescription(Object raw) {
        if (raw == null) {
            return null;
        }
        if (!(raw instanceof String text)) {
            throw malformed("metadata.description must be a string or null");
        }
        return text.isBlank() ? null : text;
    }

    private static Map<String, String> parseLabels(Object raw) {
        if (raw == null) {
            return Map.of();
        }
        if (!(raw instanceof Map<?, ?> rawMap)) {
            throw malformed("metadata.labels must be an object");
        }
        Map<String, String> labels = new LinkedHashMap<>();
        for (Map.Entry<?, ?> item : rawMap.entrySet()) {
            if (!(item.getKey() instanceof String key) || !(item.getValue() instanceof String value)) {
                throw malformed("metadata.labels entries must be string key/value pairs");
            }
            labels.put(key, value);
        }
        return Map.copyOf(labels);
    }

    private static SourceDraft.SourceSrs parseSrs(Object raw) {
        if (raw == null) {
            return null;
        }
        if (!(raw instanceof Map<?, ?> rawMap)) {
            throw malformed("srs must be an object or null");
        }
        Map<String, Object> entry = stringKeyMap(rawMap, SRS);
        rejectUnknownKeys(entry, SRS_KEYS);
        return new SourceDraft.SourceSrs(
                optionalText(entry, "key"),
                optionalText(entry, "retention"),
                optionalText(entry, "schemaEvolution"),
                optionalBoolean(entry, "queryable").orElse(null),
                optionalBoolean(entry, "enabled").orElse(null));
    }

    private static Map<String, Object> requiredObject(Map<String, Object> arguments, String field) {
        Object value = arguments.get(field);
        if (!(value instanceof Map<?, ?> rawMap)) {
            throw malformed(field + " must be an object");
        }
        return stringKeyMap(rawMap, field);
    }

    private static Map<String, Object> optionalObject(Object raw, String field) {
        if (raw == null) {
            return null;
        }
        if (!(raw instanceof Map<?, ?> rawMap)) {
            throw malformed(field + " must be an object or null");
        }
        return stringKeyMap(rawMap, field);
    }

    private static Map<String, Object> stringKeyMap(Map<?, ?> rawMap, String field) {
        Map<String, Object> copy = new LinkedHashMap<>();
        for (Map.Entry<?, ?> entry : rawMap.entrySet()) {
            if (!(entry.getKey() instanceof String key)) {
                throw malformed(field + " keys must be strings");
            }
            copy.put(key, entry.getValue());
        }
        return copy;
    }

    private static Optional<Boolean> optionalBoolean(Map<String, Object> arguments, String field) {
        Object value = arguments.get(field);
        if (value == null) {
            return Optional.empty();
        }
        if (!(value instanceof Boolean bool)) {
            throw malformed(field + " must be a boolean");
        }
        return Optional.of(bool);
    }

    private static List<String> parseStringList(Object raw, String field) {
        if (raw == null) {
            return List.of();
        }
        if (!(raw instanceof List<?> items)) {
            throw malformed(field + " must be an array of strings");
        }
        List<String> values = new ArrayList<>(items.size());
        for (Object item : items) {
            if (!(item instanceof String text) || text.isBlank()) {
                throw malformed(field + " entries must be non-blank strings");
            }
            values.add(text);
        }
        return List.copyOf(values);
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
        Map<String, Object> options = entry.containsKey(OPTIONS)
                ? optionalObject(entry.get(OPTIONS), "table.options") : null;
        return new SourceTableDraft(type, name, pattern, filter, pk, options);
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
