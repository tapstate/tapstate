package io.tapstate.hostedmcp;

import io.tapstate.control.core.AuditContext;
import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.ControlOperations;
import io.tapstate.control.core.Operation;
import io.tapstate.control.core.PipelineDraftService;
import io.tapstate.control.core.PipelineViewService;
import io.tapstate.control.core.SourceProjectionService;
import io.tapstate.spi.store.PipelineDraftSummary;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/** Projects control reads without Source settings or executable Pipeline content. */
public final class HostedMcpReads implements HostedMcpReadAccess {
    private static final String ITEMS = "items";
    private final SourceProjectionService sources;
    private final PipelineViewService pipelines;
    private final PipelineDraftService drafts;
    private final AuditGate audit;

    public HostedMcpReads(SourceProjectionService sources, PipelineViewService pipelines, PipelineDraftService drafts,
            AuditGate audit) {
        this.sources = sources;
        this.pipelines = pipelines;
        this.drafts = drafts;
        this.audit = audit;
    }

    @Override
    public Object execute(String subject, String clusterId, Operation operation, int offset, int limit) {
        return audit.dispatch(operation, new AuditContext(subject, clusterId), () -> {
            if (operation == ControlOperations.SOURCE_LIST) {
                return Map.of(ITEMS, sources.list().stream().skip(offset).limit(limit)
                        .map(source -> Map.of("id", source.id(), "connector", source.connector())).toList());
            }
            if (operation == ControlOperations.PIPELINE_DRAFT_LIST) {
                return Map.of(ITEMS, drafts.listSummaries(offset, limit).stream()
                        .map(HostedMcpReads::draftSummary).toList());
            }
            if (operation != ControlOperations.PIPELINE_LIST) {
                throw new IllegalStateException("Unsupported hosted read operation");
            }
            return Map.of(ITEMS, pipelines.list(offset, limit).stream()
                    .map(pipeline -> Map.of("id", pipeline.id(), "contentHash", pipeline.contentHash())).toList());
        });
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
}
