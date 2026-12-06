package io.tapstate.hostedmcp;

import io.tapstate.control.core.AuditContext;
import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.ControlOperations;
import io.tapstate.control.core.Operation;
import io.tapstate.control.core.PipelineViewService;
import io.tapstate.control.core.SourceProjectionService;
import java.util.Map;

/** Projects control reads without Source settings or executable Pipeline content. */
public final class HostedMcpReads implements HostedMcpReadAccess {
    private final SourceProjectionService sources;
    private final PipelineViewService pipelines;
    private final AuditGate audit;

    public HostedMcpReads(SourceProjectionService sources, PipelineViewService pipelines, AuditGate audit) {
        this.sources = sources;
        this.pipelines = pipelines;
        this.audit = audit;
    }

    @Override
    public Object execute(String subject, String clusterId, Operation operation, int offset, int limit) {
        return audit.dispatch(operation, new AuditContext(subject, clusterId), () -> {
            if (operation == ControlOperations.SOURCE_LIST) {
                return Map.of("items", sources.list().stream().skip(offset).limit(limit)
                        .map(source -> Map.of("id", source.id(), "connector", source.connector())).toList());
            }
            if (operation != ControlOperations.PIPELINE_LIST) {
                throw new IllegalStateException("Unsupported hosted read operation");
            }
            return Map.of("items", pipelines.list(offset, limit).stream()
                    .map(pipeline -> Map.of("id", pipeline.id(), "contentHash", pipeline.contentHash())).toList());
        });
    }
}
