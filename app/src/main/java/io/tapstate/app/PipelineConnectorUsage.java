package io.tapstate.app;

import io.tapstate.control.core.ConnectorUsageQuery;
import io.tapstate.control.core.ControlError;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.SourceResource;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.ConnectorRunBindings;
import io.tapstate.spi.store.PipelineDraftStore;
import io.tapstate.spi.store.PipelineIntentStore;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/** Reads effective CONFIG bindings without opening JARs or exposing recovery note contents. */
final class PipelineConnectorUsage implements ConnectorUsageQuery {
    private final PipelineIntentStore intents;
    private final PipelineDraftStore drafts;
    private final Runnable active;
    private final ArtifactStore artifacts;
    private final PipelineConnectorExecutions executions;

    PipelineConnectorUsage(PipelineIntentStore intents, PipelineDraftStore drafts, Runnable active,
            ArtifactStore artifacts, PipelineConnectorExecutions executions) {
        this.artifacts = artifacts;
        this.executions = executions;
        this.intents = Objects.requireNonNull(intents);
        this.drafts = Objects.requireNonNull(drafts);
        this.active = Objects.requireNonNull(active);
    }

    @Override public List<Version> forPipeline(String pipelineId) {
        active.run();
        var current = intents.connectorBindings().loadCurrent(pipelineId);
        active.run();
        var result = current.map(this::versions).orElseGet(List::of);
        active.run();
        return result;
    }

    @Override public Page usages(String connectorId, String sha256, String search, int page, int pageSize) {
        if (connectorId == null || connectorId.isBlank() || sha256 == null || !sha256.matches("[a-f0-9]{64}"))
            throw malformed("a connector id and lowercase SHA-256 are required");
        if (page < 1 || pageSize < 1 || pageSize > 100) throw malformed("page must be positive and pageSize between 1 and 100");
        active.run();
        var bindings = intents.connectorBindings().loadAll();
        var names = new HashMap<String, String>();
        for (var draft : drafts.listSummaries())
            if (draft.name() != null && !draft.name().isBlank()) names.put(draft.pipelineId(), draft.name());
        String query = search == null ? "" : search.strip().toLowerCase(Locale.ROOT);
        var rows = new ArrayList<Pipeline>();
        for (var entry : bindings.entrySet()) {
            String id = entry.getKey(), name = names.getOrDefault(id, id);
            if (!id.toLowerCase(Locale.ROOT).contains(query) && !name.toLowerCase(Locale.ROOT).contains(query)) continue;
            var current = versions(entry.getValue()).stream()
                    .filter(value -> value.connectorId().equals(connectorId) && value.sha256().equals(sha256)).toList();
            if (current.isEmpty()) continue;
            rows.add(new Pipeline(id, name, current));
        }
        rows.sort(Comparator.comparing(Pipeline::pipelineId));
        long offset = (long) (page - 1) * pageSize;
        List<Pipeline> selected = offset >= rows.size() ? List.of()
                : rows.subList((int) offset, (int) Math.min(rows.size(), offset + pageSize));
        active.run();
        return new Page(page, pageSize, rows.size(), selected);
    }

    private List<Version> versions(ConnectorRunBindings state) {
        var versions = new ArrayList<Version>();
        for (var value : state.effective())
            versions.add(new Version(value.nodeId(), value.purpose(), value.connectorId(),
                    value.version(), value.sha256(), value.captureId(), value.chainId()));
        if (state.effectiveIntentRevision() > 0) try {
            var resource = artifacts.get(state.scope().pipelineId()).orElse(null);
            if (resource instanceof PipelineResource pipeline) {
                for (var ref : pipeline.sources()) {
                    if (!(ref instanceof SourceRef.Spec spec) || !Boolean.TRUE.equals(spec.srs())
                            || state.find(ref.binding(), PipelineNode.Purpose.CAPTURE).isPresent()) continue;
                    if (artifacts.get(ref.id()).orElse(null) instanceof SourceResource source)
                        executions.replacementVersion(state.scope(), ref, source, active).ifPresent(versions::add);
                }
            }
        } catch (TapstateException unavailable) {
            // Replacement evidence is optional. Keep the effective bindings, but never mask a lost business scope.
            active.run();
        }
        return versions.stream()
                .sorted(Comparator.comparing(Version::purpose).thenComparing(Version::nodeId)).toList();
    }

    private static TapstateException malformed(String reason) {
        return new TapstateException(ControlError.MALFORMED_REQUEST, Map.of("reason", reason), null);
    }
}
