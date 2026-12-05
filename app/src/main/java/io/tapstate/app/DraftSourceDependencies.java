package io.tapstate.app;

import io.tapstate.spi.store.PipelineDraft;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/** Scope-local routing only. Replaying saved revisions after restart reconstructs the subscriptions. */
final class DraftSourceDependencies {
    private final Map<String, Set<String>> byPipeline = new HashMap<>();
    private final Map<String, Set<String>> bySource = new HashMap<>();

    synchronized void update(String pipeline, PipelineDraft draft) {
        var next = new HashSet<String>();
        if (draft != null && draft.mode() == PipelineDraft.Mode.DAG) {
            draft.graph().nodes().stream().filter(node -> "source".equals(node.type()))
                    .map(PipelineDraft.Node::sourceId).forEach(next::add);
        } else if (draft != null) {
            var wizard = draft.wizard();
            if (wizard.root() != null) next.add(wizard.root().sourceId());
            wizard.related().forEach(relation -> next.add(relation.sourceId()));
        }
        next.removeIf(source -> source == null || source.isBlank());
        var previous = byPipeline.getOrDefault(pipeline, Set.of());
        if (previous.equals(next)) return;
        for (var source : previous) {
            if (!next.contains(source)) {
                var subscribers = bySource.get(source);
                subscribers.remove(pipeline);
                if (subscribers.isEmpty()) bySource.remove(source);
            }
        }
        for (var source : next) {
            if (!previous.contains(source)) bySource.computeIfAbsent(source, ignored -> new HashSet<>()).add(pipeline);
        }
        if (next.isEmpty()) byPipeline.remove(pipeline); else byPipeline.put(pipeline, Set.copyOf(next));
    }

    synchronized Set<String> consumers(Iterable<String> sources) {
        var affected = new HashSet<String>();
        sources.forEach(source -> affected.addAll(bySource.getOrDefault(source, Set.of())));
        return affected;
    }

    synchronized Set<String> pipelines() { return Set.copyOf(byPipeline.keySet()); }
}
