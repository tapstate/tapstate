package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.ReferenceGraph;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.SourceResource;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/** Read-only Pipeline projection over the generic artifact query path. */
public final class PipelineViewService {

    private final ArtifactQueryService artifacts;
    private final PipelineRepresentation representation;
    private final PipelineObservationQueryService observations;
    private final PipelineOutputNames outputNames;

    public PipelineViewService(ArtifactQueryService artifacts, PipelineRepresentation representation) {
        this(artifacts, representation, null);
    }

    public PipelineViewService(
            ArtifactQueryService artifacts,
            PipelineRepresentation representation,
            PipelineObservationQueryService observations) {
        this(artifacts, representation, observations, null);
    }

    public PipelineViewService(ArtifactQueryService artifacts, PipelineRepresentation representation,
            PipelineObservationQueryService observations, PipelineOutputNames outputNames) {
        this.outputNames = outputNames;
        this.artifacts = Objects.requireNonNull(artifacts, "artifacts");
        this.representation = Objects.requireNonNull(representation, "representation");
        this.observations = observations;
    }

    /** Lists stored Pipelines in stable id order. */
    public List<PipelineView> list() {
        return list(0, Integer.MAX_VALUE);
    }

    /** Lists one artifact-backed page, resolving Source summaries and output dependencies in O(1) batches. */
    public List<PipelineView> list(int offset, int limit) {
        if (offset < 0 || limit < 1) {
            throw new IllegalArgumentException("pipeline page offset must be non-negative and limit positive");
        }
        List<StoredResource> matching = artifacts.listResources("pipeline").stream()
                .filter(stored -> stored.resource() instanceof PipelineResource)
                .sorted(Comparator.comparing(stored -> stored.resource().id()))
                .toList();
        if (offset >= matching.size()) return List.of();
        int end = (int) Math.min((long) matching.size(), (long) offset + limit);
        var page = matching.subList(offset, end);
        var statuses = observations == null ? Map.<String, PipelineStatus>of()
                : observations.findStatuses(page.stream().map(stored -> stored.resource().id()).toList());
        var prefetched = prefetchPage(page);
        var outputs = outputResolver(prefetched);
        return page.stream().map(stored -> view(stored, statuses.get(stored.resource().id()), prefetched, outputs)).toList();
    }

    /** Returns the typed Pipeline view when the id resolves to a stored Pipeline. */
    public Optional<PipelineView> find(String id) {
        Objects.requireNonNull(id, "id");
        return artifacts.getResource("pipeline", id)
                .filter(stored -> stored.resource() instanceof PipelineResource)
                .map(this::view);
    }

    /** Returns a typed Pipeline view or the stable Pipeline not-found diagnostic. */
    public PipelineView get(String id) {
        Objects.requireNonNull(id, "id");
        return find(id).orElseThrow(() -> new TapstateException(
                PipelineError.NOT_FOUND, Map.of("id", id), null));
    }

    void requireDefinition(String id) {
        if (artifacts.getResource("pipeline", id).isEmpty()) {
            throw new TapstateException(PipelineError.NOT_FOUND, Map.of("id", id), null);
        }
    }

    private PipelineView view(StoredResource stored) {
        PipelineResource pipeline = pipeline(stored.resource());
        PipelineStatus status = observations == null ? null : observations.findStatuses(List.of(pipeline.id())).get(pipeline.id());
        var outputResources = new HashMap<String, Optional<Resource>>();
        var outputs = outputNames == null ? null : outputNames.forArtifactPage(id -> outputResources
                .computeIfAbsent(id, key -> artifacts.getResource(key).map(StoredResource::resource)));
        var sources = new HashMap<String, Optional<StoredResource>>();
        var view = representation.toView(pipeline, stored.contentHash(), sourceSummaries(pipeline, sources), status);
        return outputs == null ? view : view.withOutputTargets(outputs.apply(pipeline));
    }

    private PipelineView view(StoredResource stored, PipelineStatus status, PrefetchedPage prefetched,
            java.util.function.Function<PipelineResource, PipelineOutputNames.Result> outputs) {
        PipelineResource pipeline = pipeline(stored.resource());
        var view = representation.toView(pipeline, stored.contentHash(), sourceSummaries(pipeline, prefetched), status);
        return outputs == null ? view : view.withOutputTargets(outputs.apply(pipeline));
    }

    private java.util.function.Function<PipelineResource, PipelineOutputNames.Result> outputResolver(PrefetchedPage prefetched) {
        if (outputNames == null) return null;
        var fallback = new HashMap<String, Optional<Resource>>();
        return outputNames.forArtifactPage(id -> {
            StoredResource hit = prefetched.byId().get(id);
            if (hit != null) return Optional.of(hit.resource());
            return fallback.computeIfAbsent(id, key -> artifacts.getResource(key).map(StoredResource::resource));
        }, prefetched.schemaSourceIds(), prefetched.managedDefaultSourceId());
    }

    private PrefetchedPage prefetchPage(List<StoredResource> page) {
        var refsByKind = new LinkedHashMap<String, Set<String>>();
        var schemaSourceIds = new LinkedHashSet<String>();
        for (StoredResource stored : page) {
            collectDirectReferences(pipeline(stored.resource()), refsByKind, schemaSourceIds);
        }
        var byId = new LinkedHashMap<String, StoredResource>();
        var queriedByKind = new HashMap<String, Set<String>>();
        Optional<String> managedDefault = fetchByKind(refsByKind, byId, queriedByKind);
        if (outputNames != null) {
            var secondHop = collectSecondHopReferences(byId, queriedByKind);
            Optional<String> secondDefault = fetchByKind(secondHop, byId, queriedByKind);
            if (managedDefault.isEmpty()) managedDefault = secondDefault;
        }
        return new PrefetchedPage(byId, schemaSourceIds, managedDefault);
    }

    private void collectDirectReferences(PipelineResource pipeline,
            Map<String, Set<String>> refsByKind, Set<String> schemaSourceIds) {
        var sourceIds = refsByKind.computeIfAbsent("source", ignored -> new LinkedHashSet<>());
        for (SourceRef ref : pipeline.sources()) sourceIds.add(ref.id());
        if (outputNames == null) return;
        for (ReferenceGraph.Edge edge : ReferenceGraph.declaredReferences(pipeline)) {
            refsByKind.computeIfAbsent(edge.kind(), ignored -> new LinkedHashSet<>()).add(edge.id());
        }
        if (maySync(pipeline)) {
            for (SourceRef ref : pipeline.sources()) schemaSourceIds.add(ref.id());
        }
    }

    private static Map<String, Set<String>> collectSecondHopReferences(
            Map<String, StoredResource> byId, Map<String, Set<String>> queriedByKind) {
        var secondHop = new LinkedHashMap<String, Set<String>>();
        for (StoredResource loaded : byId.values()) {
            if (loaded.resource() instanceof SourceResource) continue;
            addUnqueriedReferences(loaded.resource(), queriedByKind, secondHop);
        }
        return secondHop;
    }

    private static void addUnqueriedReferences(Resource resource,
            Map<String, Set<String>> queriedByKind, Map<String, Set<String>> target) {
        for (ReferenceGraph.Edge edge : ReferenceGraph.declaredReferences(resource)) {
            if (!queriedByKind.getOrDefault(edge.kind(), Set.of()).contains(edge.id())) {
                target.computeIfAbsent(edge.kind(), ignored -> new LinkedHashSet<>()).add(edge.id());
            }
        }
    }

    private Optional<String> fetchByKind(Map<String, Set<String>> refsByKind,
            Map<String, StoredResource> byId, Map<String, Set<String>> queriedByKind) {
        Optional<String> managedDefault = Optional.empty();
        for (var entry : refsByKind.entrySet()) {
            Set<String> ids = entry.getValue();
            if (ids.isEmpty()) continue;
            var inventory = artifacts.resourceInventory(entry.getKey(), ids);
            queriedByKind.computeIfAbsent(entry.getKey(), ignored -> new LinkedHashSet<>()).addAll(ids);
            for (StoredResource loaded : inventory.resources()) {
                byId.putIfAbsent(loaded.resource().id(), loaded);
            }
            if (managedDefault.isEmpty() && inventory.managedDefaultSourceId().isPresent()) {
                managedDefault = inventory.managedDefaultSourceId();
            }
        }
        return managedDefault;
    }

    private static boolean maySync(PipelineResource pipeline) {
        ServeBlock serve = pipeline.serve();
        return serve instanceof ServeBlock.Use
                || (serve instanceof ServeBlock.Inline inline && inline.sync() != null && !inline.sync().isEmpty());
    }

    private List<PipelineSourceSummary> sourceSummaries(PipelineResource pipeline, Map<String, Optional<StoredResource>> sources) {
        List<PipelineSourceSummary> summaries = new ArrayList<>(pipeline.sources().size());
        for (SourceRef sourceRef : pipeline.sources()) {
            String sourceId = sourceRef.id();
            StoredResource stored = sources.computeIfAbsent(sourceId, id -> artifacts.getResource("source", id)).orElse(null);
            summaries.add(sourceSummary(sourceId, stored));
        }
        return List.copyOf(summaries);
    }

    private List<PipelineSourceSummary> sourceSummaries(PipelineResource pipeline, PrefetchedPage prefetched) {
        List<PipelineSourceSummary> summaries = new ArrayList<>(pipeline.sources().size());
        for (SourceRef sourceRef : pipeline.sources()) {
            String sourceId = sourceRef.id();
            summaries.add(sourceSummary(sourceId, prefetched.byId().get(sourceId)));
        }
        return List.copyOf(summaries);
    }

    private PipelineSourceSummary sourceSummary(String sourceId, StoredResource stored) {
        if (stored == null || !(stored.resource() instanceof SourceResource source)) {
            return PipelineSourceSummary.unresolved(sourceId);
        }
        return new PipelineSourceSummary(source.id(), source.metadata(), source.connector());
    }

    private record PrefetchedPage(
            Map<String, StoredResource> byId,
            Set<String> schemaSourceIds,
            Optional<String> managedDefaultSourceId) { }

    private static PipelineResource pipeline(Resource resource) {
        if (resource instanceof PipelineResource pipeline) {
            return pipeline;
        }
        throw new IllegalStateException("Pipeline projection received a non-Pipeline resource");
    }

}
