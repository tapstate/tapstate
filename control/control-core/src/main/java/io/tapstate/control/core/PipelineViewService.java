package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.ReferenceGraph;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.SourceResource;
import io.tapstate.spi.store.IoError;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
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
        PrefetchedPage prefetched;
        try {
            prefetched = prefetchPage(page);
        } catch (TapstateException failure) {
            if (failure.code() != IoError.DOCUMENT_UNREADABLE && failure.code() != IoError.STORE_UNAVAILABLE) {
                throw failure;
            }
            // Replay through the original read boundaries so an output-only failure stays on its row.
            return renderPage(page, statuses, sourceLookup(Map.of()), pointOutputResolver());
        }
        var outputs = outputResolver(prefetched);
        return renderPage(page, statuses, sourceLookup(prefetched.byId()), outputs);
    }

    private List<PipelineView> renderPage(List<StoredResource> page, Map<String, PipelineStatus> statuses,
            java.util.function.Function<String, StoredResource> sources,
            java.util.function.Function<PipelineResource, PipelineOutputNames.Result> outputs) {
        return page.stream().map(stored -> view(stored, statuses.get(stored.resource().id()), sources, outputs)).toList();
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
        return view(stored, status, sourceLookup(Map.of()), pointOutputResolver());
    }

    private java.util.function.Function<PipelineResource, PipelineOutputNames.Result> pointOutputResolver() {
        if (outputNames == null) return null;
        var outputResources = new HashMap<String, Optional<Resource>>();
        return outputNames.forArtifactPage(id -> outputResources
                .computeIfAbsent(id, key -> artifacts.getResource(key).map(StoredResource::resource)));
    }

    private java.util.function.Function<String, StoredResource> sourceLookup(Map<String, StoredResource> prefetched) {
        var fallback = new HashMap<String, Optional<StoredResource>>();
        return id -> {
            StoredResource hit = prefetched.get(id);
            if (hit != null && hit.resource() instanceof SourceResource) return hit;
            // A typed point read can find aliases under a historical collection collation.
            return fallback.computeIfAbsent(id, key -> artifacts.getResource("source", key)).orElse(null);
        };
    }

    private PipelineView view(StoredResource stored, PipelineStatus status,
            java.util.function.Function<String, StoredResource> sources,
            java.util.function.Function<PipelineResource, PipelineOutputNames.Result> outputs) {
        PipelineResource pipeline = pipeline(stored.resource());
        var view = representation.toView(pipeline, stored.contentHash(), sourceSummaries(pipeline, sources), status);
        return outputs == null ? view : view.withOutputTargets(outputs.apply(pipeline));
    }

    private java.util.function.Function<PipelineResource, PipelineOutputNames.Result> outputResolver(PrefetchedPage prefetched) {
        if (outputNames == null) return null;
        var fallback = new HashMap<String, Optional<Resource>>();
        return outputNames.forArtifactPage(id -> {
            if (prefetched.exactLookupIds().contains(id)) return Optional.of(prefetched.byId().get(id).resource());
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
        var exactLookupIds = new HashSet<String>();
        Optional<String> managedDefault = fetchByKind(refsByKind, byId, queriedByKind, exactLookupIds);
        if (outputNames != null) {
            var secondHop = collectSecondHopReferences(byId, queriedByKind);
            Optional<String> secondDefault = fetchByKind(secondHop, byId, queriedByKind, exactLookupIds);
            if (managedDefault.isEmpty()) managedDefault = secondDefault;
        }
        return new PrefetchedPage(byId, exactLookupIds, schemaSourceIds, managedDefault);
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
            Map<String, StoredResource> byId, Map<String, Set<String>> queriedByKind, Set<String> exactLookupIds) {
        Optional<String> managedDefault = Optional.empty();
        for (var entry : refsByKind.entrySet()) {
            Set<String> ids = entry.getValue();
            if (ids.isEmpty()) continue;
            var inventory = artifacts.resourceInventory(entry.getKey(), ids);
            queriedByKind.computeIfAbsent(entry.getKey(), ignored -> new LinkedHashSet<>()).addAll(ids);
            for (StoredResource loaded : inventory.resources()) {
                String id = loaded.resource().id();
                if (inventory.exactLookupIds().contains(id)) {
                    byId.put(id, loaded);
                    exactLookupIds.add(id);
                } else {
                    byId.putIfAbsent(id, loaded);
                }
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

    private List<PipelineSourceSummary> sourceSummaries(PipelineResource pipeline,
            java.util.function.Function<String, StoredResource> sources) {
        List<PipelineSourceSummary> summaries = new ArrayList<>(pipeline.sources().size());
        for (SourceRef sourceRef : pipeline.sources()) {
            String sourceId = sourceRef.id();
            summaries.add(sourceSummary(sourceId, sources.apply(sourceId)));
        }
        return List.copyOf(summaries);
    }

    private PipelineSourceSummary sourceSummary(String sourceId, StoredResource stored) {
        if (stored == null || !(stored.resource() instanceof SourceResource source)) {
            return PipelineSourceSummary.unresolved(sourceId);
        }
        return new PipelineSourceSummary(sourceId, source.metadata(), source.connector());
    }

    private record PrefetchedPage(
            Map<String, StoredResource> byId,
            Set<String> exactLookupIds,
            Set<String> schemaSourceIds,
            Optional<String> managedDefaultSourceId) { }

    private static PipelineResource pipeline(Resource resource) {
        if (resource instanceof PipelineResource pipeline) {
            return pipeline;
        }
        throw new IllegalStateException("Pipeline projection received a non-Pipeline resource");
    }

}
