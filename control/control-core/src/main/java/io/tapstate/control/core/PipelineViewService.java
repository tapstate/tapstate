package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.ReferenceGraph;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.ServeResource;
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
import java.util.function.Function;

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
            OutputResolver outputs) {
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

    private record OutputResolver(Function<PipelineResource, PipelineOutputNames.Result> names,
                                  Map<String, ServeResource> serves) {}

    // Project the same reusable declaration the output resolver read, even before table discovery.
    private OutputResolver resolver(Function<String, Optional<Resource>> lookup, Set<String> sources) {
        var serves = new HashMap<String, ServeResource>();
        Function<String, Optional<Resource>> cached = id -> {
            var resource = lookup.apply(id);
            if (resource.orElse(null) instanceof ServeResource serve) serves.put(id, serve);
            return resource;
        };
        return new OutputResolver(sources == null ? outputNames.forArtifactPage(cached)
                : outputNames.forArtifactPage(cached, sources), serves);
    }

    private OutputResolver pointOutputResolver() {
        if (outputNames == null) return null;
        var outputResources = new HashMap<String, Optional<Resource>>();
        return resolver(id -> outputResources.computeIfAbsent(id,
                key -> artifacts.getResource(key).map(StoredResource::resource)), null);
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
            OutputResolver outputs) {
        PipelineResource pipeline = pipeline(stored.resource());
        var summaries = sourceSummaries(pipeline, sources);
        var resolved = outputs == null ? null : outputs.names().apply(pipeline);
        var shared = outputs != null && pipeline.serve() instanceof ServeBlock.Use use
                ? outputs.serves().get(use.use()) : null;
        var view = representation.toView(pipeline, stored.contentHash(), summaries, status, resolved, shared);
        return resolved == null ? view : view.withOutputTargets(resolved);
    }

    private OutputResolver outputResolver(PrefetchedPage prefetched) {
        if (outputNames == null) return null;
        var fallback = new HashMap<String, Optional<Resource>>();
        return resolver(id -> {
            if (prefetched.exactLookupIds().contains(id)) return Optional.of(prefetched.byId().get(id).resource());
            return fallback.computeIfAbsent(id, key -> artifacts.getResource(key).map(StoredResource::resource));
        }, prefetched.schemaSourceIds());
    }

    private PrefetchedPage prefetchPage(List<StoredResource> page) {
        var refsByKind = new LinkedHashMap<String, Set<String>>();
        var schemaSourceIds = new LinkedHashSet<String>();
        for (StoredResource stored : page) {
            collectDirectReferences(pipeline(stored.resource()), refsByKind, schemaSourceIds);
        }
        var byId = new LinkedHashMap<String, StoredResource>();
        var exactLookupIds = new HashSet<String>();
        fetchByKind(refsByKind, schemaSourceIds, byId, exactLookupIds);
        return new PrefetchedPage(byId, exactLookupIds, schemaSourceIds);
    }

    private void collectDirectReferences(PipelineResource pipeline,
            Map<String, Set<String>> refsByKind, Set<String> schemaSourceIds) {
        var sourceIds = refsByKind.computeIfAbsent("source", ignored -> new LinkedHashSet<>());
        for (SourceRef ref : pipeline.sources()) sourceIds.add(ref.id());
        if (outputNames == null) return;
        // Artifact views read sync/push sink IDs directly without loading sink-only Source documents.
        for (ReferenceGraph.Edge edge : ReferenceGraph.declaredReferences(pipeline)) {
            if (!"source".equals(edge.kind())) {
                refsByKind.computeIfAbsent(edge.kind(), ignored -> new LinkedHashSet<>()).add(edge.id());
            }
        }
        if (maySync(pipeline)) {
            for (SourceRef ref : pipeline.sources()) schemaSourceIds.add(ref.id());
        }
    }

    private void fetchByKind(Map<String, Set<String>> refsByKind, Set<String> schemaSourceIds,
            Map<String, StoredResource> byId, Set<String> exactLookupIds) {
        for (var entry : refsByKind.entrySet()) {
            String kind = entry.getKey();
            Set<String> ids = entry.getValue();
            if (ids.isEmpty()) continue;
            // Only sources used by sync output resolution need cross-kind proofs for untyped lookups.
            boolean verifyUntyped = !"source".equals(kind) || (outputNames != null && !schemaSourceIds.isEmpty());
            var inventory = verifyUntyped
                    ? artifacts.resourceInventory(kind, ids)
                    : artifacts.resourceInventory(kind, ids, false);
            for (StoredResource loaded : inventory.resources()) {
                String id = loaded.resource().id();
                if (inventory.exactLookupIds().contains(id)) {
                    byId.put(id, loaded);
                    exactLookupIds.add(id);
                } else {
                    byId.putIfAbsent(id, loaded);
                }
            }
        }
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
        return new PipelineSourceSummary(source.id(), source.metadata(), source.connector());
    }

    private record PrefetchedPage(
            Map<String, StoredResource> byId,
            Set<String> exactLookupIds,
            Set<String> schemaSourceIds) { }

    private static PipelineResource pipeline(Resource resource) {
        if (resource instanceof PipelineResource pipeline) {
            return pipeline;
        }
        throw new IllegalStateException("Pipeline projection received a non-Pipeline resource");
    }

}
