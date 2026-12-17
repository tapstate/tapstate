package io.tapstate.spi.store;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.Resource;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * The artifact truth layer: the canonical, authoritative store of the resources a workspace applies.
 * A pure interface over the resource model; it depends on the core ring only (rule R2).
 *
 * <p>The identity throughout is the resource's top-level id. {@link #saveAll} upserts a batch of
 * resources by that id as one atomic unit — either every one is stored or, on any failure, none is —
 * and the stored form is canonical; {@link #save} is the single-artifact case of it. {@link #get}
 * returns the stored resource for an id, or empty when none is stored. {@link #list} returns every
 * stored resource. {@link #listStored} is the browse projection: an implementation may include rows
 * whose body cannot be reconstructed, so a single damaged document does not make an inventory read
 * unavailable.
 */
public interface ArtifactStore {

    /** Registers already resolved sources with read-side credential tracking. */
    default java.util.function.Function<io.tapstate.core.model.SourceResource, Runnable> resolvedSourceTracking() {
        return ignored -> () -> {};
    }

    /**
     * One operation's readable resources and optional redaction catalog.
     * Exact lookup IDs are keys the store resolved to those same resources in this snapshot.
     */
    record ReadableInventory(List<Resource> resources,
            Optional<io.tapstate.core.catalog.TapstateCatalog> connectorCatalog, Optional<String> managedDefaultSourceId,
            Set<String> exactLookupIds) {
        public ReadableInventory {
            resources = List.copyOf(resources);
            Objects.requireNonNull(connectorCatalog);
            Objects.requireNonNull(managedDefaultSourceId);
            exactLookupIds = Set.copyOf(exactLookupIds);
        }
        public ReadableInventory(List<Resource> resources, Optional<io.tapstate.core.catalog.TapstateCatalog> catalog,
                Optional<String> managedDefaultSourceId) {
            this(resources, catalog, managedDefaultSourceId, Set.of());
        }
        public ReadableInventory(List<Resource> resources, Optional<io.tapstate.core.catalog.TapstateCatalog> catalog) {
            this(resources, catalog, Optional.empty());
        }
    }

    default ReadableInventory readableInventory() {
        return new ReadableInventory(listReadable(), Optional.empty());
    }

    /** One background start's authored Pipeline, dependencies and managed binding in the same snapshot. */
    default Optional<ReadableInventory> runtimeStartInventory(String pipelineId) {
        return Optional.empty();
    }

    /** A complete draft dependency slice, including the original target if it exists. */
    default Optional<ReadableInventory> draftPublicationInventory(io.tapstate.core.model.PipelineResource candidate) {
        return Optional.empty();
    }

    default Optional<ReadableInventory> startPlanningInventory(io.tapstate.core.model.PipelineResource pipeline) {
        return draftPublicationInventory(pipeline);
    }

    /** Typed point read with the same display facts as the daily inventory. */
    default ReadableInventory readableInventory(String kind, String id) {
        var resource = get(id).filter(value -> kind.equals(value.kind()));
        return new ReadableInventory(resource.stream().toList(), Optional.empty(),
                "source".equals(kind) && resource.isPresent() ? managedDefaultSourceId() : Optional.empty(),
                resource.filter(value -> id.equals(value.id())).isPresent() ? Set.of(id) : Set.of());
    }

    /** Typed batch point read with the same display facts as {@link #readableInventory(String, String)}. */
    default ReadableInventory readableInventory(String kind, Set<String> ids) {
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(ids, "ids");
        if (ids.isEmpty()) return new ReadableInventory(List.of(), Optional.empty());
        var resources = new ArrayList<Resource>();
        var exactLookupIds = new java.util.HashSet<String>();
        Optional<String> managed = Optional.empty();
        for (String id : ids) {
            var single = readableInventory(kind, id);
            resources.addAll(single.resources());
            exactLookupIds.addAll(single.exactLookupIds());
            if (managed.isEmpty() && single.managedDefaultSourceId().isPresent()) {
                managed = single.managedDefaultSourceId();
            }
        }
        return new ReadableInventory(resources, Optional.empty(), managed, exactLookupIds);
    }

    /**
     * Typed batch point read that may skip cross-kind untyped-lookup proofs when the caller only
     * consumes typed summaries and will not reuse the result for untyped {@link #get(String)} hits.
     */
    default ReadableInventory readableInventory(String kind, Set<String> ids, boolean verifyUntypedLookup) {
        return readableInventory(kind, ids);
    }

    /** Typed daily inventory; persistent adapters can select one physical collection directly. */
    default ReadableInventory readableInventory(String kind) {
        Objects.requireNonNull(kind, "kind");
        return new ReadableInventory(listReadable().stream().filter(resource -> kind.equals(resource.kind())).toList(),
                Optional.empty(), managedDefaultSourceId());
    }

    /**
     * Atomically applies every requested resource write while evaluating each write's condition in the
     * same store operation. A refused condition leaves the entire batch unchanged and identifies the
     * resource and condition outcome that refused it.
     *
     * <p>Adapters should override this for mixed batches. The default keeps existing single-write
     * implementations useful while refusing a mixed conditional batch it cannot make atomic.
     */
    default ArtifactBatchWrite writeAll(List<ArtifactWrite> writes) {
        if (writes.isEmpty()) {
            return ArtifactBatchWrite.applied();
        }
        if (writes.stream().allMatch(write -> write.intent() == ArtifactWrite.Intent.UPSERT)) {
            Map<String, String> preconditions = new java.util.LinkedHashMap<>();
            for (ArtifactWrite write : writes) {
                for (Map.Entry<String, String> precondition : write.readPreconditions().entrySet()) {
                    String previous = preconditions.putIfAbsent(precondition.getKey(), precondition.getValue());
                    if (previous != null && !previous.equals(precondition.getValue())) {
                        throw new IllegalArgumentException("one batch cannot require two versions of "
                                + precondition.getKey());
                    }
                }
            }
            Optional<String> refused = saveAll(
                    writes.stream().map(ArtifactWrite::resource).toList(), preconditions);
            return refused.map(id -> ArtifactBatchWrite.refused(id, ArtifactMutation.VERSION_CONFLICT))
                    .orElseGet(ArtifactBatchWrite::applied);
        }
        if (writes.stream().noneMatch(write -> write.intent() == ArtifactWrite.Intent.CREATE_ONLY)
                && (writes.size() > 1 || writes.stream().anyMatch(write -> !write.readPreconditions().isEmpty()))) {
            Map<String, String> preconditions = new java.util.LinkedHashMap<>();
            for (ArtifactWrite write : writes) {
                if (write.intent() == ArtifactWrite.Intent.REPLACE_ONLY) {
                    preconditions.put(write.resource().id(), write.expectedContentHash());
                }
                for (Map.Entry<String, String> precondition : write.readPreconditions().entrySet()) {
                    String previous = preconditions.putIfAbsent(precondition.getKey(), precondition.getValue());
                    if (previous != null && !previous.equals(precondition.getValue())) {
                        throw new IllegalArgumentException("one batch cannot require two versions of "
                                + precondition.getKey());
                    }
                }
            }
            Optional<String> refused = saveAll(
                    writes.stream().map(ArtifactWrite::resource).toList(), preconditions);
            return refused.map(id -> ArtifactBatchWrite.refused(id, ArtifactMutation.VERSION_CONFLICT))
                    .orElseGet(ArtifactBatchWrite::applied);
        }
        if (writes.size() == 1) {
            ArtifactWrite write = writes.getFirst();
            if (!write.readPreconditions().isEmpty()) {
                throw new UnsupportedOperationException(
                        "atomic conditional artifact writes with read preconditions are not implemented");
            }
            ArtifactMutation outcome = switch (write.intent()) {
                case CREATE_ONLY -> create(write.resource());
                case REPLACE_ONLY -> replace(write.resource().id(), write.expectedContentHash(), write.resource());
                case UPSERT -> throw new IllegalStateException("upsert batch must have been handled above");
            };
            return switch (outcome) {
                case CREATED, REPLACED -> ArtifactBatchWrite.applied();
                case NOT_FOUND, ALREADY_EXISTS, VERSION_CONFLICT ->
                        ArtifactBatchWrite.refused(write.resource().id(), outcome);
                case DELETED -> throw new IllegalStateException("artifact write cannot report deletion");
            };
        }
        throw new UnsupportedOperationException("atomic mixed artifact writes are not implemented");
    }

    /**
     * Atomically inserts {@code artifact} by its top-level id. The artifact is stored only when that
     * id is absent; an existing artifact is left unchanged and returns {@link
     * ArtifactMutation#ALREADY_EXISTS}.
     */
    default ArtifactMutation create(Resource artifact) {
        throw new UnsupportedOperationException("atomic artifact create is not implemented");
    }

    /**
     * Atomically replaces the artifact identified by {@code id} only when its stored content hash
     * equals {@code expectedContentHash}. The expected hash is the 64-character lowercase SHA-256 of
     * the stored canonical UTF-8 bytes. {@code replacement.id()} must equal {@code id}; identity cannot
     * change during replacement. The version check and replacement are one indivisible store
     * operation, so a stale writer never changes the stored canonical bytes.
     */
    default ArtifactMutation replace(String id, String expectedContentHash, Resource replacement) {
        throw new UnsupportedOperationException("atomic artifact replace is not implemented");
    }

    /**
     * Atomically deletes the artifact identified by {@code id} only when its stored content hash
     * equals {@code expectedContentHash}. The expected hash is the 64-character lowercase SHA-256 of
     * the stored canonical UTF-8 bytes. The version check and deletion are one indivisible store
     * operation, so a stale writer never removes the stored artifact.
     */
    default ArtifactMutation delete(String id, String expectedContentHash) {
        throw new UnsupportedOperationException("atomic artifact delete is not implemented");
    }

    /**
     * Atomically upserts every resource in {@code artifacts} by its top-level id: either all are
     * stored or, on any failure, none is — there is no partial batch. The stored form is canonical, and
     * an empty batch writes nothing. Ordering follows the list, though the atomic outcome does not
     * depend on it.
     */
    void saveAll(List<Resource> artifacts);

    /**
     * Atomically upserts {@code artifacts} — the same all-or-nothing batch as {@link #saveAll(List)} —
     * but only while every id named in {@code expectedContentHashes} still stores the hash named
     * against it. The comparison and the writes are one indivisible store operation, so a batch whose
     * declared version has moved on never overwrites the version it did not read. A precondition that
     * is only checked before the write is not this: between the check and the write another writer
     * lands, both writes are accepted, and the earlier one is lost with nothing reporting it.
     *
     * <p>Returns the id of a precondition that did not hold, or empty when the batch was written. A
     * refused batch writes nothing. An id that is named here and is no longer stored at all does not
     * hold either — it has no version to equal the one declared — so it is returned the same way.
     *
     * <p>An empty map is exactly {@link #saveAll(List)}, which is why the default answers it that way.
     * A non-empty one has no unconditional fallback on purpose: silently downgrading to an
     * unconditional batch would leave every caller believing in a check the store never made.
     */
    default Optional<String> saveAll(List<Resource> artifacts, Map<String, String> expectedContentHashes) {
        if (expectedContentHashes.isEmpty()) {
            saveAll(artifacts);
            return Optional.empty();
        }
        throw new UnsupportedOperationException("conditional artifact batch upsert is not implemented");
    }

    /** Upserts a single resource by its top-level id — the single-artifact case of {@link #saveAll}. */
    default void save(Resource artifact) {
        saveAll(List.of(artifact));
    }

    /** Returns the stored resource for the id, or empty if none is stored. */
    Optional<Resource> get(String id);

    /** Resolve only named dependencies. Keys are the requested lookup IDs, including supported aliases. */
    default Map<String, Resource> getAll(Set<String> ids) {
        var found = new java.util.LinkedHashMap<String, Resource>();
        for (String id : ids) get(id).ifPresent(resource -> found.put(id, resource));
        return Map.copyOf(found);
    }

    /**
     * Captures the Source and its original lifetime/binding atomically. Empty means no Source exists;
     * missing identity capability must refuse rather than substitute a hash or a new random identity.
     */
    default Optional<SourceBindingSnapshot> sourceBinding(String id) {
        Objects.requireNonNull(id, "id");
        throw new io.tapstate.core.common.TapstateException(IoError.SOURCE_IDENTITY_UNAVAILABLE,
                Map.of("id", id), null);
    }

    /** Captures the current target Source for sink startup, retaining the ordinary read contract. */
    default Optional<SourceBindingSnapshot> sourceBindingForSinkStartup(String id) {
        return sourceBinding(id);
    }

    /** Verified deployment-owned target identity; absent only for a store without a storage binding. */
    default Optional<String> managedDefaultSourceId() { return Optional.empty(); }

    /** Lists every stored resource. */
    List<Resource> list();

    /** Lists readable resources, skipping bodies that cannot be reconstructed. */
    default List<Resource> listReadable() {
        List<Resource> resources = new ArrayList<>();
        for (StoredArtifactRecord row : listStored()) {
            if (!row.readable()) continue;
            try {
                get(row.id()).ifPresent(resources::add);
            } catch (TapstateException failure) {
                if (failure.code() != IoError.DOCUMENT_UNREADABLE) throw failure;
            }
        }
        return List.copyOf(resources);
    }

    /**
     * Lists the stored rows without requiring every canonical body to reconstruct as a {@link Resource}.
     * The default preserves the strict resource-list behaviour for stores that have no raw projection;
     * stores backed by a persistent document format may override it to retain unreadable rows with
     * {@code readable == false}.
     */
    default List<StoredArtifactRecord> listStored() {
        return list().stream().map(StoredArtifactRecord::of).toList();
    }

    /**
     * The browse projection restricted to one kind. The default reads every row and discards the rest,
     * which is what a store with no way to select on a field can do; a store that can select on one
     * overrides this so the discarding never happens.
     */
    default List<StoredArtifactRecord> listStored(String kind) {
        Objects.requireNonNull(kind, "kind");
        return listStored().stream().filter(row -> kind.equals(row.kind())).toList();
    }
}
