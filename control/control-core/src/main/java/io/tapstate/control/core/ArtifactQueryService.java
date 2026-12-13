package io.tapstate.control.core;

import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.canonical.AssemblyIdentity;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.CanonicalWriter;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.StoredArtifactRecord;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * The resource-type-agnostic read side of the double-layer model: the store is the truth layer, and a
 * read returns an artifact from that layer — never from a local draft (server-as-truth). Public Source
 * reads omit connector config and redact Mongo URI userinfo in remaining display fields, while their
 * stored resource, content hash, and typed internal reads remain unchanged. {@link ApplyService} is the
 * write side; this is its read peer.
 *
 * <p>Non-Source reads remain byte-stable canonical output. A Source read is a display projection produced
 * by the same writer; the server remains the truth for its omitted connection configuration.
 */
public final class ArtifactQueryService {

    private final ArtifactStore store;
    private final CanonicalWriter writer = new CanonicalWriter();
    private final DslParser parser = new DslParser();
    private final SourceReadProjection sourceProjection = new SourceReadProjection();

    public ArtifactQueryService(ArtifactStore store) {
        this.store = Objects.requireNonNull(store, "store");
    }

    /** Returns the stored artifact for the id as its public canonical form, or empty when none is stored. */
    public Optional<StoredArtifact> get(String id) {
        Objects.requireNonNull(id, "id");
        return store.get(id).map(this::view);
    }

    /**
     * What the stored artifact's run would be assembled from, or empty when none is stored.
     *
     * <p>Read here rather than derived from {@link #get}: the reading needs the resource, and the view
     * a read returns has already been flattened to text. Both readings come off the same writer, which
     * is what keeps "what changed" and "what it hashes to" from drifting apart.
     */
    public Optional<String> assemblyIdentityOf(String id) {
        Objects.requireNonNull(id, "id");
        return store.get(id).map(AssemblyIdentity::of);
    }

    public Optional<String> managedDefaultSourceId() { return store.managedDefaultSourceId(); }

    /** Lists every stored artifact, retaining rows whose stored body is unreadable. */
    public List<ArtifactListEntry> list() {
        return store.listStored().stream().map(this::view).toList();
    }

    /** Returns one typed stored resource and its canonical hash without parsing canonical text. */
    public Optional<StoredResource> getResource(String id) {
        Objects.requireNonNull(id, "id");
        return store.get(id).map(this::typedView);
    }

    /** Lists typed stored resources and their canonical hashes without exposing canonical text. */
    public List<StoredResource> listResources() {
        return resourceInventory().resources();
    }

    public List<StoredResource> listResources(String kind) { return resourceInventory(kind).resources(); }

    public record ResourceInventory(List<StoredResource> resources,
            Optional<io.tapstate.core.catalog.TapstateCatalog> connectorCatalog, Optional<String> managedDefaultSourceId,
            java.util.Set<String> exactLookupIds) { }

    public ResourceInventory resourceInventory() {
        return projectInventory(store.readableInventory());
    }

    public Optional<StoredResource> getResource(String kind, String id) {
        return resourceInventory(kind, id).resources().stream().findFirst();
    }

    public ResourceInventory resourceInventory(String kind, String id) {
        return projectInventory(store.readableInventory(kind, id));
    }

    public ResourceInventory resourceInventory(String kind, Set<String> ids) {
        return projectInventory(store.readableInventory(kind, ids));
    }

    public ResourceInventory resourceInventory(String kind, Set<String> ids, boolean verifyUntypedLookup) {
        return projectInventory(store.readableInventory(kind, ids, verifyUntypedLookup));
    }

    public ResourceInventory resourceInventory(String kind) {
        return projectInventory(store.readableInventory(kind));
    }

    private ResourceInventory projectInventory(ArtifactStore.ReadableInventory inventory) {
        return new ResourceInventory(inventory.resources().stream().map(this::typedView).toList(),
                inventory.connectorCatalog(), inventory.managedDefaultSourceId(), inventory.exactLookupIds());
    }

    /**
     * Lists stored artifacts of the given {@code kind} as their canonical form; a null or blank kind is
     * "no filter" and returns every artifact, the same as {@link #list()}.
     */
    public List<ArtifactListEntry> list(String kind) {
        if (kind == null || kind.isBlank()) {
            return list();
        }
        return store.listStored(kind).stream().map(this::view).toList();
    }

    private StoredArtifact view(Resource resource) {
        // The authoritative hash travels beside the display projection and is not derived from it.
        String canonical = resource instanceof SourceResource source
                ? sourceProjection.canonicalForRead(source) : writer.write(resource);
        return new StoredArtifact(resource.id(), resource.kind(), canonical, CanonicalHash.of(resource));
    }

    private ArtifactListEntry view(StoredArtifactRecord row) {
        String canonical = row.canonicalForm();
        if ("source".equals(row.kind())) {
            if (!row.readable() || canonical == null) {
                canonical = SourceReadProjection.WITHHELD;
            } else {
                try {
                    Resource parsed = parser.parse(canonical);
                    canonical = parsed instanceof SourceResource source
                            ? sourceProjection.canonicalForRead(source)
                            : SourceReadProjection.WITHHELD;
                } catch (RuntimeException unsafeSource) {
                    canonical = SourceReadProjection.WITHHELD;
                }
            }
        }
        return new ArtifactListEntry(row.id(), row.kind(), canonical, row.contentHash(), row.readable());
    }

    private StoredResource typedView(Resource resource) {
        return new StoredResource(resource, CanonicalHash.of(resource));
    }
}
