package io.tapstate.control.core;

import io.tapstate.spi.store.DraftModelStore;
import io.tapstate.spi.store.DraftModelStore.Output;
import io.tapstate.spi.store.DraftModelStore.Phase;
import io.tapstate.spi.store.DraftModelStore.Progress;
import io.tapstate.spi.store.DraftModelStore.ReadView;
import io.tapstate.spi.store.DraftModelStore.Refresh;
import io.tapstate.spi.store.DraftModelStore.Snapshot;
import io.tapstate.spi.store.PipelineDraft;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.groups.Tuple.tuple;

class DraftNodeModelsTest {

    @Test
    void savedHoldsPartialUnsealedProgressAsQueuedUntilManifestIsSealed() {
        var viewRef = new AtomicReference<Optional<ReadView>>(Optional.empty());
        var store = stubStore(viewRef);
        var draft = dagDraft(1);
        var refresh = new Refresh(1, UUID.randomUUID(), "a".repeat(64));
        var blockedFirstTable = new Progress(new Output("target", "table_a", "orders"),
                "b".repeat(64), UUID.randomUUID(), Phase.BLOCKED, null, "source-model-missing", null);
        var readySecondTable = new Progress(new Output("target", "table_b", "items"),
                "c".repeat(64), UUID.randomUUID(), Phase.READY, "d".repeat(64), null, null);
        var readyModel = new Snapshot("d".repeat(64), "target", "items", "table_b", "c".repeat(64), 1, "{\"fields\":[]}");

        viewRef.set(Optional.of(new ReadView(refresh, false, List.of(blockedFirstTable), Map.of())));

        var models = new DraftNodeModels(() -> store, (d, n, t) -> List.of());
        var unsealed = models.saved(draft, Set.of("target", "missing"), "fp", null);

        assertThat(unsealed.outputs()).hasSize(2);
        assertThat(unsealed.outputs()).anySatisfy(item -> {
            assertThat(item.nodeId()).isEqualTo("target");
            assertThat(item.table()).isNull();
            assertThat(item.phase()).isEqualTo(Phase.QUEUED);
            assertThat(item.diagnostic()).isNull();
        });
        assertThat(unsealed.outputs()).anySatisfy(item -> {
            assertThat(item.nodeId()).isEqualTo("missing");
            assertThat(item.phase()).isEqualTo(Phase.BLOCKED);
            assertThat(item.diagnostic()).isEqualTo("unknown-draft-node");
        });

        viewRef.set(Optional.of(new ReadView(refresh, true,
                List.of(blockedFirstTable, readySecondTable), Map.of(readyModel.modelId(), readyModel))));

        var sealed = models.saved(draft, Set.of("target"), "fp", null);
        assertThat(sealed.outputs()).hasSize(2);
        assertThat(sealed.outputs()).extracting(DraftNodeModels.Item::table, DraftNodeModels.Item::phase)
                .containsExactlyInAnyOrder(
                        tuple("table_a", Phase.BLOCKED),
                        tuple("table_b", Phase.READY));
    }

    @Test
    void savedReturnsEmptyWhenTableIsAbsentFromSealedManifestAndQueuedWhenUnsealed() {
        var viewRef = new AtomicReference<Optional<ReadView>>(Optional.empty());
        var store = stubStore(viewRef);
        var draft = dagDraft(1);
        var refresh = new Refresh(1, UUID.randomUUID(), "a".repeat(64));
        var models = new DraftNodeModels(() -> store, (d, n, t) -> List.of());

        viewRef.set(Optional.of(new ReadView(refresh, false, List.of(), Map.of())));
        assertThat(models.saved(draft, Set.of("target"), "fp", "absent_table").outputs())
                .singleElement().satisfies(item -> {
                    assertThat(item.phase()).isEqualTo(Phase.QUEUED);
                    assertThat(item.table()).isEqualTo("absent_table");
                });

        viewRef.set(Optional.of(new ReadView(refresh, true, List.of(), Map.of())));
        assertThat(models.saved(draft, Set.of("target"), "fp", "absent_table").outputs()).isEmpty();
    }

    private static DraftModelStore stubStore(AtomicReference<Optional<ReadView>> viewRef) {
        return (DraftModelStore) Proxy.newProxyInstance(DraftModelStore.class.getClassLoader(),
                new Class<?>[] {DraftModelStore.class}, (proxy, method, args) -> {
                    if ("readNodes".equals(method.getName())) return viewRef.get();
                    throw new UnsupportedOperationException(method.getName());
                });
    }

    private static PipelineDraft dagDraft(long revision) {
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("source", "source", "salesdb", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("target", "target", null, null, Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("e1", "source", "target")),
                new PipelineDraft.Viewport(0, 0, 1));
        return new PipelineDraft("sync", 1, revision, PipelineDraft.Mode.DAG, "sync", null, graph, null, null, null,
                null, Instant.EPOCH, Instant.EPOCH.plusSeconds(revision), "author");
    }
}
