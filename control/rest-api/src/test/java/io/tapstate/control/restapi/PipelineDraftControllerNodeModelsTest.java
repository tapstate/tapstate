package io.tapstate.control.restapi;

import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.DraftNodeModels;
import io.tapstate.control.core.PipelineDraftService;
import io.tapstate.core.common.TapstateException;
import io.tapstate.messages.MessageCatalog;
import io.tapstate.spi.store.DraftModelStore;
import io.tapstate.spi.store.PipelineDraft;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import tools.jackson.databind.ObjectMapper;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PipelineDraftControllerNodeModelsTest {

    @Test
    void explicitNullTableAndCandidateAreTreatedAsOmittedOptionalFields() {
        var draftStore = new PipelineApiTest.FakePipelineDraftStore();
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("src", "source", "salesdb", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("target", "target", null, "archive_orders", Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("e1", "src", "target")),
                new PipelineDraft.Viewport(0, 0, 1));
        var draft = new PipelineDraft("orders", 1, 1, PipelineDraft.Mode.DAG, "orders", null, graph, null, null, null,
                null, Instant.EPOCH, Instant.EPOCH.plusSeconds(1), "author");
        draftStore.create(draft);

        var readCalls = new AtomicInteger();
        var lastTable = new AtomicReference<>("unset");
        var modelStore = (DraftModelStore) Proxy.newProxyInstance(DraftModelStore.class.getClassLoader(),
                new Class<?>[] {DraftModelStore.class}, (proxy, method, args) -> {
                    if ("readNodes".equals(method.getName())) {
                        readCalls.incrementAndGet();
                        lastTable.set((String) args[3]);
                        return Optional.empty();
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
        var service = new PipelineDraftService(draftStore);
        var nodeModels = new DraftNodeModels(() -> modelStore, (d, n, t) -> List.of());

        var controller = new PipelineDraftController(provider(service), new ObjectMapper(), provider(nodeModels),
                MessageCatalog.bundled(), org.mockito.Mockito.mock(ConversationRequests.class));
        var body = new LinkedHashMap<String, Object>();
        body.put("revision", 1);
        body.put("nodeIds", List.of("target"));
        body.put("table", null);
        body.put("candidate", null);

        var answer = controller.nodeModels("orders", body);

        assertThat(answer.revision()).isEqualTo(1L);
        assertThat(answer.outputs()).singleElement().satisfies(item -> {
            assertThat(item.nodeId()).isEqualTo("target");
            assertThat(item.table()).isNull();
            assertThat(item.phase()).isEqualTo(DraftModelStore.Phase.QUEUED);
        });
        assertThat(readCalls.get()).isEqualTo(1);
        assertThat(lastTable.get()).isNull();

        var blankTable = new LinkedHashMap<String, Object>();
        blankTable.put("revision", 1);
        blankTable.put("nodeIds", List.of("target"));
        blankTable.put("table", "   ");
        assertThatThrownBy(() -> controller.nodeModels("orders", blankTable))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ControlError.MALFORMED_REQUEST));
    }

    private static <T> ObjectProvider<T> provider(T value) {
        return new ObjectProvider<>() {
            @Override public T getObject(Object... args) { return value; }
            @Override public T getIfAvailable() { return value; }
            @Override public T getIfUnique() { return value; }
            @Override public T getObject() { return value; }
        };
    }
}
