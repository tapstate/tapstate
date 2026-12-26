package io.tapstate.control.restapi;

import io.tapstate.control.core.ConversationState;
import io.tapstate.control.core.PipelineDraftService;
import io.tapstate.spi.store.AiConversationStore;
import io.tapstate.spi.store.IoError;
import io.tapstate.core.common.TapstateException;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.ObjectProvider;
import tools.jackson.databind.ObjectMapper;

import java.text.MessageFormat;
import java.util.ArrayList;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.when;

class ConversationMaintenanceTest {
    @ParameterizedTest
    @ValueSource(strings = {"scope", "cleaned", "formatVersion", "data", "seq", "retired", "deleted", "inconsistent-generation"})
    void scheduledFailureRetainsSafeFieldAndStableRecordIdentityWithoutPrivateMaterial(String field) {
        @SuppressWarnings("unchecked")
        var drafts = (ObjectProvider<PipelineDraftService>) mock(ObjectProvider.class);
        var failure = new TapstateException(IoError.DOCUMENT_UNREADABLE,
                Map.of("id", "private-record-name", "field", field, "detail", "private-payload"),
                new IllegalArgumentException("private-cause"));
        var mapper = new ObjectMapper();
        if ("inconsistent-generation".equals(field)) {
            var inconsistent = inconsistentGeneration(mapper);
            when(drafts.getIfAvailable()).thenReturn(inconsistent);
        } else when(drafts.getIfAvailable()).thenThrow(failure);
        var maintenance = new ConversationMaintenance(drafts, mapper);
        var messages = new ArrayList<String>();
        var logger = Logger.getLogger(ConversationMaintenance.class.getName());
        var handler = new Handler() {
            @Override public void publish(LogRecord record) {
                messages.add(MessageFormat.format(record.getMessage(), record.getParameters()));
                assertThat(record.getThrown()).isNull();
            }
            @Override public void flush() {}
            @Override public void close() {}
        };
        logger.addHandler(handler);
        try {
            maintenance.sweep();
            maintenance.sweep();
            assertThat(messages).hasSize(2);
            String expected = "inconsistent-generation".equals(field) ? "data" : field;
            assertThat(messages.getFirst()).contains(IoError.DOCUMENT_UNREADABLE.code(), "field=" + expected,
                    "record=" + io.tapstate.core.model.canonical.CanonicalHash.ofText("private-record-name"));
            assertThat(messages.getLast()).isEqualTo(messages.getFirst());
            assertThat(messages.getFirst()).doesNotContain("private-record-name", "private-payload", "private-cause");
            doThrow(new TapstateException(IoError.DOCUMENT_UNREADABLE,
                    Map.of("id", "another-private-record", "field", expected), null))
                    .when(drafts).getIfAvailable();
            maintenance.sweep();
            assertThat(messages.getLast()).contains("field=" + expected).doesNotContain("another-private-record")
                    .isNotEqualTo(messages.getFirst());
            doThrow(new TapstateException(IoError.DOCUMENT_UNREADABLE,
                    Map.of("id", "another-private-record", "field", "private-field-name"), null))
                    .when(drafts).getIfAvailable();
            maintenance.sweep();
            assertThat(messages.getLast()).contains("field=unknown").doesNotContain("private-field-name", "another-private-record");
            assertThat(messages.getLast()).isNotEqualTo(messages.getFirst());
        } finally {
            maintenance.destroy();
            logger.removeHandler(handler);
        }
    }

    private static PipelineDraftService inconsistentGeneration(ObjectMapper mapper) {
        var service = mock(io.tapstate.spi.store.PipelineDraftStore.class);
        var store = mock(AiConversationStore.class);
        when(service.conversations()).thenReturn(Optional.of(store));
        var head = ConversationState.Head.empty(null, "digest");
        var run = new ConversationState.Run(new ConversationState.Basis("one", "none"), "running",
                5, Set.of(), "answer", null, 42);
        var expired = new AiConversationStore.Expired(
                new AiConversationStore.Header("private-record-name", "create", 4, 1, mapper.writeValueAsString(head)),
                new AiConversationStore.Attempt("turn", "1", 1, mapper.writeValueAsString(run)));
        when(store.maintain(anyLong(), any())).thenAnswer(call -> {
            java.util.function.Function<AiConversationStore.Expired, AiConversationStore.Interruption> interrupt =
                    call.getArgument(1);
            interrupt.apply(expired);
            return false;
        });
        return new PipelineDraftService(service);
    }
}
