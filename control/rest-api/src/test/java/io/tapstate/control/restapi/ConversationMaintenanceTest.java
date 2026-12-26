package io.tapstate.control.restapi;

import io.tapstate.control.core.PipelineDraftService;
import io.tapstate.spi.store.IoError;
import io.tapstate.core.common.TapstateException;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.ObjectProvider;
import tools.jackson.databind.ObjectMapper;

import java.text.MessageFormat;
import java.util.ArrayList;
import java.util.Map;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.when;

class ConversationMaintenanceTest {
    @ParameterizedTest
    @ValueSource(strings = {"scope", "cleaned", "formatVersion", "data"})
    void scheduledFailureRetainsSafeFieldAndStableRecordIdentityWithoutPrivateMaterial(String field) {
        @SuppressWarnings("unchecked")
        var drafts = (ObjectProvider<PipelineDraftService>) mock(ObjectProvider.class);
        var failure = new TapstateException(IoError.DOCUMENT_UNREADABLE,
                Map.of("id", "private-record-name", "field", field, "detail", "private-payload"),
                new IllegalArgumentException("private-cause"));
        when(drafts.getIfAvailable()).thenThrow(failure);
        var maintenance = new ConversationMaintenance(drafts, new ObjectMapper());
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
            assertThat(messages.getFirst()).contains(IoError.DOCUMENT_UNREADABLE.code(), "field=" + field, "record=");
            assertThat(messages.getLast()).isEqualTo(messages.getFirst());
            assertThat(messages.getFirst()).doesNotContain("private-record-name", "private-payload", "private-cause");
            doThrow(new TapstateException(IoError.DOCUMENT_UNREADABLE,
                    Map.of("id", "another-private-record", "field", field), null))
                    .when(drafts).getIfAvailable();
            maintenance.sweep();
            assertThat(messages.getLast()).contains("field=" + field).doesNotContain("another-private-record")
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
}
