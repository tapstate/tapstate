package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import java.util.LinkedHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StoppedNestStagingTest {
    @Test void aFailedAttemptCannotDeliverOrContaminateTheNextOne() {
        var rows = new LinkedHashMap<String, byte[]>();
        var failure = new IllegalStateException("interrupted");
        assertThatThrownBy(() -> {
            try (var stage = StoppedNestStaging.open()) {
                stage.append("old", new byte[]{1});
                throw failure;
            }
        }).isSameAs(failure);
        try (var stage = StoppedNestStaging.open()) {
            String key = "A".repeat(70000) + (char) 0xd800;
            var bytes = new byte[90000];
            bytes[0] = 42;
            stage.append(key, bytes);
            bytes[0] = 1;
            stage.append("other", bytes);
            stage.deliver(() -> {}, rows::put);
            assertThat(rows.keySet()).containsExactly(key, "other");
            assertThat(rows.get(key)[0]).isEqualTo((byte) 42);
            assertThat(rows.get("other")).isEqualTo(bytes);
            assertThatThrownBy(() -> stage.append("late", bytes)).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> stage.deliver(() -> {}, rows::put)).isInstanceOf(TapstateException.class);
        }
    }

    @Test void corruptionAnywhereInTheAttemptFailsBeforeTheFirstRowIsDelivered() throws Exception {
        try (var stage = StoppedNestStaging.open()) {
            stage.append("first", new byte[90000]);
            stage.append("second", new byte[90000]);
            var field = StoppedNestStaging.class.getDeclaredField("file");
            field.setAccessible(true);
            var file = (java.nio.channels.FileChannel) field.get(stage);
            file.write(java.nio.ByteBuffer.wrap(new byte[]{42}), 100000);
            assertThatThrownBy(() -> stage.deliver(() -> {}, (key, value) -> {
                throw new AssertionError("corrupt candidates escaped");
            })).isInstanceOf(TapstateException.class);
        }
    }

    @Test void aTransactionRetryReplaysTheEntireSealedImage() {
        try (var stage = StoppedNestStaging.open()) {
            stage.append("first", new byte[]{1});
            stage.append("last", new byte[]{2});
            stage.seal();
            assertThatThrownBy(() -> stage.replay(() -> {}, (key, value) -> {
                throw new IllegalStateException("retry transaction");
            })).isInstanceOf(IllegalStateException.class);
            var rows = new LinkedHashMap<String, byte[]>();
            stage.replay(() -> {}, rows::put);
            assertThat(rows.keySet()).containsExactly("first", "last");
            assertThat(rows.get("last")).containsExactly(2);
        }
    }

    @Test void aLostGuardOrInterruptedReaderCannotResumeAPrefix() {
        var received = new AtomicInteger();
        var stopped = new IllegalStateException("lost ownership");
        try (var stage = StoppedNestStaging.open()) {
            stage.append("a", new byte[]{1});
            stage.append("b", new byte[]{2});
            assertThatThrownBy(() -> stage.deliver(() -> {
                if (received.get() == 1) throw stopped;
            }, (key, value) -> received.incrementAndGet())).isSameAs(stopped);
            assertThat(received.get()).isOne();
            assertThatThrownBy(() -> stage.deliver(() -> {}, (key, value) -> received.incrementAndGet()))
                    .isInstanceOf(TapstateException.class);
            assertThat(received.get()).isOne();
        }
    }
}
