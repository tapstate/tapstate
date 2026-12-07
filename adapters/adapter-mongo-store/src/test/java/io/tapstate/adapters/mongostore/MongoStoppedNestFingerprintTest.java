package io.tapstate.adapters.mongostore;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.OperatorPlacement;
import io.tapstate.spi.store.PipelineIntentScope;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

class MongoStoppedNestFingerprintTest {

    private static final PipelineIntentScope SCOPE = new PipelineIntentScope("cluster", 1, "cache", "flow", 1);

    private static OperatorPlacement placement(String step, String path, String namespace) {
        return new OperatorPlacement(SCOPE, "cache", OperatorPlacement.Resource.NEST_STATE, step, path, namespace);
    }

    @Test
    void fingerprintIsOrderIndependentAndDetectsEveryLogicalChange() {
        var root = placement("order_doc", "root", "ns_root");
        var child = placement("order_doc", "items", "ns_items");
        record Entry(OperatorPlacement placement, String key, byte[] state) {}
        var a = new Entry(root, "k1", "state-1".getBytes(StandardCharsets.UTF_8));
        var b = new Entry(root, "k2", "state-2".getBytes(StandardCharsets.UTF_8));
        var c = new Entry(child, "c1", "child-state".getBytes(StandardCharsets.UTF_8));

        String forward = digest(List.of(a, b, c));
        String reversed = digest(List.of(c, b, a));
        String rotated = digest(List.of(b, c, a));

        assertThat(forward).hasSize(80).isEqualTo(reversed).isEqualTo(rotated);
        assertThat(digest(List.of(a, b))).isNotEqualTo(forward);
        assertThat(digest(List.of(a, new Entry(root, "k2", "state-X".getBytes(StandardCharsets.UTF_8)), c)))
                .isNotEqualTo(forward);
        assertThat(digest(List.of(a, new Entry(root, "k3", "state-2".getBytes(StandardCharsets.UTF_8)), c)))
                .isNotEqualTo(forward);
        assertThat(digest(List.of(a, b, new Entry(placement("order_doc", "items", "ns_other"), "c1",
                "child-state".getBytes(StandardCharsets.UTF_8))))).isNotEqualTo(forward);

        var pending = new MongoStoppedNest.Fingerprint();
        assertThatThrownBy(() -> pending.add(root, "k1", new byte[] {1}, true))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
    }

    @Test
    void replacementBudgetAllowsBoundsAndRejectsOversizedRootCountOrByteVolumeWithCodedError() {
        MongoStoppedNest.requireReplacementBudget("flow", "ns_root", 10, 1024, 10, 1024);

        assertThatThrownBy(() -> MongoStoppedNest.requireReplacementBudget("flow", "ns_root", 11, 512, 10, 1024))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.NEST_REPLACEMENT_CAPACITY);
                    assertThat(failure.args())
                            .containsEntry("pipeline", "flow")
                            .containsEntry("target", "ns_root")
                            .containsEntry("roots", 11L)
                            .containsEntry("maxRoots", 10L)
                            .containsEntry("bytes", 512L)
                            .containsEntry("maxBytes", 1024L);
                });

        assertThatThrownBy(() -> MongoStoppedNest.requireReplacementBudget("flow", "ns_root", 10, 1025, 10, 1024))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.NEST_REPLACEMENT_CAPACITY);
                    assertThat(failure.args())
                            .containsEntry("pipeline", "flow")
                            .containsEntry("target", "ns_root")
                            .containsEntry("roots", 10L)
                            .containsEntry("maxRoots", 10L)
                            .containsEntry("bytes", 1025L)
                            .containsEntry("maxBytes", 1024L);
                });
    }

    private static String digest(List<Object> entries) {
        var fp = new MongoStoppedNest.Fingerprint();
        for (Object item : entries) {
            try {
                var cls = item.getClass();
                fp.add((OperatorPlacement) cls.getMethod("placement").invoke(item),
                        (String) cls.getMethod("key").invoke(item),
                        (byte[]) cls.getMethod("state").invoke(item), false);
            } catch (ReflectiveOperationException unexpected) {
                throw new AssertionError(unexpected);
            }
        }
        return fp.hex();
    }
}
