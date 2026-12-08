package io.tapstate.app;

import io.tapstate.core.event.Op;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class KeyMoveRecoveryManifestTest {
    private static final String HASH = "a".repeat(64);
    private static final String OTHER = "b".repeat(64);
    private final KeyMoveRecoveryManifest.Header header = new KeyMoveRecoveryManifest.Header(UUID.randomUUID(),
            UUID.randomUUID(), HASH, HASH, OTHER, HASH, OTHER, "orders", 89,
            List.of(new KeyMoveRecoveryManifest.ProducerRange(1, 90, HASH, HASH, HASH),
                    new KeyMoveRecoveryManifest.ProducerRange(2, 91, OTHER, HASH, OTHER)));

    @Test
    void readsTheExactPrefixIncludingZeroOutputAndTheFirstRowOfTheNewEpoch() throws IOException {
        var original = manifest();
        assertThat(KeyMoveRecoveryManifest.decode(original.encode())).isEqualTo(original);
        assertThat(original.entries().getFirst().effect()).isNull();
        assertThat(original.entries().getLast().effect().unsetDigest()).isEqualTo(OTHER);
    }

    @Test
    void aDroppedRowOrWrongPhysicalEpochCannotBePublishedAsEvidence() {
        var original = manifest();
        assertThatThrownBy(() -> new KeyMoveRecoveryManifest(header, List.of(original.entries().getLast())))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new KeyMoveRecoveryManifest(header, List.of(original.entries().getFirst(),
                row(91, 1)))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new KeyMoveRecoveryManifest(header, List.of(original.entries().getFirst(),
                row(92, 2)))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void refusesAnEditedOrTruncatedManifestAndAnInvalidUtf8Record() throws IOException {
        byte[] encoded = manifest().encode();
        byte[] changed = new String(encoded, UTF_8).replace("redacted", "incorrect").getBytes(UTF_8);
        assertThatThrownBy(() -> KeyMoveRecoveryManifest.decode(changed)).isInstanceOf(IOException.class);
        assertThatThrownBy(() -> KeyMoveRecoveryManifest.decode(Arrays.copyOf(encoded, encoded.length - 1)))
                .isInstanceOf(IOException.class);
        encoded[encoded.length - 2] = (byte) 0xff;
        assertThatThrownBy(() -> KeyMoveRecoveryManifest.decode(encoded)).isInstanceOf(IOException.class);
    }

    private KeyMoveRecoveryManifest manifest() {
        return new KeyMoveRecoveryManifest(header,
                List.of(new KeyMoveRecoveryManifest.Entry(90, 1, Op.UPDATE, "redacted", null, List.of("id"), null),
                        row(91, 2)));
    }

    private static KeyMoveRecoveryManifest.Entry row(long position, long epoch) {
        return new KeyMoveRecoveryManifest.Entry(position, epoch, Op.UPDATE, "redacted", "redacted", List.of("id"),
                new KeyMoveRecoveryManifest.Effect(HASH, HASH, OTHER, HASH));
    }
}
