package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DirectStreamWitnessTest {
    private static final String LOG = "srs-capture-source";
    private static final List<String> DIRECT = List.of("mail@1", "support@1");

    @Test
    void aSourceLogCannotReplaceEitherReaderOrCountAsAThirdDirectReader(@TempDir Path source) throws Exception {
        write(source, "mail", "mail@1", "BATCH 0 1 1 0\n");
        write(source, "log", LOG, "BATCH 0 1 1 0\n");
        write(source, "old", "support@1", "BATCH 0 1 1 0\nEND 1\n");
        var streams = new IndependentCdcRecoveryIT.DirectStreams(source, LOG, DIRECT);
        assertThat(streams.ready()).isFalse();
        write(source, "support", "support@1", "");
        streams.assertActive();
        assertThat(streams.delivered(1)).isFalse();
        write(source, "support", "support@1", "BATCH 0 1 1 0\n");
        assertThat(streams.delivered(1)).isTrue();
        write(source, "overlap", "support@1", "");
        assertThatThrownBy(streams::assertActive).isInstanceOf(AssertionError.class);
        assertThat(streams.delivered(1)).isFalse();
    }

    @Test
    void batchDeliveryRequiresExactlyTheExpectedReadersEvenWhenAnExtraReaderIsIdle(@TempDir Path source)
            throws Exception {
        var streams = new IndependentCdcRecoveryIT.DirectStreams(source, LOG, DIRECT);
        write(source, "mail", "mail@1", "BATCH 2 20 18 0\n");
        write(source, "support", "support@1", "BATCH 2 20 18 0\n");
        write(source, "log", LOG, "");
        assertThat(streams.delivered(20)).isTrue();
        for (String extra : List.of("support@1", "mail@2", "srs-capture-other", LOG)) {
            write(source, "extra", extra, "");
            assertThat(streams.delivered(20)).as("extra active reader %s", extra).isFalse();
            write(source, "extra", extra, "END 0\n");
            assertThat(streams.delivered(20)).isTrue();
        }
    }

    @Test
    void twoInvocationsMustBelongToDifferentExpectedOwners(@TempDir Path source) throws Exception {
        write(source, "first", "mail@1", "");
        var streams = new IndependentCdcRecoveryIT.DirectStreams(source, LOG, DIRECT);
        for (String other : List.of("mail@1", "support@2", "srs-capture-other")) {
            write(source, "second", other, "");
            assertThatThrownBy(streams::assertActive).isInstanceOf(AssertionError.class);
        }
        write(source, "second", "support@1", "");
        streams.assertActive();
    }

    private static void write(Path source, String id, String owner, String events) throws Exception {
        Files.writeString(source.resolve("stream-" + id), "START 0 support_case\nOWNER " + owner + "\n" + events);
    }
}
