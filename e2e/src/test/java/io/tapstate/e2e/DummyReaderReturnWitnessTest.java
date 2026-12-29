package io.tapstate.e2e;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DummyReaderReturnWitnessTest {
    @TempDir Path work;

    @ParameterizedTest
    @ValueSource(longs = {100, 101})
    void rejectsAReturnBeforeOrAtTheRequest(long requestAuditedAt) throws IOException {
        Path witness = writeWitness("TAIL_END\t100\treader-1\n");

        assertThatThrownBy(() -> RealDummyPipelineIT.readerReturnedAfter(witness, requestAuditedAt))
                .isInstanceOf(AssertionError.class).hasMessageContaining("reader return time after the audited request");
    }

    @Test
    void rejectsAReturnFromADifferentReader() throws IOException {
        Path witness = writeWitness("TAIL_END\t102\treader-2\n");

        assertThatThrownBy(() -> RealDummyPipelineIT.readerReturnedAfter(witness, 101))
                .isInstanceOf(AssertionError.class).hasMessageContaining("the same Dummy reader returned");
    }

    @Test
    void recognizesTheSameReaderReturningAfterTheRequest() throws IOException {
        Path witness = writeWitness("TAIL_END\t102\treader-1\n");

        assertThat(RealDummyPipelineIT.readerReturnedAfter(witness, 101)).isTrue();
    }

    @Test
    void acceptsASourceReaderReturningExactlyAtTheDeadline() throws IOException {
        Path witness = writeWitness("TAIL_END\t10101\treader-1\n");

        assertThat(RealDummyPipelineIT.sourceReaderReturnedAfter(witness, 101)).isTrue();
    }

    @ParameterizedTest
    @ValueSource(longs = {10001, 11000})
    void rejectsALateSourceReaderEvenWhenTheSourceCanStillConverge(long elapsedMillis) throws IOException {
        Path witness = writeWitness("TAIL_END\t" + (101 + elapsedMillis) + "\treader-1\n");

        assertThatThrownBy(() -> RealDummyPipelineIT.sourceReaderReturnedAfter(witness, 101))
                .isInstanceOf(AssertionError.class).hasMessageContaining("within 10 seconds of Source disable");
    }

    @Test
    void aHeldReaderHasNoReturn() throws IOException {
        assertThat(RealDummyPipelineIT.readerReturnedAfter(writeWitness(""), 101)).isFalse();
    }

    @Test
    void rejectsTwoReturnsFromTheSameReader() throws IOException {
        Path witness = writeWitness("TAIL_END\t102\treader-1\nTAIL_END\t103\treader-1\n");

        assertThatThrownBy(() -> RealDummyPipelineIT.readerReturnedAfter(witness, 101))
                .isInstanceOf(AssertionError.class);
    }

    private Path writeWitness(String tail) throws IOException {
        return Files.writeString(work.resolve("witness.tsv"), "TAIL_START\tDummyOffset\treader-1\n" + tail);
    }
}
