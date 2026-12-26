package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class FixedDummyInputAcknowledgementTest {
    @TempDir Path directory;

    @ParameterizedTest
    @CsvSource({"missing, false", "0, false", "1, false", "2, true"})
    void requiresTheFullInsertCountOfTheCallContainingTheLastCohortRow(String inserted, boolean confirmed)
            throws IOException {
        Path witness = directory.resolve("witness.tsv");
        String trace = """
                FIXED_INPUT_TAIL	fixed
                CDC		dummy_orders	I	null	{id=1, payload=fixed123}	100	fixed	101
                CDC		dummy_orders	I	null	{id=2, payload=fixed123}	200	fixed	201
                CDC		dummy_orders	I	null	{id=3, payload=fixed123}	300	fixed	401
                CDC		dummy_orders	I	null	{id=4, payload=fixed123}	400	fixed	401
                WRITE	dummy_orders	dummy_orders	I	null	{id=1, payload=fixed123}	100	first	102
                ACK	1	0	0	103	first
                WRITE	dummy_orders	dummy_orders	I	null	{id=2, payload=fixed123}	200	second	202
                ACK	1	0	0	203	second
                WRITE	dummy_orders	dummy_orders	I	null	{id=3, payload=fixed123}	300	batch	402
                WRITE	dummy_orders	dummy_orders	I	null	{id=4, payload=fixed123}	400	batch	402
                """;
        String batchAck = inserted.equals("missing") ? "" : "ACK\t" + inserted + "\t0\t0\t403\tbatch\n";
        Files.writeString(witness, trace + batchAck + """
                FIXED_INPUT_TAIL	reopened
                CDC		dummy_orders	I	null	{id=1, payload=fixed123}	500	reopened	501
                CDC		dummy_orders	I	null	{id=2, payload=fixed123}	600	reopened	601
                CDC		dummy_orders	I	null	{id=3, payload=fixed123}	700	reopened	701
                WRITE	dummy_orders	dummy_orders	I	null	{id=1, payload=fixed123}	500	later	702
                WRITE	dummy_orders	dummy_orders	I	null	{id=2, payload=fixed123}	600	later	702
                WRITE	dummy_orders	dummy_orders	I	null	{id=3, payload=fixed123}	700	later	702
                ACK	3	0	0	703	later
                """);

        assertThat(RealDummyPipelineIT.confirmedInputCohort(witness, 0)).isEqualTo(confirmed);
    }

    @ParameterizedTest
    @CsvSource({"0, true", "1, false"})
    void reopeningCanReplaceAnEmptyInvocationButCannotSkipItsFirstEvent(int firstRows, boolean confirmed)
            throws IOException {
        Path witness = directory.resolve("witness.tsv");
        Files.writeString(witness, "FIXED_INPUT_TAIL\tabandoned\n"
                + (firstRows == 0 ? "" : """
                CDC		dummy_orders	I	null	{id=1, payload=fixed123}	50	abandoned	51
                """)
                + """
                FIXED_INPUT_TAIL	reopened
                CDC		dummy_orders	I	null	{id=1, payload=fixed123}	100	reopened	101
                CDC		dummy_orders	I	null	{id=2, payload=fixed123}	200	reopened	201
                CDC		dummy_orders	I	null	{id=3, payload=fixed123}	300	reopened	301
                WRITE	dummy_orders	dummy_orders	I	null	{id=1, payload=fixed123}	100	batch	302
                WRITE	dummy_orders	dummy_orders	I	null	{id=2, payload=fixed123}	200	batch	302
                WRITE	dummy_orders	dummy_orders	I	null	{id=3, payload=fixed123}	300	batch	302
                ACK	3	0	0	303	batch
                """);

        assertThat(RealDummyPipelineIT.confirmedInputCohort(witness, 0)).isEqualTo(confirmed);
        long now = System.nanoTime();
        assertThat(RealDummyPipelineIT.confirmedInputCohortBefore(witness, 0, now - 1)).isFalse();
        assertThat(RealDummyPipelineIT.confirmedInputCohortBefore(witness, 0, now + Duration.ofSeconds(25).toNanos()))
                .isEqualTo(confirmed);
    }

    @ParameterizedTest
    @CsvSource({"other, 100, false", "other, 400, true"})
    void rejectsAnAckThatCannotBeAttributedToTheFirstChannel(String laterChannel, long laterTime, boolean confirmed)
            throws IOException {
        Path witness = directory.resolve("witness.tsv");
        Files.writeString(witness, """
                FIXED_INPUT_TAIL	fixed
                CDC		dummy_orders	I	null	{id=1, payload=fixed123}	100	fixed	101
                CDC		dummy_orders	I	null	{id=2, payload=fixed123}	200	fixed	201
                CDC		dummy_orders	I	null	{id=3, payload=fixed123}	300	fixed	301
                CDC		dummy_orders	I	null	{id=1, payload=fixed123}	%d	%s	302
                WRITE	dummy_orders	dummy_orders	I	null	{id=1, payload=fixed123}	100	batch	303
                WRITE	dummy_orders	dummy_orders	I	null	{id=2, payload=fixed123}	200	batch	303
                WRITE	dummy_orders	dummy_orders	I	null	{id=3, payload=fixed123}	300	batch	303
                ACK	3	0	0	304	batch
                """.formatted(laterTime, laterChannel));

        assertThat(RealDummyPipelineIT.confirmedInputCohort(witness, 0)).isEqualTo(confirmed);
    }
}
