package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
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
                WRITE	dummy_orders	dummy_orders	I	null	{id=5, payload=fixed123}	500	later	502
                ACK	1	0	0	503	later
                """);

        assertThat(RealDummyPipelineIT.confirmedInputCohort(witness, 0)).isEqualTo(confirmed);
    }
}
