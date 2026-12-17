package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.bson.BsonDocument;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SnapshotAcknowledgementEvidenceTest {
    @TempDir Path directory;

    @Test
    void rejects_an_acknowledgement_from_a_clock_step_that_reversed_before_readback() throws Exception {
        var now = BenchmarkClock.sample();
        var start = new BenchmarkClock.Sample(now.beforeNanos() - 10_000_000_000L,
                now.epochMillis() - 10_000, now.afterNanos() - 10_000_000_000L);
        var trace = directory.resolve("dummy.tsv");
        Files.writeString(trace, "4\t" + (start.epochMillis() + 5_000)
                + "\t" + (start.beforeNanos() + 8_000_000_000L)
                + "\t" + (start.beforeNanos() + 8_001_000_000L) + "\n");
        var evidence = evidence();
        assertThrows(BenchmarkRunIT.Unverified.class,
                () -> BenchmarkRunIT.recordDummyCompletion(evidence, trace, start, start.beforeNanos(), 4));
    }

    @Test
    void unavailable_banking_acknowledgements_are_insufficient_evidence() throws Exception {
        var evidence = evidence();
        RelationalNestBenchmark.recordSnapshotCompletion(
                evidence, directory.resolve("banking"), Map.of(1L, "digest"), BenchmarkClock.sample());
        assertThat(evidence.result.get("snapshot_completion")).isInstanceOfSatisfying(Map.class,
                completion -> assertThat(completion.get("status")).isEqualTo("insufficient"));
    }

    private BenchmarkRunIT.Evidence evidence() throws Exception {
        Path stub = Files.writeString(directory.resolve("fixture.jar"), "fixture");
        String original = System.getProperty("tapstate.e2e.boot-jar");
        System.setProperty("tapstate.e2e.boot-jar", stub.toString());
        try {
            return new BenchmarkRunIT.Evidence(
                    BsonDocument.parse("{run_id:'run',identity:{code_sha:'sha'}}"),
                    BsonDocument.parse("{id:'test',case_version:2,definition_sha256:'digest'}"),
                    1, "snapshot", stub, BsonDocument.parse("{scale:'formal'}"));
        } finally {
            if (original == null) System.clearProperty("tapstate.e2e.boot-jar");
            else System.setProperty("tapstate.e2e.boot-jar", original);
        }
    }
}
