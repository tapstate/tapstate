package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ColdRecoveryOffsetWitnessTest {
    @Test
    void reusedPidKeepsOldLedgersSeparateAndStillExposesFreshDirectOffsets(@TempDir Path directory) throws Exception {
        var reads = Files.createDirectory(directory.resolve("witness"));
        long pid = 123;
        var direct = ColdRecoveryStartupAuthorityIT.offsetWitness(reads, pid);
        var oldLedgers = Map.of(direct.getFileName().toString(), "direct offset",
                "reads-123.tsv", "direct read", "other-offsets-123.tsv", "source offset",
                "other-reads-123.tsv", "source read");
        for (var entry : oldLedgers.entrySet()) {
            Files.writeString(reads.resolve(entry.getKey()), entry.getValue());
        }
        var differentPid = Files.writeString(reads.resolve("offsets-124.tsv"), "different pid");
        var marker = Files.writeString(reads.resolve("witness-pipeline"), "unissued");

        ColdRecoveryStartupAuthorityIT.archivePreviousBootWitnesses(reads, pid);

        try (var files = Files.list(reads)) {
            assertThat(files.toList()).containsExactlyInAnyOrder(differentPid, marker);
        }
        try (var boots = Files.list(directory.resolve("witness-previous-boots"))) {
            var archived = boots.toList();
            assertThat(archived).hasSize(1);
            for (var entry : oldLedgers.entrySet()) {
                assertThat(Files.readString(archived.getFirst().resolve(entry.getKey()))).isEqualTo(entry.getValue());
            }
        }

        Files.writeString(direct, "fresh direct offset");
        assertThat(ColdRecoveryStartupAuthorityIT.offsetWitness(reads, pid)).exists().hasContent("fresh direct offset");
    }
}
