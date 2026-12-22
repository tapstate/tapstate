package io.tapstate.e2e;

import io.tapstate.core.lifecycle.PipelineState;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** One change, five documents and no following change that could repair a missing delivery. */
class NestFanoutRecoveryIT {
    @ParameterizedTest
    @EnumSource(Tiers.class)
    void aBlockedWriterKeepsBothPositionsBehindTheChange(Tiers tier, @TempDir Path directory) throws Exception {
        verify(tier, directory, false);
    }

    @Test
    void anotherMemberReplaysTheUnconfirmedChange(@TempDir Path directory) throws Exception {
        verify(Tiers.REAL_PROCESS, directory, true);
    }

    private void verify(Tiers tier, Path dir, boolean takeover) throws Exception {
        try (var test = new NestRelationFixture(tier, dir)) {
            test.sql("CREATE TABLE roots (id INT PRIMARY KEY, group_no INT)");
            test.sql("CREATE TABLE payments (payment_id INT PRIMARY KEY, owner INT, amount INT)");
            test.sql("INSERT INTO payments VALUES (1,7,20),(2,8,70)");
            test.sql("INSERT INTO roots VALUES (1,7),(2,7),(3,7),(4,7),(5,7),(6,8)");
            if (takeover) test.twoMembers();
            test.prepare("roots,payments");
            test.publish("fanout", "roots", """
                    version: tapstate/v1
                    kind: pipeline
                    id: fanout
                    source: relations
                    settings: { read_mode: snapshot_and_cdc }
                    transforms:
                      - id: totals
                        type: nest
                        from: { r: roots, p: payments }
                        root:
                          from: r
                          key: [id]
                          embed:
                            - from: p
                              key: [payment_id]
                              on: { owner: group_no }
                              as: rollup
                              rollup: { paid: { sum: $amount } }
                    serve:
                      from: totals
                      sync:
                        - source: documents
                          write_mode: upsert
                          match_fields: [id]
                          execution: { parallelism: 4 }
                    """, false);
            test.landed(2);
            test.change("payments", "UPDATE payments SET amount=21 WHERE payment_id=1", "1", "2", "3", "4", "5");
            assertTotals(test, 21);
            var before = test.cut("payments");
            int start = test.writes().size();
            Path hold = Files.writeString(dir.resolve("hold"), "2");
            Path blocked = dir.resolve("blocked");
            try {
                test.sql("INSERT INTO payments VALUES (3,7,10)");
                Await.until("another writer to land a root while root 2 is blocked", Duration.ofSeconds(75),
                        () -> Files.exists(blocked) && test.rows().stream()
                                .anyMatch(row -> row.get("paid", Number.class).longValue() == 31)
                                && test.writers("payments").containsValue(before.head() + 1),
                        () -> test.rows() + " " + test.writers("payments") + " " + test.control.failure("fanout"));
                var pending = test.cut("payments");
                long pid = Long.parseLong(Files.readString(blocked));
                System.out.printf("%s blocked pid=%d positions=%s writers=%s rows=%s%n", tier, pid,
                        pending, test.writers("payments"), test.rows());
                var offered = test.attempts();
                var current = offered.subList(start, offered.size());
                System.out.println("Before release (key, process/writer, batch) " + current);
                assertThat(current.stream().map(line -> line.split("\\t")[1]).distinct().count()).isGreaterThan(1);
                assertThat(current).anyMatch(line -> line.startsWith("2\t" + pid + "/"));
                assertThat(pending.head()).isEqualTo(before.head() + 1);
                assertThat(pending.ack()).isEqualTo(before.head());
                assertThat(pending.durable()).isEqualTo(before.head());
                assertThat(test.rows()).filteredOn(row -> row.get("id", Number.class).intValue() == 2)
                        .singleElement().satisfies(row -> assertThat(row.get("paid", Number.class).longValue()).isEqualTo(21));
                if (takeover) test.interruptWriter(pid);
            } finally {
                Files.deleteIfExists(hold);
            }
            var expected = new NestRelationFixture.Cut(before.head() + 1, before.head() + 1, before.head() + 1);
            Await.until("both durable positions after fan-out", Duration.ofSeconds(90),
                    () -> expected.equals(test.cut("payments")),
                    () -> test.cut("payments") + " " + test.rows() + " " + test.control.failure("fanout"));
            assertThat(test.control.state("fanout")).contains(PipelineState.RUNNING);
            assertTotals(test, 31);
            List<String> writes = test.writes();
            var moved = writes.subList(start, writes.size());
            assertThat(moved).containsOnly("1", "2", "3", "4", "5");
            if (takeover) assertThat(moved.stream().filter("2"::equals).count()).isGreaterThanOrEqualTo(2);
            System.out.printf("%s settled %s writes=%s%n", tier, expected, test.attempts().subList(start, writes.size()));
        }
    }

    private void assertTotals(NestRelationFixture test, int amount) {
        var rows = test.rows();
        assertThat(rows).extracting(row -> row.get("id", Number.class).intValue())
                .containsExactlyInAnyOrder(1, 2, 3, 4, 5, 6);
        for (var row : rows) {
            int id = row.get("id", Number.class).intValue();
            assertThat(row.get("paid", Number.class).longValue()).isEqualTo(id == 6 ? 70 : amount);
        }
    }
}
