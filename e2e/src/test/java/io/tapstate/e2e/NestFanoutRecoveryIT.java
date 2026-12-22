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

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void correctDocumentsAndAnotherConsumerCannotConfirmAnOutstandingWrite(Tiers tier, @TempDir Path dir)
            throws Exception {
        try (var test = new NestRelationFixture(tier, dir)) {
            test.seed();
            test.sql("DELETE FROM payments WHERE payment_id='M1'");
            test.prepare("cases, patients, hospital_data, visits, payments, patient_ext");
            var definition = NestRelationFixture.example("case_documents")
                    .replace("      write_mode: upsert", "      write_mode: upsert\n      execution: { parallelism: 4 }");
            test.publish("case_documents", "cases", definition, false);
            test.landed(6);
            var peer = definition.replace("id: case_documents", "id: peer_cases")
                    .replace("- source: documents", "- source: documents\n      rename: { prefix: peer_ }");
            test.control.sourceRequest("POST", "/api/artifacts:apply", java.util.Map.of("resolveStored", true,
                    "drafts", List.of(java.util.Map.of("source", "peer.tap.yml", "content", peer))), null, 200);
            test.control.lifecycle("peer_cases", io.tapstate.core.lifecycle.LifecycleVerb.START);
            Await.until("the independent reader to finish its snapshot", () -> {
                var snapshot = test.control.snapshotTables("peer_cases");
                return snapshot.size() == 6 && snapshot.values().stream()
                        .allMatch(io.tapstate.core.lifecycle.TableSnapshot::landed);
            }, () -> test.control.failure("peer_cases").toString());
            assertThat(paid(test, 20)).isTrue();
            var before = test.cut("payments");
            long sequence = before.head() + 1;
            int prior = test.writes().size();
            var complete = new NestRelationFixture.Cut(sequence, sequence, sequence);
            var hold = Files.writeString(dir.resolve("hold"), "after:H2/7");
            try {
                test.sql("INSERT INTO payments VALUES ('M1','N1',10)");
                Await.until("both target rows and the other consumer to finish while the write is held",
                        () -> Files.exists(dir.resolve("unconfirmed")) && paid(test, 30)
                                && complete.equals(test.peerCut("payments", "peer_cases")),
                        () -> test.rows() + " " + test.cut("payments") + " " + test.peerCut("payments", "peer_cases"));
                var pending = test.cut("payments");
                System.out.printf("%s correct targets, held=%s peer=%s writers=%s%n", tier, pending,
                        test.peerCut("payments", "peer_cases"), test.writers("payments"));
                assertThat(pending.head()).isEqualTo(sequence);
                assertThat(pending.ack()).isLessThan(sequence);
                assertThat(pending.durable()).isLessThan(sequence);
            } finally {
                Files.deleteIfExists(hold);
            }
            Await.until("the original consumer to settle without another input",
                    () -> complete.equals(test.cut("payments")), () -> test.cut("payments").toString());
            assertThat(paid(test, 30)).isTrue();
            var writes = test.writes();
            assertThat(writes.subList(prior, writes.size())).containsOnly("H1/7", "H2/7");
        }
    }

    private boolean paid(NestRelationFixture test, long amount) {
        var rows = test.rows();
        if (rows.size() != 3) return false;
        return rows.stream().filter(row -> "7".equals(row.get("case_no")))
                .filter(row -> row.get("patient", org.bson.Document.class).get("paid") instanceof Number paid
                        && paid.longValue() == amount)
                .map(row -> row.getString("hospital_code")).sorted().toList().equals(List.of("H1", "H2"));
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
            // If capture also moved, it can redeliver the last source event. Both positions must
            // cover the original change and reach the observed head, including any retransmission.
            Await.until("both durable positions after fan-out", Duration.ofSeconds(90), () -> {
                var cut = test.cut("payments");
                return cut.head() >= before.head() + 1 && cut.ack() == cut.head() && cut.durable() == cut.head();
            }, () -> test.cut("payments") + " " + test.rows() + " " + test.control.failure("fanout"));
            var settled = test.cut("payments");
            assertThat(settled.ack()).isEqualTo(settled.head());
            assertThat(settled.durable()).isEqualTo(settled.head());
            if (!takeover) assertThat(settled.head()).isEqualTo(before.head() + 1);
            assertThat(test.control.state("fanout")).contains(PipelineState.RUNNING);
            assertTotals(test, 31);
            List<String> writes = test.writes();
            var moved = writes.subList(start, writes.size());
            assertThat(moved).containsOnly("1", "2", "3", "4", "5");
            if (takeover) assertThat(moved.stream().filter("2"::equals).count()).isGreaterThanOrEqualTo(2);
            System.out.printf("%s settled %s writes=%s%n", tier, settled, test.attempts().subList(start, writes.size()));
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
