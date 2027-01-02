package io.tapstate.e2e;

import static io.tapstate.e2e.SrsLogJobRecoveryIT.pipeline;
import static org.assertj.core.api.Assertions.assertThat;

import io.tapstate.testsupport.DockerGate;
import org.bson.Document;
import org.junit.jupiter.api.Test;

/**
 * A Copy with SRS appends captured changes to {@code srs_events}. Sequences that the log does not hold
 * yet are written as inserts: a replacement upsert per event costs the store several times the server
 * time of an insert, and on a backlog that cost decides how fast capture can run.
 */
class ACapturedBatchIsInsertedIntoTheSrsLogWithoutUpsertsIT {
    private static final int PAIRS = 20;

    @Test
    void newSequencesReachTheLogAsInsertsAndTheTargetStillMatchesTheSource() throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        try (var fixture = new SrsLogJobRecoveryIT.Fixture();
                var server = Tiers.REAL_PROCESS.launch(fixture.storage)) {
            var control = fixture.configure(server);
            String chain = fixture.warm(control);
            var confirmed = fixture.confirmed(chain);
            var before = eventWrites(fixture);

            fixture.writeMixedBatch(3, PAIRS);
            fixture.awaitTargets(control, chain, 3 + PAIRS - 1, confirmed);

            var after = eventWrites(fixture);
            assertThat(after.inserts() - before.inserts()).as("insert commands on srs_events").isPositive();
            assertThat(after.updates() - before.updates()).as("update statements on srs_events").isZero();
            for (String table : SrsLogJobRecoveryIT.TABLES) {
                assertThat(control.failure(pipeline(table))).as(table).isEmpty();
            }
        }
    }

    /** Server-side counters of the cache's event collection, from the store's own per-namespace accounting. */
    private static EventWrites eventWrites(SrsLogJobRecoveryIT.Fixture fixture) {
        var totals = fixture.cacheClient.getDatabase("admin").runCommand(new Document("top", 1))
                .get("totals", Document.class);
        var events = totals.get(fixture.events.getNamespace().getFullName(), Document.class);
        if (events == null) return new EventWrites(0, 0);
        return new EventWrites(count(events, "insert"), count(events, "update"));
    }

    private static long count(Document namespace, String operation) {
        return ((Number) namespace.get(operation, Document.class).get("count")).longValue();
    }

    private record EventWrites(long inserts, long updates) {}
}
