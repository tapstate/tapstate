package io.tapstate.adapters.pdk;

import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.value.TapNumberValue;
import io.tapdata.entity.schema.value.TapRawValue;
import io.tapdata.pdk.apis.entity.FilterResults;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.entity.schema.value.TapStringValue;
import io.tapstate.core.common.FailureFact;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.spi.sink.DdlPolicy;
import io.tapstate.spi.sink.SinkConfig;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.TargetField;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.sink.WriteMode;
import io.tapstate.spi.sink.TargetIndex;
import io.tapstate.spi.sink.WriteResult;
import io.tapstate.spi.store.SinkPreparationStore;
import org.assertj.core.api.Assertions;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The write-side PDK bridge: {@link PdkSinkPort} encoding tapstate envelopes back to PDK record events
 * and driving a connector's registered write function, with connector-side failures surfaced as coded
 * connector-domain exceptions and the write mode / ddl policy enforced. Synthetic connectors compiled
 * at test time stand in for a real connector jar and the PDK runtime the host does not yet provide.
 */
class PdkSinkPortTest {

    @Test
    void countedJoinReconciliationPreservesPeersAndIsIdempotentAfterCommit(@TempDir Path dir) throws Exception {
        var projection = Map.<String, Object>of("id", 7, "value", "same");
        var peer = Map.<String, Object>of("id", List.of(7, 8), "value", "same");
        try (var target = new JoinTransactionTarget(dir, List.of(projection, peer, peer))) {
            var peers = new RetainedJoinPeers(peer);
            try (var writer = target.writer(List.of())) {
                writer.reconcile(projection, 2, peers, () -> target.calls.add("fence"));
                assertThat(target.rows).containsExactlyInAnyOrder(peer, peer, projection, projection);
                assertThat(target.calls).containsSubsequence("begin", "delete", "delete", "delete",
                        "insert", "insert", "insert", "insert", "commit", "lookup");
                assertThat(peers.validations).isOne();
                target.calls.clear();
                writer.reconcile(projection, 2, new RetainedJoinPeers(peer), () -> target.calls.add("fence"));
                assertThat(target.calls).containsExactly("fence", "lookup", "lookup");
            }
        }
    }

    @Test
    void aWidenedContainingArrayKeepsItsConfirmedIntegerWidth(@TempDir Path dir) throws Exception {
        var scalar = Map.<String, Object>of("id", 25L, "value", "x");
        for (var id : List.<Number>of((byte) 25, (short) 25, 25)) {
            var peer = Map.<String, Object>of("id", id, "value", List.of("x"));
            var retained = orderImage(new TapCodecsRegistry(), peer);
            try (var target = new JoinTransactionTarget(dir, List.of(scalar, peer, peer));
                    var writer = target.writer(List.of())) {
                target.readback = row -> Map.of("id", ((Number) row.get("id")).longValue(), "value", row.get("value"));
                writer.reconcile(scalar, 0, new RetainedJoinPeers(retained), () -> {});
                assertThat(target.rows).containsExactly(peer, peer);
                target.calls.clear();
                writer.reconcile(scalar, 0, new RetainedJoinPeers(retained), () -> {});
                assertThat(target.calls).containsExactly("lookup", "lookup");
            }
        }
    }

    @Test
    void aContainingArrayKeepsTheOtherColumnsOfItsOwnContribution(@TempDir Path dir) throws Exception {
        var stamp = ZonedDateTime.parse("2026-11-01T01:30:12.123456789-04:00[America/New_York]");
        var utc = stamp.withZoneSameInstant(java.time.ZoneOffset.UTC);
        for (var pair : List.<List<?>>of(List.of(25, 25L), List.of(25L, 25), List.of(stamp, stamp.toOffsetDateTime()),
                List.of(Map.of("n", List.of(25)), Map.of("n", List.of(25L))),
                List.of(utc, stamp), List.of(utc, stamp.toOffsetDateTime()))) {
            var scalar = Map.<String, Object>of("id", pair.getFirst(), "value", "x");
            var peer = Map.<String, Object>of("id", pair.getLast(), "value", List.of("x"));
            var codecs = new TapCodecsRegistry();
            var projection = orderImage(codecs, scalar);
            var committed = orderImage(codecs, peer);
            try (var target = new JoinTransactionTarget(dir, List.of(scalar, peer));
                    var writer = target.writer(List.of())) {
                if (pair.getFirst().equals(utc))
                    target.readback = row -> Map.of("id", utc, "value", row.get("value"));
                writer.reconcile(projection, 0, new RetainedJoinPeers(committed), () -> {});
                assertThat(target.rows).containsExactly(peer);
                target.calls.clear();
                writer.reconcile(projection, 0, new RetainedJoinPeers(committed), () -> {});
                assertThat(target.calls).containsExactly("lookup", "lookup");
            }
        }
    }

    @Test
    void countedReconciliationKeepsEachPhysicalPeerAcrossReplayAndRetraction(@TempDir Path dir) throws Exception {
        var stamp = ZonedDateTime.parse("2026-11-01T01:30:12.123456789-04:00[America/New_York]");
        for (var pair : List.<List<?>>of(List.of(25L, 25), List.of(new BigDecimal("25.0"),
                new BigDecimal("25.00")), List.of(stamp, stamp.toOffsetDateTime()),
                List.of(Map.of("qty", List.of(25L)), Map.of("qty", List.of(25))))) {
            var first = Map.<String, Object>of("id", 7L, "value", pair.getFirst());
            var second = Map.<String, Object>of("id", 7L, "value", pair.getLast());
            var codecs = new TapCodecsRegistry();
            var one = orderImage(codecs, first);
            var two = orderImage(codecs, second);
            try (var target = new JoinTransactionTarget(dir, List.of(first, first))) {
                try (var writer = target.writer(List.of())) {
                    writer.reconcile(two, 2, variants(one, 2, 0), () -> {});
                    assertThat(target.rows).containsExactlyInAnyOrder(first, first, second, second);
                }
                target.calls.clear();
                try (var writer = target.writer(List.of())) {
                    writer.reconcile(two, 2, variants(one, 2, 2), () -> {});
                    if (pair.getFirst() instanceof Long && pair.getLast() instanceof Integer)
                        assertThat(target.calls).containsExactly("lookup");
                    else assertThat(target.calls).containsExactly("lookup", "lookup");
                    assertThat(target.rows).containsExactlyInAnyOrder(first, first, second, second);
                    writer.reconcile(one, 0, variants(two, 2, 2), () -> {});
                    assertThat(target.rows).containsExactly(second, second);
                }
                try (var writer = target.writer(List.of())) {
                    writer.reconcile(two, 0, new RetainedJoinPeers(), () -> {});
                    assertThat(target.rows).isEmpty();
                }
            }
        }
    }

    private static Map<String, Object> orderImage(TapCodecsRegistry codecs, Map<String, Object> fields) {
        var event = TapInsertRecordEvent.create().table("orders").after(fields);
        return TapEventCodec.decodeChange(event, codecs, Map.of()).after();
    }

    private static void assertConflictingKey(TapstateException failure) {
        assertThat(failure.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED);
        assertThat(failure.args()).containsOnly(Map.entry("connector", "demo"), Map.entry("table", "orders"),
                Map.entry("detail", "target key equivalence conflict"));
    }

    private static RetainedJoinPeers variants(Map<String, Object> row, long count, long own) {
        var peers = new RetainedJoinPeers();
        peers.own = own;
        peers.variant = new PdkJoinWriter.Peer("sibling", row, count);
        return peers;
    }

    @Test
    void aWideningTargetCannotEraseTheRemainingIntegerContribution(@TempDir Path dir) throws Exception {
        var wide = Map.<String, Object>of("id", 7L, "value", 25L);
        var narrow = Map.<String, Object>of("id", 7, "value", 25);
        var row = orderImage(new TapCodecsRegistry(), narrow);
        try (var target = new JoinTransactionTarget(dir, List.of(wide, wide, narrow, narrow));
                var writer = target.writer(List.of())) {
            target.readback = image -> Map.of("id", ((Number) image.get("id")).longValue(),
                    "value", ((Number) image.get("value")).longValue());
            writer.reconcile(wide, 0, variants(row, 2, 2), () -> {});
            assertThat(target.rows).containsExactly(narrow, narrow);
        }
    }

    @Test
    void exactFloatWideningCanConfirmAKeyedWriteWithoutAnotherTransaction(@TempDir Path dir) throws Exception {
        var value = 0.1f;
        var nativeRow = Map.<String, Object>of("id", 7L, "value", value);
        var projection = orderImage(new TapCodecsRegistry(), nativeRow);
        try (var target = new JoinTransactionTarget(dir, List.of());
                var writer = target.writer(List.of("id"))) {
            target.readback = row -> Map.of("id", row.get("id"), "value", ((Number) row.get("value")).doubleValue());
            writer.reconcile(projection, 1, new RetainedJoinPeers(), () -> {});
            assertThat(target.rows).containsExactly(nativeRow);
            target.calls.clear();
            writer.reconcile(projection, 1, new RetainedJoinPeers(), () -> {});
            assertThat(target.calls).containsExactly("lookup");
            target.readback = row -> Map.of("id", row.get("id"), "value", Math.nextUp((double) value));
            assertThatThrownBy(() -> writer.reconcile(projection, 1, new RetainedJoinPeers(), () -> {}))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED);
                        assertThat(failure.args()).containsOnly(Map.entry("connector", "demo"),
                                Map.entry("table", "orders"), Map.entry("detail", "unconfirmed Join result"));
                    });
        }
    }

    @Test
    void selectedDoubleRecognizesOnlyTheExactExpansionOfAStoredFloat(@TempDir Path dir) throws Exception {
        var first = Map.<String, Object>of("id", 0.1f, "value", "same");
        try (var target = new JoinTransactionTarget(dir, List.of(first));
                var writer = target.writer(List.of("id"))) {
            writer.reconcile(Map.of("id", (double) 0.1f, "value", "same"), 1, new RetainedJoinPeers(), () -> {});
            assertThat(target.calls).containsExactly("lookup");
            assertThatThrownBy(() -> writer.reconcile(Map.of("id", 0.1d, "value", "same"), 1,
                    new RetainedJoinPeers(), () -> {})).isInstanceOfSatisfying(TapstateException.class, PdkSinkPortTest::assertConflictingKey);
            assertThat(target.calls).containsExactly("lookup", "lookup");
            assertThat(target.rows).containsExactly(first);
        }
    }

    @Test
    void selectedJsonKeyRecognizesNestedNumbersAcrossWidthsOnReplay(@TempDir Path dir) throws Exception {
        var stored = Map.<String, Object>of("id", 7L, "value", Map.of("qty", List.of(new Object[] {25L}, 2L)));
        var projection = orderImage(new TapCodecsRegistry(),
                Map.of("id", 7L, "value", Map.of("qty", List.of(new Object[] {25}, 2))));
        try (var target = new JoinTransactionTarget(dir, List.of(stored));
                var writer = target.writer(List.of("value"))) {
            writer.reconcile(projection, 1, new RetainedJoinPeers(), () -> {});
            assertThat(target.calls).containsExactly("lookup");
            assertThat(target.rows).containsExactly(stored);
            target.readback = row -> Map.of("id", 7L, "value", Map.of("qty", List.of(new Object[] {"25"}, 2L)));
            assertThatThrownBy(() -> writer.reconcile(projection, 1, new RetainedJoinPeers(), () -> {}))
                    .isInstanceOfSatisfying(TapstateException.class, failure ->
                            assertThat(failure.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED));
            assertThat(target.calls).containsExactly("lookup", "lookup");
        }
    }

    @Test
    void selectedJsonKeyCannotReplaceANativeIdWithItsText(@TempDir Path dir) throws Exception {
        var id = new ObjectId();
        var stored = Map.<String, Object>of("id", 7L, "value", Map.of("id", id));
        try (var target = new JoinTransactionTarget(dir, List.of(stored));
                var writer = target.writer(List.of("value"))) {
            target.connector.codecs().registerToTapValue(ObjectId.class, (value, type) ->
                    new TapStringValue(((ObjectId) value).toHexString()));
            assertThatThrownBy(() -> writer.reconcile(Map.of("id", 7L, "value", Map.of("id", id.toHexString())),
                    1, new RetainedJoinPeers(), () -> {})).isInstanceOfSatisfying(TapstateException.class, failure ->
                            assertThat(failure.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED));
            assertThat(target.calls).containsExactly("lookup");
            assertThat(target.rows).containsExactly(stored);
        }
    }

    @Test
    void widenedNestedReadbackCannotEraseTheNarrowContribution(@TempDir Path dir) throws Exception {
        var wide = Map.<String, Object>of("id", 7L, "value", Map.of("qty", List.of(25L)));
        var narrow = Map.<String, Object>of("id", 7L, "value", Map.of("qty", List.of(25)));
        var row = orderImage(new TapCodecsRegistry(), narrow);
        try (var target = new JoinTransactionTarget(dir, List.of(wide, wide, narrow, narrow));
                var writer = target.writer(List.of())) {
            target.readback = image -> {
                var document = (Map<?, ?>) image.get("value");
                var qty = (Number) ((List<?>) document.get("qty")).getFirst();
                return Map.of("id", image.get("id"), "value", Map.of("qty", List.of(qty.longValue())));
            };
            writer.reconcile(wide, 2, variants(row, 2, 2), () -> {});
            // The second predicate must return the same visible group before replacing both widths.
            assertThat(target.calls).containsExactly("lookup", "lookup");
            writer.reconcile(wide, 0, variants(row, 2, 2), () -> {});
            assertThat(target.rows).containsExactly(narrow, narrow);
        }
    }

    @Test
    void partialCoverageOfAnIndistinguishableGroupCannotAuthorizeDeletion(@TempDir Path dir) throws Exception {
        var wide = Map.<String, Object>of("id", 7L, "value", Map.of("qty", List.of(25L)));
        var narrow = Map.<String, Object>of("id", 7L, "value", Map.of("qty", List.of(25)));
        var row = orderImage(new TapCodecsRegistry(), narrow);
        try (var target = new JoinTransactionTarget(dir, List.of(wide, narrow));
                var writer = target.writer(List.of())) {
            target.readback = ignored -> wide;
            assertThatThrownBy(() -> writer.reconcile(wide, 0, variants(row, 2, 1), () -> {}))
                    .isInstanceOfSatisfying(TapstateException.class, PdkSinkPortTest::assertConflictingKey);
            assertThat(target.calls).containsExactly("lookup", "lookup");
            assertThat(target.rows).containsExactly(wide, narrow);
        }
    }

    @Test
    void aNullPredicateExcludesOtherRowsBeforeComparingTheirRepresentations(@TempDir Path dir) throws Exception {
        var other = Map.<String, Object>of("id", 7L, "value", "x");
        var row = new java.util.LinkedHashMap<String, Object>();
        row.put("id", 7);
        row.put("value", null);
        var projection = orderImage(new TapCodecsRegistry(), row);
        try (var target = new JoinTransactionTarget(dir, List.of(other));
                var writer = target.writer(List.of())) {
            writer.reconcile(projection, 0, new RetainedJoinPeers(), () -> {});
            assertThat(target.calls).containsExactly("lookup");
            assertThat(target.rows).containsExactly(other);
        }
    }

    @Test
    void aNumericTargetMayWidenAValueOnReadback(@TempDir Path dir) throws Exception {
        var projection = orderImage(new TapCodecsRegistry(), Map.of("id", 7, "value", 25));
        var stored = Map.<String, Object>of("id", 7L, "value", 25L);
        try (var target = new JoinTransactionTarget(dir, List.of(stored));
                var writer = target.writer(List.of())) {
            writer.reconcile(projection, 1, new RetainedJoinPeers(), () -> {});
            assertThat(target.calls).containsExactly("lookup");
            assertThat(target.rows).containsExactly(stored);
        }
    }

    @Test
    void joinKeyReplacementChecksConvertedPredicatesBeforeLookup(@TempDir Path dir) throws Exception {
        var original = Map.<String, Object>of("id", 25L, "value", "previous");
        var codecs = new TapCodecsRegistry();
        Function<Object, Map<String, Object>> row = id -> TapEventCodec.decodeChange(
                TapInsertRecordEvent.create().table("orders").after(Map.of("id", id, "value", "replacement")),
                codecs, Map.of()).after();
        try (var target = new JoinTransactionTarget(describedCountingSink(dir), List.of(original));
                var writer = target.writer(List.of("id"))) {
            var failures = new ArrayList<FailureFact>();
            writer.onFailure(failures::add);
            var integer = row.apply(25);
            writer.requireSameKey(integer, row.apply(25));
            writer.requireSameKey(integer, row.apply((short) 25));
            writer.requireSameKey(original, integer);
            writer.requireSameKey(integer, original);
            var document = row.apply(Map.of("part", List.of(25)));
            writer.requireSameKey(document, row.apply(Map.of("part", List.of(25))));
            assertThat(failures).isEmpty();
            // The scalar integer guarantee does not extend to nested document predicates.
            var widened = row.apply(Map.of("part", List.of(25L)));
            assertThatThrownBy(() -> writer.requireSameKey(document, widened))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED);
                        assertThat(failures).singleElement().satisfies(fact -> {
                            assertThat(fact.cause()).isSameAs(failure);
                            assertThat(fact.publicFailure().params()).containsOnly(Map.entry("connector", "demo"),
                                    Map.entry("table", "orders"), Map.entry("detail", "target key equivalence conflict"));
                        });
                    });
            assertThat(target.calls).isEmpty();
            assertThat(target.rows).containsExactly(original);
        }
    }

    @Test
    void failedJoinReadbackKeepsTheCausePrivateAndDoesNotBeginAWrite(@TempDir Path dir) throws Exception {
        var original = Map.<String, Object>of("id", 25L, "value", "previous");
        try (var target = new JoinTransactionTarget(describedCountingSink(dir), List.of(original));
                var writer = target.writer(List.of("id"))) {
            var failure = new IllegalStateException("private-row");
            target.readback = row -> { throw failure; };
            var observed = new AtomicReference<FailureFact>();
            writer.onFailure(observed::set);
            assertThatThrownBy(() -> writer.reconcile(original, 1, new RetainedJoinPeers(), () -> {}))
                    .isInstanceOfSatisfying(TapstateException.class, error -> {
                        assertThat(error.code()).isEqualTo(ConnectorError.WRITE_FAILED);
                        assertThat(error).hasRootCause(failure);
                        assertThat(observed.get().cause()).isSameAs(error);
                    });
            assertThat(observed.get().publicFailure().params()).containsOnly(Map.entry("connector", "demo"),
                    Map.entry("detail", "Join target operation failed"));
            assertThat(target.calls).containsExactly("lookup");
            assertThat(target.rows).containsExactly(original);
        }
    }

    @Test
    void joinRecognizesAnExistingIntegerAcrossWidthsWithoutRewritingIt(@TempDir Path dir) throws Exception {
        var projection = orderImage(new TapCodecsRegistry(), Map.of("id", 7, "value", 25));
        var stored = Map.<String, Object>of("id", 7L, "value", 25L);
        try (var target = new JoinTransactionTarget(dir, List.of(stored));
                var writer = target.writer(List.of("id"))) {
            writer.reconcile(projection, 1, new RetainedJoinPeers(), () -> {});
            assertThat(target.calls).containsExactly("lookup");
            assertThat(target.rows).containsExactly(stored);
        }
    }

    @Test
    void joinWritesTheSourceWidthAndKeepsOneRowForAnEquivalentInstant(@TempDir Path dir) throws Exception {
        var first = ZonedDateTime.parse("2026-11-01T01:30:12.123456789-04:00[America/New_York]");
        var other = first.toOffsetDateTime().withOffsetSameInstant(java.time.ZoneOffset.UTC);
        try (var target = new JoinTransactionTarget(dir, List.of());
                var writer = target.writer(List.of("id"))) {
            for (Object stamp : List.of(first, other)) {
                var row = orderImage(new TapCodecsRegistry(), Map.of("id", stamp, "value", 25));
                writer.reconcile(row, 1, new RetainedJoinPeers(), () -> {});
                assertThat(target.rows).containsExactly(Map.of("id", first, "value", 25));
            }
            assertThat(target.calls).containsOnlyOnce("insert").doesNotContain("delete");
        }
    }

    @Test
    void keyedJoinReplacesOneImageAndRollsBackAFailedDispatch(@TempDir Path dir) throws Exception {
        var original = Map.<String, Object>of("id", 7, "value", "old");
        var changed = Map.<String, Object>of("id", 7, "value", "new");
        try (var target = new JoinTransactionTarget(dir, List.of(original))) {
            target.rejectInsert = true;
            try (var writer = target.writer(List.of("id"))) {
                assertThatThrownBy(() -> writer.reconcile(changed, 1, new RetainedJoinPeers(), () -> {}))
                        .isInstanceOfSatisfying(TapstateException.class, failure ->
                                assertThat(failure.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED));
                assertThat(target.rows).containsExactly(original);
                assertThat(target.calls).containsSubsequence("lookup", "begin", "delete", "insert", "rollback");
            }
            target.rejectInsert = false;
            target.calls.clear();
            try (var writer = target.writer(List.of("id"))) {
                writer.reconcile(changed, 1, new RetainedJoinPeers(), () -> {});
                assertThat(target.rows).containsExactly(changed);
                assertThat(target.calls).containsExactly("lookup", "begin", "delete", "insert", "commit", "lookup");
                target.calls.clear();
                writer.reconcile(changed, 1, new RetainedJoinPeers(), () -> {});
                assertThat(target.calls).containsExactly("lookup");
                writer.reconcile(changed, 0, new RetainedJoinPeers(), () -> {});
                assertThat(target.rows).isEmpty();
            }
        }
    }

    @Test
    void joinVerificationRejectsACommittedWriteThatChangedTheProjection(@TempDir Path dir) throws Exception {
        var wanted = Map.<String, Object>of("id", 7, "value", "wanted");
        try (var target = new JoinTransactionTarget(dir, List.of())) {
            target.corruptCommit = true;
            try (var writer = target.writer(List.of("id"))) {
                assertThatThrownBy(() -> writer.reconcile(wanted, 1, new RetainedJoinPeers(), () -> {}))
                        .isInstanceOfSatisfying(TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED);
                            assertThat(failure.args()).containsEntry("detail", "unconfirmed Join result");
                        });
                assertThat(target.rows).containsExactly(Map.of("id", 7, "value", "changed-at-commit"));
                assertThat(target.calls).containsExactly("lookup", "begin", "insert", "commit", "lookup");
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false,false", "true,false,false", "true,true,false", "true,true,true"})
    void joinReplacementRechecksTheActiveModelAfterEviction(boolean atDispatchFence, boolean acknowledged,
            boolean stable, @TempDir Path dir) throws Exception {
        var field = new TapField("id", "varchar");
        var table = new io.tapdata.entity.schema.TapTable("orders").add(field);
        var original = Map.<String, Object>of("id", "25", "value", acknowledged ? "new" : "old");
        Function<Number, Map<String, Object>> image = number -> TapEventCodec.decodeChange(
                TapInsertRecordEvent.create().table("orders").after(Map.of("id",
                        new TapRawValue(number), "value", "new")),
                new TapCodecsRegistry(), Map.of()).after();
        var prior = image.apply(25L);
        var next = image.apply(25);
        try (var target = new JoinTransactionTarget(describedCountingSink(dir), List.of(original))) {
            var connector = target.connector;
            var observed = new AtomicReference<TapField>();
            connector.codecs().registerFromTapValueV2(TapRawValue.class, (value, column) -> {
                observed.set(column);
                return !stable && column != field && value.getValue() instanceof Integer ? "int:25" : "25";
            });
            connector.functions().supportQueryByAdvanceFilter((ctx, filter, model, consumer) -> {
                target.calls.add("lookup");
                var result = new FilterResults();
                result.setResults(target.rows.stream().filter(row -> row.get("id").equals(filter.getMatch().get("id"))).toList());
                consumer.accept(result);
            });
            try (var writer = new PdkJoinWriter(connector, table, List.of("id", "value"), List.of("id"), () -> {})) {
                writer.requireSameKey(prior, next);
                assertThat(observed.get()).isSameAs(field);
                if (!atDispatchFence) connector.runtimeModels.invalidate();
                var failure = Assertions.catchThrowable(
                        () -> writer.reconcile(next, 1, new RetainedJoinPeers(), () -> {
                            if (atDispatchFence) connector.runtimeModels.invalidate();
                        }, new PdkJoinWriter.Replacement(prior, acknowledged)));
                assertThat(observed.get()).isNotNull().isNotSameAs(field);
                if (stable) {
                    assertThat(failure).isNull();
                    assertThat(target.calls).containsExactly("lookup");
                    assertThat(target.rows).containsExactly(original);
                    return;
                }
                assertThat(target.calls).as("rows %s", target.rows).isEmpty();
                assertThat(target.rows).containsExactly(original);
                assertThat(failure).isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED);
                    assertThat(error.args()).containsOnly(Map.entry("connector", "demo"), Map.entry("table", "orders"),
                            Map.entry("detail", "target key equivalence conflict"));
                });
            }
        }
    }

    @Test
    void failedJoinRollbackStaysPrivateInTheSavedDiagnostic(@TempDir Path dir) throws Exception {
        try (var target = new JoinTransactionTarget(describedCountingSink(dir), List.of())) {
            target.missingReceipt = true;
            var rollback = new IllegalStateException("private-rollback-record");
            target.connector.functions().supportTransactionRollbackFunction(ctx -> {
                target.calls.add("rollback");
                throw rollback;
            });
            var observed = new AtomicReference<FailureFact>();
            try (var writer = target.writer(List.of("id"))) {
                writer.onFailure(observed::set);
                assertThatThrownBy(() -> writer.reconcile(Map.of("id", 25L, "value", "new"), 1,
                        new RetainedJoinPeers(), () -> {})).isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.getSuppressed()).containsExactly(rollback);
                    assertThat(observed.get().cause()).isSameAs(failure);
                    assertThat(failure.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED);
                });
                assertThat(target.calls).containsExactly("lookup", "begin", "insert", "rollback");
                assertThat(observed.get().publicFailure().params()).containsOnly(Map.entry("connector", "demo"),
                        Map.entry("table", "orders"), Map.entry("detail", "missing target write receipt"));
                assertThat(observed.get().diagnostic()).isNotEmpty();
                assertThat(observed.get().diagnostic().toString()).doesNotContain("private-rollback-record");
            }
        }
    }

    @Test
    void aFailedFenceKeepsItsPrimaryCauseAndRollbackInsideTheWriter(@TempDir Path dir) throws Exception {
        try (var target = new JoinTransactionTarget(describedCountingSink(dir), List.of())) {
            var rollback = new IllegalStateException("private-rollback-record");
            target.connector.functions().supportTransactionRollbackFunction(ctx -> {
                target.calls.add("rollback");
                throw rollback;
            });
            var primary = new TapstateException(io.tapstate.spi.store.IoError.STORE_UNAVAILABLE,
                    Map.of("detail", "MongoTimeoutException"), null);
            var observed = new AtomicReference<FailureFact>();
            var checks = new AtomicInteger();
            try (var writer = target.writer(List.of("id"))) {
                writer.onFailure(observed::set);
                assertThatThrownBy(() -> writer.reconcile(Map.of("id", 25L, "value", "new"), 1,
                        new RetainedJoinPeers(), () -> {
                            if (checks.incrementAndGet() == 2) throw primary;
                        })).isSameAs(primary);
                assertThat(primary.getSuppressed()).containsExactly(rollback);
                assertThat(target.calls).containsExactly("lookup", "begin", "insert", "rollback");
                assertThat(observed.get()).isNotNull();
                assertThat(observed.get().cause()).isSameAs(primary);
            }
        }
    }

    @Test
    void aJoinRollsBackWhenItsReceiptOrFinalFenceIsLost(@TempDir Path dir) throws Exception {
        var original = Map.<String, Object>of("id", 7, "value", "old");
        var changed = Map.<String, Object>of("id", 7, "value", "new");
        for (boolean missingReceipt : List.of(true, false)) {
            var jarDirectory = java.nio.file.Files.createDirectory(dir.resolve("case-" + missingReceipt));
            try (var target = new JoinTransactionTarget(jarDirectory, List.of(original))) {
                target.missingReceipt = missingReceipt;
                var checks = new AtomicInteger();
                Runnable fence = () -> {
                    if (!missingReceipt && checks.incrementAndGet() == 2)
                        throw new TapstateException(ConnectorError.TARGET_IDENTITY_CHECK_FAILED,
                                Map.of("connector", "demo", "table", "orders", "detail", "fixture fence lost"), null);
                };
                try (var writer = target.writer(List.of("id"))) {
                    assertThatThrownBy(() -> writer.reconcile(changed, 1, new RetainedJoinPeers(), fence))
                            .isInstanceOfSatisfying(TapstateException.class, failure -> {
                                assertThat(failure.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED);
                                assertThat(failure.args()).containsEntry("detail", missingReceipt
                                        ? "missing target write receipt" : "fixture fence lost");
                            });
                    assertThat(target.rows).containsExactly(original);
                    assertThat(target.calls).contains("rollback").doesNotContain("commit");
                    var calls = List.copyOf(target.calls);
                    assertThatThrownBy(() -> writer.reconcile(changed, 1, new RetainedJoinPeers(), () -> {}))
                            .isInstanceOf(TapstateException.class);
                    assertThat(target.calls).isEqualTo(calls);
                }
            }
        }
    }

    @Test
    void aJoinRefusesConflictingOrIncompleteTargetImagesBeforeAnyWrite(@TempDir Path dir) throws Exception {
        var wanted = Map.<String, Object>of("id", 7, "value", "wanted");
        var incomplete = Map.<String, Object>of("id", 7);
        for (boolean duplicate : List.of(true, false)) {
            var jarDirectory = java.nio.file.Files.createDirectory(dir.resolve("case-" + duplicate));
            try (var target = new JoinTransactionTarget(jarDirectory,
                    duplicate ? List.of(wanted, wanted) : List.of(incomplete));
                 var writer = target.writer(List.of("id"))) {
                assertThatThrownBy(() -> writer.reconcile(wanted, 1, new RetainedJoinPeers(), () -> {}))
                        .isInstanceOfSatisfying(TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED);
                            assertThat(failure.args()).containsEntry("detail", duplicate
                                    ? "another row occupies the selected key" : "incomplete target image");
                        });
                assertThat(target.calls).containsExactly("lookup");
                assertThat(target.rows).hasSize(duplicate ? 2 : 1);
            }
        }
    }

    private static final class RetainedJoinPeers implements PdkJoinWriter.CountedPeers {
        private Map<String, Object> image;
        private long count;
        private int validations;
        private PdkJoinWriter.Peer variant;
        private long own;
        @Override public boolean owns(long observed, java.util.function.Predicate<Map<String, Object>> samePredicate) {
            return variant == null || observed <= own;
        }
        @Override public java.util.OptionalLong confirmedCount(long min, long max) { return java.util.OptionalLong.of(own); }
        @Override public PdkJoinWriter.Peer variant(String after) { return after == null ? variant : null; }
        private final Map<String, Object> confirmed;
        RetainedJoinPeers() { this.confirmed = null; }
        RetainedJoinPeers(Map<String, Object> confirmed) { this.confirmed = confirmed; }
        @Override public boolean recordConfirmed(java.util.function.Predicate<Map<String, Object>> matches, boolean verify) {
            if (confirmed == null || !matches.test(confirmed)) return false;
            record(confirmed, verify);
            return true;
        }
        @Override public void record(Map<String, Object> row, boolean verify) {
            if (verify) {
                assertThat(row).isEqualTo(image);
                count--;
            } else {
                if (image != null) assertThat(row).isEqualTo(image);
                image = row;
                count++;
            }
        }
        @Override public void validate() { validations++; }
        @Override public PdkJoinWriter.Peer next(String after) {
            return after == null && count > 0 ? new PdkJoinWriter.Peer("retained-peer", image, count) : null;
        }
    }

    private static final class JoinTransactionTarget implements AutoCloseable {
        private final PdkConnector connector;
        private final java.util.ArrayList<Map<String, Object>> rows = new java.util.ArrayList<>();
        private final java.util.ArrayList<String> calls = new java.util.ArrayList<>();
        private List<Map<String, Object>> before;
        private java.util.function.UnaryOperator<Map<String, Object>> readback = java.util.function.UnaryOperator.identity();
        private boolean rejectInsert;
        private boolean missingReceipt;
        private boolean corruptCommit;
        JoinTransactionTarget(Path dir, List<Map<String, Object>> initial) throws Exception {
            this(provisioner(Synthetic.countingSink(dir), "synthetic.CountingSink").resolve("demo"), initial);
        }
        JoinTransactionTarget(ConnectorRef ref, List<Map<String, Object>> initial) {
            connector = PdkConnector.open("demo", ref, Map.of());
            rows.addAll(initial);
            connector.functions().supportTransactionBeginFunction(ctx -> {
                calls.add("begin"); before = List.copyOf(rows);
            }).supportTransactionCommitFunction(ctx -> {
                calls.add("commit");
                if (corruptCommit) rows.replaceAll(row -> Map.of("id", row.get("id"), "value", "changed-at-commit"));
            }).supportTransactionRollbackFunction(ctx -> {
                calls.add("rollback"); rows.clear(); rows.addAll(before);
            }).supportQueryByAdvanceFilter((ctx, filter, table, consumer) -> {
                calls.add("lookup");
                var result = new io.tapdata.pdk.apis.entity.FilterResults();
                result.setResults(rows.stream().map(readback).toList());
                consumer.accept(result);
            }).supportWriteRecord((ctx, events, table, consumer) -> {
                for (var event : events) {
                    if (event instanceof io.tapdata.entity.event.dml.TapDeleteRecordEvent) {
                        calls.add("delete");
                        rows.clear();
                    } else if (event instanceof TapInsertRecordEvent insert) {
                        calls.add("insert");
                        if (rejectInsert) throw new TapstateException(ConnectorError.TARGET_IDENTITY_CHECK_FAILED,
                                Map.of("connector", "demo", "table", "orders", "detail", "fixture insert rejected"), null);
                        rows.add(new java.util.LinkedHashMap<>(insert.getAfter()));
                    } else throw new AssertionError("unexpected target event");
                }
                if (!missingReceipt) consumer.accept(new WriteListResult<>(1L, 0L, 0L));
            });
        }
        PdkJoinWriter writer(List<String> keys) {
            return new PdkJoinWriter(connector, new io.tapdata.entity.schema.TapTable("orders"),
                    List.of("id", "value"), keys, () -> {});
        }
        @Override public void close() { connector.close(); }
    }

    private static ConnectorRef describedCountingSink(Path dir) throws Exception {
        Path jar = Synthetic.countingSink(dir);
        String spec = """
                {"properties":{"id":"demo","name":"demo"},"configOptions":{"connection":{"properties":{
                "credential":{"type":"string","x-component":"Password"}}}}}
                """;
        return new ConnectorRef(List.of(jar), "synthetic.CountingSink", "2.0.8", null, spec);
    }

    @Test
    void aWriterOpenedWithoutALogicalNodeStillFreezesItsSecretContext(@TempDir Path dir) throws Throwable {
        var ref = describedCountingSink(dir);
        var port = new PdkSinkPort(id -> ref);
        var config = new SinkConfig("demo", Map.of("credential", "node-less-secret"), WriteMode.UPSERT, DdlPolicy.FAIL);
        try (var writer = port.open(config)) {
            var failure = new TapstateException(ConnectorError.WRITE_FAILED,
                    Map.of("connector", "demo", "detail", "node-less-secret"), null);
            var fact = writer.failureFact(failure);
            assertThat(fact.cause()).isSameAs(failure);
            assertThat(fact.publicFailure()).isNotNull();
            assertThat(fact.publicFailure().params()).containsEntry("connector", "demo");
            assertThat(fact.publicFailure().params().toString()).doesNotContain("node-less-secret");
        }
    }

    @Test
    void aDeferredTargetRequiresScopedPreparationBeforeAnyConnectorIsProvisioned() {
        var provisions = new AtomicInteger();
        var port = new PdkSinkPort(id -> {
            provisions.incrementAndGet();
            throw new AssertionError("an unsupported target must be refused before provisioning");
        });
        var decimal = new io.tapstate.core.common.NumericType(null, true, null, null,
                new java.math.BigDecimal("-99.99"), new java.math.BigDecimal("99.99"), 4, 2);
        var target = new TargetTable("orders", List.of(TargetField.deferredDecimal("amount", decimal)));
        var config = new SinkConfig("mongodb", Map.of(), WriteMode.UPSERT, DdlPolicy.FAIL, target);
        var targets = Map.of("orders", target);

        assertThatThrownBy(() -> port.open(config, targets)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(ConnectorError.WRITE_FAILED));
        assertThatThrownBy(() -> port.openPrepared(config, targets)).isInstanceOf(TapstateException.class);
        assertThatThrownBy(() -> port.prepare(config, targets)).isInstanceOf(TapstateException.class);
        assertThat(provisions).hasValue(0);
    }

    @Test
    void failedWriterOpenClosesWriterAndReleasesSharedLeaseOnce(@TempDir Path dir) throws Exception {
        var failInitJar = Synthetic.lifecycleSinkThatFailsToStart(dir, dir.resolve("open-lifecycle.txt"));
        var closedObservers = new AtomicInteger();
        var observer = new io.tapstate.spi.capture.SourceOperationObserver() {
            @Override public void completed(Capability capability, Throwable failure) {}
            @Override public void close() { closedObservers.incrementAndGet(); }
        };
        var failInitPort = new PdkSinkPort(provisioner(failInitJar, "synthetic.FailingLifecycleSink"))
                .withOperationObserver(observer);
        assertThatThrownBy(() -> failInitPort.open(configWithTarget(target())))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ConnectorError.WRITE_FAILED));
        assertThat(closedObservers).hasValue(1);

        var countingJar = Synthetic.countingSink(dir);
        var invalidDecimal = new TargetTable("t1", List.of(new TargetField("amount", "decimal", false,
                io.tapstate.core.common.TapstateType.DECIMAL)));
        var unsharedPort = new PdkSinkPort(provisioner(countingJar, "synthetic.CountingSink"))
                .withOperationObserver(observer);
        assertThatThrownBy(() -> unsharedPort.open(configWithTarget(invalidDecimal), Map.of("t1", invalidDecimal)))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ConnectorError.WRITE_FAILED));
        assertThat(closedObservers).hasValue(2);

        var shareSafeRef = new ConnectorRef(List.of(countingJar), "synthetic.CountingSink", "2.0.8", null, null,
                "b".repeat(64), true);
        var sharing = new SharedSinkConnectors();
        var node = new io.tapstate.core.model.PipelineNode("flow", "sink");
        var sharedPort = new PdkSinkPort(id -> shareSafeRef, null, sharing)
                .withOperationObserver(observer);
        var sharedConfig = new SinkConfig("demo", Map.of(), WriteMode.UPSERT, DdlPolicy.FAIL, null, node);
        assertThatThrownBy(() -> sharedPort.openPrepared(sharedConfig, Map.of("t1", invalidDecimal)))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ConnectorError.WRITE_FAILED));
        assertThat(sharing.holders(node, "demo", shareSafeRef)).isZero();
        assertThat(closedObservers).hasValue(3);
    }

    @Test
    void failedWriterOpenPreservesPrimaryFailureWhenWriterCloseAlsoThrows(@TempDir Path dir) throws Exception {
        int sessions = PdkRuntimeModels.activeSessions();
        var countingJar = Synthetic.countingSink(dir);
        var invalidDecimal = new TargetTable("t1", List.of(new TargetField("amount", "decimal", false,
                io.tapstate.core.common.TapstateType.DECIMAL)));
        var closeBoom = new IllegalStateException("observer close failed");
        var throwingObserver = new io.tapstate.spi.capture.SourceOperationObserver() {
            @Override public void completed(Capability capability, Throwable failure) {}
            @Override public void close() { throw closeBoom; }
        };

        var unsharedPort = new PdkSinkPort(provisioner(countingJar, "synthetic.CountingSink"))
                .withOperationObserver(throwingObserver);
        assertThatThrownBy(() -> unsharedPort.open(configWithTarget(invalidDecimal), Map.of("t1", invalidDecimal)))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ConnectorError.WRITE_FAILED);
                    assertThat(failure.getSuppressed()).containsExactly(closeBoom);
                });

        var shareSafeRef = new ConnectorRef(List.of(countingJar), "synthetic.CountingSink", "2.0.8", null, null,
                "c".repeat(64), true);
        var sharing = new SharedSinkConnectors();
        var node = new io.tapstate.core.model.PipelineNode("flow", "sink");
        var sharedPort = new PdkSinkPort(id -> shareSafeRef, null, sharing)
                .withOperationObserver(throwingObserver);
        var sharedConfig = new SinkConfig("demo", Map.of(), WriteMode.UPSERT, DdlPolicy.FAIL, null, node);
        assertThatThrownBy(() -> sharedPort.openPrepared(sharedConfig, Map.of("t1", invalidDecimal)))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ConnectorError.WRITE_FAILED);
                    assertThat(failure.getSuppressed()).containsExactly(closeBoom);
                });
        assertThat(sharing.holders(node, "demo", shareSafeRef)).isZero();

        var codedFailure = new TapstateException(ConnectorError.TARGET_IDENTITY_CHECK_FAILED,
                Map.of("connector", "demo", "table", "t1", "detail", "bad key"), null);
        io.tapstate.spi.store.KeyedStateStore failingState = new io.tapstate.spi.store.KeyedStateStore() {
            @Override public java.util.Optional<byte[]> load(String namespace, String key) { throw codedFailure; }
            @Override public void save(String namespace, String key, byte[] state) { throw codedFailure; }
            @Override public java.util.Optional<byte[]> saveIfAbsent(String namespace, String key, byte[] state) { throw codedFailure; }
            @Override public void delete(String namespace, String key) { throw codedFailure; }
            @Override public void dropNamespace(String namespace) { throw codedFailure; }
            @Override public long count(String namespace) { throw codedFailure; }
        };
        var unsharedCoded = new PdkSinkPort(provisioner(countingJar, "synthetic.CountingSink"), failingState)
                .withOperationObserver(throwingObserver);
        var codedConfig = new SinkConfig("demo", Map.of(), WriteMode.UPSERT, DdlPolicy.FAIL, target(), node);
        assertThatThrownBy(() -> unsharedCoded.open(codedConfig, Map.of("t1", target())))
                .isSameAs(codedFailure)
                .satisfies(failure -> assertThat(failure.getSuppressed()).containsExactly(closeBoom));
        assertThat(PdkRuntimeModels.activeSessions()).isEqualTo(sessions);
    }

    @Test
    void targetPreparationReportsItsActualInitializationFailure(@TempDir Path dir) throws Exception {
        var jar=Synthetic.lifecycleSinkThatFailsToStart(dir,dir.resolve("lifecycle.txt"));
        var observed=new java.util.ArrayList<Throwable>();
        var port=new PdkSinkPort(provisioner(jar,"synthetic.FailingLifecycleSink"))
                .withOperationObserver((capability,failure)->{if(capability==io.tapstate.spi.capture.SourceOperationObserver.Capability.INITIALIZE)observed.add(failure);});
        assertThatThrownBy(()->port.prepare(configWithTarget(target()),Map.of("t1",target())))
                .isInstanceOf(TapstateException.class);
        assertThat(observed).hasSize(1);assertThat(observed.getFirst()).hasMessageContaining("the target refused the connection");
    }

    @Test
    void refusesDocumentIdMutationsBeforeAnySelectedBatchWrite(@TempDir Path dir) throws Throwable {
        var jar = Synthetic.countingSink(dir);
        var ref = provisioner(jar, "synthetic.CountingSink").resolve("demo");
        var target = new TargetTable("orders", List.of(new TargetField("number", "int", true)), List.of(), null, List.of("number"));
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var connection = PdkConnector.open("mongodb-atlas", ref, Map.of());
        try (var writer = new PdkSinkWriter(connection, (context, events, table, result) -> {
            calls.incrementAndGet();
            result.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>((long) events.size(), 0L, 0L));
        }, WriteMode.UPSERT, DdlPolicy.FAIL, target)) {
            var current = Map.<String,Object>of("number", 1, "_id", "old");
            var ordinary = Envelope.update(1L, "orders", current, current, null);
            var changed = Envelope.update(2L, "orders", current, Map.of("number", 1, "_id", "new"), null);
            var components = new java.util.LinkedHashMap<String, Integer>();
            components.put("a", 1);
            components.put("b", 2);
            var reversed = new java.util.LinkedHashMap<>(components.reversed());
            var initialId = new io.tapstate.core.event.ConvertedValue(Map.of("parts", List.of(components)), "document");
            var differentId = new io.tapstate.core.event.ConvertedValue(Map.of("parts", List.of(reversed)), "document");
            var initial = Map.<String, Object>of("number", 1, "_id", initialId);
            var reordered = Envelope.update(3L, "orders", initial, Map.of("number", 1, "_id", differentId), null);
            for (var event : List.of(ordinary.withRemoved(java.util.Set.of("_id")),
                    ordinary.withRemoved(java.util.Set.of("_id.child")), changed, reordered)) {
                assertThatThrownBy(() -> await(writer, List.of(ordinary, event)))
                        .hasStackTraceContaining("cannot change or remove immutable _id");
                assertThat(calls).hasValue(0);
            }
            var equivalentId = Map.of("parts", List.of(new java.util.LinkedHashMap<>(components)));
            var sameOrder = Envelope.update(4L, "orders", Map.of("number", 1, "_id", initialId.value()),
                    Map.of("number", 1, "_id", equivalentId), null);
            await(writer, List.of(ordinary.withRemoved(java.util.Set.of("profile._id", "_id_label")), sameOrder));
            assertThat(calls).hasValue(1);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void selectedDocumentKeysCheckTheConvertedIdentifierBeforeTheFirstWrite(boolean unique, @TempDir Path dir) throws Exception {
        var ref = provisioner(Synthetic.countingSink(dir), "synthetic.CountingSink").resolve("demo");
        var target = new TargetTable("orders", List.of(new TargetField("number", "int", true)), List.of(), null, List.of("number"), null, unique, false);
        for (boolean custom : List.of(false, true)) {
            var connection = PdkConnector.open("mongodb-atlas", ref, Map.of());
            if (custom) connection.codecs().registerFromTapValue(TapRawValue.class,
                    raw -> raw.getValue().getClass().getSimpleName() + ":" + raw.getValue());
            var calls = new AtomicInteger();
            try (var writer = new PdkSinkWriter(connection, (context, events, table, result) -> {
                calls.incrementAndGet();
                result.accept(new WriteListResult<>((long) events.size(), 0L, 0L));
            }, WriteMode.UPSERT, DdlPolicy.FAIL, target)) {
                var first = Envelope.insert(1L, "orders", Map.of("number", 1L, "_id", "ordinary"), null);
                var input = TapUpdateRecordEvent.create().table("orders")
                        .before(Map.of("number", 2L, "_id", new TapRawValue((short) 25)))
                        .after(Map.of("number", 2L, "_id", new TapRawValue(25L)));
                var change = TapEventCodec.decodeChange(input, new TapCodecsRegistry(), Map.of());
                if (custom) {
                    var error = Assertions.catchThrowable(() -> await(writer, List.of(first, change)));
                    assertThat(calls).hasValue(0);
                    assertThat(error).hasCauseInstanceOf(TapstateException.class);
                    var failure = (TapstateException) error.getCause();
                    assertThat(failure.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED);
                    assertThat(failure.args()).containsOnly(Map.entry("connector", "mongodb-atlas"),
                            Map.entry("table", "orders"), Map.entry("detail", "cannot change or remove immutable _id"));
                } else {
                    var exact = TapUpdateRecordEvent.create().table("orders")
                            .before(Map.of("number", 3L, "_id", Map.of("n", List.of(
                                    TapNumberValue.ofNumber(25L)))))
                            .after(Map.of("number", 3L, "_id", Map.of("n", List.of(
                                    TapNumberValue.ofNumber(25d)))));
                    var same = TapEventCodec.decodeChange(exact, new TapCodecsRegistry(), Map.of());
                    await(writer, List.of(first, change, same));
                    assertThat(calls).hasValue(1);
                }
            }
        }
    }

    @Test
    void aJoinRecognizesAnAlreadyCommittedZonedTimestamp(@TempDir Path dir) throws Exception {
        var instant = java.time.Instant.parse("2026-12-15T10:22:33.123456Z");
        confirmExistingTimestamp(dir, instant, instant.atZone(java.time.ZoneId.of("Asia/Shanghai")));
    }

    @Test
    void aJoinRecognizesAnAlreadyCommittedOffsetTimestamp(@TempDir Path dir) throws Exception {
        var instant = java.time.Instant.parse("2026-12-15T10:22:33.123456Z");
        confirmExistingTimestamp(dir, instant, instant.atOffset(java.time.ZoneOffset.ofHours(8)));
    }

    @Test
    void aJoinRecognizesAnAlreadyCommittedLocalDateTime(@TempDir Path dir) throws Exception {
        var instant = java.time.Instant.parse("2026-12-15T10:22:33.123456Z");
        confirmExistingTimestamp(dir, instant, java.time.LocalDateTime.parse("2026-12-15T10:22:33.123456"));
    }

    private void confirmExistingTimestamp(Path dir, java.time.Instant instant, Object stored) throws Exception {
        var ref = provisioner(Synthetic.countingSink(dir), "synthetic.CountingSink").resolve("demo");
        var calls = new java.util.ArrayList<String>();
        try (var connector = PdkConnector.open("demo", ref, Map.of())) {
            connector.codecs().registerFromTapValue(io.tapdata.entity.schema.value.TapDateTimeValue.class,
                    value -> java.sql.Timestamp.from(value.getValue().toInstant()));
            connector.functions().supportTransactionBeginFunction(ctx -> calls.add("begin"))
                    .supportTransactionCommitFunction(ctx -> calls.add("commit"))
                    .supportTransactionRollbackFunction(ctx -> calls.add("rollback"))
                    .supportQueryByAdvanceFilter((ctx, filter, table, consumer) -> {
                        calls.add("lookup");
                        var response = new io.tapdata.pdk.apis.entity.FilterResults();
                        response.setResults(List.of(Map.of("id", 101, "created_at", stored)));
                        consumer.accept(response);
                    });
            var boxed = new TapRawValue(new TapRawValue(
                    instant.atZone(java.time.ZoneId.of("Asia/Kathmandu"))));
            var clock = TapEventCodec.decodeChange(TapInsertRecordEvent.create().table("orders")
                    .after(Map.of("stamp", boxed)), new TapCodecsRegistry(), Map.of()).after().get("stamp");
            for (var value : List.of(instant, carriedTimestamp(instant), clock)) {
                calls.clear();
                for (var keys : List.of(List.of("created_at"), List.of("id"), List.<String>of())) {
                    try (var writer = new PdkJoinWriter(connector, new io.tapdata.entity.schema.TapTable("orders"),
                            List.of("id", "created_at"), keys, () -> {})) {
                        var peers = org.mockito.Mockito.mock(PdkJoinWriter.Peers.class);
                        writer.reconcile(Map.of("id", 101, "created_at", value), 1, peers, () -> {});
                        org.mockito.Mockito.verifyNoInteractions(peers);
                    }
                }
                assertThat(calls).containsExactly("lookup", "lookup", "lookup");
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void onlyTheInternalReplicaPreservesAZeroDatetimeAsText(boolean replica, @TempDir Path dir) throws Throwable {
        var ref = provisioner(Synthetic.countingSink(dir), "synthetic.CountingSink").resolve("demo");
        var connection = PdkConnector.open("demo", ref, Map.of());
        var stored = new AtomicReference<Map<String, Object>>();
        var target = new TargetTable("bets", List.of(new TargetField("id", "int", true),
                new TargetField("placed", "datetime", false), new TargetField("valid", "datetime", false),
                new TargetField("day", "date", false), new TargetField("partial", "datetime", false)));
        try (var writer = new PdkSinkWriter(connection, (context, events, table, result) -> {
            stored.set(((TapInsertRecordEvent) events.getFirst()).getAfter());
            result.accept(new WriteListResult<>(1L, 0L, 0L));
        }, WriteMode.UPSERT, DdlPolicy.FAIL, target)) {
            var conversions = new AtomicInteger();
            connection.codecs().registerFromTapValue(io.tapdata.entity.schema.value.TapDateTimeValue.class, value -> {
                conversions.incrementAndGet();
                return value.getValue().isContainsIllegal() ? "user-codec" : value.getValue().toInstant().toString();
            });
            connection.codecs().registerFromTapValue(io.tapdata.entity.schema.value.TapDateValue.class,
                    value -> "date-codec");
            if (replica) writer.withReplicaWriteEvidence();
            var instant = java.time.Instant.parse("2026-12-09T12:34:56Z");
            var zero = new io.tapdata.entity.schema.value.DateTime("0-0-0-0-0-0",
                    io.tapdata.entity.schema.value.DateTime.DATETIME_TYPE);
            var day = new io.tapdata.entity.schema.value.DateTime("0-0-0",
                    io.tapdata.entity.schema.value.DateTime.DATE_TYPE);
            var partial = new io.tapdata.entity.schema.value.DateTime("2020-0-1-0-0-0",
                    io.tapdata.entity.schema.value.DateTime.DATETIME_TYPE);
            var event = TapEventCodec.decodeChange(TapInsertRecordEvent.create().table("bets")
                    .after(Map.of("id", 1, "placed", new io.tapdata.entity.schema.value.TapDateTimeValue(zero),
                            "day", new io.tapdata.entity.schema.value.TapDateValue(day),
                            "partial", new io.tapdata.entity.schema.value.TapDateTimeValue(partial),
                            "valid", new io.tapdata.entity.schema.value.TapDateTimeValue(
                                    new io.tapdata.entity.schema.value.DateTime(instant)))),
                    new TapCodecsRegistry(), PdkRowSchema.EMPTY);
            await(writer, List.of(event));
            assertThat(stored.get()).containsEntry("placed", replica ? "0000-00-00 00:00:00" : "user-codec")
                    .containsEntry("day", replica ? "0000-00-00" : "date-codec")
                    .containsEntry("partial", "user-codec").containsEntry("valid", instant.toString());
            assertThat(conversions).hasValue(replica ? 2 : 3);
        }
    }

    private static Object carriedTimestamp(java.time.Instant stamp) {
        return TapEventCodec.decodeChange(TapInsertRecordEvent.create().table("orders")
                .after(Map.of("stamp", new io.tapdata.entity.schema.value.TapDateTimeValue(
                        new io.tapdata.entity.schema.value.DateTime(stamp)))),
                new io.tapdata.entity.codec.TapCodecsRegistry(), PdkRowSchema.EMPTY).after().get("stamp");
    }

    @Test
    void aProjectedNativeIdIsRecognizedOnReadback(@TempDir Path dir) throws Exception {
        var ref = provisioner(Synthetic.countingSink(dir), "synthetic.CountingSink").resolve("demo");
        var id = new org.bson.types.ObjectId();
        var carried = new io.tapstate.core.event.ConvertedValue(id.toHexString(), "OBJECT_ID", "TapStringValue", null, null);
        try (var connector = PdkConnector.open("demo", ref, Map.of())) {
            connector.codecs().registerFromTapValue(io.tapdata.entity.schema.value.TapStringValue.class,
                    value -> "OBJECT_ID".equals(value.getOriginType()) ? new org.bson.types.ObjectId(value.getValue()) : value.getValue());
            connector.functions().supportTransactionBeginFunction(ctx -> { throw new AssertionError("rewrote existing ID"); })
                    .supportTransactionCommitFunction(ctx -> {}).supportTransactionRollbackFunction(ctx -> {})
                    .supportQueryByAdvanceFilter((ctx, filter, table, consumer) -> {
                        assertThat(filter.getMatch().get("id")).isEqualTo(id);
                        var response = new io.tapdata.pdk.apis.entity.FilterResults();
                        response.setResults(List.of(Map.of("id", id)));
                        consumer.accept(response);
                    });
            for (var keys : List.of(List.of("id"), List.<String>of())) {
                try (var writer = new PdkJoinWriter(connector, new io.tapdata.entity.schema.TapTable("orders"),
                        List.of("id"), keys, () -> {})) {
                    writer.reconcile(Map.of("id", carried), 1, org.mockito.Mockito.mock(PdkJoinWriter.Peers.class), () -> {});
                }
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void carriedBinaryKeysCompareTheDecodedSubtypeAndPayload(boolean differentSubtype, @TempDir Path dir) throws Exception {
        var ref = provisioner(Synthetic.countingSink(dir), "synthetic.CountingSink").resolve("demo");
        var bytes = new io.tapstate.core.event.Bytes((byte) 4, new byte[]{1, 2, 3});
        var key = new io.tapstate.core.event.ConvertedValue(bytes, "binary", "TapBinaryValue", null, null);
        try (var connector = PdkConnector.open("demo", ref, Map.of())) {
            connector.codecs().registerFromTapValue(io.tapdata.entity.schema.value.TapBinaryValue.class,
                    value -> value.getValue());
            connector.codecs().registerToTapValue(org.bson.types.Binary.class, (value, type) -> {
                var binary = (org.bson.types.Binary) value;
                return new io.tapdata.entity.schema.value.TapBinaryValue(
                        new io.tapdata.entity.schema.value.ByteData(binary.getType(), binary.getData()));
            });
            connector.functions().supportTransactionBeginFunction(ctx -> { throw new AssertionError("unexpected rewrite"); })
                    .supportTransactionCommitFunction(ctx -> {}).supportTransactionRollbackFunction(ctx -> {})
                    .supportQueryByAdvanceFilter((ctx, filter, table, consumer) -> {
                        var response = new io.tapdata.pdk.apis.entity.FilterResults();
                        response.setResults(List.of(Map.of("id", new org.bson.types.Binary(
                                differentSubtype ? (byte) 0 : bytes.tag(), bytes.value()))));
                        consumer.accept(response);
                    });
            try (var writer = new PdkJoinWriter(connector, new io.tapdata.entity.schema.TapTable("orders"),
                    List.of("id"), List.of("id"), () -> {})) {
                var peers = org.mockito.Mockito.mock(PdkJoinWriter.Peers.class);
                if (differentSubtype) {
                    assertThatThrownBy(() -> writer.reconcile(Map.of("id", key), 1, peers, () -> {}))
                            .isInstanceOfSatisfying(TapstateException.class, error ->
                                    assertThat(error.args()).containsEntry("detail", "target key equivalence conflict"));
                } else {
                    writer.reconcile(Map.of("id", key), 1, peers, () -> {});
                }
                try (var counted = new PdkJoinWriter(connector, new io.tapdata.entity.schema.TapTable("orders"),
                        List.of("id"), List.of(), () -> {})) {
                    if (differentSubtype) {
                        assertThatThrownBy(() -> counted.reconcile(Map.of("id", key), 1, peers, () -> {}))
                                .isInstanceOfSatisfying(TapstateException.class, error ->
                                        assertThat(error.args()).containsEntry("detail", "unconfirmed target peer image"));
                    } else {
                        counted.reconcile(Map.of("id", key), 1, peers, () -> {});
                        org.mockito.Mockito.verifyNoInteractions(peers);
                    }
                }
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {
            "array", "shorter", "longer", "opaque", "missing", "list-to-array", "exact-array", "plain"
    })
    void changedTimestampContainersAreCheckedBeforeLookup(String shape, @TempDir Path dir) throws Exception {
        var ref = provisioner(Synthetic.countingSink(dir), "synthetic.CountingSink").resolve("demo");
        var stamp = java.time.Instant.parse("2026-12-15T10:22:33.123456Z");
        var calls = new java.util.ArrayList<String>();
        try (var connector = PdkConnector.open("demo", ref, Map.of())) {
            connector.codecs().registerFromTapValue(io.tapdata.entity.schema.value.TapMapValue.class,
                    value -> switch (shape) {
                        case "array", "list-to-array" -> Map.of("times", new Object[]{"first", java.util.Date.from(stamp)});
                        case "exact-array" -> Map.of("times", new Object[]{"first", java.sql.Timestamp.from(stamp)});
                        case "longer" -> Map.of("times", List.of("first", stamp, "extra"));
                        case "shorter" -> Map.of("times", List.of("first"));
                        case "missing" -> Map.of();
                        default -> "opaque";
                    });
            connector.functions().supportTransactionBeginFunction(ctx -> calls.add("begin"))
                    .supportTransactionCommitFunction(ctx -> {}).supportTransactionRollbackFunction(ctx -> {})
                    .supportQueryByAdvanceFilter((ctx, filter, table, consumer) -> {
                        calls.add("lookup");
                        var response = new io.tapdata.pdk.apis.entity.FilterResults();
                        response.setResults(List.of());
                        consumer.accept(response);
                    });
            Object times = switch (shape) {
                case "array" -> new Object[]{"first", stamp};
                case "plain" -> List.of("first", "second");
                default -> List.of("first", carriedTimestamp(stamp));
            };
            try (var writer = new PdkJoinWriter(connector, new io.tapdata.entity.schema.TapTable("orders"),
                    List.of("id", "data"), List.of("id"), () -> {})) {
                var peers = org.mockito.Mockito.mock(PdkJoinWriter.Peers.class);
                var row = Map.<String, Object>of("id", 1, "data", Map.of("times", times));
                if (shape.equals("exact-array") || shape.equals("plain")) {
                    writer.reconcile(row, 0, peers, () -> {});
                    assertThat(calls).containsExactly("lookup");
                    return;
                }
                assertThatThrownBy(() -> writer.reconcile(row, 0, peers, () -> {}))
                        .isInstanceOfSatisfying(TapstateException.class, error -> {
                            assertThat(error.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED);
                            assertThat(error.args()).containsEntry("detail", "Join target loses timestamp precision for data");
                        });
                assertThat(calls).isEmpty();
            }
        }
    }

    @Test
    void aLossyJoinTimestampCannotReachTheTarget(@TempDir Path dir) throws Exception {
        var ref = provisioner(Synthetic.countingSink(dir), "synthetic.CountingSink").resolve("demo");
        var calls = new java.util.ArrayList<String>();
        try (var connector = PdkConnector.open("demo", ref, Map.of())) {
            connector.codecs().registerFromTapValue(io.tapdata.entity.schema.value.TapDateTimeValue.class,
                    value -> java.util.Date.from(value.getValue().toInstant()));
            connector.functions().supportTransactionBeginFunction(ctx -> calls.add("begin"))
                    .supportTransactionCommitFunction(ctx -> calls.add("commit"))
                    .supportTransactionRollbackFunction(ctx -> calls.add("rollback"))
                    .supportWriteRecord((ctx, events, table, result) -> {
                        calls.add("write");
                        result.accept(new WriteListResult<>(1L, 0L, 0L));
                    })
                    .supportQueryByAdvanceFilter((ctx, filter, table, consumer) -> {
                        calls.add("lookup");
                        var response = new io.tapdata.pdk.apis.entity.FilterResults();
                        response.setResults(List.of());
                        consumer.accept(response);
                    });
            var stamp = java.time.Instant.parse("2026-12-15T10:22:33.123456Z");
            var carried = carriedTimestamp(stamp);
            var zone = stamp.atZone(java.time.ZoneId.of("Asia/Kathmandu"));
            connector.codecs().registerFromTapValue(TapRawValue.class, raw ->
                    switch (raw.getValue()) {
                        case ZonedDateTime time -> Date.from(time.toInstant());
                        case java.time.OffsetDateTime time -> Date.from(time.toInstant());
                        default -> raw.getValue();
                    });
            var cases = new ArrayList<Object>(List.of(stamp, Map.of("rows", List.of(carried)), carried));
            for (var clock : List.of(zone, zone.toOffsetDateTime())) {
                var nested = new TapRawValue(new TapRawValue(clock));
                for (Object value : List.of(nested, Map.of("nested", List.of(nested)))) {
                    var input = TapInsertRecordEvent.create().table("orders").after(Map.of("time", value));
                    cases.add(TapEventCodec.decodeChange(input, new TapCodecsRegistry(), Map.of()).after().get("time"));
                }
            }
            for (Object value : cases) {
                var row = Map.<String, Object>of("id", 1, "created_at", value);
                for (var keys : List.of(List.of("id"), List.<String>of())) {
                    try (var writer = new PdkJoinWriter(connector, new io.tapdata.entity.schema.TapTable("orders"),
                            List.of("id", "created_at"), keys, () -> {})) {
                        var peers = org.mockito.Mockito.mock(PdkJoinWriter.Peers.class);
                        assertThatThrownBy(() -> writer.reconcile(row, 1, peers, () -> {}))
                                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                                    assertThat(failure.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED);
                                    assertThat(failure.args()).containsOnly(Map.entry("detail", "Join target loses timestamp precision for created_at"),
                                            Map.entry("table", "orders"), Map.entry("connector", "demo"));
                                });
                        assertThat(calls).isEmpty();
                    }
                }
            }
        }
    }

    @Test
    void nestedCountedBinaryUsesPortableLeavesWhileOtherNativeTypesKeepTheirOrigins() {
        var binary = new io.tapstate.core.event.Bytes((byte) 0x80, new byte[]{11, 22});
        var wrapped = new io.tapstate.core.event.ConvertedValue(binary, "source-binary", "DriverBinary", null, null);
        var id = new io.tapstate.core.event.ConvertedValue("0123456789abcdef01234567", "OBJECT_ID");
        var portable = new io.tapstate.core.event.ConvertedValue(binary, null, "TapBinaryValue", null, null);
        var nested = new io.tapstate.core.event.ConvertedValue(
                Map.of("values", java.util.Arrays.asList(wrapped, null, binary, id, 7)), "OBJECT");
        var counted = new io.tapstate.core.event.ConvertedValue(
                Map.of("values", java.util.Arrays.asList(portable, null, portable, id, 7)), "OBJECT");
        assertThat(PdkJoinWriter.countedValue(Map.of("payload", nested)))
                .isEqualTo(Map.of("payload", counted));
        assertThat(PdkJoinWriter.withBinaryCarriers(Map.of("direct", binary, "nested", nested)))
                .containsEntry("direct", portable).containsEntry("nested", nested);
    }

    @Test
    void aCountedJoinRefusesALossyNestedPeerBeforeBeginningTheTransaction(@TempDir Path dir) throws Exception {
        var ref = provisioner(Synthetic.countingSink(dir), "synthetic.CountingSink").resolve("demo");
        var calls = new java.util.ArrayList<String>();
        var id = new org.bson.types.ObjectId();
        try (var connector = PdkConnector.open("demo", ref, Map.of())) {
            connector.codecs().registerToTapValue(org.bson.types.ObjectId.class, (value, type) ->
                    new io.tapdata.entity.schema.value.TapStringValue(((org.bson.types.ObjectId) value).toHexString()));
            connector.functions().supportTransactionBeginFunction(ctx -> calls.add("begin"))
                    .supportTransactionCommitFunction(ctx -> calls.add("commit"))
                    .supportTransactionRollbackFunction(ctx -> calls.add("rollback"))
                    .supportQueryByAdvanceFilter((ctx, filter, table, consumer) -> {
                        var response = new io.tapdata.pdk.apis.entity.FilterResults();
                        response.setResults(List.of(Map.of("payload", Map.of("value", id))));
                        calls.add("lookup");
                        consumer.accept(response);
                    });
            var peers = org.mockito.Mockito.mock(PdkJoinWriter.Peers.class);
            try (var writer = new PdkJoinWriter(connector, new io.tapdata.entity.schema.TapTable("orders"),
                    List.of("payload"), List.of(), () -> {})) {
                assertThatThrownBy(() -> writer.reconcile(Map.of("payload", Map.of("value", id.toHexString())),
                        0, peers, () -> {})).isInstanceOfSatisfying(TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED);
                            assertThat(failure.args()).containsEntry("detail", "unconfirmed target peer image");
                        });
            }
            org.mockito.Mockito.verify(peers).recordConfirmed(org.mockito.ArgumentMatchers.any(),
                    org.mockito.ArgumentMatchers.eq(false));
            org.mockito.Mockito.verifyNoMoreInteractions(peers);
            assertThat(calls).containsExactly("lookup");
        }
    }

    @Test
    void deleteReplayComparesNativeKeysAndTypedOwnersWithoutLosingIdentity(@TempDir Path dir) throws Exception {
        var ref = provisioner(Synthetic.countingSink(dir), "synthetic.CountingSink").resolve("demo");
        var connector = PdkConnector.open("mongodb-atlas", ref, Map.of());
        var target = new TargetTable("live_orders", List.of(
                new TargetField("number", "string", true), new TargetField("owner", "binary", false),
                new TargetField("stamp", "timestamp", false), new TargetField("amount", "decimal", false)),
                List.of(), null, List.of("number"));
        var id = new org.bson.types.ObjectId();
        var stamp = java.time.Instant.parse("2025-03-01T01:02:03.456Z");
        var bytes = new io.tapstate.core.event.Bytes((byte) 4, new byte[16]);
        var before = Map.<String, Object>of(
                "number", new io.tapstate.core.event.ConvertedValue(id.toHexString(), "OBJECT_ID", "TapStringValue", null, null),
                "owner", new io.tapstate.core.event.ConvertedValue(bytes, "binary", "TapBinaryValue", null, null),
                "stamp", stamp, "amount", new java.math.BigDecimal("12345678901234567.00"));
        var replay = Envelope.delete(1L, "orders", before, null).withDeleteOwnerFields(List.of("owner", "stamp", "amount"));
        var stored = new java.util.LinkedHashMap<String, Object>();
        stored.put("number", id);
        stored.put("owner", new org.bson.types.Binary(bytes.tag(), bytes.value()));
        stored.put("stamp", java.util.Date.from(stamp));
        stored.put("amount", new java.math.BigDecimal("12345678901234567.0"));
        var writes = new AtomicInteger();
        try (var writer = new PdkSinkWriter(connector, (context, events, table, result) -> {
            writes.incrementAndGet();
            assertThat(table.primaryKeys(true)).containsExactly("number", "owner", "stamp", "amount");
            var deletion = (io.tapdata.entity.event.dml.TapDeleteRecordEvent) events.getFirst();
            assertThat(deletion.getBefore()).containsEntry("number", id);
            stored.clear();
            result.accept(new WriteListResult<>(0L, 0L, 1L));
        }, WriteMode.UPSERT, DdlPolicy.FAIL, Map.of("orders", target))) {
            connector.codecs().registerFromTapValue(TapStringValue.class,
                    value -> new org.bson.types.ObjectId(value.getValue()));
            connector.codecs().registerFromTapValue(io.tapdata.entity.schema.value.TapBinaryValue.class,
                    value -> value.getValue());
            connector.codecs().registerToTapValue(org.bson.types.Binary.class, (value, type) -> {
                var binary = (org.bson.types.Binary) value;
                return new io.tapdata.entity.schema.value.TapBinaryValue(
                        new io.tapdata.entity.schema.value.ByteData(binary.getType(), binary.getData()));
            });
            connector.functions().supportQueryByAdvanceFilter((context, filter, table, consumer) -> {
                assertThat(filter.getMatch().get("number")).isEqualTo(id);
                var response = new io.tapdata.pdk.apis.entity.FilterResults();
                response.setResults(stored.isEmpty() ? List.of() : List.of(stored));
                consumer.accept(response);
            });
            var changed = Map.<String, Object>of("number", id.toHexString(),
                    "owner", new org.bson.types.Binary((byte) 0, bytes.value()),
                    "stamp", java.sql.Timestamp.from(stamp.plusNanos(1)),
                    "amount", new java.math.BigDecimal("12345678901234568.0"));
            changed.forEach((field, other) -> {
                var original = stored.put(field, other);
                assertThatThrownBy(() -> await(writer, List.of(replay))).hasStackTraceContaining("cannot verify original owner");
                stored.put(field, original);
            });
            assertThat(writes.get()).isZero();
            assertThat(await(writer, List.of(replay)).acknowledgedRows()).isOne();
            assertThat(writes.get()).isOne();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deleteReplayComparesClockOwnersByInstantAndPreservesTheSourceClock(boolean offset, @TempDir Path dir)
            throws Exception {
        var zone = ZonedDateTime.parse("2026-11-01T01:30:12.123-04:00[America/New_York]");
        Object owner = offset ? zone.toOffsetDateTime() : zone;
        var input = TapDeleteRecordEvent.create().table("orders")
                .before(Map.of("number", 101L, "stamp", owner));
        var replay = TapEventCodec.decodeChange(input, new TapCodecsRegistry(), Map.of())
                .withDeleteOwnerFields(List.of("stamp"));
        var ref = provisioner(Synthetic.countingSink(dir), "synthetic.CountingSink").resolve("demo");
        var connector = PdkConnector.open("mongodb-atlas", ref, Map.of());
        var target = new TargetTable("live_orders", List.of(
                new TargetField("number", "int", true), new TargetField("stamp", "timestamp", false)),
                List.of(), null, List.of("number"));
        var stored = new java.util.LinkedHashMap<String, Object>();
        stored.put("number", 101L);
        var writes = new AtomicInteger();
        try (var writer = new PdkSinkWriter(connector, (context, events, table, result) -> {
            writes.incrementAndGet();
            var deletion = (TapDeleteRecordEvent) events.getFirst();
            assertThat(deletion.getBefore()).containsEntry("stamp", owner);
            stored.clear();
            result.accept(new WriteListResult<>(0L, 0L, 1L));
        }, WriteMode.UPSERT, DdlPolicy.FAIL, Map.of("orders", target))) {
            connector.functions().supportQueryByAdvanceFilter((context, filter, table, consumer) -> {
                var response = new FilterResults();
                response.setResults(stored.isEmpty() ? List.of() : List.of(stored));
                consumer.accept(response);
            });
            stored.put("stamp", java.sql.Timestamp.from(zone.withLaterOffsetAtOverlap().toInstant()));
            assertThatThrownBy(() -> await(writer, List.of(replay))).cause()
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED);
                        assertThat(failure.args()).containsExactlyInAnyOrderEntriesOf(Map.of(
                                "connector", "mongodb-atlas", "table", "live_orders",
                                "detail", "delete replay cannot verify original owner"));
                    });
            assertThat(writes).hasValue(0);
            stored.put("stamp", offset ? Date.from(zone.toInstant()) : java.sql.Timestamp.from(zone.toInstant()));
            assertThat(await(writer, List.of(replay)).acknowledgedRows()).isOne();
            assertThat(writes).hasValue(1);
        }
    }

    @Test
    void deleteReplayChecksOwnershipAndAddsAnAtomicPredicateOnlyForThatWrite(@TempDir Path dir) throws Exception {
        var ref = provisioner(Synthetic.countingSink(dir), "synthetic.CountingSink").resolve("demo");
        var connector = PdkConnector.open("mongodb-atlas", ref, Map.of());
        var target = new TargetTable("live_orders", List.of(
                new TargetField("number", "int", true), new TargetField("owner", "int", false)),
                List.of(), null, List.of("number"));
        var old = Map.<String, Object>of("number", 101, "owner", 51);
        var reused = Map.<String, Object>of("number", 101, "owner", 52);
        var stored = new java.util.concurrent.atomic.AtomicReference<>(List.of(old));
        var calls = new java.util.ArrayList<List<String>>();
        var original = Envelope.delete(1L, "orders", old, null);
        var replay = original.withDeleteOwnerFields(List.of("owner"));
        var race = new java.util.concurrent.atomic.AtomicBoolean();
        var omitReceipt = new java.util.concurrent.atomic.AtomicBoolean();
        try (var writer = new PdkSinkWriter(connector, (context, events, table, result) -> {
            calls.add(List.copyOf(table.primaryKeys(true)));
            if (race.get()) stored.set(List.of(reused));
            var event = (io.tapdata.entity.event.dml.TapDeleteRecordEvent) events.getFirst();
            boolean matches = stored.get().stream().anyMatch(row -> table.primaryKeys(true).stream()
                    .allMatch(field -> row.get(field).equals(event.getBefore().get(field))));
            if (matches) stored.set(List.of());
            if (omitReceipt.get()) return;
            result.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>(0L, 0L, matches ? 1L : 0L));
        }, WriteMode.UPSERT, DdlPolicy.FAIL, Map.of("orders", target))) {
            connector.functions().supportQueryByAdvanceFilter((context, filter, table, consumer) -> {
                var response = new io.tapdata.pdk.apis.entity.FilterResults();
                response.setResults(stored.get());
                consumer.accept(response);
            });
            for (var ambiguous : List.of(List.of(reused), List.of(old, old), List.of(Map.<String, Object>of("number", 101)))) {
                stored.set(ambiguous);
                assertThatThrownBy(() -> await(writer, List.of(replay)))
                        .hasStackTraceContaining("cannot verify original owner");
                assertThat(calls).isEmpty();
            }
            stored.set(List.of(old));
            race.set(true);
            assertThatThrownBy(() -> await(writer, List.of(replay)))
                    .hasStackTraceContaining("could not confirm removal");
            assertThat(stored.get()).containsExactly(reused);
            race.set(false);
            stored.set(List.of(old));
            assertThat(await(writer, List.of(replay, original)).acknowledgedRows()).isEqualTo(2L);
            assertThat(stored.get()).isEmpty();
            assertThat(calls).containsExactly(List.of("number", "owner"), List.of("number", "owner"), List.of("number"));

            // A prior attempt removed the row before losing its receipt.
            var absent = await(writer, List.of(replay));
            assertThat(absent.written()).isZero();
            assertThat(absent.acknowledgedRows()).isOne();
            omitReceipt.set(true);
            assertThatThrownBy(() -> await(writer, List.of(replay)))
                    .hasStackTraceContaining("could not confirm removal");
        }
    }

    @Test
    void uniqueClockKeyComparesInstantsWithoutChangingTheUpdate(@TempDir Path dir) throws Exception {
        var ref = provisioner(Synthetic.countingSink(dir), "synthetic.CountingSink").resolve("demo");
        var connector = PdkConnector.open("mongodb-atlas", ref, Map.of());
        var target = new TargetTable("live_orders", List.of(new TargetField("stamp", "timestamp", true)),
                List.of(), null, List.of("stamp"), null, true, false);
        var zone = ZonedDateTime.parse("2026-11-01T01:30:12.123-04:00[America/New_York]");
        var offset = zone.toInstant().atOffset(java.time.ZoneOffset.UTC);
        var later = zone.withLaterOffsetAtOverlap();
        var writes = new ArrayList<TapRecordEvent>();
        try (var writer = new PdkSinkWriter(connector, (context, events, table, result) -> {
            writes.addAll(events);
            result.accept(new WriteListResult<>(0L, (long) events.size(), 0L));
        }, WriteMode.UPSERT, DdlPolicy.FAIL, Map.of("orders", target))) {
            for (var next : List.of(offset, later)) {
                var input = TapUpdateRecordEvent.create().table("orders")
                        .before(Map.of("stamp", zone)).after(Map.of("stamp", next));
                var event = TapEventCodec.decodeChange(input, new TapCodecsRegistry(), Map.of());
                if (next == later) {
                    assertThatThrownBy(() -> await(writer, List.of(event))).cause()
                            .isInstanceOfSatisfying(TapstateException.class, error -> {
                                assertThat(error.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CHECK_FAILED);
                                assertThat(error.args()).containsEntry("detail",
                                        "unique match_fields key move requires query support to verify destination key");
                            });
                } else {
                    assertThat(await(writer, List.of(event)).acknowledgedRows()).isOne();
                    assertThat(writes).singleElement().isInstanceOfSatisfying(
                            TapUpdateRecordEvent.class, update -> {
                                assertThat(update.getBefore()).containsEntry("stamp", zone);
                                assertThat(update.getAfter()).containsEntry("stamp", offset);
                            });
                }
            }
            assertThat(writes).hasSize(1);
        }
    }

    @Test
    void uniqueMatchKeyChangeSplitsIntoDeleteAndAfterUpsertWithLogicalRowConfirmation(@TempDir Path dir) throws Exception {
        var ref = provisioner(Synthetic.countingSink(dir), "synthetic.CountingSink").resolve("demo");
        var connector = PdkConnector.open("mongodb-atlas", ref, Map.of());
        connector.functions().supportQueryByAdvanceFilter((context, filter, table, consumer) -> {
            var res = new io.tapdata.pdk.apis.entity.FilterResults();
            res.setResults(List.of());
            consumer.accept(res);
        });
        var target = new TargetTable("live_orders", List.of(
                new TargetField("number", "int", true),
                new TargetField("tag", "varchar", false),
                new TargetField("stale", "varchar", false)),
                List.of(), null, List.of("number"), null, true, false);
        var oldRow = Map.<String, Object>of("number", 7, "tag", "old", "stale", "drop_me");
        var newRow = Map.<String, Object>of("number", 8, "tag", "fresh");
        var change = Envelope.update(1L, "orders", oldRow, newRow, null)
                .withRemoved(java.util.Set.of("number", "tag", "stale"));
        var unchanged = Envelope.update(2L, "orders", oldRow, oldRow, null);
        var batches = new java.util.ArrayList<List<io.tapdata.entity.event.dml.TapRecordEvent>>();
        try (var writer = new PdkSinkWriter(connector, (context, events, table, result) -> {
            batches.add(List.copyOf(events));
            result.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>(0L, (long) events.size(), 0L));
        }, WriteMode.UPSERT, DdlPolicy.FAIL, Map.of("orders", target))) {
            var splitResult = await(writer, List.of(change));
            assertThat(splitResult.acknowledgedRows()).isEqualTo(1L);
            assertThat(splitResult.written()).isEqualTo(2L);
            assertThat(batches).singleElement().satisfies(events -> {
                assertThat(events).hasSize(2);
                assertThat(events.get(0)).isInstanceOfSatisfying(
                        io.tapdata.entity.event.dml.TapDeleteRecordEvent.class,
                        delete -> assertThat(delete.getBefore()).containsEntry("number", 7));
                assertThat(events.get(1)).isInstanceOfSatisfying(
                        io.tapdata.entity.event.dml.TapUpdateRecordEvent.class,
                        upsert -> {
                            assertThat(upsert.getBefore()).isNull();
                            assertThat(upsert.getAfter()).containsEntry("number", 8).containsEntry("tag", "fresh");
                            assertThat(upsert.getRemovedFields()).containsExactly("stale");
                        });
            });

            var mixedResult = await(writer, List.of(unchanged, change));
            assertThat(mixedResult.acknowledgedRows()).isEqualTo(2L);
            assertThat(batches.get(1)).singleElement()
                    .isInstanceOf(io.tapdata.entity.event.dml.TapUpdateRecordEvent.class);
            assertThat(batches.get(2)).hasSize(2);
            assertThat(batches.get(2).get(0)).isInstanceOf(io.tapdata.entity.event.dml.TapDeleteRecordEvent.class);
            assertThat(batches.get(2).get(1)).isInstanceOf(io.tapdata.entity.event.dml.TapUpdateRecordEvent.class);
        }
    }

    @Test
    void uniqueMatchKeyMovePreservesStoredFieldsViaQueryAndHandlesRemovedAndDuplicates(@TempDir Path dir) throws Throwable {
        var ref = provisioner(Synthetic.countingSink(dir), "synthetic.CountingSink").resolve("demo");
        var connector = PdkConnector.open("mongodb-atlas", ref, Map.of());
        connector.functions().supportQueryByAdvanceFilter((context, filter, table, consumer) -> {
            var res = new io.tapdata.pdk.apis.entity.FilterResults();
            res.setResults(List.of());
            consumer.accept(res);
        });
        var target = new TargetTable("live_orders", List.of(
                new TargetField("_id", "varchar", false),
                new TargetField("number", "int", true),
                new TargetField("tag", "varchar", false),
                new TargetField("untouched", "varchar", false),
                new TargetField("stale", "varchar", false)),
                List.of(), null, List.of("number"), null, true, false);
        var storedByNumber = new java.util.LinkedHashMap<Object, List<Map<String, Object>>>();
        var doc7 = new java.util.LinkedHashMap<String, Object>();
        doc7.put("_id", "gen-id-7");
        doc7.put("number", 7);
        doc7.put("tag", "old");
        doc7.put("untouched", "keep-declared");
        doc7.put("extra", "keep-schemaless");
        doc7.put("stale", "drop-me");
        doc7.put("meta", new java.util.LinkedHashMap<>(Map.of("old", 1, "keep", 2)));
        storedByNumber.put(7, List.of(doc7));
        storedByNumber.put(77, List.of(Map.of("number", 77, "tag", "a"), Map.of("number", 77, "tag", "b")));
        var failLookup = new java.util.concurrent.atomic.AtomicBoolean();
        connector.functions().supportQueryByAdvanceFilter((context, filter, table, consumer) -> {
            var res = new io.tapdata.pdk.apis.entity.FilterResults();
            if (failLookup.get()) {
                res.setError(new RuntimeException("lookup boom"));
                consumer.accept(res);
                return;
            }
            Object key = filter.getMatch() == null ? null : filter.getMatch().get("number");
            res.setResults(storedByNumber.getOrDefault(key, List.of()));
            consumer.accept(res);
        });
        var batches = new java.util.ArrayList<List<io.tapdata.entity.event.dml.TapRecordEvent>>();
        try (var writer = new PdkSinkWriter(connector, (context, events, table, result) -> {
            batches.add(List.copyOf(events));
            for (var event : events) {
                if (event instanceof TapInsertRecordEvent ins && ins.getAfter() != null) {
                    storedByNumber.put(ins.getAfter().get("number"), List.of(new java.util.LinkedHashMap<>(ins.getAfter())));
                } else if (event instanceof io.tapdata.entity.event.dml.TapDeleteRecordEvent del && del.getBefore() != null) {
                    storedByNumber.remove(del.getBefore().get("number"));
                } else if (event instanceof io.tapdata.entity.event.dml.TapUpdateRecordEvent upd && upd.getAfter() != null) {
                    storedByNumber.put(upd.getAfter().get("number"), List.of(new java.util.LinkedHashMap<>(upd.getAfter())));
                }
            }
            result.accept(new WriteListResult<>(0L, (long) events.size(), 0L));
        }, WriteMode.UPSERT, DdlPolicy.FAIL, Map.of("orders", target))) {
            // Partial after move preserves stored declared + schemaless fields, strips generated _id and removed paths.
            var partialMove = Envelope.update(1L, "orders",
                    Map.of("number", 7, "tag", "old"),
                    Map.of("number", 8, "tag", "fresh"), null)
                    .withRemoved(java.util.Set.of("stale", "meta.old"));
            assertThat(await(writer, List.of(partialMove)).acknowledgedRows()).isEqualTo(1L);
            assertThat(batches).singleElement().satisfies(events -> {
                assertThat(events).hasSize(2);
                assertThat(events.get(1)).isInstanceOfSatisfying(
                        io.tapdata.entity.event.dml.TapUpdateRecordEvent.class,
                        upsert -> {
                            assertThat(upsert.getAfter())
                                    .containsEntry("number", 8)
                                    .containsEntry("tag", "fresh")
                                    .containsEntry("untouched", "keep-declared")
                                    .containsEntry("extra", "keep-schemaless")
                                    .containsEntry("meta", Map.of("keep", 2))
                                    .doesNotContainKey("_id")
                                    .doesNotContainKey("stale");
                            assertThat(upsert.getRemovedFields()).containsExactly("stale");
                        });
            });

            // Buffered prior insert in the same batch is flushed before looking up the moved key.
            var insert9 = Envelope.insert(2L, "orders",
                    Map.of("number", 9, "tag", "t9", "untouched", "from-prior-insert"), null);
            var move9 = Envelope.update(3L, "orders",
                    Map.of("number", 9), Map.of("number", 10, "tag", "t10"), null);
            var combined = await(writer, List.of(insert9, move9));
            assertThat(combined.acknowledgedRows()).isEqualTo(2L);
            assertThat(combined.written()).isEqualTo(3L);
            assertThat(storedByNumber.get(10)).singleElement().satisfies(row ->
                    assertThat(row).containsEntry("number", 10)
                            .containsEntry("tag", "t10")
                            .containsEntry("untouched", "from-prior-insert"));

            // Partial move with an absent source row fails closed instead of writing a truncated row.
            int writesBeforePartialAbsent = batches.size();
            var partialAbsentOld = Envelope.update(4L, "orders",
                    Map.of("number", 99), Map.of("number", 100, "tag", "new-only"), null);
            assertThatThrownBy(() -> await(writer, List.of(partialAbsentOld)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .hasStackTraceContaining("cannot reconstruct omitted field untouched when source row is absent");
            assertThat(batches).hasSize(writesBeforePartialAbsent);

            // Full-row move with an absent source row (all declared fields supplied or explicitly removed) succeeds.
            var fullAbsentOld = Envelope.update(4L, "orders",
                    Map.of("number", 99),
                    Map.of("number", 100, "tag", "new-only", "untouched", "complete"), null)
                    .withRemoved(java.util.Set.of("stale"));
            assertThat(await(writer, List.of(fullAbsentOld)).acknowledgedRows()).isEqualTo(1L);
            assertThat(storedByNumber.get(100)).singleElement().satisfies(row ->
                    assertThat(row).containsEntry("tag", "new-only").containsEntry("untouched", "complete"));

            // Duplicate stored rows fail closed before deleting the old key.
            int writesBeforeReject = batches.size();
            var duplicateMove = Envelope.update(5L, "orders",
                    Map.of("number", 77), Map.of("number", 78, "tag", "moved"), null);
            assertThatThrownBy(() -> await(writer, List.of(duplicateMove)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .hasStackTraceContaining("matched multiple stored rows");
            assertThat(batches).hasSize(writesBeforeReject);

            // Query failures abort before deleting the old key.
            failLookup.set(true);
            var errorMove = Envelope.update(6L, "orders",
                    Map.of("number", 8), Map.of("number", 11, "tag", "moved"), null);
            assertThatThrownBy(() -> await(writer, List.of(errorMove)))
                    .hasStackTraceContaining("lookup boom");
            assertThat(batches).hasSize(writesBeforeReject);
        }
    }

    @Test
    void uniqueMatchKeyMoveWithPartialAfterFailsClosedWithoutQuerySupportAndPreservesRelationalIdColumn(@TempDir Path dir)
            throws Throwable {
        var ref = provisioner(Synthetic.countingSink(dir), "synthetic.CountingSink").resolve("demo");
        var pgConnector = PdkConnector.open("postgres", ref, Map.of());
        var target = new TargetTable("live_orders", List.of(
                new TargetField("number", "int", true),
                new TargetField("tag", "varchar", false),
                new TargetField("_id", "varchar", false)),
                List.of(), null, List.of("number"), null, true, false);
        var batches = new java.util.ArrayList<List<io.tapdata.entity.event.dml.TapRecordEvent>>();
        try (var writer = new PdkSinkWriter(pgConnector, (context, events, table, result) -> {
            batches.add(List.copyOf(events));
            result.accept(new WriteListResult<>(0L, (long) events.size(), 0L));
        }, WriteMode.UPSERT, DdlPolicy.FAIL, Map.of("orders", target))) {
            var partial = Envelope.update(1L, "orders",
                    Map.of("number", 1), Map.of("number", 2, "tag", "fresh"), null);
            var complete = Envelope.update(2L, "orders",
                    Map.of("number", 1), Map.of("number", 2, "tag", "fresh", "_id", "rel-1"), null);
            for (var move : List.of(partial, complete)) {
                assertThatThrownBy(() -> await(writer, List.of(move)))
                        .hasCauseInstanceOf(TapstateException.class)
                        .hasStackTraceContaining("requires query support to verify destination key");
            }
            assertThat(batches).isEmpty();
        }

        // On a relational target with query support, an omitted column named _id is preserved.
        var queryPg = PdkConnector.open("postgres", ref, Map.of());
        queryPg.functions().supportQueryByAdvanceFilter((context, filter, table, consumer) -> {
            var res = new io.tapdata.pdk.apis.entity.FilterResults();
            Object key = filter.getMatch() == null ? null : filter.getMatch().get("number");
            res.setResults(Integer.valueOf(1).equals(key)
                    ? List.of(Map.of("number", 1, "tag", "old", "_id", "rel-keep"))
                    : List.of());
            consumer.accept(res);
        });
        var relBatches = new java.util.ArrayList<List<io.tapdata.entity.event.dml.TapRecordEvent>>();
        try (var writer = new PdkSinkWriter(queryPg, (context, events, table, result) -> {
            relBatches.add(List.copyOf(events));
            result.accept(new WriteListResult<>(0L, (long) events.size(), 0L));
        }, WriteMode.UPSERT, DdlPolicy.FAIL, Map.of("orders", target))) {
            var partial = Envelope.update(3L, "orders",
                    Map.of("number", 1), Map.of("number", 2, "tag", "fresh"), null);
            assertThat(await(writer, List.of(partial)).acknowledgedRows()).isEqualTo(1L);
            assertThat(relBatches).singleElement().satisfies(events ->
                    assertThat(events.get(1)).isInstanceOfSatisfying(
                            io.tapdata.entity.event.dml.TapUpdateRecordEvent.class,
                            upsert -> assertThat(upsert.getAfter()).containsEntry("_id", "rel-keep")));

            // On a relational target, an absent-old-key move omitting column _id fails closed.
            var absentRel = Envelope.update(4L, "orders",
                    Map.of("number", 99), Map.of("number", 100, "tag", "fresh"), null);
            assertThatThrownBy(() -> await(writer, List.of(absentRel)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .hasStackTraceContaining("cannot reconstruct omitted field _id when source row is absent");
        }
    }

    @Test
    void uniqueMatchKeyMoveRejectsOccupiedDestinationAndPreservesSourceRow(@TempDir Path dir) throws Throwable {
        var ref = provisioner(Synthetic.countingSink(dir), "synthetic.CountingSink").resolve("demo");
        var connector = PdkConnector.open("mongodb-atlas", ref, Map.of());
        var target = new TargetTable("live_orders", List.of(
                new TargetField("number", "int", true),
                new TargetField("tag", "varchar", false),
                new TargetField("untouched", "varchar", false)),
                List.of(), null, List.of("number"), null, true, false);
        var stored = new java.util.LinkedHashMap<Object, Map<String, Object>>();
        stored.put(7, new java.util.LinkedHashMap<>(Map.of("number", 7, "tag", "owner-7", "untouched", "keep-7")));
        stored.put(8, new java.util.LinkedHashMap<>(Map.of("number", 8, "tag", "owner-8", "untouched", "keep-8")));
        connector.functions().supportQueryByAdvanceFilter((context, filter, table, consumer) -> {
            var res = new io.tapdata.pdk.apis.entity.FilterResults();
            Object key = filter.getMatch() == null ? null : filter.getMatch().get("number");
            Map<String, Object> row = stored.get(key);
            res.setResults(row == null ? List.of() : List.of(new java.util.LinkedHashMap<>(row)));
            consumer.accept(res);
        });
        var batches = new java.util.ArrayList<List<io.tapdata.entity.event.dml.TapRecordEvent>>();
        try (var writer = new PdkSinkWriter(connector, (context, events, table, result) -> {
            batches.add(List.copyOf(events));
            for (var event : events) {
                if (event instanceof TapInsertRecordEvent ins && ins.getAfter() != null) {
                    stored.put(ins.getAfter().get("number"), new java.util.LinkedHashMap<>(ins.getAfter()));
                } else if (event instanceof io.tapdata.entity.event.dml.TapDeleteRecordEvent del && del.getBefore() != null) {
                    stored.remove(del.getBefore().get("number"));
                } else if (event instanceof io.tapdata.entity.event.dml.TapUpdateRecordEvent upd && upd.getAfter() != null) {
                    stored.computeIfAbsent(upd.getAfter().get("number"), ignored -> new java.util.LinkedHashMap<>())
                            .putAll(upd.getAfter());
                }
            }
            result.accept(new WriteListResult<>(0L, (long) events.size(), 0L));
        }, WriteMode.UPSERT, DdlPolicy.FAIL, Map.of("orders", target))) {
            // Moving 7 -> 8 while 8 is owned by another row fails closed and preserves both 7 and 8.
            var collision = Envelope.update(1L, "orders",
                    Map.of("number", 7, "tag", "owner-7"), Map.of("number", 8, "tag", "moved-7"), null);
            assertThatThrownBy(() -> await(writer, List.of(collision)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .hasStackTraceContaining("destination already exists");
            assertThat(batches).isEmpty();
            assertThat(stored.get(7)).containsEntry("tag", "owner-7").containsEntry("untouched", "keep-7");
            assertThat(stored.get(8)).containsEntry("tag", "owner-8").containsEntry("untouched", "keep-8");

            // Absent 70 moving onto occupied 8 rejects even when 8 happens to have the same field values.
            var coincidingValues = Envelope.update(2L, "orders",
                    Map.of("number", 70), Map.of("number", 8, "tag", "owner-8"), null);
            assertThatThrownBy(() -> await(writer, List.of(coincidingValues)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .hasStackTraceContaining("destination already exists");
            assertThat(batches).isEmpty();
            assertThat(stored.get(8)).containsEntry("tag", "owner-8").containsEntry("untouched", "keep-8");

            // Deleting 8 earlier in the same batch vacates key 8 so moving 7 -> 8 succeeds and keeps untouched.
            var delete8 = Envelope.delete(3L, "orders", Map.of("number", 8, "tag", "owner-8"), null);
            var move7to8 = Envelope.update(4L, "orders",
                    Map.of("number", 7, "tag", "owner-7"), Map.of("number", 8, "tag", "moved-7"), null);
            assertThat(await(writer, List.of(delete8, move7to8)).acknowledgedRows()).isEqualTo(2L);
            assertThat(stored).doesNotContainKey(7);
            assertThat(stored.get(8)).containsEntry("tag", "moved-7").containsEntry("untouched", "keep-7");

            // Replaying only the move fails closed because the occupied destination has no move proof.
            int writesBeforeReplay = batches.size();
            assertThatThrownBy(() -> await(writer, List.of(move7to8)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .hasStackTraceContaining("destination already exists");
            assertThat(batches).hasSize(writesBeforeReplay);
            assertThat(stored.get(8)).containsEntry("tag", "moved-7").containsEntry("untouched", "keep-7");

            // Replaying the full [delete8, move7to8] batch rejects BEFORE flushing delete8, preserving untouched.
            assertThatThrownBy(() -> await(writer, List.of(delete8, move7to8)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .hasStackTraceContaining("cannot delete occupied destination when source row is absent");
            assertThat(batches).hasSize(writesBeforeReplay);
            assertThat(stored.get(8)).containsEntry("tag", "moved-7").containsEntry("untouched", "keep-7");

            // Replaying [update(7), delete8, move7to8] also rejects BEFORE flushing so neither
            // update(7) nor delete8 can corrupt the already-moved row at 8.
            var update7 = Envelope.update(5L, "orders",
                    Map.of("number", 7, "tag", "owner-7"), Map.of("number", 7, "tag", "mid-7"), null);
            assertThatThrownBy(() -> await(writer, List.of(update7, delete8, move7to8)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .hasStackTraceContaining("cannot delete occupied destination when source row is absent");
            assertThat(batches).hasSize(writesBeforeReplay);
            assertThat(stored).doesNotContainKey(7);
            assertThat(stored.get(8)).containsEntry("tag", "moved-7").containsEntry("untouched", "keep-7");

            // A batch that deletes 8 then re-inserts 8 before move7to8 flushes and rejects the occupied destination.
            var reinsert8 = Envelope.insert(5L, "orders",
                    Map.of("number", 8, "tag", "recreated-8", "untouched", "keep-recreated"), null);
            var sameKeyUpdate8 = Envelope.update(6L, "orders",
                    Map.of("number", 8, "tag", "recreated-8"),
                    Map.of("number", 8, "tag", "updated-8", "untouched", "keep-recreated"), null);
            assertThatThrownBy(() -> await(writer, List.of(delete8, reinsert8, sameKeyUpdate8, move7to8)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .hasStackTraceContaining("destination already exists");
            assertThat(stored.get(8)).containsEntry("tag", "updated-8").containsEntry("untouched", "keep-recreated");

            // A batch that inserts 7, updates 7, deletes 8, and moves 7->8 provides the source row and succeeds.
            var insert7 = Envelope.insert(7L, "orders",
                    Map.of("number", 7, "tag", "owner-7", "untouched", "keep-7"), null);
            assertThat(await(writer, List.of(insert7, update7, delete8, move7to8)).acknowledgedRows()).isEqualTo(4L);
            assertThat(stored).doesNotContainKey(7);
            assertThat(stored.get(8)).containsEntry("tag", "moved-7").containsEntry("untouched", "keep-7");
        }
    }

    @Test
    void uniqueMatchKeyMoveUsesTransactionsOrCompensatesFailedDestinationUpsert(@TempDir Path dir) throws Throwable {
        var ref = provisioner(Synthetic.countingSink(dir), "synthetic.CountingSink").resolve("demo");

        // 1. Transactional connector commits DELETE(old) + UPSERT(new) atomically and rolls back on failure.
        var pgConnector = PdkConnector.open("postgres", ref, Map.of());
        var target = new TargetTable("live_orders", List.of(
                new TargetField("number", "int", true),
                new TargetField("tag", "varchar", false),
                new TargetField("untouched", "varchar", false)),
                List.of(), null, List.of("number"), null, true, false);
        var committed = new java.util.LinkedHashMap<Object, Map<String, Object>>();
        committed.put(1, new java.util.LinkedHashMap<>(Map.of("number", 1, "tag", "v1", "untouched", "keep-1")));
        var txActive = new java.util.concurrent.atomic.AtomicBoolean();
        var txLog = new java.util.ArrayList<String>();
        var staged = new java.util.LinkedHashMap<Object, Map<String, Object>>();
        var failRollback = new java.util.concurrent.atomic.AtomicBoolean();
        pgConnector.functions()
                .supportTransactionBeginFunction(ctx -> {
                    txActive.set(true);
                    staged.clear();
                    committed.forEach((k, v) -> staged.put(k, new java.util.LinkedHashMap<>(v)));
                    txLog.add("begin");
                })
                .supportTransactionCommitFunction(ctx -> {
                    committed.clear();
                    staged.forEach((k, v) -> committed.put(k, new java.util.LinkedHashMap<>(v)));
                    txActive.set(false);
                    txLog.add("commit");
                })
                .supportTransactionRollbackFunction(ctx -> {
                    staged.clear();
                    txActive.set(false);
                    txLog.add("rollback");
                    if (failRollback.get()) {
                        throw new RuntimeException("rollback boom");
                    }
                })
                .supportQueryByAdvanceFilter((ctx, filter, table, consumer) -> {
                    var res = new io.tapdata.pdk.apis.entity.FilterResults();
                    Object key = filter.getMatch() == null ? null : filter.getMatch().get("number");
                    var map = txActive.get() ? staged : committed;
                    Map<String, Object> row = map.get(key);
                    res.setResults(row == null ? List.of() : List.of(new java.util.LinkedHashMap<>(row)));
                    consumer.accept(res);
                });
        var failPgUpsert = new java.util.concurrent.atomic.AtomicBoolean();
        var omitPgAck = new java.util.concurrent.atomic.AtomicBoolean();
        try (var writer = new PdkSinkWriter(pgConnector, (ctx, events, table, result) -> {
            var map = txActive.get() ? staged : committed;
            for (var event : events) {
                if (event instanceof io.tapdata.entity.event.dml.TapDeleteRecordEvent del) {
                    map.remove(del.getBefore().get("number"));
                } else if (event instanceof io.tapdata.entity.event.dml.TapUpdateRecordEvent upd) {
                    if (failPgUpsert.get()) {
                        throw new RuntimeException("unique violation 23505");
                    }
                    map.put(upd.getAfter().get("number"), new java.util.LinkedHashMap<>(upd.getAfter()));
                }
            }
            if (!omitPgAck.get()) {
                result.accept(new WriteListResult<>(0L, (long) events.size(), 0L));
            }
        }, WriteMode.UPSERT, DdlPolicy.FAIL, Map.of("orders", target))) {
            // Destination upsert failure rolls back the delete and preserves row 1 with untouched.
            failPgUpsert.set(true);
            var move1to2 = Envelope.update(1L, "orders",
                    Map.of("number", 1, "tag", "v1"), Map.of("number", 2, "tag", "v2"), null);
            assertThatThrownBy(() -> await(writer, List.of(move1to2)))
                    .hasStackTraceContaining("unique violation 23505");
            assertThat(txLog).containsExactly("begin", "rollback");
            assertThat(committed.get(1)).containsEntry("tag", "v1").containsEntry("untouched", "keep-1");
            assertThat(committed).doesNotContainKey(2);

            // Rollback failure is attached as suppressed without hiding the original write failure.
            failRollback.set(true);
            assertThatThrownBy(() -> await(writer, List.of(move1to2)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .satisfies(ex -> assertThat(ex.getCause().getCause().getSuppressed())
                            .extracting(Throwable::getMessage)
                            .contains("rollback boom"));
            failRollback.set(false);
            failPgUpsert.set(false);

            // Unacknowledged move inside a transaction rolls back cleanly.
            omitPgAck.set(true);
            assertThatThrownBy(() -> await(writer, List.of(move1to2)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .hasStackTraceContaining("was not acknowledged");
            assertThat(committed.get(1)).containsEntry("untouched", "keep-1");
            omitPgAck.set(false);

            // Valid transactional move commits atomically and preserves untouched.
            txLog.clear();
            assertThat(await(writer, List.of(move1to2)).acknowledgedRows()).isEqualTo(1L);
            assertThat(txLog).containsExactly("begin", "commit");
            assertThat(committed).doesNotContainKey(1);
            assertThat(committed.get(2)).containsEntry("tag", "v2").containsEntry("untouched", "keep-1");
        }

        // 2. Non-transactional connector compensates when delete ran before destination upsert failed.
        var mongoConnector = PdkConnector.open("mongodb-atlas", ref, Map.of());
        var stored = new java.util.LinkedHashMap<Object, Map<String, Object>>();
        stored.put(1, new java.util.LinkedHashMap<>(Map.of("_id", "orig-1", "number", 1, "tag", "v1", "untouched", "keep-1")));
        mongoConnector.functions().supportQueryByAdvanceFilter((ctx, filter, table, consumer) -> {
            var res = new io.tapdata.pdk.apis.entity.FilterResults();
            Object key = filter.getMatch() == null ? null : filter.getMatch().get("number");
            Map<String, Object> row = stored.get(key);
            res.setResults(row == null ? List.of() : List.of(new java.util.LinkedHashMap<>(row)));
            consumer.accept(res);
        });
        var failMode = new java.util.concurrent.atomic.AtomicReference<>("upsert");
        var restoreCalls = new AtomicInteger();
        try (var writer = new PdkSinkWriter(mongoConnector, (ctx, events, table, result) -> {
            for (var event : events) {
                if (event instanceof TapInsertRecordEvent ins) {
                    restoreCalls.incrementAndGet();
                    if ("restore-error".equals(failMode.get())) {
                        result.accept(new WriteListResult<>(0L, 0L, 0L, Map.of(ins, new RuntimeException("restore failed"))));
                        return;
                    }
                    if ("restore-unacked".equals(failMode.get())) {
                        return;
                    }
                    stored.put(ins.getAfter().get("number"), new java.util.LinkedHashMap<>(ins.getAfter()));
                } else if (event instanceof io.tapdata.entity.event.dml.TapDeleteRecordEvent del) {
                    if ("before-delete".equals(failMode.get())) {
                        throw new RuntimeException("delete rejected");
                    }
                    stored.remove(del.getBefore().get("number"));
                } else if (event instanceof io.tapdata.entity.event.dml.TapUpdateRecordEvent upd) {
                    if ("unacked".equals(failMode.get())) {
                        return;
                    }
                    throw new RuntimeException("duplicate key 11000");
                }
            }
            result.accept(new WriteListResult<>(0L, (long) events.size(), 0L));
        }, WriteMode.UPSERT, DdlPolicy.FAIL, Map.of("orders", target))) {
            var move1to2 = Envelope.update(2L, "orders",
                    Map.of("number", 1, "tag", "v1"), Map.of("number", 2, "tag", "v2"), null);
            assertThatThrownBy(() -> await(writer, List.of(move1to2)))
                    .hasStackTraceContaining("duplicate key 11000");
            assertThat(restoreCalls.get()).isEqualTo(1);
            assertThat(stored.get(1))
                    .containsEntry("_id", "orig-1")
                    .containsEntry("tag", "v1")
                    .containsEntry("untouched", "keep-1");
            assertThat(stored).doesNotContainKey(2);

            // Unacknowledged move where delete already ran also restores the source row.
            failMode.set("unacked");
            assertThatThrownBy(() -> await(writer, List.of(move1to2)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .hasStackTraceContaining("was not acknowledged");
            assertThat(restoreCalls.get()).isEqualTo(2);
            assertThat(stored.get(1)).containsEntry("_id", "orig-1").containsEntry("untouched", "keep-1");

            // Failure before delete skips redundant restoration.
            failMode.set("before-delete");
            assertThatThrownBy(() -> await(writer, List.of(move1to2)))
                    .hasStackTraceContaining("delete rejected");
            assertThat(restoreCalls.get()).isEqualTo(2);

            // Restoration failure is attached as suppressed without masking the primary error.
            failMode.set("restore-error");
            assertThatThrownBy(() -> await(writer, List.of(move1to2)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .satisfies(ex -> assertThat(ex.getCause().getCause().getSuppressed())
                            .extracting(Throwable::getMessage)
                            .contains("restore failed"));

            // Unacknowledged restoration also attaches as suppressed.
            stored.put(1, new java.util.LinkedHashMap<>(Map.of("_id", "orig-1", "number", 1, "tag", "v1", "untouched", "keep-1")));
            failMode.set("restore-unacked");
            assertThatThrownBy(() -> await(writer, List.of(move1to2)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .satisfies(ex -> assertThat(ex.getCause().getCause().getSuppressed())
                            .hasSize(1));
        }
    }

    @Test
    void uniqueMatchKeyMoveAbortsBeforeLookupWhenPriorFlushIsUnacknowledged(@TempDir Path dir) throws Throwable {
        var ref = provisioner(Synthetic.countingSink(dir), "synthetic.CountingSink").resolve("demo");
        var connector = PdkConnector.open("mongodb-atlas", ref, Map.of());
        var target = new TargetTable("live_orders", List.of(
                new TargetField("number", "int", true),
                new TargetField("tag", "varchar", false),
                new TargetField("untouched", "varchar", false)),
                List.of(), null, List.of("number"), null, true, false);
        var stored = new java.util.LinkedHashMap<Object, Map<String, Object>>();
        var queries = new AtomicInteger();
        connector.functions().supportQueryByAdvanceFilter((ctx, filter, table, consumer) -> {
            queries.incrementAndGet();
            var res = new io.tapdata.pdk.apis.entity.FilterResults();
            Object key = filter.getMatch() == null ? null : filter.getMatch().get("number");
            Map<String, Object> row = stored.get(key);
            res.setResults(row == null ? List.of() : List.of(new java.util.LinkedHashMap<>(row)));
            consumer.accept(res);
        });
        var batches = new java.util.ArrayList<List<io.tapdata.entity.event.dml.TapRecordEvent>>();
        var acknowledge = new java.util.concurrent.atomic.AtomicBoolean(false);
        try (var writer = new PdkSinkWriter(connector, (ctx, events, table, result) -> {
            batches.add(List.copyOf(events));
            for (var event : events) {
                if (event instanceof TapInsertRecordEvent ins && ins.getAfter() != null) {
                    stored.put(ins.getAfter().get("number"), new java.util.LinkedHashMap<>(ins.getAfter()));
                } else if (event instanceof io.tapdata.entity.event.dml.TapDeleteRecordEvent del && del.getBefore() != null) {
                    stored.remove(del.getBefore().get("number"));
                } else if (event instanceof io.tapdata.entity.event.dml.TapUpdateRecordEvent upd && upd.getAfter() != null) {
                    stored.computeIfAbsent(upd.getAfter().get("number"), ignored -> new java.util.LinkedHashMap<>())
                            .putAll(upd.getAfter());
                }
            }
            if (acknowledge.get()) {
                result.accept(new WriteListResult<>(0L, (long) events.size(), 0L));
            }
        }, WriteMode.UPSERT, DdlPolicy.FAIL, Map.of("orders", target))) {
            var insert7 = Envelope.insert(1L, "orders",
                    Map.of("number", 7, "tag", "t7", "untouched", "keep-7"), null);
            var move7to8 = Envelope.update(2L, "orders",
                    Map.of("number", 7), Map.of("number", 8, "tag", "t8"), null);
            assertThatThrownBy(() -> await(writer, List.of(insert7, move7to8)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .hasStackTraceContaining("prior batch writes were not acknowledged");
            assertThat(queries.get()).isZero();
            assertThat(batches).hasSize(1);

            // Once the connector acknowledges the flush, lookup runs and sees the earlier insert.
            stored.clear();
            batches.clear();
            acknowledge.set(true);
            assertThat(await(writer, List.of(insert7, move7to8)).acknowledgedRows()).isEqualTo(2L);
            assertThat(queries.get()).isPositive();
            assertThat(stored.get(8)).containsEntry("tag", "t8").containsEntry("untouched", "keep-7");
        }
    }

    @Test
    void uniqueMatchKeyMoveHandlesNonEmptyBatchContractAndFailsClosedWhenLookupConnectorStops(@TempDir Path dir)
            throws Throwable {
        var ref = provisioner(Synthetic.countingSink(dir), "synthetic.CountingSink").resolve("demo");
        var connector = PdkConnector.open("mongodb-atlas", ref, Map.of());
        var target = new TargetTable("live_orders", List.of(
                new TargetField("number", "int", true),
                new TargetField("tag", "varchar", false),
                new TargetField("untouched", "varchar", false)),
                List.of(), null, List.of("number"), null, true, false);
        var stored = new java.util.LinkedHashMap<Object, Map<String, Object>>();
        stored.put(7, new java.util.LinkedHashMap<>(Map.of("number", 7, "tag", "owner-7", "untouched", "keep-7")));
        stored.put(9, new java.util.LinkedHashMap<>(Map.of("number", 9, "tag", "owner-9", "untouched", "keep-9")));
        var stopOnLookup = new java.util.concurrent.atomic.AtomicBoolean();
        // Mirrors real PDK connectors: invoke consumer only when matching rows exist (0 callbacks on empty match).
        connector.functions().supportQueryByAdvanceFilter((ctx, filter, table, consumer) -> {
            if (stopOnLookup.get()) {
                connector.cancelDrive();
                return;
            }
            Object key = filter.getMatch() == null ? null : filter.getMatch().get("number");
            Map<String, Object> row = stored.get(key);
            if (row != null) {
                var res = new io.tapdata.pdk.apis.entity.FilterResults();
                res.setResults(List.of(new java.util.LinkedHashMap<>(row)));
                consumer.accept(res);
            }
        });
        var batches = new java.util.ArrayList<List<io.tapdata.entity.event.dml.TapRecordEvent>>();
        try (var writer = new PdkSinkWriter(connector, (ctx, events, table, result) -> {
            batches.add(List.copyOf(events));
            for (var event : events) {
                if (event instanceof io.tapdata.entity.event.dml.TapDeleteRecordEvent del && del.getBefore() != null) {
                    stored.remove(del.getBefore().get("number"));
                } else if (event instanceof io.tapdata.entity.event.dml.TapUpdateRecordEvent upd && upd.getAfter() != null) {
                    stored.computeIfAbsent(upd.getAfter().get("number"), ignored -> new java.util.LinkedHashMap<>())
                            .putAll(upd.getAfter());
                }
            }
            result.accept(new WriteListResult<>(0L, (long) events.size(), 0L));
        }, WriteMode.UPSERT, DdlPolicy.FAIL, Map.of("orders", target))) {
            // Destination 8 matches 0 rows (0 callbacks), source 7 matches 1 row -> succeeds and preserves untouched.
            var move7to8 = Envelope.update(1L, "orders",
                    Map.of("number", 7, "tag", "owner-7"), Map.of("number", 8, "tag", "moved-7"), null);
            assertThat(await(writer, List.of(move7to8)).acknowledgedRows()).isEqualTo(1L);
            assertThat(stored).doesNotContainKey(7);
            assertThat(stored.get(8)).containsEntry("tag", "moved-7").containsEntry("untouched", "keep-7");

            // Occupied destination 8 invokes consumer with 1 row -> fails closed and preserves both 9 and 8.
            int writesBeforeCollision = batches.size();
            var collide9to8 = Envelope.update(2L, "orders",
                    Map.of("number", 9, "tag", "owner-9"), Map.of("number", 8, "tag", "moved-9"), null);
            assertThatThrownBy(() -> await(writer, List.of(collide9to8)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .hasStackTraceContaining("destination already exists");
            assertThat(batches).hasSize(writesBeforeCollision);
            assertThat(stored.get(8)).containsEntry("tag", "moved-7").containsEntry("untouched", "keep-7");
            assertThat(stored.get(9)).containsEntry("tag", "owner-9").containsEntry("untouched", "keep-9");

            // A stopped connector returning with 0 callbacks fails closed instead of treating the lookup as empty.
            stopOnLookup.set(true);
            var abortedMove = Envelope.update(3L, "orders",
                    Map.of("number", 9, "tag", "owner-9"), Map.of("number", 10, "tag", "moved-9"), null);
            assertThatThrownBy(() -> await(writer, List.of(abortedMove)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .hasStackTraceContaining("did not complete on an active connector");
            assertThat(batches).hasSize(writesBeforeCollision);
            assertThat(stored.get(9)).containsEntry("tag", "owner-9").containsEntry("untouched", "keep-9");
        }
    }

    @Test
    void invalidBatchRejectsBeforeAnyLookupDrivenFlush(@TempDir Path dir) throws Throwable {
        var ref = provisioner(Synthetic.countingSink(dir), "synthetic.CountingSink").resolve("demo");
        var connector = PdkConnector.open("mongodb-atlas", ref, Map.of());
        var target = new TargetTable("live_orders", List.of(
                new TargetField("number", "int", true),
                new TargetField("tag", "varchar", false),
                new TargetField("untouched", "varchar", false)),
                List.of(), null, List.of("number"), null, true, false);
        var stored = new java.util.LinkedHashMap<Object, Map<String, Object>>();
        var queries = new AtomicInteger();
        connector.functions().supportQueryByAdvanceFilter((context, filter, table, consumer) -> {
            queries.incrementAndGet();
            var res = new io.tapdata.pdk.apis.entity.FilterResults();
            Object key = filter.getMatch() == null ? null : filter.getMatch().get("number");
            Map<String, Object> row = stored.get(key);
            res.setResults(row == null ? List.of() : List.of(new java.util.LinkedHashMap<>(row)));
            consumer.accept(res);
        });
        var batches = new java.util.ArrayList<List<io.tapdata.entity.event.dml.TapRecordEvent>>();
        try (var writer = new PdkSinkWriter(connector, (context, events, table, result) -> {
            batches.add(List.copyOf(events));
            for (var event : events) {
                if (event instanceof TapInsertRecordEvent ins && ins.getAfter() != null) {
                    stored.put(ins.getAfter().get("number"), new java.util.LinkedHashMap<>(ins.getAfter()));
                } else if (event instanceof io.tapdata.entity.event.dml.TapDeleteRecordEvent del && del.getBefore() != null) {
                    stored.remove(del.getBefore().get("number"));
                } else if (event instanceof io.tapdata.entity.event.dml.TapUpdateRecordEvent upd && upd.getAfter() != null) {
                    stored.computeIfAbsent(upd.getAfter().get("number"), ignored -> new java.util.LinkedHashMap<>())
                            .putAll(upd.getAfter());
                }
            }
            result.accept(new WriteListResult<>(0L, (long) events.size(), 0L));
        }, WriteMode.UPSERT, DdlPolicy.FAIL, Map.of("orders", target))) {
            var insert9 = Envelope.insert(1L, "orders",
                    Map.of("number", 9, "tag", "t9", "untouched", "keep"), null);
            var move9to10 = Envelope.update(2L, "orders",
                    Map.of("number", 9), Map.of("number", 10, "tag", "t10"), null);
            var badIdUpdate = Envelope.update(3L, "orders",
                    Map.of("_id", "doc-1", "number", 20, "tag", "a", "untouched", "u"),
                    Map.of("_id", "doc-2", "number", 20, "tag", "b", "untouched", "u"), null);
            assertThatThrownBy(() -> await(writer, List.of(insert9, move9to10, badIdUpdate)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .hasStackTraceContaining("cannot change or remove immutable _id");
            assertThat(batches).isEmpty();
            assertThat(queries.get()).isZero();

            // A valid batch still flushes insert9 so the lookup sees and preserves untouched.
            assertThat(await(writer, List.of(insert9, move9to10)).acknowledgedRows()).isEqualTo(2L);
            assertThat(stored.get(10)).containsEntry("tag", "t10").containsEntry("untouched", "keep");
        }
    }

    @Test
    void uniqueKeyMoveRejectsBeforeAnyWriteWhenTailRowFailsVerifyDocumentKeysOrBatchIdentitiesOrTablePrep(
            @TempDir Path dir) throws Throwable {
        var jar = Synthetic.countingSink(dir);
        var ref = provisioner(jar, "synthetic.CountingSink").resolve("demo");
        var ordersTarget = new TargetTable("live_orders", List.of(
                new TargetField("number", "int", true, io.tapstate.core.common.TapstateType.INT64),
                new TargetField("tag", "varchar", false, io.tapstate.core.common.TapstateType.STRING),
                new TargetField("untouched", "varchar", false, io.tapstate.core.common.TapstateType.STRING)),
                List.of(), null, List.of("number"), null, true, false);
        var unwind = new io.tapstate.spi.sink.UnwindIdentity(List.of("_id"), "_unwind_source_id");
        var itemsTarget = new TargetTable("items_expanded", List.of(
                new TargetField("_id", "bigint", true, io.tapstate.core.common.TapstateType.INT64),
                new TargetField("position", "bigint", true, io.tapstate.core.common.TapstateType.INT64),
                new TargetField("label", "varchar", false, io.tapstate.core.common.TapstateType.STRING)),
                List.of(new TargetIndex(List.of("_id", "position"), true)), unwind);
        var tailPrepTarget = new TargetTable("tail_prepared", List.of(
                new TargetField("id", "int", true, io.tapstate.core.common.TapstateType.INT64)));
        var config = new SinkConfig("mongodb-atlas", Map.of(), WriteMode.UPSERT, DdlPolicy.FAIL,
                null, null, io.tapstate.spi.sink.OnFullLoad.APPEND, true);

        // 1. Tail row fails verifyDocumentKeys (MongoIdentityKeys.verifyEncoded) -> ZERO connector writes; row 7 preserved, 8 vacant.
        var stored1 = new java.util.LinkedHashMap<Object, Map<String, Object>>();
        stored1.put(7, new java.util.LinkedHashMap<>(Map.of("number", 7, "tag", "v7", "untouched", "keep")));
        var writes1 = new AtomicInteger();
        var connector1 = PdkConnector.open("mongodb-atlas", ref, Map.of());
        var unwindIdx = new io.tapdata.entity.schema.TapIndex().name("uk_unwind").unique(true)
                .indexField(new io.tapdata.entity.schema.TapIndexField().name("_unwind_source_id").fieldAsc(true))
                .indexField(new io.tapdata.entity.schema.TapIndexField().name("position").fieldAsc(true));
        connector1.functions().supportGetTableNamesFunction((context, batchSize, consumer) ->
                consumer.accept(List.of("live_orders", "items_expanded")));
        connector1.functions().supportQueryIndexes((context, table, out) -> out.accept(List.of(unwindIdx)));
        connector1.functions().supportCreateIndex((context, table, event) -> {});
        connector1.functions().supportExecuteCommandFunction((context, command, out) -> out.accept(
                new io.tapdata.pdk.apis.entity.ExecuteResult().result(List.of(Map.of("rows", List.of())))));
        connector1.functions().supportQueryByAdvanceFilter((context, filter, table, consumer) -> {
            var res = new io.tapdata.pdk.apis.entity.FilterResults();
            Object key = filter.getMatch() == null ? null : filter.getMatch().get("number");
            Map<String, Object> row = stored1.get(key);
            res.setResults(row == null ? List.of() : List.of(new java.util.LinkedHashMap<>(row)));
            consumer.accept(res);
        });
        connector1.functions().supportWriteRecord((context, events, table, result) -> {});
        try (var writer = new PdkSinkWriter(connector1, (context, events, table, result) -> {
            writes1.incrementAndGet();
            result.accept(new WriteListResult<>(0L, (long) events.size(), 0L));
        }, config, Map.of("orders", ordersTarget, "items", itemsTarget), null)) {
            var move7to8 = Envelope.update(1L, "orders",
                    Map.of("number", 7), Map.of("number", 8, "tag", "v8"), null);
            var badEncodedTail = Envelope.insert(2L, "items",
                    Map.of("_id", 10L, "label", "missing-position"), null);
            assertThatThrownBy(() -> await(writer, List.of(move7to8, badEncodedTail)))
                    .isInstanceOf(ExecutionException.class)
                    .cause().isInstanceOfSatisfying(TapstateException.class, failure ->
                            assertThat(failure.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CONFLICT));
        }
        assertThat(writes1.get()).isZero();
        assertThat(stored1).containsKey(7).doesNotContainKey(8);

        // 2. Tail row fails verifyBatchIdentities (PdkMongoIdentityGuard) -> ZERO connector writes; row 7 preserved, 8 vacant.
        var stored2 = new java.util.LinkedHashMap<Object, Map<String, Object>>();
        stored2.put(7, new java.util.LinkedHashMap<>(Map.of("number", 7, "tag", "v7", "untouched", "keep")));
        var writes2 = new AtomicInteger();
        var connector2 = PdkConnector.open("mongodb-atlas", ref, Map.of());
        connector2.functions().supportGetTableNamesFunction((context, batchSize, consumer) ->
                consumer.accept(List.of("live_orders", "items_expanded")));
        connector2.functions().supportQueryIndexes((context, table, out) -> out.accept(List.of(unwindIdx)));
        connector2.functions().supportCreateIndex((context, table, event) -> {});
        connector2.functions().supportExecuteCommandFunction((context, command, out) -> out.accept(
                new io.tapdata.pdk.apis.entity.ExecuteResult().result(List.of(
                        Map.of("rows", List.of(Map.of("safe", false)))))));
        connector2.functions().supportQueryByAdvanceFilter((context, filter, table, consumer) -> {
            var res = new io.tapdata.pdk.apis.entity.FilterResults();
            Object key = filter.getMatch() == null ? null : filter.getMatch().get("number");
            Map<String, Object> row = stored2.get(key);
            res.setResults(row == null ? List.of() : List.of(new java.util.LinkedHashMap<>(row)));
            consumer.accept(res);
        });
        connector2.functions().supportWriteRecord((context, events, table, result) -> {});
        try (var writer = new PdkSinkWriter(connector2, (context, events, table, result) -> {
            writes2.incrementAndGet();
            result.accept(new WriteListResult<>(0L, (long) events.size(), 0L));
        }, config, Map.of("orders", ordersTarget, "items", itemsTarget), null)) {
            var move7to8 = Envelope.update(1L, "orders",
                    Map.of("number", 7), Map.of("number", 8, "tag", "v8"), null);
            var guardedTail = Envelope.insert(2L, "items",
                    Map.of("_id", 10L, "position", 0L, "label", "ok"), null);
            assertThatThrownBy(() -> await(writer, List.of(move7to8, guardedTail)))
                    .isInstanceOf(ExecutionException.class)
                    .cause().isInstanceOfSatisfying(TapstateException.class, failure ->
                            assertThat(failure.code()).isEqualTo(ConnectorError.TARGET_IDENTITY_CONFLICT));
        }
        assertThat(writes2.get()).isZero();
        assertThat(stored2).containsKey(7).doesNotContainKey(8);

        // 3. Tail stream fails prepareTableForWrite (both regular and deferred-decimal targets) -> ZERO writes; row 7 preserved, 8 vacant.
        var stored3 = new java.util.LinkedHashMap<Object, Map<String, Object>>();
        stored3.put(7, new java.util.LinkedHashMap<>(Map.of("number", 7, "tag", "v7", "untouched", "keep")));
        var writes3 = new AtomicInteger();
        var connector3 = PdkConnector.open("mongodb-atlas", ref, Map.of());
        connector3.functions().supportGetTableNamesFunction((context, batchSize, consumer) ->
                consumer.accept(List.of("live_orders")));
        connector3.functions().supportCreateTableV2((context, event) -> {
            if ("tail_prepared".equals(event.getTableId())) {
                throw new IllegalStateException("tail table preparation failed");
            }
            return new io.tapdata.pdk.apis.functions.connector.target.CreateTableOptions().tableExists(false);
        });
        connector3.functions().supportQueryByAdvanceFilter((context, filter, table, consumer) -> {
            var res = new io.tapdata.pdk.apis.entity.FilterResults();
            Object key = filter.getMatch() == null ? null : filter.getMatch().get("number");
            Map<String, Object> row = stored3.get(key);
            res.setResults(row == null ? List.of() : List.of(new java.util.LinkedHashMap<>(row)));
            consumer.accept(res);
        });
        connector3.functions().supportWriteRecord((context, events, table, result) -> {});
        try (var writer = new PdkSinkWriter(connector3, (context, events, table, result) -> {
            writes3.incrementAndGet();
            result.accept(new WriteListResult<>(0L, (long) events.size(), 0L));
        }, config, Map.of("orders", ordersTarget, "tail", tailPrepTarget), null)) {
            var move7to8 = Envelope.update(1L, "orders",
                    Map.of("number", 7), Map.of("number", 8, "tag", "v8"), null);
            var tailRow = Envelope.insert(2L, "tail", Map.of("id", 1), null);
            assertThatThrownBy(() -> await(writer, List.of(move7to8, tailRow)))
                    .isInstanceOf(ExecutionException.class)
                    .cause().isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(ConnectorError.WRITE_FAILED);
                        assertThat(failure).hasRootCauseMessage("tail table preparation failed");
                    });
        }
        assertThat(writes3.get()).isZero();
        assertThat(stored3).containsKey(7).doesNotContainKey(8);

        // 4. Valid mixed batch [insert(7), move(7 -> 8), tailInsert(9)] flushes, moves, and writes cleanly.
        var stored4 = new java.util.LinkedHashMap<Object, Map<String, Object>>();
        var connector4 = PdkConnector.open("mongodb-atlas", ref, Map.of());
        connector4.functions().supportQueryByAdvanceFilter((context, filter, table, consumer) -> {
            var res = new io.tapdata.pdk.apis.entity.FilterResults();
            Object key = filter.getMatch() == null ? null : filter.getMatch().get("number");
            Map<String, Object> row = stored4.get(key);
            res.setResults(row == null ? List.of() : List.of(new java.util.LinkedHashMap<>(row)));
            consumer.accept(res);
        });
        try (var writer = new PdkSinkWriter(connector4, (context, events, table, result) -> {
            for (var event : events) {
                if (event instanceof TapInsertRecordEvent ins && ins.getAfter() != null) {
                    stored4.put(ins.getAfter().get("number"), new java.util.LinkedHashMap<>(ins.getAfter()));
                } else if (event instanceof io.tapdata.entity.event.dml.TapDeleteRecordEvent del && del.getBefore() != null) {
                    stored4.remove(del.getBefore().get("number"));
                } else if (event instanceof io.tapdata.entity.event.dml.TapUpdateRecordEvent upd && upd.getAfter() != null) {
                    stored4.computeIfAbsent(upd.getAfter().get("number"), ignored -> new java.util.LinkedHashMap<>())
                            .putAll(upd.getAfter());
                }
            }
            result.accept(new WriteListResult<>(0L, (long) events.size(), 0L));
        }, WriteMode.UPSERT, DdlPolicy.FAIL, Map.of("orders", ordersTarget))) {
            var insert7 = Envelope.insert(1L, "orders",
                    Map.of("number", 7, "tag", "v7", "untouched", "keep"), null);
            var move7to8 = Envelope.update(2L, "orders",
                    Map.of("number", 7), Map.of("number", 8, "tag", "v8"), null);
            var insert9 = Envelope.insert(3L, "orders",
                    Map.of("number", 9, "tag", "v9", "untouched", "tail"), null);
            var result = await(writer, List.of(insert7, move7to8, insert9));
            assertThat(result.acknowledgedRows()).isEqualTo(3L);
            assertThat(stored4).doesNotContainKey(7).containsKeys(8, 9);
            assertThat(stored4.get(8)).containsEntry("tag", "v8").containsEntry("untouched", "keep");
            assertThat(stored4.get(9)).containsEntry("tag", "v9").containsEntry("untouched", "tail");
        }
    }

    @Test
    void deferredDecimalMatchFieldReceivesKeyPositionAndResolvedTypeInWriteRecord(@TempDir Path dir) throws Throwable {
        var ref = provisioner(Synthetic.countingSink(dir), "synthetic.CountingSink").resolve("demo");
        var connector = PdkConnector.open("mongodb-atlas", ref, Map.of());
        var tapDecimal = new io.tapdata.entity.schema.type.TapNumber().fixed(true).precision(18).scale(4)
                .minValue(new java.math.BigDecimal("-99999999999999.9999"))
                .maxValue(new java.math.BigDecimal("99999999999999.9999"));
        var numberType = PdkTypeMapping.numericType(tapDecimal);
        var target = new TargetTable("orders_dec", List.of(
                new TargetField("id", "bigint", true, io.tapstate.core.common.TapstateType.INT64),
                new TargetField("tenant", "varchar", false, io.tapstate.core.common.TapstateType.STRING),
                TargetField.deferredDecimal("amount", numberType)),
                List.of(), null, List.of("tenant", "amount"), null, false, false);
        var seenTables = new java.util.ArrayList<io.tapdata.entity.schema.TapTable>();
        try (var writer = new PdkSinkWriter(connector, (context, events, table, result) -> {
            seenTables.add(table);
            result.accept(new WriteListResult<>((long) events.size(), 0L, 0L));
        }, WriteMode.UPSERT, DdlPolicy.FAIL, Map.of("orders", target))) {
            var carried = new io.tapstate.core.event.ConvertedValue(
                    new java.math.BigDecimal("42.5000"), "DECIMAL128", "TapNumberValue",
                    PdkJsonProvider.parser().toJson(tapDecimal), null);
            var decimalRow = Envelope.insert(1L, "orders",
                    Map.of("id", 1L, "tenant", "t1", "amount", carried), null);
            assertThat(await(writer, List.of(decimalRow)).acknowledgedRows()).isEqualTo(1L);
            var stringRow = Envelope.insert(2L, "orders",
                    Map.of("id", 2L, "tenant", "t1", "amount", "custom"), null);
            assertThat(await(writer, List.of(stringRow)).acknowledgedRows()).isEqualTo(1L);
        }
        assertThat(seenTables).hasSize(2);
        assertThat(seenTables.get(0).primaryKeys(true)).containsExactly("tenant", "amount");
        assertThat(PdkTypeMapping.numericType(seenTables.get(0).getNameFieldMap().get("amount").getTapType()))
                .isEqualTo(numberType);
        assertThat(seenTables.get(1).primaryKeys(true)).containsExactly("tenant", "amount");
        assertThat(seenTables.get(1).getNameFieldMap().get("amount").getTapType())
                .isNotInstanceOf(io.tapdata.entity.schema.type.TapNumber.class);
    }

    @Test
    void nonUniqueMatchKeyUpdateAlwaysUpsertsByAfterWithoutTouchingOldKey(@TempDir Path dir) throws Exception {
        var ref = provisioner(Synthetic.countingSink(dir), "synthetic.CountingSink").resolve("demo");
        var connector = PdkConnector.open("mongodb-atlas", ref, Map.of());
        var target = new TargetTable("orders_enriched", List.of(
                new TargetField("id", "int", true),
                new TargetField("customer_id", "int", false),
                new TargetField("note", "varchar", false)),
                List.of(), null, List.of("customer_id"), null, false, false);
        var update = Envelope.update(1L, "orders",
                Map.of("id", 1, "customer_id", 10, "note", "old"),
                Map.of("id", 1, "customer_id", 20), null).withRemoved(java.util.Set.of("note", "customer_id"));
        var delete = Envelope.delete(2L, "orders", Map.of("id", 1, "customer_id", 20), null);
        var recorded = new java.util.ArrayList<io.tapdata.entity.event.dml.TapRecordEvent>();
        try (var writer = new PdkSinkWriter(connector, (context, events, table, result) -> {
            recorded.addAll(events);
            result.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>(0L, (long) events.size(), 0L));
        }, WriteMode.UPSERT, DdlPolicy.FAIL, Map.of("orders", target))) {
            var res = await(writer, List.of(update, delete));
            assertThat(res.acknowledgedRows()).isEqualTo(2L);
            assertThat(recorded).hasSize(2);
            assertThat(recorded.get(0)).isInstanceOfSatisfying(
                    io.tapdata.entity.event.dml.TapUpdateRecordEvent.class,
                    upsert -> {
                        assertThat(upsert.getBefore()).isNull();
                        assertThat(upsert.getAfter()).containsEntry("customer_id", 20);
                        assertThat(upsert.getRemovedFields()).containsExactly("note");
                    });
            assertThat(recorded.get(1)).isInstanceOfSatisfying(
                    io.tapdata.entity.event.dml.TapDeleteRecordEvent.class,
                    del -> assertThat(del.getBefore()).containsEntry("customer_id", 20));

            // Non-unique MongoDB updates still reject immutable _id changes or removals before writing.
            int beforeGuardCalls = recorded.size();
            var idChanged = Envelope.update(3L, "orders",
                    Map.of("_id", "doc-1", "id", 1, "customer_id", 20),
                    Map.of("_id", "doc-2", "id", 1, "customer_id", 20), null);
            var idRemoved = Envelope.update(4L, "orders",
                    Map.of("_id", "doc-1", "id", 1, "customer_id", 20),
                    Map.of("_id", "doc-1", "id", 1, "customer_id", 20), null)
                    .withRemoved(java.util.Set.of("_id"));
            for (var invalid : List.of(idChanged, idRemoved)) {
                assertThatThrownBy(() -> await(writer, List.of(invalid)))
                        .hasStackTraceContaining("cannot change or remove immutable _id");
            }
            assertThat(recorded).hasSize(beforeGuardCalls);
        }
    }

    @Test
    void createMatchIndexCreatesExpectedIndexAndSkipsGracefullyWithoutCreateIndexFunction(@TempDir Path dir) throws Throwable {
        var jar = Synthetic.countingSink(dir);
        var ref = provisioner(jar, "synthetic.CountingSink").resolve("demo");
        var nonUniqueIndexed = new TargetTable("orders", List.of(
                new TargetField("id", "int", true),
                new TargetField("customer_id", "int", false)),
                List.of(), null, List.of("customer_id"), null, false, true);
        var createdIndexes = new java.util.ArrayList<io.tapdata.entity.schema.TapIndex>();
        var connector = PdkConnector.open("demo", ref, Map.of());
        connector.functions().supportCreateIndex((context, table, event) -> createdIndexes.addAll(event.getIndexList()));
        try (var writer = new PdkSinkWriter(connector, (context, events, table, result) ->
                result.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>(1L, 0L, 0L)),
                configWithTarget(nonUniqueIndexed), Map.of("orders", nonUniqueIndexed), null)) {
            await(writer, List.of(Envelope.insert(1L, "orders", Map.of("id", 1, "customer_id", 7), null)));
        }
        assertThat(createdIndexes).singleElement().satisfies(idx -> {
            assertThat(idx.getUnique()).isFalse();
            assertThat(idx.getIndexFields()).extracting(io.tapdata.entity.schema.TapIndexField::getName)
                    .containsExactly("customer_id");
        });

        // Connector without CreateIndexFunction skips cleanly without failing start/write.
        var noIndexConnector = PdkConnector.open("demo", ref, Map.of());
        try (var writer = new PdkSinkWriter(noIndexConnector, (context, events, table, result) ->
                result.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>(1L, 0L, 0L)),
                configWithTarget(nonUniqueIndexed), Map.of("orders", nonUniqueIndexed), null)) {
            assertThat(await(writer, List.of(Envelope.insert(1L, "orders", Map.of("id", 1, "customer_id", 7), null)))
                    .acknowledgedRows()).isEqualTo(1L);
        }

        // Empty writeKey with create_match_index logs a diagnostic naming the table and skips creating an index.
        var keyless = new TargetTable("keyless_orders", List.of(new TargetField("note", "varchar", false)),
                List.of(), null, null, null, false, true);
        var keylessIndexes = new java.util.ArrayList<io.tapdata.entity.schema.TapIndex>();
        var keylessConnector = PdkConnector.open("demo", ref, Map.of());
        keylessConnector.functions().supportCreateIndex((context, table, event) -> keylessIndexes.addAll(event.getIndexList()));
        var prepLog = org.mockito.Mockito.mock(org.slf4j.Logger.class);
        org.mockito.Mockito.when(prepLog.isWarnEnabled()).thenReturn(true);
        try (var logs = org.mockito.Mockito.mockStatic(org.slf4j.LoggerFactory.class, org.mockito.Mockito.CALLS_REAL_METHODS)) {
            logs.when(() -> org.slf4j.LoggerFactory.getLogger(PdkTargetPreparation.class)).thenReturn(prepLog);
            var prep = new PdkTargetPreparation("demo", keylessConnector.context(), keylessConnector.functions(),
                    io.tapstate.spi.sink.OnFullLoad.APPEND, true, null, null, false,
                    io.tapstate.core.model.PipelineNode.Purpose.SYNC, () -> {}, null);
            prep.prepareForWrite(keyless, TargetTapTable.build(keyless));
            prep.prepareForWrite(keyless, TargetTapTable.build(keyless));
        } finally {
            keylessConnector.close();
        }
        assertThat(keylessIndexes).isEmpty();
        org.mockito.Mockito.verify(prepLog, org.mockito.Mockito.times(1))
                .warn(org.mockito.ArgumentMatchers.contains("skipping create_match_index"),
                        org.mockito.ArgumentMatchers.eq("keyless_orders"),
                        org.mockito.ArgumentMatchers.eq("demo"));
    }

    @Test
    void automaticUnwindTargetWithNonUniqueMatchFieldsVerifiesUpsertWithoutBeforeImage(@TempDir Path dir) throws Throwable {
        var jar = Synthetic.countingSink(dir);
        var ref = provisioner(jar, "synthetic.CountingSink").resolve("demo");
        var unwind = new io.tapstate.spi.sink.UnwindIdentity(List.of("_id"), "_unwind_source_id");
        var target = new TargetTable("items_expanded", List.of(
                new TargetField("_id", "bigint", true, io.tapstate.core.common.TapstateType.INT64),
                new TargetField("position", "bigint", true, io.tapstate.core.common.TapstateType.INT64),
                new TargetField("tag", "varchar", false, io.tapstate.core.common.TapstateType.STRING)),
                List.of(new TargetIndex(List.of("_id", "position"), true)),
                unwind, List.of("tag"), null, false, false);
        var connector = PdkConnector.open("mongodb-atlas", ref, Map.of());
        var tagIndex = new io.tapdata.entity.schema.TapIndex().name("tag_1").unique(false)
                .indexField(new io.tapdata.entity.schema.TapIndexField().name("tag").fieldAsc(true));
        connector.functions().supportGetTableNamesFunction((context, batchSize, consumer) ->
                consumer.accept(List.of("items_expanded")));
        connector.functions().supportCreateIndex((context, table, event) -> {});
        connector.functions().supportQueryIndexes((context, table, out) -> out.accept(List.of(tagIndex)));
        connector.functions().supportExecuteCommandFunction((context, command, out) -> out.accept(
                new io.tapdata.pdk.apis.entity.ExecuteResult().result(List.of(Map.of("rows", List.of())))));
        connector.functions().supportWriteRecord((context, events, table, result) -> {});
        var config = new SinkConfig("mongodb-atlas", Map.of(), WriteMode.UPSERT, DdlPolicy.FAIL,
                null, null, io.tapstate.spi.sink.OnFullLoad.APPEND, true);
        var recorded = new java.util.ArrayList<io.tapdata.entity.event.dml.TapRecordEvent>();
        var update = Envelope.update(1L, "items",
                Map.of("_id", 10L, "position", 0L, "tag", "old"),
                Map.of("_id", 10L, "position", 0L, "tag", "new"), null);
        try (var writer = new PdkSinkWriter(connector, (context, events, table, result) -> {
            recorded.addAll(events);
            result.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>(0L, (long) events.size(), 0L));
        }, config, Map.of("items", target), null)) {
            assertThat(await(writer, List.of(update)).acknowledgedRows()).isEqualTo(1L);
        }
        assertThat(recorded).singleElement().isInstanceOfSatisfying(
                io.tapdata.entity.event.dml.TapUpdateRecordEvent.class,
                upsert -> {
                    assertThat(upsert.getBefore()).isNull();
                    assertThat(upsert.getAfter())
                            .containsEntry("_unwind_source_id", 10L)
                            .containsEntry("position", 0L)
                            .containsEntry("tag", "new");
                });
    }

    @Test
    void missingUnwindTargetWithNonUniqueMatchFieldsPreparesVerifiesAndWrites(@TempDir Path dir) throws Throwable {
        var jar = Synthetic.countingSink(dir);
        var ref = provisioner(jar, "synthetic.CountingSink").resolve("demo");
        var unwind = new io.tapstate.spi.sink.UnwindIdentity(List.of("_id"), "_unwind_source_id");
        var target = new TargetTable("items_expanded", List.of(
                new TargetField("_id", "bigint", true, io.tapstate.core.common.TapstateType.INT64),
                new TargetField("position", "bigint", true, io.tapstate.core.common.TapstateType.INT64),
                new TargetField("tag", "varchar", false, io.tapstate.core.common.TapstateType.STRING)),
                List.of(new TargetIndex(List.of("_id", "position"), true)),
                unwind, List.of("tag"), null, false, true);
        var connector = PdkConnector.open("mongodb-atlas", ref, Map.of());
        var createdTables = new java.util.LinkedHashSet<String>();
        var createdIndexes = new java.util.ArrayList<io.tapdata.entity.schema.TapIndex>();
        connector.functions().supportGetTableNamesFunction((context, batchSize, consumer) ->
                consumer.accept(List.copyOf(createdTables)));
        connector.functions().supportCreateTableV2((context, event) -> {
            createdTables.add(event.getTableId());
            return new io.tapdata.pdk.apis.functions.connector.target.CreateTableOptions().tableExists(false);
        });
        connector.functions().supportCreateIndex((context, table, event) -> createdIndexes.addAll(event.getIndexList()));
        connector.functions().supportQueryIndexes((context, table, out) -> out.accept(List.copyOf(createdIndexes)));
        connector.functions().supportExecuteCommandFunction((context, command, out) -> out.accept(
                new io.tapdata.pdk.apis.entity.ExecuteResult().result(List.of(Map.of("rows", List.of())))));
        connector.functions().supportWriteRecord((context, events, table, result) -> {});
        var config = new SinkConfig("mongodb-atlas", Map.of(), WriteMode.UPSERT, DdlPolicy.FAIL,
                null, null, io.tapstate.spi.sink.OnFullLoad.APPEND, true);
        var recorded = new java.util.ArrayList<io.tapdata.entity.event.dml.TapRecordEvent>();
        var update = Envelope.update(1L, "items",
                Map.of("_id", 10L, "position", 0L, "tag", "old"),
                Map.of("_id", 10L, "position", 0L, "tag", "new"), null);
        try (var writer = new PdkSinkWriter(connector, (context, events, table, result) -> {
            recorded.addAll(events);
            result.accept(new WriteListResult<>(0L, (long) events.size(), 0L));
        }, config, Map.of("items", target), null)) {
            writer.prepareTargets();
            assertThat(await(writer, List.of(update)).acknowledgedRows()).isEqualTo(1L);
        }
        assertThat(createdTables).containsExactly("items_expanded");
        assertThat(createdIndexes).singleElement().satisfies(idx -> {
            assertThat(idx.getUnique()).isFalse();
            assertThat(idx.getIndexFields()).extracting(io.tapdata.entity.schema.TapIndexField::getName)
                    .containsExactly("tag");
        });
        assertThat(recorded).singleElement().isInstanceOfSatisfying(
                io.tapdata.entity.event.dml.TapUpdateRecordEvent.class,
                upsert -> {
                    assertThat(upsert.getBefore()).isNull();
                    assertThat(upsert.getAfter())
                            .containsEntry("_unwind_source_id", 10L)
                            .containsEntry("position", 0L)
                            .containsEntry("tag", "new");
                });
    }

    @Test
    void nonUniqueMatchKeyCarriesBeforeOnPartialUpdateAndRejectsUnknownOrNullDeleteKeys(@TempDir Path dir) throws Exception {
        var ref = provisioner(Synthetic.countingSink(dir), "synthetic.CountingSink").resolve("demo");
        var connector = PdkConnector.open("mongodb-atlas", ref, Map.of());
        var target = new TargetTable("orders_enriched", List.of(
                new TargetField("o_id", "int", true),
                new TargetField("customer_id", "int", false),
                new TargetField("note", "varchar", false)),
                List.of(), null, List.of("customer_id"), null, false, false);
        var recorded = new java.util.ArrayList<io.tapdata.entity.event.dml.TapRecordEvent>();
        try (var writer = new PdkSinkWriter(connector, (context, events, table, result) -> {
            recorded.addAll(events);
            result.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>(0L, (long) events.size(), 0L));
        }, WriteMode.UPSERT, DdlPolicy.FAIL, Map.of("orders", target))) {
            // INSERT omitting a non-unique match field fails closed without fabricating null or writing.
            var insertNoCustomer = Envelope.insert(1L, "orders", Map.of("o_id", 3), null);
            assertThatThrownBy(() -> await(writer, List.of(insertNoCustomer)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .hasStackTraceContaining("missing non-unique match field customer_id");
            assertThat(recorded).isEmpty();

            // UPDATE omitting a match field that is also absent from before, null before, or explicitly removed fails closed.
            var updateNoBeforeKey = Envelope.update(2L, "orders", Map.of("o_id", 3), Map.of("o_id", 3, "note", "a"), null);
            assertThatThrownBy(() -> await(writer, List.of(updateNoBeforeKey)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .hasStackTraceContaining("missing non-unique match field customer_id");
            var updateNullBefore = Envelope.update(2L, "orders", null, Map.of("o_id", 3, "note", "a"), null);
            assertThatThrownBy(() -> await(writer, List.of(updateNullBefore)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .hasStackTraceContaining("missing non-unique match field customer_id");
            var updateRemovedKey = Envelope.update(2L, "orders",
                    Map.of("o_id", 3, "customer_id", 101), Map.of("o_id", 3, "note", "a"), null)
                    .withRemoved(java.util.Set.of("customer_id"));
            assertThatThrownBy(() -> await(writer, List.of(updateRemovedKey)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .hasStackTraceContaining("missing non-unique match field customer_id");
            assertThat(recorded).isEmpty();

            // Partial UPDATE omitting an unchanged match field carries its real value from before.
            var partialUpdate = Envelope.update(3L, "orders",
                    Map.of("o_id", 3, "customer_id", 101), Map.of("o_id", 3, "note", "patched"), null);
            // Explicit null in after remains allowed on INSERT/UPDATE without fabricating missing fields.
            var explicitNullAfter = new java.util.LinkedHashMap<String, Object>();
            explicitNullAfter.put("o_id", 4);
            explicitNullAfter.put("customer_id", null);
            var insertExplicitNull = Envelope.insert(4L, "orders", explicitNullAfter, null);
            var upserts = await(writer, List.of(partialUpdate, insertExplicitNull));
            assertThat(upserts.acknowledgedRows()).isEqualTo(2L);
            assertThat(upserts.written()).isEqualTo(2L);
            assertThat(recorded).hasSize(2);
            assertThat(recorded.get(0)).isInstanceOfSatisfying(
                    io.tapdata.entity.event.dml.TapUpdateRecordEvent.class,
                    upd -> {
                        assertThat(upd.getBefore()).isNull();
                        assertThat(upd.getAfter())
                                .containsEntry("customer_id", 101)
                                .containsEntry("note", "patched");
                    });
            assertThat(recorded.get(1)).isInstanceOfSatisfying(
                    io.tapdata.entity.event.dml.TapInsertRecordEvent.class,
                    ins -> assertThat(ins.getAfter()).containsEntry("customer_id", null));

            // Deleting without customer_id, with null before, or with explicit null customer_id all fail closed.
            int beforeFailedDeletes = recorded.size();
            var deleteMissingField = Envelope.delete(5L, "orders", Map.of("o_id", 3), null);
            assertThatThrownBy(() -> await(writer, List.of(deleteMissingField)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .hasStackTraceContaining("delete is missing non-unique match field customer_id");
            var deleteNullBefore = Envelope.delete(6L, "orders", null, null);
            assertThatThrownBy(() -> await(writer, List.of(deleteNullBefore)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .hasStackTraceContaining("delete is missing non-unique match field customer_id");
            var explicitNullBefore = new java.util.LinkedHashMap<String, Object>();
            explicitNullBefore.put("o_id", 4);
            explicitNullBefore.put("customer_id", null);
            var deleteExplicitNull = Envelope.delete(7L, "orders", explicitNullBefore, null);
            assertThatThrownBy(() -> await(writer, List.of(deleteExplicitNull)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .hasStackTraceContaining("delete has null non-unique match field customer_id");
            var insertNullAfter = Envelope.insert(8L, "orders", null, null);
            assertThatThrownBy(() -> await(writer, List.of(insertNullAfter)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .hasStackTraceContaining("missing after image for non-unique match field customer_id");
            assertThat(recorded).hasSize(beforeFailedDeletes);

            // A mixed batch containing an invalid null delete fails closed before writing any row.
            var validDelete = Envelope.delete(9L, "orders", Map.of("o_id", 1, "customer_id", 101), null);
            assertThatThrownBy(() -> await(writer, List.of(partialUpdate, deleteExplicitNull, validDelete)))
                    .hasCauseInstanceOf(TapstateException.class)
                    .hasStackTraceContaining("delete has null non-unique match field customer_id");
            assertThat(recorded).hasSize(beforeFailedDeletes);

            // Populated non-null key delete succeeds cleanly.
            var deletes = await(writer, List.of(validDelete));
            assertThat(deletes.acknowledgedRows()).isEqualTo(1L);
            assertThat(deletes.written()).isEqualTo(1L);
            assertThat(recorded).hasSize(3);
            assertThat(recorded.get(2)).isInstanceOfSatisfying(
                    io.tapdata.entity.event.dml.TapDeleteRecordEvent.class,
                    del -> assertThat(del.getBefore()).containsEntry("customer_id", 101));
        }

        // Composite non-unique match_fields carry multiple omitted fields from before on partial UPDATE.
        var compositeTarget = new TargetTable("orders_comp", List.of(
                new TargetField("o_id", "int", true),
                new TargetField("tenant", "varchar", false),
                new TargetField("customer_id", "int", false),
                new TargetField("note", "varchar", false)),
                List.of(), null, List.of("tenant", "customer_id"), null, false, false);
        var compositeRecorded = new java.util.ArrayList<io.tapdata.entity.event.dml.TapRecordEvent>();
        try (var compositeWriter = new PdkSinkWriter(PdkConnector.open("mongodb-atlas", ref, Map.of()),
                (context, events, table, result) -> {
                    compositeRecorded.addAll(events);
                    result.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>(0L, (long) events.size(), 0L));
                }, WriteMode.UPSERT, DdlPolicy.FAIL, Map.of("orders", compositeTarget))) {
            var partialComposite = Envelope.update(10L, "orders",
                    Map.of("o_id", 1, "tenant", "t1", "customer_id", 42),
                    Map.of("o_id", 1, "note", "updated"), null);
            assertThat(await(compositeWriter, List.of(partialComposite)).acknowledgedRows()).isEqualTo(1L);
            assertThat(compositeRecorded).singleElement().isInstanceOfSatisfying(
                    io.tapdata.entity.event.dml.TapUpdateRecordEvent.class,
                    upd -> assertThat(upd.getAfter())
                            .containsEntry("tenant", "t1")
                            .containsEntry("customer_id", 42)
                            .containsEntry("note", "updated"));
        }
    }

    @Test
    void creationAndRepeatedWritesUseTheirOwnKeys(@TempDir Path dir) throws Throwable {
        var jar = Synthetic.countingSink(dir);
        var connector = PdkConnector.open("demo", provisioner(jar, "synthetic.CountingSink").resolve("demo"), Map.of());
        var target = new TargetTable("orders", List.of(new TargetField("native_id", "int", true),
                new TargetField("number", "int", false)), List.of(), null, List.of("number"));
        var ddlKeys = new java.util.ArrayList<List<String>>();
        var writeTables = new java.util.ArrayList<io.tapdata.entity.schema.TapTable>();
        connector.functions().supportCreateTableV2((context, event) -> {
            ddlKeys.add(List.copyOf(event.getTable().primaryKeys()));
            return io.tapdata.pdk.apis.functions.connector.target.CreateTableOptions.create().tableExists(false);
        });
        try (var writer = new PdkSinkWriter(connector, (context, events, table, result) -> {
            writeTables.add(table);
            result.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>(1L, 0L, 0L));
        }, configWithTarget(target), Map.of("input", target), null)) {
            var row = Map.<String, Object>of("native_id", 7, "number", 99);
            await(writer, List.of(Envelope.insert(1L, "input", row, null)));
            await(writer, List.of(Envelope.delete(2L, "input", row, null)));
        }
        assertThat(ddlKeys).containsExactly(List.of("native_id"));
        assertThat(writeTables).hasSize(2);
        assertThat(writeTables.get(0).primaryKeys()).containsExactly("number");
        assertThat(writeTables.get(1)).isSameAs(writeTables.get(0));
    }

    @Test
    void a_renamed_target_is_used_by_both_the_table_model_and_written_record(@TempDir Path dir) throws Throwable {
        Path jar = Synthetic.countingSink(dir);
        PdkConnector connector = PdkConnector.open("demo", provisioner(jar, "synthetic.CountingSink")
                .resolve("demo"), Map.of());
        TargetTable target = new TargetTable("k2", List.of(new TargetField("ID", "int", true)));
        AtomicReference<String> writtenTable = new AtomicReference<>();
        AtomicReference<List<String>> recordTables = new AtomicReference<>();
        try (SinkWriter writer = new PdkSinkWriter(connector, (context, events, table, result) -> {
            writtenTable.set(table.getId());
            recordTables.set(events.stream().map(event -> event.getTableId()).toList());
            result.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>(3L, 0L, 0L));
        }, configWithTarget(target), Map.of("AA_0716", target), null)) {
            assertThat(await(writer, List.of(
                    Envelope.insert(1L, "AA_0716", Map.of("ID", 1), null),
                    Envelope.update(2L, "AA_0716", Map.of("ID", 1), Map.of("ID", 1), null),
                    Envelope.delete(3L, "AA_0716", Map.of("ID", 1), null))).written()).isEqualTo(3);
        }

        assertThat(writtenTable).hasValue("k2");
        assertThat(recordTables).hasValue(List.of("k2", "k2", "k2"));
    }

    @Test
    void writesPreferV2WithTheTargetFieldThenV1ThenTheDefault(@TempDir Path dir) throws Throwable {
        Path jar = Synthetic.countingSink(dir);
        var connector = PdkConnector.open("demo", provisioner(jar, "synthetic.CountingSink").resolve("demo"), Map.of());
        var target = new TargetTable("renamed", List.of(new TargetField("reading", "varchar(30)", false)));
        var loader = connector.underLoader(() -> Thread.currentThread().getContextClassLoader());
        var codecs = connector.codecs();
        codecs.registerFromTapValue(TapStringValue.class, value -> "v1");
        codecs.registerFromTapValueV2(TapStringValue.class, (value, field) -> {
            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(loader);
            assertThat(field).isNotNull();
            assertThat(field.getName()).isEqualTo("reading");
            assertThat(field.getDataType()).isEqualTo("varchar(30)");
            return "v2";
        });
        var written = new java.util.ArrayList<Object>();
        var row = TapEventCodec.decodeChange(TapInsertRecordEvent.create().table("input")
                .after(Map.of("reading", new TapStringValue("portable"))), new TapCodecsRegistry(), Map.of());
        try (SinkWriter writer = new PdkSinkWriter(connector, (context, events, table, result) -> {
            written.add(((TapInsertRecordEvent) events.getFirst()).getAfter().get("reading"));
            result.accept(new io.tapdata.pdk.apis.entity.WriteListResult<>(1L, 0L, 0L));
        }, configWithTarget(target), Map.of("input", target), null)) {
            assertThat(await(writer, List.of(row)).written()).isEqualTo(1);
            codecs.registerFromTapValueV2(TapStringValue.class, (value, field) -> null);
            assertThat(await(writer, List.of(row)).written()).isEqualTo(1);
            codecs.unregisterFromTapValueV2(TapStringValue.class);
            assertThat(await(writer, List.of(row)).written()).isEqualTo(1);
            codecs.unregisterFromTapValue(TapStringValue.class);
            assertThat(await(writer, List.of(row)).written()).isEqualTo(1);
        }
        assertThat(written).containsExactly("v2", "portable", "v1", "portable");
    }

    @Test
    void missingDecimalMetadataIsCodedBeforeAnyWrite(@TempDir Path dir) throws Throwable {
        Path jar = Synthetic.countingSink(dir);
        PdkConnector connector = PdkConnector.open("demo", provisioner(jar, "synthetic.CountingSink").resolve("demo"), Map.of());
        TargetTable table = new TargetTable("t1", List.of(new TargetField("amount", "decimal", false,
                io.tapstate.core.common.TapstateType.DECIMAL)));
        AtomicInteger writes = new AtomicInteger();
        try (SinkWriter writer = new PdkSinkWriter(connector,
                (context, events, target, result) -> writes.incrementAndGet(), configWithTarget(table), Map.of("t1", table), null)) {
            assertThatThrownBy(() -> await(writer, List.of(Envelope.insert(1L, "t1", Map.of("amount", 1), null))))
                    .isInstanceOf(ExecutionException.class)
                    .cause().isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(ConnectorError.WRITE_FAILED);
                        assertThat(failure.getMessage()).contains("amount", "t1", "rediscover");
                    });
            assertThat(writes).hasValue(0);
        }
    }

    @Test
    void preparationFailuresAreCodedAndNoWriteIsAttempted(@TempDir Path dir) throws Throwable {
        Path jar = Synthetic.countingSink(dir);
        for (io.tapstate.spi.sink.OnFullLoad policy : List.of(
                io.tapstate.spi.sink.OnFullLoad.CLEAR, io.tapstate.spi.sink.OnFullLoad.FAIL)) {
            PdkConnector connector = PdkConnector.open("demo", provisioner(jar, "synthetic.CountingSink")
                    .resolve("demo"), Map.of());
            connector.functions().supportCreateTableV2((context, event) ->
                    io.tapdata.pdk.apis.functions.connector.target.CreateTableOptions.create().tableExists(true));
            connector.functions().supportClearTable((context, event) -> {
                throw new IllegalStateException("cannot clear target " + event.getTableId());
            });
            connector.functions().supportCountByPartitionFilterFunction((context, table, filter) -> 1L);
            AtomicInteger writes = new AtomicInteger();
            SinkConfig config = new SinkConfig("demo", Map.of(), WriteMode.UPSERT, DdlPolicy.FAIL,
                    target(), null, policy, true);
            try (SinkWriter writer = new PdkSinkWriter(connector,
                    (context, events, table, result) -> writes.incrementAndGet(), config,
                    Map.of("t1", target()), null)) {
                assertThatThrownBy(() -> await(writer, List.of(Envelope.insert(1L, "t1", Map.of("id", 1), null))))
                        .isInstanceOf(ExecutionException.class)
                        .cause().isInstanceOfSatisfying(TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(ConnectorError.WRITE_FAILED);
                            assertThat(failure.getMessage()).contains("t1");
                        });
                assertThat(writes).hasValue(0);
            }
        }
    }

    private static ConnectorProvisioner provisioner(Path jar, String className) {
        ConnectorRef ref = new ConnectorRef(List.of(jar), className, "2.0.8", null);
        return connectorId -> ref;
    }

    private static SinkConfig config(WriteMode mode, DdlPolicy ddl) {
        return new SinkConfig("demo", Map.of(), mode, ddl);
    }

    private static SinkConfig configWithTarget(TargetTable target) {
        return new SinkConfig("demo", Map.of(), WriteMode.UPSERT, DdlPolicy.FAIL, target);
    }

    private static TargetTable target() {
        return new TargetTable("t1",
                List.of(new TargetField("id", "int", true), new TargetField("v", "int", false)));
    }

    /** A writer assembled the way the port assembles one, with an index function of the test's own. */
    private static PdkSinkWriter writerWith(Path jar, Map<String, TargetTable> targets,
            io.tapdata.pdk.apis.functions.connector.target.CreateIndexFunction createIndex) throws Throwable {
        PdkConnector connector = PdkConnector.open("demo", provisioner(jar, "synthetic.CountingSink").resolve("demo"), Map.of());
        var write = connector.functions().getWriteRecordFunction();
        connector.underLoader(() -> {
            connector.connector().init(connector.context());
            return null;
        });
        return new PdkSinkWriter(connector, write, WriteMode.UPSERT, DdlPolicy.FAIL, targets, createIndex);
    }

    private static TargetTable indexed(String collection) {
        return new TargetTable(collection,
                List.of(new TargetField("id", "int", true)),
                List.of(new TargetIndex(List.of("id"), true)));
    }

    /**
     * The create-index request goes out once per table, not once per stream. A view maps many streams
     * onto one collection - the writer's target map then holds several entries all naming it - and a
     * memo keyed by the delivering stream would send the same request once per stream, never deduping
     * across them.
     */
    @Test
    void theIndexRequestIsIssuedOncePerTableNotOncePerStream(@TempDir Path dir) throws Throwable {
        Path jar = Synthetic.countingSink(dir);
        AtomicInteger requests = new AtomicInteger();
        Map<String, TargetTable> streams =
                Map.of("orders", indexed("order_state"), "order_doc", indexed("order_state"));
        try (SinkWriter writer = writerWith(jar, streams, (context, table, event) -> requests.incrementAndGet())) {
            await(writer, List.of(Envelope.insert(1L, "orders", Map.of("id", 1), null)));
            await(writer, List.of(Envelope.insert(2L, "order_doc", Map.of("id", 2), null)));
        }
        assertThat(requests.get())
                .as("create-index requests for two streams sharing one collection")
                .isEqualTo(1);
    }

    /**
     * A failed index creation is retried on the next batch rather than remembered as done. Memoized
     * before the call, the first failure would be recorded as success and the collection would live on
     * without the indexes it declared - silently, since the write itself proceeds fine afterwards.
     */
    @Test
    void aFailedIndexCreationIsRetriedOnTheNextBatch(@TempDir Path dir) throws Throwable {
        Path jar = Synthetic.countingSink(dir);
        AtomicInteger requests = new AtomicInteger();
        io.tapdata.pdk.apis.functions.connector.target.CreateIndexFunction failsOnce =
                (context, table, event) -> {
                    if (requests.incrementAndGet() == 1) {
                        throw new IllegalStateException("the store was not ready");
                    }
                };
        try (SinkWriter writer = writerWith(jar, Map.of("orders", indexed("order_state")), failsOnce)) {
            assertThatThrownBy(() -> await(writer, List.of(Envelope.insert(1L, "orders", Map.of("id", 1), null))))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(TapstateException.class);
            assertThat(await(writer, List.of(Envelope.insert(2L, "orders", Map.of("id", 2), null))).written())
                    .isEqualTo(1);
        }
        assertThat(requests.get())
                .as("the second batch retried the creation instead of trusting the failed first")
                .isEqualTo(2);
    }

    private static WriteResult await(SinkWriter writer, List<Envelope> records) throws Exception {
        return writer.write(records).toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    private static Envelope insert(int id) {
        return Envelope.insert(1L, "t1", Map.of("id", id), null);
    }

    @Test
    void writeDeliversRowsAndReportsTheAcceptedCount(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.countingSink(dir);
        PdkSinkPort port = new PdkSinkPort(provisioner(jar, "synthetic.CountingSink"));
        try (SinkWriter writer = port.open(config(WriteMode.UPSERT, DdlPolicy.APPLY))) {
            assertThat(await(writer, List.of(insert(1), insert(2))).written()).isEqualTo(2);
        }
    }

    @Test
    void aRejectedRowPreventsTheBatchFromAcknowledgingItsSourcePosition(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.partiallyRejectedSink(dir);
        var port = new PdkSinkPort(provisioner(jar, "synthetic.PartiallyRejected"));
        try (SinkWriter writer = port.open(config(WriteMode.UPSERT, DdlPolicy.IGNORE))) {
            assertThatThrownBy(() -> await(writer, List.of(insert(1), insert(2))))
                    .isInstanceOf(ExecutionException.class)
                    .cause().isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(ConnectorError.WRITE_FAILED);
                        assertThat(failure).hasRootCauseMessage("target rejected the row");
                    });
        }
    }

    @Test
    void writeAccumulatesCountsAcrossMultipleConnectorFlushes(@TempDir Path dir) throws Exception {
        // A connector may report a batch in several flushes, one consumer callback each; the writer must
        // sum the accepted counts, not report only the last flush's.
        Path jar = Synthetic.multiFlushSink(dir);
        PdkSinkPort port = new PdkSinkPort(provisioner(jar, "synthetic.MultiFlush"));
        try (SinkWriter writer = port.open(config(WriteMode.UPSERT, DdlPolicy.APPLY))) {
            assertThat(await(writer, List.of(insert(1), insert(2)))).isEqualTo(new WriteResult(2, 2));
        }
    }

    @Test
    void pdkReceiptsDistinguishAcknowledgedEventsFromChangeCounts(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.countingSink(dir);
        PdkConnector connector = PdkConnector.open("demo", provisioner(jar, "synthetic.CountingSink")
                .resolve("demo"), Map.of());
        AtomicInteger calls = new AtomicInteger();
        try (SinkWriter writer = new PdkSinkWriter(connector, (context, events, table, result) -> {
            assertThat(events).hasSize(2);
            switch (calls.getAndIncrement()) {
                case 0 -> result.accept(new WriteListResult<>(0L, 0L, 0L));
                case 1 -> result.accept(new WriteListResult<TapRecordEvent>(0L, 2L, 0L)
                        .addError(events.getLast(), new IllegalStateException("row rejected")));
                default -> { }
            }
        }, WriteMode.UPSERT, DdlPolicy.IGNORE, Map.of())) {
            var batch = List.of(
                    Envelope.update(1L, "t1", Map.of("id", 1), Map.of("id", 1), null),
                    Envelope.delete(2L, "t1", Map.of("id", 2), null),
                    Envelope.ddl(3L, "t1", Map.of()));
            assertThat(await(writer, batch)).isEqualTo(new WriteResult(0, 2));
            assertThatThrownBy(() -> await(writer, batch)).isInstanceOf(ExecutionException.class)
                    .hasRootCauseMessage("row rejected");
            assertThat(await(writer, batch)).isEqualTo(new WriteResult(0, 0));
        }
    }

    @Test
    void aConnectorThatThrowsWhileWritingIsACodedWriteFailure(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.throwingWriteSink(dir);
        PdkSinkPort port = new PdkSinkPort(provisioner(jar, "synthetic.ThrowingWrite"));
        try (SinkWriter writer = port.open(config(WriteMode.UPSERT, DdlPolicy.APPLY))) {
            assertThatThrownBy(() -> await(writer, List.of(insert(1))))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(TapstateException.class)
                    .satisfies(e -> assertThat(((TapstateException) e.getCause()).code())
                            .isEqualTo(ConnectorError.WRITE_FAILED));
        }
    }

    @Test
    void appendModeReforgesUpdatesAndDeletesToInserts(@TempDir Path dir) throws Exception {
        // The inserts-only sink rejects any non-insert event; that the append-mode write succeeds proves
        // the update and delete were reforged into inserts before reaching the connector.
        Path jar = Synthetic.insertsOnlySink(dir);
        PdkSinkPort port = new PdkSinkPort(provisioner(jar, "synthetic.InsertsOnly"));
        Envelope update = Envelope.update(1L, "t1", Map.of("id", 1), Map.of("id", 1, "v", 2), null);
        Envelope delete = Envelope.delete(1L, "t1", Map.of("id", 1), null);
        try (SinkWriter writer = port.open(config(WriteMode.APPEND, DdlPolicy.IGNORE))) {
            assertThat(await(writer, List.of(update, delete)).written()).isEqualTo(2);
        }
    }

    @Test
    void appendModeRejectsAMultiTableBatchBeforeAnyConnectorWrite(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.throwingWriteSink(dir);
        PdkSinkPort port = new PdkSinkPort(provisioner(jar, "synthetic.ThrowingWrite"));
        try (SinkWriter writer = port.open(config(WriteMode.APPEND, DdlPolicy.IGNORE),
                Map.of("t1", target(), "t2", new TargetTable("t2", List.of())))) {
            assertThatThrownBy(() -> await(writer, List.of(
                    Envelope.insert(1L, "t1", Map.of("id", 1), null),
                    Envelope.insert(2L, "t2", Map.of("id", 2), null))))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(TapstateException.class)
                    .satisfies(e -> {
                        TapstateException failure = (TapstateException) e.getCause();
                        assertThat(failure.code()).isEqualTo(ConnectorError.WRITE_FAILED);
                        assertThat(failure).hasMessageContaining("before any connector write");
                    });
        }
    }

    /**
     * When a store refuses a name, the only thing that knows which name it was is the store's own
     * message. Tapstate cannot reconstruct it - a batch names a table, but the rule that rejected it
     * belongs to the target - so carrying that message through verbatim is the whole of what makes
     * the failure diagnosable. A detail that summarised or replaced it would leave the user with
     * "the write failed" and no way to find out which identifier caused it.
     */
    @Test
    void aRefusedIdentifierSurvivesIntoTheFailureDetail(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.identifierRejectingSink(dir);
        PdkSinkPort port = new PdkSinkPort(provisioner(jar, "synthetic.IdentifierRejecting"));
        try (SinkWriter writer = port.open(config(WriteMode.UPSERT, DdlPolicy.IGNORE),
                Map.of("t1", target()))) {
            assertThatThrownBy(() -> await(writer, List.of(Envelope.insert(1L, "t1", Map.of("id", 1), null))))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(TapstateException.class)
                    .satisfies(e -> {
                        TapstateException failure = (TapstateException) e.getCause();
                        assertThat(failure.code()).isEqualTo(ConnectorError.WRITE_FAILED);
                        assertThat(failure.args()).extracting("detail").asString()
                                .contains("ord$ers");
                    });
        }
    }

    @Test
    void upsertModePassesRowEventsThroughUnchanged(@TempDir Path dir) throws Exception {
        // In upsert mode an update stays an update; the inserts-only sink rejects it, proving no reforge.
        Path jar = Synthetic.insertsOnlySink(dir);
        PdkSinkPort port = new PdkSinkPort(provisioner(jar, "synthetic.InsertsOnly"));
        Envelope update = Envelope.update(1L, "t1", Map.of("id", 1), Map.of("id", 1, "v", 2), null);
        try (SinkWriter writer = port.open(config(WriteMode.UPSERT, DdlPolicy.IGNORE))) {
            assertThatThrownBy(() -> await(writer, List.of(update)))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(TapstateException.class)
                    .satisfies(e -> assertThat(((TapstateException) e.getCause()).code())
                            .isEqualTo(ConnectorError.WRITE_FAILED));
        }
    }

    @Test
    void aSchemaChangeUnderFailPolicyIsACodedWriteFailure(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.countingSink(dir);
        PdkSinkPort port = new PdkSinkPort(provisioner(jar, "synthetic.CountingSink"));
        try (SinkWriter writer = port.open(config(WriteMode.UPSERT, DdlPolicy.FAIL))) {
            assertThatThrownBy(() -> await(writer, List.of(Envelope.ddl(1L, "t1", Map.of()))))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(TapstateException.class)
                    .satisfies(e -> assertThat(((TapstateException) e.getCause()).code())
                            .isEqualTo(ConnectorError.WRITE_FAILED));
        }
    }

    @Test
    void aSchemaChangeUnderIgnorePolicyIsSkippedAndRowsStillWrite(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.countingSink(dir);
        PdkSinkPort port = new PdkSinkPort(provisioner(jar, "synthetic.CountingSink"));
        try (SinkWriter writer = port.open(config(WriteMode.UPSERT, DdlPolicy.IGNORE))) {
            // The batch carries one row and one schema change; only the row reaches the connector.
            assertThat(await(writer, List.of(insert(1), Envelope.ddl(1L, "t1", Map.of()))).written()).isEqualTo(1);
        }
    }

    @Test
    void theResolvedTargetPrimaryKeyReachesTheConnector(@TempDir Path dir) throws Exception {
        // The sink reports the primary-key count of the table it is handed; one key column proves the
        // resolved target model's key reached the connector rather than a bare, keyless table.
        Path jar = Synthetic.keyCountingSink(dir);
        PdkSinkPort port = new PdkSinkPort(provisioner(jar, "synthetic.KeyCounting"));
        try (SinkWriter writer = port.open(configWithTarget(target()))) {
            assertThat(await(writer, List.of(insert(1))).written()).isEqualTo(1);
        }
    }

    @Test
    void theResolvedTargetColumnsReachTheConnector(@TempDir Path dir) throws Exception {
        // The sink reports the column count of the table it is handed; both columns prove the resolved
        // target schema reached the connector.
        Path jar = Synthetic.fieldCountingSink(dir);
        PdkSinkPort port = new PdkSinkPort(provisioner(jar, "synthetic.FieldCounting"));
        try (SinkWriter writer = port.open(configWithTarget(target()))) {
            assertThat(await(writer, List.of(insert(1))).written()).isEqualTo(2);
        }
    }

    @Test
    void oneConnectorSessionRoutesEachSourceTableBatchToItsOwnTargetModel(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.keyCountingSink(dir);
        PdkSinkPort port = new PdkSinkPort(provisioner(jar, "synthetic.KeyCounting"));
        TargetTable second = new TargetTable("t2", List.of(
                new TargetField("tenant", "int", true), new TargetField("id", "int", true)));
        try (SinkWriter writer = port.open(config(WriteMode.UPSERT, DdlPolicy.FAIL),
                Map.of("t1", target(), "t2", second))) {
            assertThat(await(writer, List.of(
                    Envelope.insert(1L, "t1", Map.of("id", 1), null),
                    Envelope.insert(2L, "t2", Map.of("tenant", 7, "id", 2), null))).written())
                    .isEqualTo(3);
        }
    }

    @Test
    void withoutAResolvedTargetTheConnectorGetsABareTableWithNoColumns(@TempDir Path dir) throws Exception {
        // No resolved target model: the connector is handed a bare table id with no columns, as before.
        Path jar = Synthetic.fieldCountingSink(dir);
        PdkSinkPort port = new PdkSinkPort(provisioner(jar, "synthetic.FieldCounting"));
        try (SinkWriter writer = port.open(config(WriteMode.UPSERT, DdlPolicy.FAIL))) {
            var receipt = await(writer, List.of(insert(1)));
            assertThat(receipt.written()).isZero();
            assertThat(receipt.acknowledgedRows()).isEqualTo(1);
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true"})
    void selectedDocumentIdentityUsesOneModelWithinAnUpdate(boolean unique, boolean deferred, @TempDir Path dir) throws Exception {
        var ref = provisioner(Synthetic.countingSink(dir), "synthetic.CountingSink").resolve("demo");
        var decimal = new TapNumber().fixed(true).precision(18).scale(4)
                .minValue(new BigDecimal("-99999999999999.9999"))
                .maxValue(new BigDecimal("99999999999999.9999"));
        var target = new TargetTable("orders", List.of(new TargetField("number", "int", true),
                deferred ? TargetField.deferredDecimal("_id", PdkTypeMapping.numericType(decimal))
                        : new TargetField("_id", "varchar", false)), List.of(), null, List.of("number"), null, unique, false);
        var run = new PdkSinkPreparations.RunModels();
        var config = new SinkConfig("mongodb-atlas", Map.of(), WriteMode.UPSERT, DdlPolicy.FAIL, target,
                new PipelineNode("pipeline", "sink"));
        var store = Mockito.mock(SinkPreparationStore.class);
        var ready = Mockito.mock(SinkPreparationStore.Snapshot.class);
        Mockito.when(ready.phase()).thenReturn(SinkPreparationStore.Phase.READY);
        var resultState = Mockito.mock(SinkPreparationStore.Result.class);
        Mockito.when(ready.result()).thenReturn(resultState);
        Mockito.when(store.load(Mockito.any())).thenReturn(ready);
        var receipts = new PdkSinkPreparations(store,
                new io.tapstate.spi.store.PipelineIntentScope("cluster", 1, "cache", "pipeline", 7),
                config.node(), PipelineNode.Purpose.SYNC,
                config.onFullLoad(), config.fullLoad(), new PdkSinkPreparations.OpeningFacts(run));
        var connection = PdkConnector.open("mongodb-atlas", ref, Map.of());
        connection.functions().supportQueryByAdvanceFilter((context, filter, table, consumer) -> {
            var empty = new FilterResults();
            empty.setResults(List.of());
            consumer.accept(empty);
        });
        var fields = new ArrayList<TapField>();
        connection.codecs().registerFromTapValueV2(TapRawValue.class, (raw, field) -> {
            fields.add(field);
            if (fields.size() == 1) run.cache.invalidate();
            return field == fields.getFirst() ? "initial" : "changed";
        });
        connection.codecs().registerFromTapValueV2(TapNumberValue.class, (raw, field) -> {
            fields.add(field);
            return field != null && field.getTapType() instanceof TapNumber
                    ? "initial" : "changed";
        });
        var rows = new ArrayList<Object>();
        try (run; var writer = new PdkSinkWriter(connection, (context, events, table, result) -> {
            for (var event : events) {
                if (event instanceof TapUpdateRecordEvent update)
                    rows.add(update.getAfter().get("_id"));
                else rows.add(((TapDeleteRecordEvent) event).getBefore().get("_id"));
            }
            result.accept(new WriteListResult<>(0L, (long) events.size(), 0L));
        }, config, Map.of("orders", target), null, true, null,
                PipelineNode.Purpose.SYNC, receipts)) {
            var id = deferred ? TapNumberValue.ofNumber(new BigDecimal("25.0000"))
                    : new TapRawValue(25);
            if (id instanceof TapNumberValue number) number.setTapType(decimal);
            var input = TapUpdateRecordEvent.create().table("orders")
                    .before(Map.of("number", unique ? 1L : 2L, "_id", id)).after(Map.of("number", 2L, "_id", id));
            var change = TapEventCodec.decodeChange(input, new TapCodecsRegistry(), Map.of());
            await(writer, List.of(change));
            assertThat(rows).containsExactlyElementsOf(unique ? List.of("initial", "initial") : List.of("initial"));
            assertThat(fields).hasSize(unique ? 4 : 2).doesNotContainNull();
            if (!deferred) assertThat(fields).allSatisfy(field -> assertThat(field).isSameAs(fields.getFirst()));
        }
    }
}
