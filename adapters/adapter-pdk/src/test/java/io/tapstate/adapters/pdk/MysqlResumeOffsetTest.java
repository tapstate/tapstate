package io.tapstate.adapters.pdk;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.entity.utils.JsonParser;
import io.tapdata.entity.utils.cache.KVMap;
import io.tapstate.core.common.RetryPolicy;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.FailureFact;
import io.tapstate.core.event.Envelope;
import io.tapstate.spi.capture.CaptureConfig;
import io.tapstate.spi.capture.CaptureStartedListener;
import io.tapstate.spi.capture.CaptureStart;
import io.tapstate.spi.capture.SourcePosition;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The offset belongs to the source log; its lookup namespace belongs to the reader opening it. */
class MysqlResumeOffsetTest {
    private static final String TYPE = "io.tapdata.connector.mysql.entity.MysqlStreamOffset";
    private static final ObjectMapper JSON = new ObjectMapper();
    private static ConnectorClassLoader loader;
    private static Class<?> offsetType;
    private static Path offsetJar;
    private static final JsonParser PARSER = (JsonParser) Proxy.newProxyInstance(
            JsonParser.class.getClassLoader(), new Class<?>[] {JsonParser.class}, (proxy, method, args) -> {
                return switch (method.getName()) {
                    case "toJson" -> JSON.writeValueAsString(args[0]);
                    case "fromJson" -> JSON.readValue((String) args[0], (Class<?>) args[1]);
                    case "fromJsonObject" -> {
                        DataMap data = new DataMap();
                        data.putAll(JSON.readValue((String) args[0], Map.class));
                        yield data;
                    }
                    default -> throw new UnsupportedOperationException(method.getName());
                };
            });

    @BeforeAll
    static void isolatedOffsetClass(@TempDir Path dir) throws Exception {
        offsetJar = SyntheticJar.compileToJar(dir, TYPE, """
                package io.tapdata.connector.mysql.entity;
                public class MysqlStreamOffset implements java.io.Serializable {
                    public String name;
                    public java.util.Map<String, String> offset;
                }
                """);
        loader = ConnectorClassLoader.open(List.of(offsetJar));
        offsetType = loader.load(TYPE);
    }

    @AfterAll
    static void closeLoader() throws Exception {
        if (loader != null) {
            loader.close();
        }
    }

    @Test
    void anotherReadersPositionKeepsEveryCoordinateAndUsesThisReadersNamespace() throws Exception {
        String coordinate = "{\"file\":\"binlog.000007\",\"pos\":9007199254740993,"
                + "\"row\":3,\"event\":2,\"server_id\":19,\"gtids\":\"recorded:1-99\",\"extra\":null}";
        String partition = "{\"server\":\"recorded\",\"scope\":\"keep-me\"}";
        Object original = offset("recorded", Map.of(partition, coordinate));
        String before = JSON.writeValueAsString(original);
        InMemoryStateMap state = new InMemoryStateMap();
        state.put("SERVER_NAME", "this-reader");

        Object rebound = adapt(original, state);

        assertThat(rebound.getClass()).isSameAs(offsetType);
        Map<?, ?> document = document(rebound);
        assertThat(document.get("name")).isEqualTo("this-reader");
        Map<?, ?> positions = (Map<?, ?>) document.get("offset");
        assertThat(positions).hasSize(1);
        assertThat(positions.values().stream().toList()).isEqualTo(List.of(coordinate));
        assertThat(JSON.readValue((String) positions.keySet().iterator().next(), Map.class))
                .containsExactlyInAnyOrderEntriesOf(Map.of("server", "this-reader", "scope", "keep-me"));
        assertThat(JSON.writeValueAsString(original)).isEqualTo(before);
        assertThat(state.get("SERVER_NAME")).isEqualTo("this-reader");
    }

    @Test
    void aMatchingReaderKeepsTheOriginalOffset() throws Exception {
        InMemoryStateMap state = new InMemoryStateMap();
        state.put("SERVER_NAME", "recorded");
        Object offset = offset("recorded", Map.of("{\"server\":\"recorded\"}", "opaque-coordinate"));
        assertThat(adapt(offset, state)).isSameAs(offset);
    }

    @Test
    void aNewNodeGetsItsOwnStableIdentityInsteadOfBorrowingTheOtherNodes() throws Exception {
        Object offset = offset("recorded", Map.of("{\"server\":\"recorded\"}", "coordinate"));
        InMemoryStateMap first = new InMemoryStateMap();
        InMemoryStateMap second = new InMemoryStateMap();

        Object initial = adapt(offset, first);
        Object again = adapt(offset, first);
        Object other = adapt(offset, second);

        assertThat(first.get("SERVER_NAME")).isInstanceOf(String.class).isNotEqualTo("recorded");
        assertThat(document(initial).get("name")).isEqualTo(first.get("SERVER_NAME"));
        assertThat(document(again).get("name")).isEqualTo(first.get("SERVER_NAME"));
        assertThat(document(other).get("name")).isNotEqualTo(first.get("SERVER_NAME"));
    }

    @Test
    void aCapabilityProbeCanRebindAnExistingReaderWithoutAllocatingOne() throws Exception {
        Object offset = offset("recorded", Map.of("{\"server\":\"recorded\"}", "coordinate"));
        var state = new InMemoryStateMap();
        var notes = new PdkCdcCapabilityProbe.ReadOnlyNotes(state);

        assertThat(MysqlResumeOffset.forReader("mysql", offset, notes, () -> PARSER, false)).isNull();
        assertThat(state.get("SERVER_NAME")).isNull();
        state.put("SERVER_NAME", "existing-reader");
        var prepared = MysqlResumeOffset.forReader("mysql", offset, notes, () -> PARSER, false);
        assertThat(document(prepared)).isEqualTo(document(adapt(offset, state)));
    }

    @Test
    void anOffsetWhosePartitionDisagreesWithItsNameIsRefusedInsteadOfGuessed() throws Exception {
        Object offset = offset("recorded", Map.of("{\"server\":\"someone-else\"}", "coordinate"));
        InMemoryStateMap state = new InMemoryStateMap();
        state.put("SERVER_NAME", "this-reader");
        assertThatThrownBy(() -> adapt(offset, state))
                .isInstanceOf(TapstateException.class)
                .extracting(failure -> ((TapstateException) failure).code())
                .isEqualTo(ConnectorError.POSITION_UNREADABLE);
    }

    @Test
    void multiplePartitionsCannotBeCollapsedOntoOneReader() throws Exception {
        Object offset = offset("recorded", Map.of(
                "{\"server\":\"recorded\"}", "first",
                "{ \"server\" : \"recorded\" }", "second"));
        InMemoryStateMap state = new InMemoryStateMap();
        state.put("SERVER_NAME", "this-reader");
        assertThatThrownBy(() -> adapt(offset, state)).isInstanceOf(TapstateException.class);
    }

    @Test
    void malformedOffsetsDoNotCreateAReaderIdentity() {
        for (Object offset : List.of(
                offset("", Map.of("{\"server\":\"recorded\"}", "coordinate")),
                offset("recorded", Map.of()),
                offset("recorded", Map.of("not-json", "coordinate")))) {
            InMemoryStateMap state = new InMemoryStateMap();
            assertThatThrownBy(() -> adapt(offset, state)).isInstanceOf(TapstateException.class);
            assertThat(state.get("SERVER_NAME")).isNull();
        }
    }

    @Test
    void anInvalidStoredIdentityIsNotOverwritten() {
        Object offset = offset("recorded", Map.of("{\"server\":\"recorded\"}", "coordinate"));
        for (Object invalid : List.of("", 12L)) {
            InMemoryStateMap state = new InMemoryStateMap();
            state.put("SERVER_NAME", invalid);
            assertThatThrownBy(() -> adapt(offset, state)).isInstanceOf(TapstateException.class)
                    .extracting(failure -> ((TapstateException) failure).code())
                    .isEqualTo(ConnectorError.STATE_UNREADABLE);
            assertThat(state.get("SERVER_NAME")).isEqualTo(invalid);
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void aCodedStateFailureKeepsItsOwnDiagnosis() {
        Object offset = offset("recorded", Map.of("{\"server\":\"recorded\"}", "coordinate"));
        TapstateException unreadableState = new TapstateException(ConnectorError.STATE_UNREADABLE,
                Map.of("detail", "invalid stored bytes"), null);
        KVMap<Object> state = (KVMap<Object>) Proxy.newProxyInstance(
                KVMap.class.getClassLoader(), new Class<?>[] {KVMap.class}, (proxy, method, args) -> {
                    throw unreadableState;
                });
        assertThatThrownBy(() -> MysqlResumeOffset.forReader("mysql", offset, state, () -> PARSER))
                .isSameAs(unreadableState);
    }

    @Test
    void otherConnectorOffsetsAndSnapshotSeamsAreNotInterpreted() {
        InMemoryStateMap state = new InMemoryStateMap();
        Map<String, Object> offset = Map.of("name", "other-reader", "offset", 12L);
        assertThat(MysqlResumeOffset.forReader("postgres", offset, state, () -> {
            throw new AssertionError("an unrelated offset must not resolve a JSON provider");
        })).isSameAs(offset);
        assertThat(MysqlResumeOffset.forReader("mysql", 123L, state, () -> {
            throw new AssertionError("a timestamp must not resolve a JSON provider");
        })).isEqualTo(123L);
        assertThat(MysqlResumeOffset.forReader("mysql", null, state, () -> {
            throw new AssertionError("an absent offset must not resolve a JSON provider");
        })).isNull();
        assertThat(state.get("SERVER_NAME")).isNull();
    }

    private static final String SOURCE = "01234567-0123-0123-0123-0123456789ab";
    private static final String LOG = "binlog.000007";

    @Test
    void aSavedGtidThatIncludesTheTransactionReplaysFromItsGtidEvent() throws Exception {
        Object saved = checkpoint(SOURCE + ":1-9", 100, 2);
        String original = JSON.writeValueAsString(saved);
        Object replay = MysqlTransactionResume.forReplay("mysql", saved, PARSER, verifiedHistory(19, 1));
        assertThat(replay.getClass()).isSameAs(offsetType);
        assertThat(coordinate(replay)).containsEntry("pos", 72).containsEntry("event", 2)
                .containsEntry("row", 1).doesNotContainKey("gtids");
        assertThat(JSON.writeValueAsString(saved)).isEqualTo(original);
    }

    @Test
    void aCheckpointWithTheEntirePriorGtidPrefixKeepsAutoPositioning() throws Exception {
        Object saved = checkpoint(SOURCE + ":1-8", 100, 2);
        assertThat(MysqlTransactionResume.forReplay("mysql", saved, PARSER, verifiedHistory(19, 1)))
                .isSameAs(saved);
    }

    @Test
    void aReplicaWithTheSameBinlogCoordinatesCannotAuthorizeAutoPositioning() throws Exception {
        Object saved = checkpoint(SOURCE + ":1-8", 100, 2);
        String original = JSON.writeValueAsString(saved);
        assertThatThrownBy(() -> MysqlTransactionResume.forReplay("mysql", saved, PARSER, verifiedHistory(20, 1)))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ConnectorError.POSITION_UNREADABLE));
        assertThat(JSON.writeValueAsString(saved)).isEqualTo(original);
    }

    @Test
    void aCheckpointWithoutAnEntirePrefixCanStillReplayByFileOnItsOriginalServer() throws Exception {
        Object saved = checkpoint(SOURCE + ":8", 100, 2);
        assertThat(coordinate(MysqlTransactionResume.forReplay("mysql", saved, PARSER, verifiedHistory(19, 0))))
                .containsEntry("pos", 72).doesNotContainKey("gtids");
    }

    @Test
    void laterGtidsDoNotBlockFileReplayWhenTheTransactionOrItsPredecessorIsKnown() throws Exception {
        for (String recorded : List.of(SOURCE + ":1-10", SOURCE + ":8:10")) {
            Object saved = checkpoint(recorded, 100, 2, SOURCE + ":9");
            assertThat(coordinate(MysqlTransactionResume.forReplay("mysql", saved, PARSER, verifiedHistory(19, 1))))
                    .containsEntry("pos", 72).doesNotContainKey("gtids");
        }
    }

    @Test
    void anOlderGtidAtTheSameCoordinateCannotReuseTheSavedSkipCounts() throws Exception {
        for (String transactionId : List.of("", SOURCE + ":10")) {
            Object saved = checkpoint(SOURCE + ":1-10", 100, 2, transactionId);
            assertThatThrownBy(() -> MysqlTransactionResume.forReplay("mysql", saved, PARSER, verifiedHistory(19, 1)))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(ConnectorError.POSITION_UNREADABLE));
        }
    }

    @Test
    void aFirstLocalTransactionCanReplayWhenTheOtherSourcePrefixIsCovered() throws Exception {
        String other = "abcdef01-0123-0123-0123-0123456789ab:1-42";
        Object saved = checkpoint(other, 100, 2, SOURCE + ":9");
        assertThat(coordinate(MysqlTransactionResume.forReplay("mysql", saved, PARSER,
                verifiedHistory(19, 1, 1, other)))).containsEntry("pos", 72).doesNotContainKey("gtids");
    }

    @Test
    void aLaterGtidAloneCannotProveTheSavedTransaction() throws Exception {
        Object saved = checkpoint(SOURCE + ":10", 100, 2);
        assertThatThrownBy(() -> MysqlTransactionResume.forReplay("mysql", saved, PARSER, verifiedHistory(19, 1)))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ConnectorError.POSITION_UNREADABLE));
    }

    @Test
    void queryFailurePreservesItsOriginalCauseAndCanRetryFromTheSameCheckpoint() throws Exception {
        Object saved = checkpoint(SOURCE + ":1-9", 100, 2);
        String original = JSON.writeValueAsString(saved);
        var disconnected = new SQLRecoverableException("network lost", "08006");
        assertThatThrownBy(() -> MysqlTransactionResume.forReplay("mysql", saved, PARSER, sql -> {
            throw disconnected;
        })).isInstanceOfSatisfying(TapstateException.class, failure -> {
            assertThat(failure.code()).isEqualTo(ConnectorError.CAPTURE_FAILED);
            assertThat(failure.getCause()).isSameAs(disconnected);
        });
        assertThat(JSON.writeValueAsString(saved)).isEqualTo(original);
        assertThat(coordinate(MysqlTransactionResume.forReplay("mysql", saved, PARSER, verifiedHistory(19, 1))))
                .containsEntry("pos", 72).doesNotContainKey("gtids");
    }

    @Test
    void firstResumeRetriesAQueryDisconnectBeforeStartingTheReader(@TempDir Path dir) throws Exception {
        String channel = "resume-query-" + java.util.UUID.randomUUID();
        AtomicInteger historyReads = new AtomicInteger();
        var deadlines = new LinkedBlockingQueue<Runnable>();
        PdkMysqlRetention.Query evidence = verifiedHistory(19, 1);
        Function<String, List<Map<Object, Object>>> query = sql -> {
            if (sql.startsWith("SHOW")) {
                if (historyReads.incrementAndGet() == 1) {
                    throw new UncheckedIOException(new IOException("source disconnected during verification"));
                }
                // A timer that was already dispatched can wake during the next attempt.
                var stale = deadlines.poll();
                assertThat(stale).isNotNull();
                stale.run();
            }
            try {
                return evidence.read(sql);
            } catch (Throwable unexpected) {
                throw new AssertionError(unexpected);
            }
        };
        var jar = Synthetic.resumeVerificationSource(dir, channel);
        var ref = new ConnectorRef(List.of(jar, offsetJar), "synthetic.ResumeVerificationSource", "2.0.8", null);
        Object saved = checkpoint(SOURCE + ":1-9", 100, 2);
        var position = new SourcePosition(ConnectorOffsetCodec.toToken("mysql", saved));
        var delivered = new CountDownLatch(1);
        System.getProperties().put(channel, query);
        try (var port = new PdkCapturePort(id -> ref, new HeapKeyedState(), Duration.ofMillis(500))
                .withReadRetries(operation -> new RetryPolicy(true, Duration.ofMillis(750), Duration.ofSeconds(3)))
                .withStreamRecoveryScheduler((deadline, action) -> {
                    deadlines.add(action);
                    return () -> {};
                });
             var prepared = port.withStreamPreparation(actual -> {});
             var subscription = prepared.cdc(new CaptureConfig("mysql", Map.of(), List.of("t1")),
                     CaptureStart.resume(position), (events, next) -> delivered.countDown())) {
            assertThat(delivered.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(historyReads).hasValue(2);
        } finally {
            System.getProperties().remove(channel);
        }
    }

    @Test
    void aBlockedBinlogQueryTimesOutWithoutPublishingAStartOrCheckpoint(@TempDir Path dir) throws Exception {
        String channel = "resume-blocked-query-" + java.util.UUID.randomUUID();
        var release = new CompletableFuture<Void>();
        var evidence = verifiedHistory(19, 1);
        Function<String, List<Map<Object, Object>>> query = sql -> {
            release.join();
            try {
                return evidence.read(sql);
            } catch (Throwable unexpected) {
                throw new AssertionError(unexpected);
            }
        };
        var jar = Synthetic.resumeVerificationSource(dir, channel);
        var ref = new ConnectorRef(List.of(jar, offsetJar), "synthetic.ResumeVerificationSource", "2.0.8", null);
        var saved = checkpoint(SOURCE + ":1-9", 100, 2);
        var position = new SourcePosition(ConnectorOffsetCodec.toToken("mysql", saved));
        var notifications = new LinkedBlockingQueue<Object>();
        System.getProperties().put(channel, query);
        try (var port = new PdkCapturePort(id -> ref, new HeapKeyedState(), Duration.ofMillis(500));
             var prepared = port.withStreamPreparation(actual -> {});
             var subscription = prepared.cdc(new CaptureConfig("mysql", Map.of(), List.of("t1")),
                     CaptureStart.resume(position), new CaptureStartedListener() {
                         @Override public void onStart(SourcePosition start) {
                             notifications.add(start);
                         }
                         @Override public void onBatch(List<Envelope> events, Optional<SourcePosition> next) {
                             notifications.add(events);
                         }
                         @Override public void onFailure(FailureFact failure) {
                             notifications.add(failure.cause());
                         }
                     })) {
            try {
                assertThat(notifications.poll(5, TimeUnit.SECONDS)).isInstanceOfSatisfying(
                        TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(ConnectorError.POSITION_UNREADABLE);
                            assertThat(failure.getMessage()).contains("verification timed out");
                        });
            } finally {
                release.complete(null);
            }
            assertThat(notifications.poll(750, TimeUnit.MILLISECONDS)).isNull();
        } finally {
            release.complete(null);
            System.getProperties().remove(channel);
        }
    }

    @Test
    void legacyCheckpointWithoutServerIdRequiresTheExactSavedTransaction() throws Exception {
        Object saved = checkpointWithoutServerId(SOURCE + ":1-9", SOURCE + ":9");
        assertThat(coordinate(MysqlTransactionResume.forReplay("mysql", saved, PARSER, verifiedHistory(19, 1))))
                .containsEntry("pos", 72).doesNotContainKey("gtids");
        assertThatThrownBy(() -> MysqlTransactionResume.forReplay("mysql", saved, PARSER, verifiedHistory(20, 1)))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ConnectorError.POSITION_UNREADABLE));

        assertReplayRefused(checkpointWithoutServerId(SOURCE + ":1-9", ""), verifiedHistory(19, 1),
                "no server ID or matching transaction ID");
        assertReplayRefused(checkpointWithoutServerId(SOURCE + ":1-9", SOURCE + ":8"), verifiedHistory(19, 1),
                "transaction ID does not match");
    }

    @Test
    void xaCompressedAndTaggedCheckpointsAreRefusedWithSpecificReasons() throws Exception {
        Object saved = checkpoint(SOURCE + ":1-9", 100, 2);
        assertReplayRefused(saved, historyWith(event(100, 124, "Query", "XA START X'7769746E657373',X'',1")),
                "XA transactions");
        assertReplayRefused(saved, historyWith(event(100, 124, "Transaction_payload", "compression='ZSTD'")),
                "compressed MySQL transactions");
        for (String gtids : List.of(SOURCE + ":audit:1-9", SOURCE + ":1-8:audit:9")) {
            assertReplayRefused(checkpoint(gtids, 100, 2), sql -> {
                throw new AssertionError("an unsupported checkpoint must be refused before querying");
            }, "tagged GTIDs");
        }
        assertReplayRefused(saved, sql -> List.of(event(4, 40, "Format_desc", ""),
                event(40, 72, "Previous_gtids", SOURCE + ":1-8"),
                event(72, 100, "Gtid_tagged", "SET @@SESSION.GTID_NEXT= '" + SOURCE + ":audit:9'")),
                "tagged GTIDs");
    }

    @Test
    void aPriorCompressedPayloadDoesNotObscureTheNextPhysicalTransaction() throws Exception {
        var verified = verifiedHistory(19, 1);
        var requests = new java.util.ArrayList<String>();
        PdkMysqlRetention.Query query = sql -> {
            requests.add(sql);
            if (sql.startsWith("SELECT")) return verified.read(sql);
            if (sql.contains("FROM 4 LIMIT")) return List.of(event(4, 40, "Format_desc", ""),
                    event(40, 72, "Previous_gtids", SOURCE + ":1-7"),
                    event(72, 100, "Gtid", "SET @@SESSION.GTID_NEXT= '" + SOURCE + ":8'"),
                    event(100, 150, "Transaction_payload", "compression='ZSTD'"),
                    event(150, 150, "Query", "BEGIN"),
                    event(150, 180, "Gtid", "SET @@SESSION.GTID_NEXT= '" + SOURCE + ":9'"),
                    event(180, 200, "Query", "BEGIN"));
            throw new AssertionError(sql);
        };
        Object saved = checkpoint(SOURCE + ":1-9", 180, 2);
        assertThat(coordinate(MysqlTransactionResume.forReplay("mysql", saved, PARSER, query)))
                .containsEntry("pos", 150).doesNotContainKey("gtids");
        assertThat(requests).hasSize(2);
        assertThat(requests.getFirst()).endsWith("LIMIT 1024");
    }

    @Test
    void binlogVerificationContinuesAtExactBoundariesAcrossLargePages() throws Exception {
        var verifiesServer = verifiedHistory(19, 1);
        var starts = new java.util.ArrayList<Integer>();
        PdkMysqlRetention.Query query = sql -> {
            if (sql.startsWith("SELECT")) return verifiesServer.read(sql);
            var matcher = java.util.regex.Pattern.compile("FROM (\\d+) LIMIT (\\d+)$").matcher(sql);
            assertThat(matcher.find()).isTrue();
            int from = Integer.parseInt(matcher.group(1));
            int limit = Integer.parseInt(matcher.group(2));
            starts.add(from);
            assertThat(limit).isEqualTo(1024);
            var page = new java.util.ArrayList<Map<Object, Object>>();
            for (int pos = from; page.size() < limit && pos <= 2054; pos++) {
                if (pos == 5) page.add(event(pos, pos + 1, "Previous_gtids", SOURCE + ":1-8"));
                else if (pos == 2053) page.add(event(pos, pos + 1, "Gtid",
                        "SET @@SESSION.GTID_NEXT= '" + SOURCE + ":9'"));
                else if (pos == 2054) page.add(event(pos, pos + 1, "Query", "BEGIN"));
                else page.add(event(pos, pos + 1, "Table_map", ""));
            }
            return page;
        };
        var saved = checkpoint(SOURCE + ":1-9", 2054, 2);
        assertThat(coordinate(MysqlTransactionResume.forReplay("mysql", saved, PARSER, query)))
                .containsEntry("pos", 2053).doesNotContainKey("gtids");
        assertThat(starts).containsExactly(4, 1028, 2052);
    }

    private static Object checkpointWithoutServerId(String gtids, String transactionId) throws Exception {
        return offset("recorded", Map.of("{\"server\":\"recorded\"}", JSON.writeValueAsString(
                Map.of("file", LOG, "pos", 100, "gtids", gtids, "event", 2, "row", 1,
                        "transaction_id", transactionId))));
    }

    private static PdkMysqlRetention.Query historyWith(Map<Object, Object> start) {
        return sql -> List.of(event(4, 40, "Format_desc", ""), event(40, 72, "Previous_gtids", SOURCE + ":1-8"),
                event(72, 100, "Gtid", "SET @@SESSION.GTID_NEXT= '" + SOURCE + ":9'"), start);
    }

    private static void assertReplayRefused(Object saved, PdkMysqlRetention.Query query, String detail) throws Exception {
        String before = JSON.writeValueAsString(saved);
        assertThatThrownBy(() -> MysqlTransactionResume.forReplay("mysql", saved, PARSER, query))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ConnectorError.POSITION_UNREADABLE);
                    assertThat(failure.getMessage()).contains(detail);
                });
        assertThat(JSON.writeValueAsString(saved)).isEqualTo(before);
    }

    @Test
    void aMysqlBinlogReadErrorStillRefusesThePosition() throws Exception {
        Object saved = checkpoint(SOURCE + ":1-9", 100, 2);
        assertThatThrownBy(() -> MysqlTransactionResume.forReplay("mysql", saved, PARSER, sql -> {
            throw new SQLException("binlog is no longer retained", "HY000", 1220);
        })).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(ConnectorError.POSITION_UNREADABLE));
    }

    @Test
    void absentLogOrDifferentServerRefusesReplayAndPreservesTheCheckpoint() throws Exception {
        Object saved = checkpoint(SOURCE + ":1-9", 100, 2);
        String original = JSON.writeValueAsString(saved);
        for (PdkMysqlRetention.Query evidence : List.<PdkMysqlRetention.Query>of(
                sql -> List.of(), verifiedHistory(20, 1),
                sql -> List.of(event(4, 101, "Format_desc", "")), verifiedHistory(19, 1, 0))) {
            assertThatThrownBy(() -> MysqlTransactionResume.forReplay("mysql", saved, PARSER, evidence))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(ConnectorError.POSITION_UNREADABLE));
            assertThat(JSON.writeValueAsString(saved)).isEqualTo(original);
        }
    }

    @Test
    void fileOnlyAndTransactionBoundaryCheckpointsDoNotReadBinlogHistory() throws Exception {
        Object boundary = offset("recorded", Map.of("{\"server\":\"recorded\"}",
                JSON.writeValueAsString(Map.of("file", LOG, "pos", 100, "gtids", SOURCE + ":1-9"))));
        for (Object saved : List.of(boundary, checkpoint("", 100, 2))) {
            assertThat(MysqlTransactionResume.forReplay("mysql", saved, PARSER, sql -> {
                throw new AssertionError("checkpoint does not require a history query");
            })).isSameAs(saved);
        }
    }

    @Test
    void cancellationWhileReadingHistoryEscapesWithoutBecomingAPositionError() throws Exception {
        Object saved = checkpoint(SOURCE + ":1-9", 100, 2);
        var cancelled = new InterruptedException("cancelled");
        assertThatThrownBy(() -> MysqlTransactionResume.forReplay("mysql", saved, PARSER, sql -> {
            throw cancelled;
        })).isSameAs(cancelled);
    }

    private static PdkMysqlRetention.Query verifiedHistory(int serverId, int ownsPurged) {
        return verifiedHistory(serverId, ownsPurged, 1);
    }

    private static PdkMysqlRetention.Query verifiedHistory(int serverId, int ownsPurged, int ownsTransaction) {
        return verifiedHistory(serverId, ownsPurged, ownsTransaction, SOURCE + ":1-8");
    }

    private static PdkMysqlRetention.Query verifiedHistory(int serverId, int ownsPurged, int ownsTransaction,
            String prefix) {
        return sql -> sql.startsWith("SELECT")
                ? List.of(Map.of("source_uuid", SOURCE, "source_id", serverId, "gtid_mode", "ON",
                        "owns_gtids", 1, "owns_transaction", ownsTransaction, "owns_purged", ownsPurged))
                : List.of(event(4, 40, "Format_desc", ""), event(40, 72, "Previous_gtids", prefix),
                        event(72, 100, "Gtid", "SET @@SESSION.GTID_NEXT= '" + SOURCE + ":9'"),
                        event(100, 124, "Query", "BEGIN"));
    }

    private static Map<Object, Object> event(int position, int end, String type, String info) {
        return Map.of("Log_name", LOG, "Pos", position, "End_log_pos", end,
                "Event_type", type, "Info", info, "Server_id", 19);
    }

    private static Object checkpoint(String gtids, int pos, int events) throws Exception {
        return checkpoint(gtids, pos, events, "");
    }

    private static Object checkpoint(String gtids, int pos, int events, String transactionId) throws Exception {
        return offset("recorded", Map.of("{\"server\":\"recorded\"}", JSON.writeValueAsString(
                Map.of("file", LOG, "pos", pos, "server_id", 19, "gtids", gtids, "event", events, "row", 1,
                        "transaction_id", transactionId))));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> coordinate(Object offset) throws Exception {
        var positions = (Map<?, ?>) document(offset).get("offset");
        return JSON.readValue((String) positions.values().iterator().next(), Map.class);
    }

    private static Object adapt(Object offset, InMemoryStateMap state) {
        return MysqlResumeOffset.forReader("mysql", offset, state, () -> PARSER);
    }

    private static Object offset(String name, Map<String, String> partitions) {
        return JSON.convertValue(Map.of("name", name, "offset", new LinkedHashMap<>(partitions)), offsetType);
    }

    private static Map<?, ?> document(Object offset) {
        return JSON.convertValue(offset, Map.class);
    }
}
