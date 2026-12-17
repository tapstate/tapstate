package io.tapstate.adapters.pdk;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.entity.utils.JsonParser;
import io.tapdata.entity.utils.cache.KVMap;
import io.tapstate.core.common.TapstateException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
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
        Path jar = SyntheticJar.compileToJar(dir, TYPE, """
                package io.tapdata.connector.mysql.entity;
                public class MysqlStreamOffset {
                    public String name;
                    public java.util.Map<String, String> offset;
                }
                """);
        loader = ConnectorClassLoader.open(List.of(jar));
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
        return sql -> sql.startsWith("SELECT")
                ? List.of(Map.of("source_uuid", SOURCE, "source_id", serverId, "gtid_mode", "ON",
                        "owns_gtids", 1, "owns_transaction", ownsTransaction, "owns_purged", ownsPurged))
                : List.of(event(4, 40, "Format_desc", ""), event(40, 72, "Previous_gtids", SOURCE + ":1-8"),
                        event(72, 100, "Gtid", "SET @@SESSION.GTID_NEXT= '" + SOURCE + ":9'"),
                        event(100, 124, "Query", "BEGIN"));
    }

    private static Map<Object, Object> event(int position, int end, String type, String info) {
        return Map.of("Log_name", LOG, "Pos", position, "End_log_pos", end,
                "Event_type", type, "Info", info, "Server_id", 19);
    }

    private static Object checkpoint(String gtids, int pos, int events) throws Exception {
        return offset("recorded", Map.of("{\"server\":\"recorded\"}", JSON.writeValueAsString(
                Map.of("file", LOG, "pos", pos, "server_id", 19, "gtids", gtids, "event", events, "row", 1))));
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
