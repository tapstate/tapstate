package io.tapstate.adapters.pdk;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tapstate.spi.store.ConnectionConfig;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PdkMysqlRetentionTest {
    private static final String SNAPSHOT = "io.tapdata.connector.mysql.entity.MysqlBinlogPosition";
    private static final String STREAM = "io.tapdata.connector.mysql.entity.MysqlStreamOffset";
    private static final String FILE = "binlog.000002";

    @Test
    void retainedAcceptsCustomMysqlConnectorClassAndAlwaysStopsConnector(@TempDir Path dir) throws Exception {
        Path offsetJar = SyntheticJar.compileToJar(dir, SNAPSHOT, """
                package io.tapdata.connector.mysql.entity;
                import java.io.Serializable;
                public class MysqlBinlogPosition implements Serializable {
                    public String filename = "binlog.000002";
                    public long position = 2320L;
                }
                """);
        Path connectorJar = SyntheticJar.compileToJar(dir, "io.tapdata.connector.mysql.MysqlConnector", """
                package io.tapdata.connector.mysql;
                import io.tapdata.entity.codec.TapCodecsRegistry;
                import io.tapdata.entity.schema.TapTable;
                import io.tapdata.pdk.apis.TapConnector;
                import io.tapdata.pdk.apis.context.TapConnectionContext;
                import io.tapdata.pdk.apis.entity.ConnectionOptions;
                import io.tapdata.pdk.apis.entity.ExecuteResult;
                import io.tapdata.pdk.apis.entity.TestItem;
                import io.tapdata.pdk.apis.functions.ConnectorFunctions;
                import java.nio.file.Files;
                import java.nio.file.Path;
                import java.nio.file.StandardOpenOption;
                import java.util.List;
                import java.util.Map;
                import java.util.function.Consumer;
                public class MysqlConnector implements TapConnector {
                    private static void record(TapConnectionContext c, String event) {
                        try {
                            Path trace = Path.of((String) c.getConnectionConfig().get("trace"));
                            Files.writeString(trace, event + "\\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
                        } catch (Exception ignored) { }
                    }
                    public void registerCapabilities(ConnectorFunctions f, TapCodecsRegistry codecs) {
                        f.supportExecuteCommandFunction((c, command, out) -> {
                            if (Boolean.TRUE.equals(c.getConnectionConfig().get("failQuery"))) {
                                throw new IllegalStateException("query boom");
                            }
                            out.accept(new ExecuteResult<>().result(List.of(Map.of("Log_name", "binlog.000002", "File_size", 2320L))));
                        });
                    }
                    public void init(TapConnectionContext c) { record(c, "init"); }
                    public void stop(TapConnectionContext c) { record(c, "stop"); }
                    public void discoverSchema(TapConnectionContext c, List<String> n, int l, Consumer<List<TapTable>> o) { }
                    public ConnectionOptions connectionTest(TapConnectionContext c, Consumer<TestItem> o) { return ConnectionOptions.create(); }
                    public int tableCount(TapConnectionContext c) { return 0; }
                }
                """);
        String token;
        try (var loader = new URLClassLoader(new URL[] {offsetJar.toUri().toURL()}, getClass().getClassLoader())) {
            Object offset = loader.loadClass(SNAPSHOT).getDeclaredConstructor().newInstance();
            token = ConnectorOffsetCodec.toToken("custom-mysql", offset);
        }
        var customRef = new ConnectorRef(List.of(connectorJar, offsetJar), "io.tapdata.connector.mysql.MysqlConnector", "2.0.8", null);

        Path okTrace = dir.resolve("ok.trace");
        assertThat(PdkMysqlRetention.retained(new ConnectionConfig("src", "custom-mysql", Map.of("trace", okTrace.toString())),
                customRef, token)).isTrue();
        assertThat(Files.readAllLines(okTrace)).containsExactly("init", "stop");

        Path failTrace = dir.resolve("fail.trace");
        assertThat(PdkMysqlRetention.retained(
                new ConnectionConfig("src", "custom-mysql", Map.of("trace", failTrace.toString(), "failQuery", true)),
                customRef, token)).isFalse();
        assertThat(Files.readAllLines(failTrace)).containsExactly("init", "stop");

        Path skipTrace = dir.resolve("skip.trace");
        var otherRef = new ConnectorRef(List.of(connectorJar, offsetJar), "synthetic.OtherConnector", "2.0.8", null);
        assertThat(PdkMysqlRetention.retained(new ConnectionConfig("src", "postgres", Map.of("trace", skipTrace.toString())),
                otherRef, token)).isFalse();
        assertThat(skipTrace).doesNotExist();
    }

    @Test
    void aQuietSnapshotCanEndAtEofButNotPastIt() throws Throwable {
        var point = PdkMysqlRetention.decode(SNAPSHOT, """
                {"filename":"binlog.000002","position":2320}
                """);
        assertThat(point.retained(sql -> {
            assertThat(sql).isEqualTo("SHOW BINARY LOGS");
            return List.of(Map.of("Log_name", FILE, "File_size", 2320L));
        })).isTrue();
        assertThat(point.retained(sql -> List.of(Map.of("Log_name", FILE, "File_size", 2319L)))).isFalse();
        assertThat(point.retained(sql -> List.of())).isFalse();
    }

    @Test
    void aRowOffsetRequiresAnEventAtTheExactFileAndPosition() throws Throwable {
        var point = PdkMysqlRetention.decode(STREAM, """
                {"name":"reader","offset":{"{\\"server\\":\\"reader\\"}":"{\\"file\\":\\"binlog.000002\\",\\"pos\\":2399,\\"event\\":2,\\"row\\":1}"}}
                """);
        assertThat(point.retained(sql -> {
            assertThat(sql).isEqualTo("SHOW BINLOG EVENTS IN 'binlog.000002' FROM 2399 LIMIT 1");
            return List.of(Map.of("Log_name", FILE, "Pos", 2399L, "End_log_pos", 2492L));
        })).isTrue();
        assertThat(point.retained(sql -> List.of(Map.of("Log_name", FILE, "Pos", 2400, "End_log_pos", 2492)))).isFalse();
        assertThat(point.retained(sql -> List.of(Map.of("Log_name", "binlog.000003", "Pos", 2399, "End_log_pos", 2492)))).isFalse();
        assertThat(point.retained(sql -> List.of())).isFalse();
    }

    @Test
    void invalidNamesAndAmbiguousOffsetsNeverReachSql() {
        assertThatThrownBy(() -> PdkMysqlRetention.decode(SNAPSHOT, """
                {"filename":"foo' OR '1'='1.000002","position":4}
                """)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> PdkMysqlRetention.decode(SNAPSHOT, """
                {"filename":"binlog.000002","position":4,"position":2320}
                """)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> PdkMysqlRetention.decode(STREAM, """
                {"name":"a","offset":{"{\\"server\\":\\"b\\"}":"{}"}}
                """)).isInstanceOf(IllegalArgumentException.class);
    }
}
