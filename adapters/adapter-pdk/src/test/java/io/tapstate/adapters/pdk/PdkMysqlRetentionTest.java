package io.tapstate.adapters.pdk;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class PdkMysqlRetentionTest {
    private static final String SNAPSHOT = "io.tapdata.connector.mysql.entity.MysqlBinlogPosition";
    private static final String STREAM = "io.tapdata.connector.mysql.entity.MysqlStreamOffset";
    private static final String FILE = "binlog.000002";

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
