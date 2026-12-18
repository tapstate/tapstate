package io.tapstate.adapters.pdk;

import io.tapstate.core.common.JsonReader;
import io.tapstate.spi.store.ConnectionConfig;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** Read-only availability check at a stopped cut. The reader must still take over the same log. */
public final class PdkMysqlRetention {
    private static final Pattern LOG_NAME = Pattern.compile("[a-zA-Z0-9_.-]+[.][0-9]+");

    private PdkMysqlRetention() {}

    public static boolean retained(ConnectionConfig source, ConnectorRef ref, String token) {
        if (!PdkIdentityIndexes.isMysql(source.connectorId(), ref.className()) || token == null || token.isBlank()) return false;
        try (var connector = PdkConnector.open(source.connectorId(), ref, source.settings())) {
            try {
                return connector.underLoader(() -> {
                    var value = ConnectorOffsetCodec.fromToken(source.connectorId(), token,
                            connector.connector().getClass().getClassLoader());
                    var point = decode(value.getClass().getName(), PdkJsonProvider.parser().toJson(value));
                    connector.connector().init(connector.context());
                    return point.retained(sql -> read(connector, sql));
                });
            } finally {
                connector.stopQuietly();
            }
        } catch (Error fatal) {
            throw fatal;
        } catch (Throwable unavailable) {
            if (unavailable instanceof InterruptedException) Thread.currentThread().interrupt();
            // Connector diagnostics can include the opaque offset or the source's binlog contents.
            return false;
        }
    }

    @FunctionalInterface
    interface Query {
        List<Map<Object, Object>> read(String sql) throws Throwable;
    }

    static List<Map<Object, Object>> read(PdkConnector connector, String sql) throws Throwable {
        return PdkIdentityIndexes.execute(connector, "executeQuery", Map.of("sql", sql, "batchSize", 256));
    }

    record Point(String file, long position, boolean insideEvent) {
        Point {
            if (!LOG_NAME.matcher(file).matches() || position < 4 || position > 0xffff_ffffL) {
                throw new IllegalArgumentException("invalid binlog coordinate");
            }
        }

        boolean retained(Query query) throws Throwable {
            // A snapshot can end exactly at EOF, where SHOW BINLOG EVENTS has no rows.
            if (!insideEvent) {
                long size = -1;
                for (var row : query.read("SHOW BINARY LOGS")) {
                    if (file.equals(row.get("Log_name"))) {
                        size = number(row.get("File_size"));
                        break;
                    }
                }
                if (position >= size) return position == size;
            }
            // Never read event Info into an error or reconstruct a resume token from this result.
            var rows = events(query, position, 1);
            return rows.size() == 1 && file.equals(rows.getFirst().get("Log_name"))
                    && number(rows.getFirst().get("Pos")) == position
                    && number(rows.getFirst().get("End_log_pos")) > position;
        }

        List<Map<Object, Object>> events(Query query, long from, int limit) throws Throwable {
            return query.read(eventsSql(from, limit));
        }

        String eventsSql(long from, int limit) {
            return "SHOW BINLOG EVENTS IN '" + file + "' FROM " + from + " LIMIT " + limit;
        }
    }

    static Point decode(String type, String encoded) {
        var doc = (Map<?, ?>) JsonReader.parseUnique(encoded);
        if ("io.tapdata.connector.mysql.entity.MysqlBinlogPosition".equals(type)) {
            return new Point((String) doc.get("filename"), number(doc.get("position")), false);
        }
        if (!MysqlTransactionResume.TYPE.equals(type)
                || !(doc.get("name") instanceof String name) || name.isBlank()
                || !(doc.get("offset") instanceof Map<?, ?> offsets) || offsets.size() != 1) {
            throw new IllegalArgumentException("expected one MySQL log partition");
        }
        var entry = offsets.entrySet().iterator().next();
        var partition = (Map<?, ?>) JsonReader.parseUnique((String) entry.getKey());
        if (!name.equals(partition.get("server"))) throw new IllegalArgumentException("wrong MySQL partition");
        var offset = (Map<?, ?>) JsonReader.parseUnique((String) entry.getValue());
        long events = offset.containsKey("event") ? number(offset.get("event")) : 0;
        long rows = offset.containsKey("row") ? number(offset.get("row")) : 0;
        return new Point((String) offset.get("file"), number(offset.get("pos")), events > 0 || rows > 0);
    }

    static long number(Object value) {
        if (value instanceof Number n) {
            long exact = new java.math.BigDecimal(n.toString()).longValueExact();
            if (exact >= 0) return exact;
        }
        throw new IllegalArgumentException("invalid binlog offset");
    }
}
