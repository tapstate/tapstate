package io.tapstate.adapters.pdk;

import io.tapdata.entity.utils.JsonParser;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.TapstateException;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

/** Resolves the transaction behind a GTID row checkpoint before starting the binlog reader. */
final class MysqlTransactionResume {
    static final String TYPE = "io.tapdata.connector.mysql.entity.MysqlStreamOffset";
    private static final String UUID = "[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}";
    private static final Pattern SOURCE_UUID = Pattern.compile(UUID);
    private static final Pattern GTID = Pattern.compile("SET @@SESSION.GTID_NEXT= '(" + UUID + "):([1-9]\\d*)'");
    private static final String GTID_TAG = "[a-zA-Z_][a-zA-Z0-9_]*";
    private static final Pattern TAGGED_GTID_INFO = Pattern.compile(
            "SET @@SESSION.GTID_NEXT= '" + UUID + ":" + GTID_TAG + ":[1-9]\\d*'");
    private static final Pattern TAG = Pattern.compile(GTID_TAG);
    private static final String GTIDS = "gtids";
    private static final int PAGE_SIZE = 1024;
    private static final String COMPRESSED = "Transaction_payload";
    private static final String TAGGED = "tagged GTIDs are not supported for MySQL row checkpoint replay";
    private static final int BINLOG_COMMAND_FAILED = 1220;

    private MysqlTransactionResume() {}

    static Object forReplay(String connectorId, Object offset, JsonParser json, PdkMysqlRetention.Query query)
            throws InterruptedException {
        if (offset == null || !TYPE.equals(offset.getClass().getName())) return offset;
        Evidence verification = sql -> readEvidence(connectorId, query, sql);
        try {
            Map<String, Object> document = json.fromJsonObject(json.toJson(offset));
            var partition = checkpointPartition(document);
            var coordinate = checkpointCoordinate(partition.getValue());
            // File-only checkpoints already address one event and do not request GTID auto-positioning.
            if (!requiresReplay(coordinate)) return offset;
            String saved = (String) coordinate.get(GTIDS);
            if (!(coordinate.get("file") instanceof String file)) throw unproven();
            var point = new PdkMysqlRetention.Point(file, PdkMysqlRetention.number(coordinate.get("pos")), true);
            Long recordedServerId = coordinate.containsKey("server_id")
                    ? PdkMysqlRetention.number(coordinate.get("server_id")) : null;
            var recorded = intervals(saved);
            var transaction = transactionAt(verification, point, recordedServerId, recorded);
            verifyCheckpointIdentity(coordinate, recordedServerId, transaction, recorded);
            if (canUseGtid(verification, saved, transaction, recorded)) return offset;

            // Request the verified GTID event by file so the server sends it independently of the
            // saved set. BEGIN still resets the event count at the original transaction boundary.
            // The earlier GTID event also lets subsequent row offsets retain the transaction identity.
            Map<Object, Object> replay = new LinkedHashMap<>(coordinate);
            replay.remove(GTIDS);
            replay.put("pos", transaction.position());
            document.put("offset", Map.of(partition.getKey(), json.toJson(replay)));
            return json.fromJson(json.toJson(document), offset.getClass());
        } catch (UnsupportedCheckpoint unsupported) {
            throw unreadable(connectorId, unsupported.getMessage());
        } catch (IllegalArgumentException | ClassCastException | ArithmeticException invalid) {
            // Parser failures can include the serialized checkpoint or a binlog event.
            throw unreadable(connectorId);
        }
    }

    private static Map.Entry<?, ?> checkpointPartition(Map<String, Object> document) {
        if (!(document.get("offset") instanceof Map<?, ?> offsets) || offsets.size() != 1) throw unproven();
        return offsets.entrySet().iterator().next();
    }

    private static Map<?, ?> checkpointCoordinate(Object value) {
        if (!(value instanceof String payload)
                || !(JsonReader.parseUnique(payload) instanceof Map<?, ?> coordinate)) throw unproven();
        return coordinate;
    }

    private static boolean requiresReplay(Map<?, ?> coordinate) {
        if (skip(coordinate, "event") == 0 && skip(coordinate, "row") == 0) return false;
        return coordinate.get(GTIDS) != null && !"".equals(coordinate.get(GTIDS));
    }

    private static List<Map<Object, Object>> readEvidence(String connectorId, PdkMysqlRetention.Query query,
            String sql) throws InterruptedException {
        try {
            return query.read(sql);
        } catch (InterruptedException | java.util.concurrent.CancellationException cancelled) {
            throw cancelled;
        } catch (Error fatal) {
            throw fatal;
        } catch (Throwable failure) {
            if (sql.startsWith("SHOW BINLOG EVENTS") && cannotReadBinlog(failure)) {
                throw unreadable(connectorId);
            }
            throw new TapstateException(ConnectorError.CAPTURE_FAILED,
                    Map.of("connector", connectorId, "detail", "the MySQL binlog verification query failed"), failure);
        }
    }

    private static boolean cannotReadBinlog(Throwable failure) {
        var seen = Collections.newSetFromMap(new IdentityHashMap<Throwable, Boolean>());
        for (Throwable cause = failure; cause != null && seen.add(cause); cause = cause.getCause()) {
            if (cause instanceof SQLException sql && sql.getErrorCode() == BINLOG_COMMAND_FAILED) return true;
        }
        return false;
    }

    private static TapstateException unreadable(String connectorId) {
        return unreadable(connectorId, "cannot verify the original MySQL binlog transaction for the saved row checkpoint");
    }

    private static TapstateException unreadable(String connectorId, String detail) {
        return new TapstateException(ConnectorError.POSITION_UNREADABLE,
                Map.of("connector", connectorId, "detail", detail), null);
    }

    @FunctionalInterface
    private interface Evidence {
        List<Map<Object, Object>> read(String sql) throws InterruptedException;
    }

    private static boolean canUseGtid(Evidence query, String saved, Transaction transaction,
            Map<String, List<Interval>> recorded) throws InterruptedException {
        long last = lastGtid(recorded.getOrDefault(transaction.source(), List.of()));
        String transactionGtid = transaction.gtid();
        var rows = query.read("SELECT @@GLOBAL.server_uuid AS source_uuid, @@GLOBAL.server_id AS source_id,"
                + " @@GLOBAL.gtid_mode AS gtid_mode, GTID_SUBSET(" + literal(saved)
                + ", @@GLOBAL.gtid_executed) AS owns_gtids, GTID_SUBSET(" + literal(transactionGtid)
                + ", @@GLOBAL.gtid_executed) AS owns_transaction, GTID_SUBSET(@@GLOBAL.gtid_purged, "
                + literal(saved) + ") AS owns_purged");
        if (rows.size() != 1) throw unproven();
        var server = rows.getFirst();
        if (PdkMysqlRetention.number(server.get("owns_gtids")) != 1
                || PdkMysqlRetention.number(server.get("owns_transaction")) != 1) throw unproven();
        // A replica can reuse a file coordinate while its events retain the original server ID.
        // Verify the connected source before either replay path trusts that coordinate.
        if (transaction.serverId() != PdkMysqlRetention.number(server.get("source_id"))
                || !transaction.source().equalsIgnoreCase((String) server.get("source_uuid"))) throw unproven();
        if (transaction.sequence() > last && last != 0 && transaction.precedingCovered()
                && "ON".equals(server.get("gtid_mode"))
                && PdkMysqlRetention.number(server.get("owns_purged")) == 1) return true;

        // Extra GTIDs cannot authorize auto-positioning or invalidate a verified file start.
        // A file-started reader may only know the immediate predecessor, or have no local predecessor.
        if (!contains(recorded, transaction.source(), transaction.sequence(), transaction.sequence())
                && !predecessorKnown(transaction, recorded)) throw unproven();
        return false;
    }

    private static boolean predecessorKnown(Transaction transaction, Map<String, List<Interval>> recorded) {
        long preceding = transaction.precedingInSource();
        return preceding == 0 ? transaction.precedingCovered()
                : contains(recorded, transaction.source(), preceding, preceding);
    }

    private static void verifyCheckpointIdentity(Map<?, ?> coordinate, Long serverId, Transaction transaction,
            Map<String, List<Interval>> recorded) {
        if (coordinate.get("transaction_id") instanceof String id && !id.isBlank()) {
            if (!transaction.gtid().equalsIgnoreCase(id)) {
                throw new UnsupportedCheckpoint("the saved MySQL transaction ID does not match the binlog");
            }
            return;
        }
        if (serverId == null) {
            throw new UnsupportedCheckpoint("the MySQL row checkpoint has no server ID or matching transaction ID");
        }

        // Older checkpoints identify the transaction only at the end of the saved source interval.
        // Earlier GTIDs may occupy the same file coordinate after the binlog is replaced.
        long last = lastGtid(recorded.getOrDefault(transaction.source(), List.of()));
        if (last == 0 || transaction.sequence() < last
                || (transaction.sequence() != last && transaction.precedingInSource() != last)) throw unproven();
    }

    private record Transaction(String source, long sequence, long position, long serverId,
            long precedingInSource, boolean precedingCovered) {
        String gtid() {
            return source + ":" + sequence;
        }
    }

    private static Transaction transactionAt(Evidence query, PdkMysqlRetention.Point point,
            Long serverId, Map<String, List<Interval>> recorded) throws InterruptedException {
        long from = 4;
        var history = new TransactionHistory(recorded, serverId);
        while (from <= point.position()) {
            if (Thread.currentThread().isInterrupted()) throw new InterruptedException();
            var page = query.read(point.eventsSql(from, PAGE_SIZE));
            if (page.isEmpty()) throw unproven();
            var scanned = scanPage(point, from, page, history);
            if (scanned.transaction() != null) return scanned.transaction();
            from = scanned.next();
        }
        throw unproven();
    }

    private record ScanPage(long next, Transaction transaction) {}

    private static ScanPage scanPage(PdkMysqlRetention.Point point, long from, List<Map<Object, Object>> page,
            TransactionHistory history) {
        long payloadEnd = -1;
        for (var event : page) {
            if (payloadEnd == from && payloadChild(point, event, payloadEnd)) continue;
            long end = nextPosition(point, from, event);
            if (COMPRESSED.equals(event.get("Event_type"))) {
                requireCheckpointAfterPayload(point, end);
                payloadEnd = end;
            } else {
                if (from == point.position()) return new ScanPage(from, history.atBegin(event));
                if (end > point.position()) throw unproven();
            }
            history.accept(from, event);
            from = end;
        }
        return new ScanPage(from, null);
    }

    private static void requireCheckpointAfterPayload(PdkMysqlRetention.Point point, long end) {
        if (point.position() <= end) {
            throw new UnsupportedCheckpoint("compressed MySQL transactions are not supported for row checkpoint replay");
        }
    }

    private static boolean payloadChild(PdkMysqlRetention.Point point, Map<Object, Object> event, long end) {
        return point.file().equals(event.get("Log_name")) && PdkMysqlRetention.number(event.get("Pos")) == end
                && PdkMysqlRetention.number(event.get("End_log_pos")) == end;
    }

    private static long nextPosition(PdkMysqlRetention.Point point, long from, Map<Object, Object> event) {
        long position = PdkMysqlRetention.number(event.get("Pos"));
        long end = PdkMysqlRetention.number(event.get("End_log_pos"));
        if (!point.file().equals(event.get("Log_name")) || position != from || end <= position) throw unproven();
        return end;
    }

    private static final class TransactionHistory {
        private final Map<String, List<Interval>> recorded;
        private final Long serverId;
        private final Map<String, Long> lastInSource = new HashMap<>();
        private Transaction previous;
        private boolean precedingCovered;

        private TransactionHistory(Map<String, List<Interval>> recorded, Long serverId) {
            this.recorded = recorded;
            this.serverId = serverId;
        }

        private Transaction atBegin(Map<Object, Object> event) {
            if (previous == null || !"Query".equals(event.get("Event_type"))
                    || previous.serverId() != PdkMysqlRetention.number(event.get("Server_id"))) throw unproven();
            if (event.get("Info") instanceof String info && info.startsWith("XA START ")) {
                throw new UnsupportedCheckpoint("MySQL XA transactions are not supported for row checkpoint replay");
            }
            if (!"BEGIN".equals(event.get("Info"))) throw unproven();
            return previous;
        }

        private void accept(long position, Map<Object, Object> event) {
            previous = null;
            Object type = event.get("Event_type");
            if ("Previous_gtids".equals(type)) {
                var prefix = intervals((String) event.get("Info"));
                precedingCovered = covered(prefix, recorded);
                prefix.forEach((source, ranges) -> lastInSource.put(source, lastGtid(ranges)));
            } else if ("Gtid".equals(type)) {
                acceptGtid(position, event);
            } else if ("Gtid_tagged".equals(type)) {
                throw new UnsupportedCheckpoint(TAGGED);
            } else if ("Anonymous_Gtid".equals(type)) {
                precedingCovered = false;
            }
        }

        private void acceptGtid(long position, Map<Object, Object> event) {
            var gtid = GTID.matcher((String) event.get("Info"));
            if (!gtid.matches()) {
                if (event.get("Info") instanceof String info && TAGGED_GTID_INFO.matcher(info).matches()) {
                    throw new UnsupportedCheckpoint(TAGGED);
                }
                throw unproven();
            }
            String source = gtid.group(1).toLowerCase(Locale.ROOT);
            long sequence = Long.parseLong(gtid.group(2));
            long eventServerId = PdkMysqlRetention.number(event.get("Server_id"));
            if (serverId == null || serverId == eventServerId) {
                previous = new Transaction(source, sequence, position, eventServerId,
                        lastInSource.getOrDefault(source, 0L), precedingCovered);
            }
            lastInSource.put(source, sequence);
            precedingCovered &= contains(recorded, source, sequence, sequence);
        }
    }

    private record Interval(long first, long last) {}

    private static long lastGtid(List<Interval> ranges) {
        return ranges.stream().mapToLong(Interval::last).max().orElse(0);
    }

    private static Map<String, List<Interval>> intervals(String encoded) {
        Map<String, List<Interval>> result = new HashMap<>();
        if (encoded == null || encoded.isBlank()) return result;
        for (String entry : encoded.split(",")) {
            String[] fields = entry.strip().split(":");
            if (fields.length < 2 || !SOURCE_UUID.matcher(fields[0]).matches()) throw unproven();
            var intervals = result.computeIfAbsent(fields[0].toLowerCase(Locale.ROOT), ignored -> new ArrayList<>());
            for (int index = 1; index < fields.length; index++) {
                if (TAG.matcher(fields[index]).matches()) throw new UnsupportedCheckpoint(TAGGED);
                String[] bounds = fields[index].split("-", -1);
                long first = Long.parseLong(bounds[0]);
                long last = Long.parseLong(bounds[bounds.length - 1]);
                if (bounds.length > 2 || first <= 0 || last < first) throw unproven();
                intervals.add(new Interval(first, last));
            }
        }
        return result;
    }

    private static boolean covered(Map<String, List<Interval>> prefix, Map<String, List<Interval>> recorded) {
        return prefix.entrySet().stream().allMatch(entry -> entry.getValue().stream()
                .allMatch(range -> contains(recorded, entry.getKey(), range.first(), range.last())));
    }

    private static boolean contains(Map<String, List<Interval>> set, String source, long first, long last) {
        return set.getOrDefault(source, List.of()).stream()
                .anyMatch(interval -> interval.first() <= first && interval.last() >= last);
    }

    private static long skip(Map<?, ?> coordinate, String key) {
        return coordinate.containsKey(key) ? PdkMysqlRetention.number(coordinate.get(key)) : 0;
    }

    private static String literal(String text) {
        return "CONVERT(X'" + HexFormat.of().formatHex(text.getBytes(StandardCharsets.UTF_8)) + "' USING utf8mb4)";
    }

    private static final class UnsupportedCheckpoint extends RuntimeException {
        private UnsupportedCheckpoint(String detail) {
            super(detail);
        }
    }

    private static IllegalArgumentException unproven() {
        return new IllegalArgumentException("unverified binlog transaction");
    }
}
