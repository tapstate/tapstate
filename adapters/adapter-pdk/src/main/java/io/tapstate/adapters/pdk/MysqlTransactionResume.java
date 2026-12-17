package io.tapstate.adapters.pdk;

import io.tapdata.entity.utils.JsonParser;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.TapstateException;
import java.nio.charset.StandardCharsets;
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
    private static final String GTIDS = "gtids";
    private static final int PAGE_SIZE = 256;

    private MysqlTransactionResume() {}

    static Object forReplay(String connectorId, Object offset, JsonParser json, PdkMysqlRetention.Query query)
            throws InterruptedException {
        if (offset == null || !TYPE.equals(offset.getClass().getName())) return offset;
        try {
            Map<String, Object> document = json.fromJsonObject(json.toJson(offset));
            if (!(document.get("offset") instanceof Map<?, ?> offsets) || offsets.size() != 1) throw unproven();
            var partition = offsets.entrySet().iterator().next();
            var coordinate = (Map<?, ?>) JsonReader.parseUnique((String) partition.getValue());
            if (skip(coordinate, "event") == 0 && skip(coordinate, "row") == 0) return offset;
            // File-only checkpoints already address one event and do not request GTID auto-positioning.
            if (coordinate.get(GTIDS) == null || "".equals(coordinate.get(GTIDS))) return offset;
            String saved = (String) coordinate.get(GTIDS);
            var point = new PdkMysqlRetention.Point((String) coordinate.get("file"),
                    PdkMysqlRetention.number(coordinate.get("pos")), true);
            long recordedServerId = PdkMysqlRetention.number(coordinate.get("server_id"));
            var recorded = intervals(saved);
            var transaction = transactionAt(query, point, recordedServerId, recorded);
            if (canUseGtid(query, saved, transaction, recorded, recordedServerId)) return offset;

            // Request the verified GTID event by file so the server sends it independently of the
            // saved set. BEGIN still resets the event count at the original transaction boundary.
            // The earlier GTID event also lets subsequent row offsets retain the transaction identity.
            Map<Object, Object> replay = new LinkedHashMap<>(coordinate);
            replay.remove(GTIDS);
            replay.put("pos", transaction.position());
            document.put("offset", Map.of(partition.getKey(), json.toJson(replay)));
            return json.fromJson(json.toJson(document), offset.getClass());
        } catch (InterruptedException cancelled) {
            throw cancelled;
        } catch (Error fatal) {
            throw fatal;
        } catch (Throwable unavailable) {
            throw new TapstateException(ConnectorError.POSITION_UNREADABLE,
                    Map.of("connector", connectorId, "detail",
                            "cannot verify the original MySQL binlog transaction for the saved row checkpoint"), null);
        }
    }

    private static boolean canUseGtid(PdkMysqlRetention.Query query, String saved, Transaction transaction,
            Map<String, List<Interval>> recorded, long recordedServerId) throws Throwable {
        long last = lastGtid(recorded.getOrDefault(transaction.source(), List.of()));
        String transactionGtid = transaction.source() + ":" + transaction.sequence();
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
        if (recordedServerId != PdkMysqlRetention.number(server.get("source_id"))
                || !transaction.source().equalsIgnoreCase((String) server.get("source_uuid"))) throw unproven();
        if (transaction.sequence() > last && last != 0 && transaction.precedingCovered()
                && "ON".equals(server.get("gtid_mode"))
                && PdkMysqlRetention.number(server.get("owns_purged")) == 1) return true;

        // Readers started by file may know the preceding GTID without its entire older prefix.
        if (transaction.sequence() != last
                && (transaction.sequence() < last || last == 0 || transaction.precedingInSource() != last)) {
            throw unproven();
        }
        return false;
    }

    private record Transaction(String source, long sequence, long position,
            long precedingInSource, boolean precedingCovered) {}

    private static Transaction transactionAt(PdkMysqlRetention.Query query, PdkMysqlRetention.Point point,
            long serverId, Map<String, List<Interval>> recorded) throws Throwable {
        long from = 4;
        var history = new TransactionHistory(recorded, serverId);
        while (from <= point.position()) {
            var page = point.events(query, from, PAGE_SIZE);
            if (page.isEmpty()) throw unproven();
            for (var event : page) {
                long end = nextPosition(point, from, event);
                if (from == point.position()) return history.atBegin(event);
                history.accept(from, event);
                from = end;
                if (from > point.position()) throw unproven();
            }
        }
        throw unproven();
    }

    private static long nextPosition(PdkMysqlRetention.Point point, long from, Map<Object, Object> event) {
        long position = PdkMysqlRetention.number(event.get("Pos"));
        long end = PdkMysqlRetention.number(event.get("End_log_pos"));
        if (!point.file().equals(event.get("Log_name")) || position != from || end <= position) throw unproven();
        return end;
    }

    private static final class TransactionHistory {
        private final Map<String, List<Interval>> recorded;
        private final long serverId;
        private final Map<String, Long> lastInSource = new HashMap<>();
        private Transaction previous;
        private boolean precedingCovered;

        private TransactionHistory(Map<String, List<Interval>> recorded, long serverId) {
            this.recorded = recorded;
            this.serverId = serverId;
        }

        private Transaction atBegin(Map<Object, Object> event) {
            if (previous == null || !"Query".equals(event.get("Event_type"))
                    || !"BEGIN".equals(event.get("Info"))
                    || serverId != PdkMysqlRetention.number(event.get("Server_id"))) throw unproven();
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
            } else if ("Anonymous_Gtid".equals(type)) {
                precedingCovered = false;
            }
        }

        private void acceptGtid(long position, Map<Object, Object> event) {
            var gtid = GTID.matcher((String) event.get("Info"));
            if (!gtid.matches()) throw unproven();
            String source = gtid.group(1).toLowerCase(Locale.ROOT);
            long sequence = Long.parseLong(gtid.group(2));
            if (serverId == PdkMysqlRetention.number(event.get("Server_id"))) {
                previous = new Transaction(source, sequence, position,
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

    private static IllegalArgumentException unproven() {
        return new IllegalArgumentException("unverified binlog transaction");
    }
}
