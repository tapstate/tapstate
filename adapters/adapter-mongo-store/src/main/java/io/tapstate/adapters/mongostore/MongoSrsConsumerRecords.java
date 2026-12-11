package io.tapstate.adapters.mongostore;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.ConsumerOffset;
import io.tapstate.spi.store.ConsumerProgressKind;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SourceBindingIdentity;
import io.tapstate.spi.store.SrsConsumerContext;
import io.tapstate.spi.store.SrsConsumerKey;
import io.tapstate.spi.store.SrsConsumerMembership;
import io.tapstate.spi.store.SrsConsumerProgress;
import io.tapstate.spi.store.SrsSnapshotPin;
import io.tapstate.spi.store.SrsModelKey;
import io.tapstate.spi.store.SrsConsumerWriterRun;
import io.tapstate.spi.store.WriterProgress;
import io.tapstate.spi.store.WriterFrontier;
import org.bson.Document;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;

/** Strict current membership and cursor formats; driver values never cross either resource's port. */
final class MongoSrsConsumerRecords {
    private final CacheBusinessScope scope;
    MongoSrsConsumerRecords(CacheBusinessScope scope) { this.scope = scope; }

    Document id(SrsConsumerKey key) {
        return new Document("cacheIncarnation", scope.cacheIncarnation()).append("chain", key.miningChainId()).append("consumer", key.consumerId());
    }
    Document chain(String chain) {
        return new Document("_id.cacheIncarnation", scope.cacheIncarnation()).append("_id.chain", chain);
    }
    Document membership(SrsConsumerMembership value) {
        var context = value.context(); var key = context.key();
        var identity = value.sourceIdentity();
        var row = new Document("_id", id(key)).append("formatVersion", identity == null ? 1 : 2)
                .append("pipelineId", key.pipelineId()).append("sourceId", key.sourceId())
                .append("stateGeneration", context.stateGeneration()).append("revision", value.revision())
                .append("detached", value.detached()).append("tables", sorted(value.tables()))
                .append("commandFence", WorkloadClaimDocuments.stored(value.commandFence()));
        if (identity != null) row.append("savedSource", new Document("id", identity.sourceId())
                .append("incarnation", identity.incarnation()).append("bindingRevision", identity.bindingRevision()));
        return hash(row);
    }
    SrsConsumerMembership membership(Document row) {
        try {
            boolean namedSource = Integer.valueOf(2).equals(row.get("formatVersion"));
            if (!namedSource && !Integer.valueOf(1).equals(row.get("formatVersion"))
                    || !(row.get("stateGeneration") instanceof Long generation)
                    || !(row.get("revision") instanceof Long revision) || !(row.get("detached") instanceof Boolean detached)) throw unreadable();
            SourceBindingIdentity identity = null;
            if (namedSource) {
                var source = row.get("savedSource", Document.class);
                identity = new SourceBindingIdentity(source.getString("id"), source.getString("incarnation"),
                        source.getLong("bindingRevision"));
            }
            Document id = row.get("_id", Document.class);
            var key = new SrsConsumerKey(id.getString("chain"), row.getString("pipelineId"), row.getString("sourceId"));
            if (!id(key).equals(id)) throw unreadable();
            var fence = WorkloadClaimDocuments.readPipeline(row.get("commandFence", Document.class));
            if (!scope.clusterId().equals(fence.key().clusterId())) throw unreadable();
            var result = new SrsConsumerMembership(new SrsConsumerContext(key, generation), revision, detached, stringSet(row.get("tables")), fence, identity);
            if (!membership(result).equals(row)) throw unreadable();
            return result;
        } catch (IllegalArgumentException | NullPointerException | ClassCastException invalid) { throw unreadable(); }
    }

    record Cursor(ConsumerOffset value, long revision, SrsSnapshotPin snapshot, SrsConsumerWriterRun writerRun,Map<String,Long> ringDoneThrough) {}

    Document cursor(SrsConsumerMembership membership, ConsumerOffset value, long revision) { return cursor(membership, value, revision, null); }
    Document cursor(SrsConsumerMembership membership, ConsumerOffset value, long revision, SrsSnapshotPin snapshot) {
        return cursor(membership,value,revision,snapshot,null);
    }
    Document cursor(SrsConsumerMembership membership, ConsumerOffset value, long revision, SrsSnapshotPin snapshot,SrsConsumerWriterRun writerRun) {
        return cursor(membership,value,revision,snapshot,writerRun,confirmedFloors(value,Map.of(),writerRun));
    }
    Document cursor(SrsConsumerMembership membership, ConsumerOffset value, long revision, SrsSnapshotPin snapshot,SrsConsumerWriterRun writerRun,Map<String,Long> done) {
        new SrsConsumerProgress(membership.context(), membership.revision(), revision, value, snapshot,writerRun,done);
        if (writerRun != null && !scope.clusterId().equals(writerRun.commandFence().key().clusterId())) throw unreadable();
        if (revision < 0 || revision == Long.MAX_VALUE || membership.detached()
                || !value.pipelineId().equals(membership.context().key().consumerId()) || value.progressKind() != ConsumerProgressKind.SRS) throw unreadable();
        var read = new ArrayList<Document>();
        for (String table : sorted(value.perTableSeq().keySet())) read.add(new Document("table", table).append("sequence", value.perTableSeq().get(table)));
        var acked = new ArrayList<Document>();
        for (String table : sorted(value.sinkAckedByTable().keySet())) acked.add(new Document("table", table).append("position", bound(value.sinkAckedByTable().get(table))));
        Document progress = new Document("perTableSeq", read).append("sinkAcked", position(value.sinkAcked()))
                .append("snapshotCompletedTables", sorted(Set.copyOf(value.snapshotCompletedTables()))).append("cdcStartPosition", value.cdcStartPosition())
                .append("snapshotEpoch", value.snapshotEpoch()).append("sinkAckedByTable", acked).append("progressKind", "SRS");
        var floors = new ArrayList<Document>();
        for (String table : sorted(done.keySet())) floors.add(new Document("table",table).append("sequence",done.get(table)));
        return hash(new Document("_id", id(membership.context().key())).append("formatVersion", 1)
                .append("stateGeneration", membership.context().stateGeneration()).append("membershipRevision", membership.revision())
                .append("progressRevision", revision).append("progress", progress).append("snapshot", snapshot(snapshot)).append("writerRun",writerRun(writerRun)).append("ringDoneThrough",floors));
    }
    Cursor cursor(SrsConsumerMembership membership, Document row) {
        try {
            if (row == null || !row.keySet().equals(Set.of("_id", "formatVersion", "stateGeneration", "membershipRevision", "progressRevision", "progress", "snapshot", "writerRun", "ringDoneThrough", "contentHash"))) throw unreadable();
            cursorIdentity(membership,row);
            long revision=row.getLong("progressRevision");
            Document progress = row.get("progress", Document.class);
            if (!progress.keySet().equals(Set.of("perTableSeq", "sinkAcked", "snapshotCompletedTables", "cdcStartPosition", "snapshotEpoch", "sinkAckedByTable", "progressKind"))
                    || !"SRS".equals(progress.get("progressKind")) || !(progress.get("snapshotEpoch") instanceof Long epoch)
                    || (progress.get("cdcStartPosition") != null && !(progress.get("cdcStartPosition") instanceof String))) throw unreadable();
            var read = new HashMap<String, Long>();
            for (Document entry : documents(progress.get("perTableSeq"))) {
                if (!entry.keySet().equals(Set.of("table", "sequence")) || !(entry.get("table") instanceof String table) || table.isBlank()
                        || !(entry.get("sequence") instanceof Long sequence) || sequence < -1 || sequence == Long.MAX_VALUE
                        || read.put(table, sequence) != null) throw unreadable();
            }
            var acked = new HashMap<String, ChainPosition>();
            for (Document entry : documents(progress.get("sinkAckedByTable"))) {
                if (!entry.keySet().equals(Set.of("table", "position")) || !(entry.get("table") instanceof String table) || table.isBlank()
                        || acked.put(table, bound(entry.get("position", Document.class))) != null || acked.get(table) == null) throw unreadable();
            }
            var value = new ConsumerOffset(membership.context().key().consumerId(), read, position(progress.get("sinkAcked", Document.class)),
                    sorted(stringSet(progress.get("snapshotCompletedTables"))), progress.getString("cdcStartPosition"), epoch, acked, ConsumerProgressKind.SRS);
            SrsSnapshotPin snapshot = snapshot(row.get("snapshot", Document.class));
            SrsConsumerWriterRun writerRun = writerRun(row.get("writerRun",Document.class));
            var done = new HashMap<String,Long>();
            for (Document entry : documents(row.get("ringDoneThrough"))) {
                if (!entry.keySet().equals(Set.of("table","sequence")) || !(entry.get("table") instanceof String table) || table.isBlank()
                        || !(entry.get("sequence") instanceof Long sequence) || sequence < -1 || sequence == Long.MAX_VALUE
                        || done.put(table,sequence) != null) throw unreadable();
            }
            if (!read.keySet().containsAll(membership.tables()) || !done.equals(confirmedFloors(value,done,writerRun))
                    || !cursor(membership, value, revision, snapshot,writerRun,done).equals(row)) throw unreadable();
            return new Cursor(value, revision, snapshot,writerRun,Map.copyOf(done));
        } catch (IllegalArgumentException | NullPointerException | ClassCastException invalid) { throw unreadable(); }
    }

    /** Fixed cursor coordinates can be checked without materializing its private progress payload. */
    void cursorIdentity(SrsConsumerMembership membership, Document row) {
        if (row == null || !Integer.valueOf(1).equals(row.get("formatVersion"))
                || !(row.get("progressRevision") instanceof Long revision) || revision < 0 || revision == Long.MAX_VALUE
                || !Long.valueOf(membership.context().stateGeneration()).equals(row.get("stateGeneration"))
                || !Long.valueOf(membership.revision()).equals(row.get("membershipRevision"))
                || !id(membership.context().key()).equals(row.get("_id"))) throw unreadable();
    }
    /** Keep the physical ring place even if a later durable bound ends a whole prior epoch. */
    static Map<String,Long> confirmedFloors(ConsumerOffset cursor,Map<String,Long> retained) {
        var result = new HashMap<>(retained);
        cursor.sinkAckedByTable().forEach((table,position) -> {
            if (!ambiguousBoundary(position)) finiteFloor(result, table, position.order());
        });
        return Map.copyOf(result);
    }

    static Map<String,Long> confirmedFloors(ConsumerOffset cursor,Map<String,Long> retained,SrsConsumerWriterRun writers) {
        var result = new HashMap<>(confirmedFloors(cursor,retained));
        if (writers != null) for (String table : writers.expected().keySet()) {
            var landed = WriterFrontier.landed(writers.withSnapshotEpoch(null),table);
            if (landed.isPresent() && passedSnapshot(cursor,landed.get()) && landed.get().resumableAt() != null)
                finiteFloor(result,table,landed.get().resumableAt().order());
        }
        return Map.copyOf(result);
    }
    static Map<String,Long> reportedFloor(ConsumerOffset cursor,Map<String,Long> retained,SrsConsumerWriterRun writers,
            String table,WriterProgress report,Predicate<SourceOrder> provesPhysicalBoundary) {
        var result = new HashMap<>(confirmedFloors(cursor,retained,writers));
        var landed = WriterFrontier.landed(writers.withSnapshotEpoch(null),table);
        if (landed.isEmpty() || !passedSnapshot(cursor, landed.get())) return Map.copyOf(result);

        var durable = landed.get().durableThrough();
        var reported = report.durableThrough();
        if (reported.compareTo(durable) <= 0) {
            confirmPhysicalFloor(result, table, reported, provesPhysicalBoundary);
        }
        // A higher report can make another writer's ceiling durable for the whole table.
        if (durable.seq() == SourceOrder.MAX_FRONTIER_SEQUENCE && !durable.equals(reported)) {
            confirmPhysicalFloor(result, table, durable, provesPhysicalBoundary);
        }
        return Map.copyOf(result);
    }

    private static void confirmPhysicalFloor(Map<String,Long> result, String table, SourceOrder order,
            Predicate<SourceOrder> provesPhysicalBoundary) {
        if (order.epoch() > 0 && order.seq() > result.getOrDefault(table, -1L)
                && (order.seq() != SourceOrder.MAX_FRONTIER_SEQUENCE || provesPhysicalBoundary.test(order))) {
            finiteFloor(result, table, order);
        }
    }

    static boolean ambiguousBoundary(ChainPosition position) {
        return position != null && position.token() == null && position.order().seq() == SourceOrder.MAX_FRONTIER_SEQUENCE;
    }
    private static boolean passedSnapshot(ConsumerOffset cursor,WriterFrontier.Landed landed) {
        return cursor.snapshotEpoch() == 0 || WriterFrontier.passedLoad(landed,cursor.snapshotEpoch());
    }
    private static void finiteFloor(Map<String,Long> result,String table,SourceOrder order) {
        if (order.epoch() > 0 && order.seq() >= 0 && order.seq() < Long.MAX_VALUE) result.merge(table,order.seq(),Math::max);
    }

    private static Document writerRun(SrsConsumerWriterRun value) {
        if (value == null) return null;
        var expected = new ArrayList<Document>(); var progress = new ArrayList<Document>();
        for (String table : sorted(value.expected().keySet())) {
            expected.add(new Document("table",table).append("writers",value.expected().get(table)));
            var writers = new ArrayList<Document>();
            for (String writer : sorted(value.progress().getOrDefault(table,Map.of()).keySet())) {
                var point = value.progress().get(table).get(writer);
                writers.add(new Document("writer",writer).append("durableThrough",order(point.durableThrough()))
                        .append("lastTokened",position(point.lastTokened())));
            }
            if (!writers.isEmpty()) progress.add(new Document("table",table).append("writers",writers));
        }
        return new Document("membershipRevision",value.membershipRevision()).append("commandFence",WorkloadClaimDocuments.stored(value.commandFence()))
                .append("runId",value.runId()).append("expected",expected).append("progress",progress);
    }
    private static SrsConsumerWriterRun writerRun(Document row) {
        if (row == null) return null;
        if (!row.keySet().equals(Set.of("membershipRevision","commandFence","runId","expected","progress"))
                || !(row.get("membershipRevision") instanceof Long revision) || !(row.get("runId") instanceof String runId)) throw unreadable();
        var expected = new HashMap<String,List<String>>();
        for (Document entry : documents(row.get("expected"))) {
            if (!entry.keySet().equals(Set.of("table","writers")) || !(entry.get("table") instanceof String table)
                    || !(entry.get("writers") instanceof List<?> writers) || writers.stream().anyMatch(writer -> !(writer instanceof String))
                    || expected.put(table,writers.stream().map(String.class::cast).toList()) != null) throw unreadable();
        }
        var progress = new HashMap<String,Map<String,WriterProgress>>();
        for (Document entry : documents(row.get("progress"))) {
            if (!entry.keySet().equals(Set.of("table","writers")) || !(entry.get("table") instanceof String table)) throw unreadable();
            var writers = new HashMap<String,WriterProgress>();
            for (Document point : documents(entry.get("writers"))) {
                if (!point.keySet().equals(Set.of("writer","durableThrough","lastTokened")) || !(point.get("writer") instanceof String writer)
                        || writers.put(writer,new WriterProgress(order(point.get("durableThrough",Document.class)),position(point.get("lastTokened",Document.class)))) != null) throw unreadable();
            }
            if (writers.isEmpty() || progress.put(table,writers) != null) throw unreadable();
        }
        var result = new SrsConsumerWriterRun(revision,WorkloadClaimDocuments.readPipeline(row.get("commandFence",Document.class)),runId,expected,progress);
        if (!writerRun(result).equals(row)) throw unreadable();
        return result;
    }
    /** Durable bounds may end a prior epoch at MAX_VALUE; they are never physical recovery positions. */
    private static Document order(SourceOrder order) {
        if (order == null || order.epoch() < 0 || order.epoch() == Long.MAX_VALUE
                || order.seq() < -1 && order.seq() != SourceOrder.SNAPSHOT_SEQ) throw unreadable();
        return new Document("epoch",order.epoch()).append("sequence",order.seq());
    }
    private static SourceOrder order(Document row) {
        if (row == null || !row.keySet().equals(Set.of("epoch","sequence")) || !(row.get("epoch") instanceof Long epoch)
                || !(row.get("sequence") instanceof Long sequence)) throw unreadable();
        var result = new SourceOrder(epoch,sequence); if (!order(result).equals(row)) throw unreadable(); return result;
    }
    private static Document bound(ChainPosition position) {
        if (position == null) return null;
        if (position.token() != null) return position(position);
        return order(position.order()).append("token",null);
    }
    private static ChainPosition bound(Document row) {
        if (row == null) return null;
        if (!row.keySet().equals(Set.of("epoch","sequence","token"))) throw unreadable();
        if (row.get("token") != null) return position(row);
        var result = new ChainPosition(order(new Document("epoch",row.get("epoch")).append("sequence",row.get("sequence"))),null);
        if (!bound(result).equals(row)) throw unreadable(); return result;
    }

    private static Document snapshot(SrsSnapshotPin pin) {
        if (pin == null) return null;
        var models = new ArrayList<Document>();
        for (String table : sorted(pin.models().keySet())) models.add(new Document("table", table).append("model", MongoSrsModelStore.key(pin.models().get(table))));
        return new Document("snapshotEpoch", pin.snapshotEpoch()).append("sourcePosition", pin.sourcePosition()).append("models", models);
    }
    private static SrsSnapshotPin snapshot(Document row) {
        if (row == null) return null;
        if (!row.keySet().equals(Set.of("snapshotEpoch", "sourcePosition", "models")) || !(row.get("snapshotEpoch") instanceof Long epoch)
                || !(row.get("sourcePosition") instanceof String source)) throw unreadable();
        var models = new HashMap<String, SrsModelKey>();
        for (Document entry : documents(row.get("models"))) {
            if (!entry.keySet().equals(Set.of("table", "model")) || !(entry.get("table") instanceof String table)
                    || models.put(table, MongoSrsModelStore.readKey(entry.get("model", Document.class))) != null) throw unreadable();
        }
        var result = new SrsSnapshotPin(epoch, source, models);
        if (!snapshot(result).equals(row)) throw unreadable();
        return result;
    }
    ConsumerOffset initial(SrsConsumerKey key, Set<String> tables) {
        var positions = new HashMap<String, Long>(); tables.forEach(table -> positions.put(table, -1L));
        return new ConsumerOffset(key.consumerId(), positions, null, List.of(), null, 0L, Map.of(), ConsumerProgressKind.SRS);
    }
    ConsumerOffset include(ConsumerOffset before, Set<String> tables) {
        var positions = new HashMap<>(before.perTableSeq()); tables.forEach(table -> positions.putIfAbsent(table, -1L));
        return new ConsumerOffset(before.pipelineId(), positions, before.sinkAcked(), before.snapshotCompletedTables(), before.cdcStartPosition(),
                before.snapshotEpoch(), before.sinkAckedByTable(), before.progressKind());
    }
    private static Document position(ChainPosition value) {
        if (value == null) return null;
        SourceOrder order = value.order();
        if (order == null || order.epoch() < 1 || order.epoch() == Long.MAX_VALUE || order.seq() == Long.MAX_VALUE
                || (order.seq() < 0 && order.seq() != SourceOrder.SNAPSHOT_SEQ)) throw unreadable();
        return new Document("epoch", order.epoch()).append("sequence", order.seq()).append("token", value.token());
    }
    private static ChainPosition position(Document row) {
        if (row == null) return null;
        if (!row.keySet().equals(Set.of("epoch", "sequence", "token")) || !(row.get("epoch") instanceof Long epoch)
                || !(row.get("sequence") instanceof Long sequence) || (row.get("token") != null && !(row.get("token") instanceof String))) throw unreadable();
        var result = new ChainPosition(new SourceOrder(epoch, sequence), row.getString("token"));
        if (!position(result).equals(row)) throw unreadable();
        return result;
    }
    private static List<Document> documents(Object value) {
        if (!(value instanceof List<?> entries)) throw unreadable();
        var result = new ArrayList<Document>();
        for (Object entry : entries) { if (!(entry instanceof Document row)) throw unreadable(); result.add(row); }
        return result;
    }
    private static Set<String> stringSet(Object value) {
        if (!(value instanceof List<?> entries)) throw unreadable();
        var result = new TreeSet<String>();
        for (Object entry : entries) if (!(entry instanceof String text) || text.isBlank() || !result.add(text)) throw unreadable();
        if (!new ArrayList<>(result).equals(entries)) throw unreadable();
        return Set.copyOf(result);
    }
    private static List<String> sorted(Set<String> values) { return new ArrayList<>(new TreeSet<>(values)); }
    private static Document hash(Document row) { return row.append("contentHash", CanonicalHash.ofText(row.toJson())); }
    private static TapstateException unreadable() { return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "srs-consumer", "field", "membership-or-progress"), null); }
}
