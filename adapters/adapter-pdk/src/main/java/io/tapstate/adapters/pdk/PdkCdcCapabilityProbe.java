package io.tapstate.adapters.pdk;

import io.tapdata.entity.utils.cache.KVMap;
import io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesRequest;
import io.tapdata.pdk.apis.entity.cdc.CdcEventCapabilitiesResult;
import io.tapdata.pdk.apis.entity.cdc.CdcStartPosition;
import io.tapdata.pdk.apis.entity.cdc.CdcStartPositionKind;
import io.tapstate.core.event.CdcEventCapability;
import io.tapstate.core.event.Op;
import io.tapstate.spi.capture.CaptureStart;

import java.time.Instant;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

final class PdkCdcCapabilityProbe {
    private PdkCdcCapabilityProbe() {}

    static CdcEventCapabilitiesRequest request(List<String> tables, CaptureStart start,
            Object offset, Instant cutoff, int batchSize) {
        var position = switch (start) {
            case CaptureStart.Present ignored -> new CdcStartPosition(CdcStartPositionKind.LATEST, null, offset);
            case CaptureStart.Earliest ignored -> new CdcStartPosition(CdcStartPositionKind.EARLIEST, null, offset);
            case CaptureStart.At at -> new CdcStartPosition(CdcStartPositionKind.TIMESTAMP, at.instant().toEpochMilli(), offset);
            case CaptureStart.Resume resume -> new CdcStartPosition(
                    resume.snapshotBoundary() ? CdcStartPositionKind.SNAPSHOT_BOUNDARY : CdcStartPositionKind.RESUME,
                    null, offset);
        };
        Map<String, Object> options = cutoff == null ? Map.of("batchSize", batchSize)
                : Map.of("batchSize", batchSize, "cutoffEpochMillis", cutoff.toEpochMilli());
        return new CdcEventCapabilitiesRequest(tables, CdcEventCapabilitiesRequest.STREAM_READ, position, options);
    }

    static Map<String, Map<Op, CdcEventCapability>> resolve(List<String> tables, CdcEventCapabilitiesResult result) {
        if (result == null || result.getSchemaVersion() != 1) return Map.of();
        var resolved = new LinkedHashMap<String, Map<Op, CdcEventCapability>>();
        for (String table : tables) {
            var evidence = result.getTableOverrides().getOrDefault(table, result.getDefaultCapabilities());
            var events = new EnumMap<Op, CdcEventCapability>(Op.class);
            add(events, Op.UPDATE, evidence.get("UPDATE"));
            add(events, Op.DELETE, evidence.get("DELETE"));
            if (!events.isEmpty()) resolved.put(table, Map.copyOf(events));
        }
        return Map.copyOf(resolved);
    }

    private static void add(Map<Op, CdcEventCapability> events, Op operation,
            io.tapdata.pdk.apis.entity.cdc.CdcEventCapability evidence) {
        if (evidence == null) return;
        var capability = new CdcEventCapability(CdcEventCapability.Emission.valueOf(evidence.getEmission().name()),
                CdcEventCapability.BeforeImage.valueOf(evidence.getBefore().name()));
        if (!CdcEventCapability.UNKNOWN.equals(capability)) events.put(operation, capability);
    }

    /** Reading a carried note here must not publish it into the new owner's state. */
    record ReadOnlyNotes(KVMap<Object> source) implements KVMap<Object> {
        @Override public Object get(String key) {
            return switch (source) {
                case ScopedDurableStateMap scoped -> scoped.read(key, false);
                case DurableStateMap durable -> durable.read(key, false);
                default -> source.get(key);
            };
        }

        @Override public void init(String name, Class<Object> type) { throw readOnly(); }
        @Override public void put(String key, Object value) { throw readOnly(); }
        @Override public Object putIfAbsent(String key, Object value) { throw readOnly(); }
        @Override public Object remove(String key) { throw readOnly(); }
        @Override public void clear() { throw readOnly(); }
        @Override public void reset() { throw readOnly(); }

        private static UnsupportedOperationException readOnly() {
            return new UnsupportedOperationException("CDC capability probes cannot write connector notes");
        }
    }
}
