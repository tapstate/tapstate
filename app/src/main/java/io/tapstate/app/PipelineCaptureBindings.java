package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.*;
import java.util.*;

/** Immutable original capture results consumed by one deferred Pipeline topology. */
record PipelineCaptureBindings(ExecutionFence original,Map<String,LoggedSource> logged,Map<String,DirectSourceRun> direct,
        Map<String,SnapshotOnlySource> snapshots,boolean freshFullLoad,PipelinePreparationInputs authoring,Set<String> sampledSources,
        Map<String,List<ScopedNestReplicaLookups.SnapshotInput>> nestSnapshots) {
    PipelineCaptureBindings(ExecutionFence original, Map<String,LoggedSource> logged, Map<String,DirectSourceRun> direct,
            Map<String,SnapshotOnlySource> snapshots, boolean freshFullLoad, PipelinePreparationInputs authoring,
            Set<String> sampledSources) {
        this(original, logged, direct, snapshots, freshFullLoad, authoring, sampledSources, Map.of());
    }
    PipelineCaptureBindings(ExecutionFence original,Map<String,LoggedSource> logged,Map<String,DirectSourceRun> direct,
            Map<String,SnapshotOnlySource> snapshots,boolean freshFullLoad) {
        this(original,logged,direct,snapshots,freshFullLoad,null,Set.of());
    }
    record SnapshotOnlySource(String chain,Set<String> tables,long epoch) {
        SnapshotOnlySource {
            Objects.requireNonNull(chain,"chain"); tables=Set.copyOf(tables);
            if (chain.isBlank() || tables.isEmpty() || tables.stream().anyMatch(String::isBlank) || epoch<1 || epoch==Long.MAX_VALUE)
                throw new IllegalArgumentException("a bounded source requires its original selection and snapshot order");
        }
    }
    PipelineCaptureBindings(ExecutionFence original,Map<String,LoggedSource> logged,Map<String,DirectSourceRun> direct,boolean freshFullLoad) {
        this(original,logged,direct,Map.of(),freshFullLoad);
    }
    PipelineCaptureBindings(ExecutionFence original,Map<String,LoggedSource> logged,boolean freshFullLoad) {
        this(original,logged,Map.of(),Map.of(),freshFullLoad);
    }
    record LoggedSource(SrsConsumerRun run,long snapshotEpoch,Map<String,Long> recoveryAfter,
            String canonicalChainId, String captureId) implements java.io.Serializable {
        LoggedSource(SrsConsumerRun run,long snapshotEpoch,Map<String,Long> recoveryAfter,String canonicalChainId) {
            this(run,snapshotEpoch,recoveryAfter,canonicalChainId,
                    io.tapstate.core.model.canonical.SourceCaptureIdentity.sharedCapture(run.miningChainId()));
        }
        LoggedSource(SrsConsumerRun run,long snapshotEpoch,Map<String,Long> recoveryAfter) {
            this(run,snapshotEpoch,recoveryAfter,run.miningChainId());
        }
        LoggedSource {
            Objects.requireNonNull(run,"run");Objects.requireNonNull(canonicalChainId,"canonicalChainId"); recoveryAfter = Map.copyOf(recoveryAfter);
            if (snapshotEpoch < 1 || snapshotEpoch == Long.MAX_VALUE || recoveryAfter.isEmpty()
                    || canonicalChainId.isBlank() || captureId == null || captureId.isBlank()
                    || recoveryAfter.entrySet().stream().anyMatch(e -> e.getKey().isBlank() || e.getValue() < -1 || e.getValue() == Long.MAX_VALUE))
                throw new IllegalArgumentException("source binding requires original table recovery floors and snapshot order");
        }
    }
    PipelineCaptureBindings {
        Objects.requireNonNull(original,"original"); logged = Map.copyOf(logged); direct = Map.copyOf(direct); snapshots=Map.copyOf(snapshots);
        sampledSources=Set.copyOf(sampledSources);
        var sources=new HashSet<>(logged.keySet());sources.addAll(direct.keySet());sources.addAll(snapshots.keySet());
        if(!sampledSources.isEmpty() && (authoring==null || !sources.containsAll(sampledSources)))throw refused();
        if (original.scope() == null) throw new IllegalArgumentException("capture bindings require a physical Pipeline scope");
        if (!Collections.disjoint(logged.keySet(),direct.keySet()) || !snapshots.isEmpty() && (!logged.isEmpty() || !direct.isEmpty())
                || snapshots.values().stream().map(SnapshotOnlySource::epoch).distinct().count()>1) throw refused();
        requireDirectBindings(original, direct);
        nestSnapshots = validateNestSnapshots(freshFullLoad, logged, nestSnapshots);
        for (var entry : logged.entrySet()) {
            var run = entry.getValue().run();
            if (!entry.getKey().equals(run.sourceId()) || !original.equals(new ExecutionFence(run.scope(),run.originalClaim()))) throw refused();
        }
    }

    private static Map<String, List<ScopedNestReplicaLookups.SnapshotInput>> validateNestSnapshots(
            boolean freshFullLoad, Map<String, LoggedSource> logged,
            Map<String, List<ScopedNestReplicaLookups.SnapshotInput>> nestSnapshots) {
        if (!freshFullLoad && !nestSnapshots.isEmpty()) throw refused();
        var admitted = new LinkedHashMap<String, List<ScopedNestReplicaLookups.SnapshotInput>>();
        nestSnapshots.forEach((owner, children) -> {
            if (owner.isBlank() || children.isEmpty()) throw refused();
            var ordinals = new HashSet<Integer>();
            for (var child : children) {
                var input = child.replica();
                var source = logged.get(input.run().sourceId());
                if (source == null || !source.run().equals(input.run()) || !source.captureId().equals(input.binding())
                        || source.snapshotEpoch() != child.epoch()
                        || !Objects.equals(source.recoveryAfter().get(input.table()), input.floor())
                        || !ordinals.add(child.inboundOrdinal())) throw refused();
            }
            admitted.put(owner, List.copyOf(children));
        });
        return Map.copyOf(admitted);
    }

    private static void requireDirectBindings(
            ExecutionFence original, Map<String, DirectSourceRun> direct) {
        for (var entry : direct.entrySet()) {
            if (!entry.getKey().equals(entry.getValue().context().sourceId())
                    || !original.equals(entry.getValue().execution())) throw refused();
        }
    }

    LoggedSource require(String sourceId,String chain,String table) {
        var source = logged.get(sourceId);
        if (source == null || !source.run().miningChainId().equals(chain) || !source.recoveryAfter().containsKey(table)) throw refused();
        return source;
    }
    Set<String> replicaCoveredTables(String sourceId) {
        return nestSnapshots.values().stream().flatMap(List::stream)
                .map(ScopedNestReplicaLookups.SnapshotInput::replica)
                .filter(input -> input.run().sourceId().equals(sourceId))
                .map(ScopedNestReplicaLookups.Input::table)
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
    }

    DirectSourceRun requireDirect(String sourceId,String channel,String table) {
        var source = direct.get(sourceId);
        if (source == null || !source.context().channelId().equals(channel) || !source.tables().contains(table)) throw refused();
        return source;
    }
    SnapshotOnlySource requireSnapshot(String sourceId,String chain,String table) {
        var source=snapshots.get(sourceId);
        if (source==null || !source.chain().equals(chain) || !source.tables().contains(table)) throw refused(); return source;
    }
    String bufferKey(String sourceId) {
        if (!logged.containsKey(sourceId) && !direct.containsKey(sourceId) && !snapshots.containsKey(sourceId)) throw refused();
        return bufferKey(original,sourceId);
    }
    static String bufferKey(ExecutionFence original,String sourceId) {
        return "capture-"+original.operatorExecutionKey()+"-"+io.tapstate.core.model.canonical.CanonicalHash.ofText(sourceId);
    }
    private static TapstateException refused() { return new TapstateException(IoError.PIPELINE_INTENT_FENCED,Map.of(),null); }
}
