package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.runtime.engine.ReplayFloor;
import io.tapstate.runtime.engine.ReplayFloorFactory;
import io.tapstate.spi.store.SrsConsumerProgress;
import io.tapstate.spi.store.SrsConsumerRun;
import java.util.*;
import java.util.function.Function;

/** Operator reclamation uses the same original consumer and table as its sink acknowledgement. */
final class ScopedSrsReplayFloorFactory implements ReplayFloorFactory {
    private static final long serialVersionUID = 1L;
    private final Map<String,ScopedSrsSinkAckFactory.Source> sources;
    private final Map<String,ScopedDirectSinkAckFactory.Source> direct;
    ScopedSrsReplayFloorFactory(Map<String,ScopedSrsSinkAckFactory.Source> sources) { this(sources,Map.of()); }
    ScopedSrsReplayFloorFactory(Map<String,ScopedSrsSinkAckFactory.Source> sources,Map<String,ScopedDirectSinkAckFactory.Source> direct) {
        this.sources = Map.copyOf(sources); this.direct = Map.copyOf(direct);
        if (!Collections.disjoint(sources.keySet(),direct.keySet())) throw new IllegalArgumentException("replay source kinds overlap");
    }
    @Override public ReplayFloor resolve(HazelcastInstance member) {
        var bound = new HashMap<SrsConsumerRun,ScopedSrsConsumerAccess.Bound>();
        sources.values().forEach(source -> bound.computeIfAbsent(source.run(),run -> ScopedSrsConsumerAccess.bind(member,run)));
        var privateBound = new HashMap<DirectSourceRun,ScopedDirectSinkAckFactory.Bound>();
        direct.values().forEach(source -> privateBound.computeIfAbsent(source.run(),run -> ScopedDirectSinkAckFactory.bind(member,run)));
        ReplayFloor directFloor = stream -> {
            var privateSource = direct.get(stream);
            if (privateSource != null) {
                var cursor=privateBound.get(privateSource.run()).progress().cursor();
                var settled=cursor.sinkAcked();var delivered=cursor.sinkAckedByTable().get(privateSource.table());
                if(settled==null || delivered==null)return Optional.empty();
                // A renamed baseline or empty source batch proves no new delivery on this table.
                return Optional.of(delivered.order().compareTo(settled.order())<0?delivered.order():settled.order());
            }
            return Optional.empty();
        };
        return new ReplayFloor() {
            @Override public Optional<SourceOrder> of(String stream) {
                return floorOf(stream, run -> bound.get(run).progress(), directFloor);
            }

            @Override public ReplayFloor forReleaseSweep() {
                // An older durable floor can defer reclamation until the next sweep.
                var observed = new HashMap<SrsConsumerRun,SrsConsumerProgress>();
                return stream -> floorOf(stream, run -> {
                    var access = bound.get(run);
                    var progress = observed.get(run);
                    if (progress != null) {
                        access.requireActive().run();
                        return progress;
                    }
                    progress = access.progress();
                    observed.put(run, progress);
                    return progress;
                }, directFloor);
            }
        };
    }

    private Optional<SourceOrder> floorOf(String stream, Function<SrsConsumerRun,SrsConsumerProgress> progress,
                                          ReplayFloor directFloor) {
        var source = sources.get(stream);
        if (source == null) return directFloor.of(stream);
        return Optional.ofNullable(progress.apply(source.run()).cursor().sinkAckedByTable().get(source.table()))
                .map(ChainPosition::order);
    }
}
