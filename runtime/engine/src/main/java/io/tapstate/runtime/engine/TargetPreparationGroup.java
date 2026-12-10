package io.tapstate.runtime.engine;

import com.hazelcast.jet.core.ProcessorMetaSupplier.Context;
import io.tapstate.spi.sink.TargetKeyConstraints;
import java.io.Serializable;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/** Cross-sink discovery runs once on the coordinator, before any of these targets can be cleared. */
record TargetPreparationGroup(List<Selected> selected) implements Serializable {
    record Selected(String node, Map<String, SinkTarget> streams, PreparesTargets preparation) implements Serializable {}

    @SuppressWarnings("unchecked")
    Map<String, PreparesTargets.VerifiedPreparation> verify(Context context) {
        var cache = context.hazelcastInstance().getUserContext();
        var started = new CompletableFuture<Map<String, PreparesTargets.VerifiedPreparation>>();
        var running = (CompletableFuture<Map<String, PreparesTargets.VerifiedPreparation>>)
                cache.putIfAbsent(key(context), started);
        if (running == null) {
            try {
                var prepared = new LinkedHashMap<String, PreparesTargets.VerifiedPreparation>();
                for (var sink : selected) {
                    var checks = TargetPreparationStart.checks(sink.node(), sink.streams());
                    if (sink.preparation() == null || !sink.preparation().supportsSelectedKeyVerification()) {
                        checks.values().iterator().next().accept(TargetKeyConstraints.unknown());
                        throw new IllegalStateException("sink cannot verify selected keys before full load");
                    }
                    prepared.put(sink.node(), sink.preparation().verifyBeforePeerClear(context.hazelcastInstance(), checks));
                }
                started.complete(Map.copyOf(prepared));
            } catch (Throwable failure) {
                started.completeExceptionally(failure);
            }
            running = started;
        }
        try {
            return running.join();
        } catch (CompletionException failure) {
            if (failure.getCause() instanceof RuntimeException cause) throw cause;
            if (failure.getCause() instanceof Error cause) throw cause;
            throw failure;
        }
    }

    void forget(Context context) {
        context.hazelcastInstance().getUserContext().remove(key(context));
    }

    private static String key(Context context) {
        return TargetPreparationGroup.class.getName() + "." + context.jobId() + "." + context.executionId();
    }
}
