package io.tapstate.app;

import com.hazelcast.config.Config;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.pdk.PdkApiLevels;
import io.tapstate.control.restapi.RuntimeVersion;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.ParallelismBudget;
import io.tapstate.runtime.engine.Engine;
import io.tapstate.runtime.srs.SnapshotBuffer;
import io.tapstate.spi.store.ClusterExecutionProfile;
import io.tapstate.spi.store.ContentHash;
import org.springframework.core.env.Environment;

import java.io.IOException;
import java.util.Map;
import java.util.TreeMap;

/** Computes compatibility from the resolved native member and the build that will execute on it. */
final class ExecutionProfileFactory {
    private ExecutionProfileFactory() { }

    static ClusterExecutionProfile create(ClusterProperties cluster, Config nativeConfig, SnapshotBuffer snapshot,
            int ringCapacity, Environment environment) {
        var inputs = new TreeMap<String, String>();
        long maximumHeap = Runtime.getRuntime().maxMemory();
        long minimumHeap = setting(environment, "tapstate.cluster.execution-profile.minimum-heap-bytes", 1);
        if (maximumHeap < minimumHeap || snapshot == null) throw invalid(null);
        inputs.put("version", RuntimeVersion.current());
        inputs.put("engine-build", fingerprint(Engine.class));
        inputs.put("pipeline-build", fingerprint(StoreBackedDagSource.class));
        inputs.put("cache-business-version", Integer.toString(MongoCacheDomain.CLUSTER_RECOVERY_BUSINESS_VERSION));
        inputs.put("pdk-level", Integer.toString(PdkApiLevels.ENGINE_LEVEL));
        inputs.put("profile-protocol", "2");
        inputs.put("deployment", cluster.getProfile().name());
        inputs.put("max-concurrent-rebuilds", Integer.toString(cluster.getMaxConcurrentRebuilds()));
        inputs.put("bootstrap-members", Integer.toString(cluster.getBootstrapMinMembers()));
        inputs.put("heap-tier", environment.getProperty("tapstate.cluster.execution-profile.heap-tier", "default"));
        inputs.put("minimum-heap-bytes", Long.toString(minimumHeap));
        inputs.put("maximum-heap-bytes", Long.toString(maximumHeap));
        inputs.put("cooperative-threads", Integer.toString(nativeConfig.getJetConfig().getCooperativeThreadCount()));
        inputs.put("edge-queue-capacity", Integer.toString(PlannedSinkResources.EDGE_QUEUE_RECORDS));
        inputs.put("ring-capacity", Integer.toString(ringCapacity));
        inputs.put("snapshot-handoff-capacity", Integer.toString(snapshot.capacity()));
        inputs.put("capture-batch-size", Integer.toString(io.tapstate.adapters.pdk.PdkCapturePort.deliveryBatchSize()));
        inputs.put("cdc-in-flight-batches", Integer.toString(io.tapstate.adapters.pdk.PdkCapturePort.cdcInFlightBatches()));
        inputs.put("snapshot-in-flight-batches", Integer.toString(io.tapstate.adapters.pdk.PdkCapturePort.snapshotInFlightBatches()));
        addLimit(inputs, environment, ParallelismBudget.MAX_LOCAL_PARALLELISM, ParallelismBudget.DEFAULTS.maxLocalParallelism());
        addLimit(inputs, environment, ParallelismBudget.MAX_BLOCKING_PROCESSORS_PER_MEMBER, ParallelismBudget.DEFAULTS.maxBlockingProcessorsPerMember());
        addLimit(inputs, environment, ParallelismBudget.MAX_CONNECTOR_INSTANCES_PER_MEMBER, ParallelismBudget.DEFAULTS.maxConnectorInstancesPerMember());
        addLimit(inputs, environment, ParallelismBudget.MAX_BUFFERED_RECORDS_PER_MEMBER, ParallelismBudget.DEFAULTS.maxBufferedRecordsPerMember());
        addLimit(inputs, environment, "cluster-capacity.processors", 1024);
        addLimit(inputs, environment, "cluster-capacity.blocking-processors", 128);
        addLimit(inputs, environment, "cluster-capacity.writers", 64);
        addLimit(inputs, environment, "cluster-capacity.connector-instances", 64);
        addLimit(inputs, environment, "cluster-capacity.buffered-records", 16_777_216);
        addLimit(inputs, environment, "cluster-capacity.edge-queue-records", 16_777_216);
        return new ClusterExecutionProfile(inputs);
    }

    private static void addLimit(Map<String, String> inputs, Environment environment, String property, long fallback) {
        inputs.put(property, Long.toString(setting(environment, "tapstate.execution." + property, fallback)));
    }

    private static long setting(Environment environment, String property, long fallback) {
        long value = environment.getProperty(property, Long.class, fallback);
        if (value < 1) throw invalid(null);
        return value;
    }

    private static String fingerprint(Class<?> component) {
        try (var bytes = component.getResourceAsStream(component.getSimpleName() + ".class")) {
            if (bytes == null) throw invalid(null);
            return ContentHash.of(bytes);
        } catch (IOException unreadable) { throw invalid(unreadable); }
    }

    private static TapstateException invalid(Throwable cause) {
        return new TapstateException(BootError.CLUSTER_PROFILE_INVALID, Map.of(), cause);
    }
}
