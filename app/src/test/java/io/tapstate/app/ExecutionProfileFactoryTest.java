package io.tapstate.app;

import com.hazelcast.config.Config;
import io.tapstate.adapters.pdk.PdkCapturePort;
import io.tapstate.core.common.TapstateException;
import io.tapstate.runtime.srs.SnapshotBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.mock.env.MockEnvironment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ExecutionProfileFactoryTest {
    @Test void theProfileIncludesTheResolvedBootstrapAndConnectorBatchLimits() {
        var cluster = new ClusterProperties();
        cluster.setProfile(ClusterProperties.Profile.PRODUCTION_HA);
        cluster.setBootstrapMinMembers(3);
        var member = new Config();
        member.getJetConfig().setCooperativeThreadCount(4);
        var snapshot = new SnapshotBuffer(32);
        var environment = new MockEnvironment().withProperty("tapstate.execution.cluster-capacity.writers", "12");

        var original = ExecutionProfileFactory.create(cluster, member, snapshot, 64, environment);

        assertThat(original.inputs()).containsEntry("bootstrap-members", "3")
                .containsEntry("capture-batch-size", "1000")
                .containsEntry("cdc-in-flight-batches", Integer.toString(PdkCapturePort.cdcInFlightBatches()))
                .containsEntry("snapshot-in-flight-batches", Integer.toString(PdkCapturePort.snapshotInFlightBatches()))
                .containsEntry("cooperative-threads", "4").containsEntry("cluster-capacity.writers", "12");
        assertThat(ExecutionProfileFactory.create(cluster, member, snapshot, 64, environment)).isEqualTo(original);
        cluster.setBootstrapMinMembers(2);
        var changed = ExecutionProfileFactory.create(cluster, member, snapshot, 64, environment);
        assertThat(changed.inputs()).containsEntry("bootstrap-members", "2");
        assertThat(changed.hash()).isNotEqualTo(original.hash());
    }

    @ParameterizedTest
    @CsvSource({"tapstate.execution.cluster-capacity.writers, 0",
            "tapstate.cluster.execution-profile.minimum-heap-bytes, 9223372036854775807"})
    void aMemberCannotAdvertiseCapacityItCannotHonor(String property, String value) {
        var environment = new MockEnvironment().withProperty(property, value);
        var cluster = new ClusterProperties();
        var member = new Config();
        var snapshot = new SnapshotBuffer(32);

        assertThatThrownBy(() -> ExecutionProfileFactory.create(cluster, member, snapshot, 64, environment))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(BootError.CLUSTER_PROFILE_INVALID));
    }
}
