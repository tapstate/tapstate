package io.tapstate.spi.store;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import org.junit.jupiter.api.Test;

class StorageProbeFailureTest {
    @Test void carriesOnlyBoundedMetadataBesideTheExistingTypedFailure() {
        var failure = new StorageProbeFailure(IoError.STORE_UNAUTHORIZED, Map.of(), StorageProbeFailure.Step.CONNECT,
                StorageProbeFailure.DriverType.SECURITY, -4, StorageProbeFailure.DriverType.COMMAND, 18);
        assertThat(failure.code()).isEqualTo(IoError.STORE_UNAUTHORIZED);
        assertThat(failure.getCause()).isNull();
        assertThat(failure.evidence()).isEqualTo("step=CONNECT driver_type=SECURITY driver_code=-4 cause_type=COMMAND cause_code=18");
    }
}
