package io.tapstate.spi.store;

import io.tapstate.core.common.TapstateErrorCode;
import io.tapstate.core.common.TapstateException;
import java.util.Map;
import java.util.Objects;

/** Internal storage-probe evidence containing only a fixed step, type categories and numeric codes. */
public final class StorageProbeFailure extends TapstateException {
    public enum Step { CONNECT, LIST_COLLECTIONS, TRANSACTIONAL_PERMISSIONS }
    public enum DriverType { SECURITY, COMMAND, TIMEOUT, OTHER, NONE }
    private final Step step;
    private final DriverType driverType;
    private final int driverCode;
    private final DriverType causeType;
    private final int causeCode;

    public StorageProbeFailure(TapstateErrorCode code, Map<String, Object> args, Step step,
            DriverType driverType, int driverCode, DriverType causeType, int causeCode) {
        super(code, args, null);
        this.step = Objects.requireNonNull(step);
        this.driverType = Objects.requireNonNull(driverType);
        this.driverCode = driverCode;
        this.causeType = Objects.requireNonNull(causeType);
        this.causeCode = causeCode;
    }
    public String evidence() {
        return "step=" + step + " driver_type=" + driverType + " driver_code=" + driverCode
                + " cause_type=" + causeType + " cause_code=" + causeCode;
    }
}
