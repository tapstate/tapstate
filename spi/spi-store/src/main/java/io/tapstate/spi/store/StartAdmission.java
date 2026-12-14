package io.tapstate.spi.store;

import io.tapstate.core.lifecycle.ObservationFailure;
import java.util.Objects;

/** Durable admission of the explicit start carried by one exact Pipeline intent revision. */
public record StartAdmission(Phase phase, ObservationFailure refusal) {
    public enum Phase {
        WAITING, EFFECTS_POSSIBLE, REFUSED
    }

    public static final StartAdmission WAITING = new StartAdmission(Phase.WAITING, null);
    public static final StartAdmission EFFECTS_POSSIBLE = new StartAdmission(Phase.EFFECTS_POSSIBLE, null);

    public StartAdmission {
        Objects.requireNonNull(phase, "phase");
        if ((phase == Phase.REFUSED) != (refusal != null)) {
            throw new IllegalArgumentException("only a refused start carries a refusal");
        }
    }
}
