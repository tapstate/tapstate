package io.tapstate.spi.sink;

import io.tapstate.core.common.TapstateException;

/** The sink completed the submitted call and can prove none of its writes landed. */
public final class SinkWriteNotApplied extends TapstateException {
    public SinkWriteNotApplied(TapstateException failure) {
        super(failure.code(), failure.args(), failure);
    }
}
