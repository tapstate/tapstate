package io.tapstate.spi.transform;

import io.tapstate.core.event.Envelope;

/** A filter that can report either image's visibility before an output operation is chosen. */
public interface RowFilter extends TransformPort {

    boolean visible(Envelope event, boolean earlierImage);
}
