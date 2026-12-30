package io.tapstate.runtime.engine.nest;

import io.tapstate.core.event.SourceOrder;
import java.io.Serializable;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** One version of an input identity. A missing relation is an ordered withdrawal. */
public record NestMember(String chain, SourceOrder order, List<Object> owner, Map<String, Object> relation)
        implements Serializable {
    public NestMember {
        Objects.requireNonNull(chain);
        Objects.requireNonNull(order);
        owner = List.copyOf(owner);
    }
}
