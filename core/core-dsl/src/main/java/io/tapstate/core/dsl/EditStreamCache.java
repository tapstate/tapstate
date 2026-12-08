package io.tapstate.core.dsl;

import java.util.Collection;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/** Shares rule results between node selections within one captured edit. */
public final class EditStreamCache<T> {
    private record Origin(String stream, String fingerprint) {}
    private record Operation(String statement, List<Integer> inputs) {}

    private final Map<Origin, T> origins = new HashMap<>();
    private final IdentityHashMap<T, Integer> tokens = new IdentityHashMap<>();
    private final Map<Operation, T> results = new HashMap<>();

    T origin(String stream, String fingerprint, T model) {
        return origins.computeIfAbsent(new Origin(stream, fingerprint), ignored -> model);
    }

    T apply(String statement, Collection<T> inputs, Supplier<T> derive) {
        // Identity tokens preserve input order without comparing or hashing a wide table's field maps.
        var ordered = inputs.stream().map(input -> tokens.computeIfAbsent(input, ignored -> tokens.size())).toList();
        return results.computeIfAbsent(new Operation(statement, ordered), ignored -> derive.get());
    }
}
