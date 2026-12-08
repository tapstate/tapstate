package io.tapstate.app;

import io.tapstate.control.core.DraftModelRefresh.StageCheckpoint;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Physical row models consumed by a saved assembly. Evaluated only if the assembly itself changes. */
final class DraftAssemblyRows<T> {
    private final List<StageCheckpoint> checkpoints = new ArrayList<>();
    private final Map<String, Supplier<T>> inputs = new LinkedHashMap<>();

    private Consumer<DraftAssemblyRows<T>> prepare;

    DraftAssemblyRows(Consumer<DraftAssemblyRows<T>> prepare) { this.prepare = prepare; }

    private void prepare() {
        if (prepare != null) {
            prepare.accept(this);
            prepare = null;
        }
    }

    void add(String step, StageCheckpoint checkpoint, Supplier<T> input) {
        checkpoints.add(checkpoint);
        inputs.put(step, input);
    }

    List<StageCheckpoint> checkpoints() {
        prepare();
        return checkpoints;
    }

    Map<String, T> evaluate() {
        prepare();
        var models = new LinkedHashMap<String, T>();
        inputs.forEach((step, input) -> {
            var model = input.get();
            if (model != null) models.put(step, model);
        });
        return models;
    }
}
