package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.validation.ValidationKey;
import io.tapstate.core.validation.ValidationKeyBinding;
import io.tapstate.core.validation.ValidationValues;
import io.tapstate.runtime.engine.nest.NestBinding;
import io.tapstate.spi.store.SourceTable;
import io.tapstate.spi.store.ValidationRowCursor;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

/** Compare complete old-to-new key pairs. Either set of keys alone can hide a swap. */
final class StoppedKeyPairs implements AutoCloseable {
    static final ValidationValues.Limits LIMITS = new ValidationValues.Limits(64 * 1024, 8192, 32);
    private final String pipeline;
    private final NestBinding.OutputTarget target;
    private final ValidationKeyBinding original;
    private final ValidationKeyBinding proposed;
    private final ValidationKeyBinding history;
    private final ValidationSortedRows expected;
    private final Runnable guard;

    StoppedKeyPairs(String pipeline, NestBinding.OutputTarget target, List<String> candidate,
            SourceTable model, Runnable guard, long chunkBytes) {
        this.pipeline = pipeline;
        this.target = target;
        this.guard = guard;
        if (!target.table().equals(model.name())) throw mismatch();
        var fields = ValidationKeyMetadata.describe(model).fields();
        original = binding(fields, target.key());
        proposed = binding(fields, candidate);
        // A later CDC move uses the other unique columns from this same before image for ordering.
        var columns = historyColumns(target, candidate);
        if (columns.size() > ValidationKey.MAX_COMPONENTS) throw mismatch();
        history = binding(fields, columns);
        expected = new ValidationSortedRows(row -> key(original, row), LIMITS, guard, chunkBytes);
    }

    private ValidationKeyBinding binding(Map<String, ValidationKeyBinding.Component> fields, List<String> names) {
        var components = names.stream().map(name -> {
            var component = fields.get(name);
            if (component == null || component.numericPolicy() != ValidationKeyBinding.NumericPolicy.EXACT_ONLY) {
                throw mismatch();
            }
            return component;
        }).toList();
        return new ValidationKeyBinding(target.node(), components, Set.of(), LIMITS);
    }

    static List<String> historyColumns(NestBinding.OutputTarget target, List<String> candidate) {
        return Stream.of(target.key(), candidate, target.conflicts()).flatMap(List::stream).distinct().toList();
    }

    List<ValidationKeyBinding.Component> projection() { return history.components(); }

    void accept(Map<String, Object> image) {
        var selected = new LinkedHashMap<String, Object>();
        for (var component : projection()) {
            var name = component.path().getFirst();
            selected.put(name, ConvertedValue.unwrap(image.get(name)));
        }
        expected.append(ValidationValues.ownRow(selected, LIMITS));
    }

    void verify(ValidationRowCursor rows) {
        try (var actual = new ValidationSortedRows(rows, row -> key(original, row), LIMITS, guard, ValidationSortedRows.CHUNK_BYTES);
                var candidates = new ValidationSortedRows(row -> key(proposed, row), LIMITS, guard, ValidationSortedRows.CHUNK_BYTES)) {
            ValidationKey previous = null;
            for (var next = expected.next(); next.isPresent(); next = expected.next()) {
                try (var before = next.orElseThrow(); var after = actual.next().orElseThrow(this::mismatch)) {
                    var oldKey = key(original, before.values());
                    if (oldKey.equals(previous) || !key(history, before.values()).equals(key(history, after.values()))) {
                        throw mismatch();
                    }
                    previous = oldKey;
                    candidates.append(before.values());
                }
            }
            try (var extra = actual.next().orElse(null)) {
                if (extra != null) throw mismatch();
            }
            // Sorting by the old key only proves uniqueness of that key.
            previous = null;
            for (var next = candidates.next(); next.isPresent(); next = candidates.next()) {
                try (var row = next.orElseThrow()) {
                    var newKey = key(proposed, row.values());
                    if (newKey.equals(previous)) throw mismatch();
                    previous = newKey;
                }
            }
        }
    }

    private ValidationKey key(ValidationKeyBinding binding, ValidationValues.Row row) {
        if (binding.read(row) instanceof ValidationKeyBinding.Bound bound) return bound.key();
        throw mismatch();
    }

    private TapstateException mismatch() {
        return StoreBackedDagSource.unverifiedSelection(pipeline, target.node(), target.table());
    }

    @Override public void close() { expected.close(); }
}
