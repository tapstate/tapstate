package io.tapstate.adapters.transform;

import io.tapstate.core.dsl.RowExpressions;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.spi.transform.RowFilter;
import java.util.List;

/**
 * The {@code filter} port: a CEL predicate keeps matching rows and retracts rows that stop matching.
 * The earlier row is evaluated as {@code after} for a rejected update; the original
 * operation and other envelope bindings still apply, so explicit operation filters are respected.
 * A {@code ddl} event bypasses the predicate because it carries no row.
 */
final class FilterPort implements RowFilter {

    private final RowExpressionProgram predicate;
    private final RowExpressions.RowInputs inputs;
    private final RowExpressionProgram partial;

    FilterPort(String expr) {
        this.predicate = RowExpressionProgram.predicate(expr);
        this.inputs = RowExpressions.rowInputs(expr);
        this.partial = inputs.supportsImageReplay() && inputs.columns().size() > 1
                ? RowExpressionProgram.partialPredicate(expr) : null;
    }

    @Override
    public List<Envelope> transform(Envelope event) {
        if (event.op() == Op.DDL) {
            return List.of(event);
        }
        if (visible(event, false)) {
            return List.of(event);
        }
        if (event.op() == Op.UPDATE && event.rowDelta() != null
                && (event.before() == null || event.before().isEmpty())) {
            // The original document had a stable key. Even that key is absent here.
            requireNonMatchWithoutImage(event);
            return List.of();
        }
        if (event.op() == Op.UPDATE && event.before() != null && visible(event, true)) {
            return List.of(new Envelope(Op.DELETE, event.ts(), event.src(), event.before(), null,
                    event.schema(), event.positions(), event.removed()));
        }
        return List.of();
    }

    private void requireNonMatchWithoutImage(Envelope event) {
        String key = event.rowDelta().stableKey();
        boolean knownKey = event.after() != null && ConvertedValue.unwrap(event.after().get(key)) != null;
        var missing = inputs.columns().stream().filter(field -> !knownKey || !field.equals(key)).toList();
        if (knownKey && inputs.supportsImageReplay() && inputs.columns().contains(key)) {
            // Only the stable key can be reused. A false conjunct can settle the entire
            // predicate, but has() on any other field must remain unknown.
            if (missing.isEmpty() || (partial != null && partial.excludesWithKnownKey(event, key, missing))) return;
        } else if (predicate.excludesUnknownRow(event)) {
            return;
        }
        throw TransformErrors.filterRetractionMissingBefore(missing.isEmpty() ? "after" : String.join(", ", missing));
    }

    @Override
    public boolean visible(Envelope event, boolean earlierImage) {
        return Boolean.TRUE.equals(earlierImage
                ? predicate.eval(event, event.before()) : predicate.eval(event));
    }
}
