package io.tapstate.adapters.transform;

import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.spi.transform.TransformPort;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The {@code map} port: a field projection over the row image. Declared rules run first in declared
 * order (rename / drop / literal / computed), then every unlisted source field that a rename did not
 * consume passes through in its original order. A rule whose source field is absent is a no-op — the
 * output is simply not produced, never an error.
 *
 * <p><b>Both of an event's rows are projected, not just the new one.</b> An update carries the row
 * it replaces and a delete carries nothing else, and either one left unprojected leaves the two
 * sides of one event in different shapes - so a consumer lining them up compares a renamed column
 * against its old name, never matches, and a row the target was meant to lose stays behind. Only an
 * event with no row at all ({@code ddl}) passes through untouched.
 */
final class MapPort implements TransformPort {

    private final MapSpec spec;
    // Computed rules are compiled once, member-side, keyed by their (unique) output name.
    private final Map<String, RowExpressionProgram> computed;
    // Drop targets: removed from the projection, so a same-named source field is not passed through.
    private final Set<String> droppedNames;
    // Source fields a rename takes: consumed, so they are not passed through under their old name.
    private final Set<String> consumedSources;
    // Output names produced by renames from a given source field, used to translate upstream removals.
    private final Map<String, List<String>> renamedTo;

    MapPort(MapSpec spec) {
        this.spec = spec;
        Map<String, RowExpressionProgram> compiled = new HashMap<>();
        Set<String> dropped = new HashSet<>();
        Set<String> consumed = new HashSet<>();
        Map<String, List<String>> renamed = new LinkedHashMap<>();
        for (MapRule rule : spec.rules()) {
            if (rule instanceof MapRule.Computed c) {
                compiled.put(c.output(), RowExpressionProgram.value(c.expr()));
            } else if (rule instanceof MapRule.Rename r) {
                consumed.add(r.source());
                renamed.computeIfAbsent(r.source(), ignored -> new ArrayList<>()).add(r.output());
            } else if (rule instanceof MapRule.Drop d) {
                dropped.add(d.output());
            }
        }
        this.computed = compiled;
        this.droppedNames = dropped;
        this.consumedSources = consumed;
        this.renamedTo = renamed;
    }

    @Override
    public List<Envelope> transform(Envelope event) {
        if (event.before() == null && event.after() == null) {
            return List.of(event);
        }
        String marker = spec.softDelete();
        if (marker != null && event.op() == Op.DELETE) {
            return List.of(softDeleted(event, marker));
        }
        Map<String, Object> before = marked(project(event, event.before()), marker, false);
        Map<String, Object> after = marked(project(event, event.after()), marker, false);
        return List.of(new Envelope(event.op(), event.ts(), event.src(), before, after, event.schema())
                // Carried through, translated across renames, and stripped where a rule now sets the
                // output field. Dropping a field here still adds nothing: dropping means not carried
                // onward, never that a target should delete what it already holds.
                .withRemoved(carriedRemovals(event, after, marker)));
    }

    /**
     * A delete turned into an update of the row it removed. Both sides are that row through the rules,
     * so the update changes nothing but the marker: before it the row read as live, after it as
     * deleted. Keeping the before side is what lets a downstream step that compares the two - a nest
     * deciding whether an element moved, a filter deciding whether a row left - see one column change
     * and nothing else. The rules read the removed row exactly as they would have read it live.
     *
     * <p>The update holds only what the delete carried. A source that sends a whole earlier row gives
     * a whole row marked deleted; one that sends only the identifying columns gives just those and the
     * marker, which a target applying the update field by field keeps beside what it already holds.
     */
    private Envelope softDeleted(Envelope event, String marker) {
        Envelope reading = new Envelope(Op.UPDATE, event.ts(), event.src(), event.before(), event.before(),
                event.schema());
        Map<String, Object> was = project(reading, event.before());
        Map<String, Object> after = marked(was, marker, true);
        return new Envelope(Op.UPDATE, event.ts(), event.src(),
                marked(was, marker, false), after, event.schema())
                .withRemoved(carriedRemovals(event, after, marker));
    }

    /**
     * Translates upstream removals into projected output names: renamed sources move to their
     * declared output names, dropped fields are omitted, and any field produced in {@code after}
     * (including literals, computed values, or the soft-delete marker) is no longer removed.
     */
    private Set<String> carriedRemovals(Envelope event, Map<String, Object> projectedAfter, String marker) {
        if (event.removed().isEmpty()) {
            return event.removed();
        }
        Set<String> kept = new LinkedHashSet<>();
        for (String field : event.removed()) {
            List<String> outputs = renamedTo.get(field);
            if (outputs != null) {
                for (String output : outputs) {
                    if (!output.equals(marker) && (projectedAfter == null || !projectedAfter.containsKey(output))) {
                        kept.add(output);
                    }
                }
            }
            if (!consumedSources.contains(field) && !droppedNames.contains(field)
                    && !field.equals(marker) && (projectedAfter == null || !projectedAfter.containsKey(field))) {
                kept.add(field);
            }
        }
        return kept;
    }

    /**
     * The projected row with the marker set to {@code deleted}, in the place the projection gave it, or
     * the row itself where there is no marker or no row.
     */
    private static Map<String, Object> marked(Map<String, Object> row, String marker, boolean deleted) {
        if (row == null || marker == null) {
            return row;
        }
        Map<String, Object> out = new LinkedHashMap<>(row);
        out.put(marker, deleted);
        return out;
    }

    /**
     * One row through the rules, or null where there is no such row.
     *
     * <p>A computed value is a function of the event, and the event has two rows in it - so which
     * one it reads has to be said. It reads the row being projected: the earlier row's computed
     * column is what that column was. Evaluating both sides against the new row would be worse than
     * not projecting at all, because the two would then agree on a column that actually changed and
     * anything comparing them would conclude nothing moved.
     */
    private Map<String, Object> project(Envelope event, Map<String, Object> row) {
        if (row == null) {
            return null;
        }
        // A view for evaluation only, never emitted: it binds the row being projected where an
        // expression looks for the current one, so `after.x` reads that row's own x.
        Envelope reading = row == event.after()
                ? event
                : new Envelope(event.op(), event.ts(), event.src(), row, row, event.schema());
        Map<String, Object> out = new LinkedHashMap<>();
        for (MapRule rule : spec.rules()) {
            switch (rule) {
                case MapRule.Rename r -> {
                    if (row.containsKey(r.source())) {
                        out.put(r.output(), row.get(r.source()));
                    }
                }
                case MapRule.Drop ignored -> {
                    // the field is not carried into the projection
                }
                case MapRule.Literal l -> out.put(l.output(), l.value());
                case MapRule.Computed c -> out.put(c.output(), computed.get(c.output()).eval(reading));
            }
        }
        // The soft-delete marker sits right after the rules, where the derived schema puts it. It is
        // written as live here; the delete path flips the same entry, so its position never moves.
        if (spec.softDelete() != null) {
            out.put(spec.softDelete(), Boolean.FALSE);
        }
        // A source field passes through unless a rule already produced its name (so a rename / literal
        // / computed output wins over the same-named source), a rename consumed it, or a drop removed
        // it. A rule that produced nothing (a rename whose source was absent) leaves the field alone.
        row.forEach((field, value) -> {
            if (!out.containsKey(field) && !consumedSources.contains(field) && !droppedNames.contains(field)) {
                out.put(field, value);
            }
        });
        return out;
    }
}
