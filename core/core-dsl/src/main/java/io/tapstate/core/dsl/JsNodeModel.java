package io.tapstate.core.dsl;

import io.tapstate.core.common.TapstateType;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.List;
import java.util.Set;
import java.util.EnumMap;
import java.util.LinkedHashSet;
import java.util.Objects;

/** Value contract for analyzing one possible input event without collecting rows. Null images are absent. */
public final class JsNodeModel {
    public enum Presence { REQUIRED, CONDITIONAL }
    public enum Nulls { NON_NULL, NULL_ONLY, MAY_BE_NULL }
    public enum Diagnostic { SYNTAX, LIMIT, UNSUPPORTED, ABSENT_IMAGE }
    public enum Role { BEFORE, AFTER }
    public record Slot(Role image, String field) {
        public Slot { Objects.requireNonNull(image); Objects.requireNonNull(field); }
    }

    /** retainedInput names an untouched input slot; reading and reassigning through JS can change its carrier. */
    public record Field(TapstateType type, Presence presence, Nulls nulls, Slot retainedInput) {
        public Field {
            Objects.requireNonNull(type);
            Objects.requireNonNull(presence);
            Objects.requireNonNull(nulls);
        }
    }

    public record Event(String op, Map<String, Field> before, Map<String, Field> after,
            boolean beforeOpen, boolean afterOpen) {
        public Event(String op, Map<String, Field> before, Map<String, Field> after) {
            this(op, before, after, false, false);
        }

        public Event {
            Objects.requireNonNull(op);
            before = immutable(before);
            after = immutable(after);
        }
    }

    /** A missing image on some outputs is distinct from a missing property within an existing image. */
    public record Image(Map<String, Field> fields, boolean sometimesAbsent, boolean additionalFieldsUnknown) {
        public Image { fields = immutable(Objects.requireNonNull(fields)); }
    }

    public record Output(int minEmissions, int maxEmissions, Image before, Image after) {}
    public record Analysis(Output output, Diagnostic diagnostic, String detail, Integer line, Integer column) {
        public Analysis(Output output, Diagnostic diagnostic, String detail) {
            this(output, diagnostic, detail, null, null);
        }

        public Analysis {
            if ((output == null) == (diagnostic == null)) throw new IllegalArgumentException("expected an output or diagnostic");
        }
    }

    @FunctionalInterface
    public interface Analyzer {
        List<Analysis> analyze(String script, List<Event> events);
    }

    public enum Case { INSERT, SNAPSHOT, UPDATE, UPDATE_WITHOUT_BEFORE, DELETE, DDL }

    /** A field list for the editor plus the original per-operation evidence needed for CDC decisions. */
    public record Derived(Map<Case, Analysis> operations, Image rows, boolean complete, Set<String> retainedRowFields) {
        public Derived {
            operations = Collections.unmodifiableMap(new EnumMap<>(operations));
            retainedRowFields = Collections.unmodifiableSet(new LinkedHashSet<>(retainedRowFields));
        }
    }

    public static Derived derive(String script, Map<String, Field> row, Map<String, Field> oldRow, Analyzer analyzer) {
        return derive(script, row, oldRow, false, false, analyzer);
    }

    public static Derived derive(String script, Map<String, Field> row, Map<String, Field> oldRow,
            boolean afterMayBeAbsent, boolean openInput, Analyzer analyzer) {
        var before = slots(oldRow, Role.BEFORE);
        var after = slots(row, Role.AFTER);
        var variants = new EnumMap<Case, Event>(Case.class);
        variants.put(Case.INSERT, new Event("i", null, after, false, openInput));
        variants.put(Case.SNAPSHOT, new Event("r", null, after, false, openInput));
        variants.put(Case.UPDATE, new Event("u", before, after, openInput, openInput));
        variants.put(Case.UPDATE_WITHOUT_BEFORE, new Event("u", null, after, false, openInput));
        variants.put(Case.DELETE, new Event("d", before, null, openInput, false));
        variants.put(Case.DDL, new Event("ddl", null, null, false, false));
        var events = new java.util.ArrayList<>(variants.values());
        var absentCases = new java.util.ArrayList<Case>();
        if (afterMayBeAbsent) {
            for (var kind : List.of(Case.INSERT, Case.SNAPSHOT, Case.UPDATE, Case.UPDATE_WITHOUT_BEFORE)) {
                var base = variants.get(kind);
                absentCases.add(kind);
                events.add(new Event(base.op(), base.before(), null, base.beforeOpen(), false));
            }
        }
        var answers = analyzer.analyze(script, List.copyOf(events));
        if (answers.size() != events.size()) throw new IllegalStateException("JavaScript model analysis lost an event variant");
        var absentAnswers = new EnumMap<Case, Analysis>(Case.class);
        for (int j = 0; j < absentCases.size(); j++) {
            absentAnswers.put(absentCases.get(j), answers.get(variants.size() + j));
        }
        var operations = new EnumMap<Case, Analysis>(Case.class);
        int i = 0;
        boolean complete = true;
        boolean mayExpand = false;
        boolean missingAfter = false;
        boolean unknownRows = false;
        Image rows = null;
        for (var kind : variants.keySet()) {
            var present = answers.get(i++);
            var absent = absentAnswers.get(kind);
            var analysis = absent == null ? present : combineVariants(present, absent);
            operations.put(kind, analysis);
            boolean writesRow = kind != Case.DELETE && kind != Case.DDL;
            if (analysis.output() == null) {
                complete = false;
                if (writesRow && present.output() != null && absent != null && absent.diagnostic() == Diagnostic.ABSENT_IMAGE) {
                    var partialOutput = present.output();
                    if (partialOutput.maxEmissions() > 1) mayExpand = true;
                    if (partialOutput.maxEmissions() > 0) {
                        missingAfter = true;
                        if (partialOutput.after() != null) rows = mergeImages(rows, partialOutput.after());
                    }
                    continue;
                }
                // An opaque script can also change the operation on a delete or DDL event.
                unknownRows |= writesRow || analysis.diagnostic() != Diagnostic.ABSENT_IMAGE;
                continue;
            }
            var output = analysis.output();
            if (output.maxEmissions() > 1) mayExpand = true;
            if (!writesRow || output.maxEmissions() == 0) continue;
            // A returned event with no after image is distinct from returning null (no event).
            if (output.after() == null) missingAfter = true;
            else rows = mergeImages(rows, output.after());
        }
        if (missingAfter) {
            rows = rows == null ? new Image(Map.of(), true, false)
                    : new Image(rows.fields(), true, rows.additionalFieldsUnknown());
        }
        if (unknownRows && rows != null) {
            var partial = new LinkedHashMap<String, Field>();
            rows.fields().keySet().forEach(name -> partial.put(name,
                    new Field(TapstateType.UNKNOWN, Presence.CONDITIONAL, Nulls.MAY_BE_NULL, null)));
            rows = new Image(partial, true, true);
        }
        var retained = new LinkedHashSet<String>();
        if (rows != null && !rows.sometimesAbsent() && !mayExpand && complete) {
            rows.fields().forEach((name, field) -> {
                if (field.presence() == Presence.REQUIRED && field.nulls() == Nulls.NON_NULL
                        && new Slot(Role.AFTER, name).equals(field.retainedInput())) retained.add(name);
            });
        }
        return new Derived(operations, rows, complete, retained);
    }

    private static Analysis combineVariants(Analysis present, Analysis absent) {
        if (present.output() == null) {
            return present.diagnostic() != Diagnostic.ABSENT_IMAGE || absent.output() != null
                    || absent.diagnostic() == Diagnostic.ABSENT_IMAGE ? present : absent;
        }
        if (absent.output() == null) return absent;
        var p = present.output();
        var a = absent.output();
        int min = Math.min(p.minEmissions(), a.minEmissions());
        int max = Math.max(p.maxEmissions(), a.maxEmissions());
        Image before;
        Image after;
        if (p.maxEmissions() == 0 && a.maxEmissions() == 0) {
            before = null;
            after = null;
        } else if (p.maxEmissions() == 0) {
            before = a.before();
            after = a.after();
        } else if (a.maxEmissions() == 0) {
            before = p.before();
            after = p.after();
        } else {
            before = mergeOptionalImages(p.before(), a.before());
            after = mergeOptionalImages(p.after(), a.after());
        }
        return new Analysis(new Output(min, max, before, after), null, null);
    }

    private static Image mergeOptionalImages(Image one, Image two) {
        if (one == null && two == null) return null;
        if (one == null) return new Image(two.fields(), true, two.additionalFieldsUnknown());
        if (two == null) return new Image(one.fields(), true, one.additionalFieldsUnknown());
        return mergeImages(one, two);
    }

    private static Map<String, Field> slots(Map<String, Field> fields, Role role) {
        var result = new LinkedHashMap<String, Field>();
        fields.forEach((name, field) -> result.put(name, new Field(field.type(), field.presence(),
                field.nulls(), new Slot(role, name))));
        return result;
    }

    private static Image mergeImages(Image prior, Image next) {
        if (prior == null) return next;
        var fields = new LinkedHashMap<String, Field>();
        prior.fields().forEach((name, field) -> fields.put(name,
                join(field, next.fields().get(name), next.additionalFieldsUnknown())));
        next.fields().forEach((name, field) -> fields.computeIfAbsent(name, ignored -> join(field, null, prior.additionalFieldsUnknown())));
        return new Image(fields, prior.sometimesAbsent() || next.sometimesAbsent(),
                prior.additionalFieldsUnknown() || next.additionalFieldsUnknown());
    }

    /** Join one property across two emitted image models, including an open image with unnamed properties. */
    public static Field join(Field left, Field right, boolean otherOpen) {
        if (right == null) return new Field(otherOpen ? TapstateType.UNKNOWN : left.type(), Presence.CONDITIONAL,
                otherOpen ? Nulls.MAY_BE_NULL : left.nulls(), null);
        var type = left.nulls() == Nulls.NULL_ONLY ? right.type() : right.nulls() == Nulls.NULL_ONLY ? left.type()
                : left.type() == right.type() ? left.type() : TapstateType.UNKNOWN;
        return new Field(type, left.presence() == right.presence() ? left.presence() : Presence.CONDITIONAL,
                left.nulls() == right.nulls() ? left.nulls() : Nulls.MAY_BE_NULL,
                Objects.equals(left.retainedInput(), right.retainedInput()) ? left.retainedInput() : null);
    }

    private static <T> Map<String, T> immutable(Map<String, T> fields) {
        return fields == null ? null : Collections.unmodifiableMap(new LinkedHashMap<>(fields));
    }

    private JsNodeModel() {}
}
