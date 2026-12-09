package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.*;
import io.tapstate.runtime.engine.validation.ValidationOrderedGroups;
import io.tapstate.runtime.engine.validation.ValidationOrderedMerge;
import io.tapstate.runtime.engine.validation.ValidationRootReader;
import io.tapstate.spi.store.ValidationRowCursor;
import java.util.*;

import static io.tapstate.core.validation.ValidationRootCheck.*;

/** Checks one source program against a complete, independently ordered target stream. */
final class ValidationOperatorScan {
    private ValidationOperatorScan() {}

    static long count(ValidationRowCursor cursor, ValidationKeyBinding physical, ValidationLinearRules rules,
                      String table, Runnable guard) {
        return fold(cursor,physical,table,guard,row->{
            if (rules==null) return 1;
            var evaluated=rules.evaluate(row,guard);
            if (evaluated.problem()!=null) throw new TapstateException(ValidationError.READ_FAILED,Map.of("table",table),null);
            return evaluated.disposition()==ValidationRelationRows.Disposition.INCLUDED ? 1 : 0;
        });
    }

    static long fold(ValidationRowCursor cursor, ValidationKeyBinding physical,String table,Runnable guard,
                     java.util.function.ToLongFunction<ValidationValues.Row> contribution) {
        long count = 0;
        long ordinal = 0;
        ValidationKey previous = null;
        while (true) {
            guard.run();
            var next = cursor.next();
            if (next.isEmpty()) {
                guard.run();
                return count;
            }
            try (var row = next.orElseThrow()) {
                guard.run();
                if (row.ordinal() != ordinal) throw protocol(table);
                ordinal = add(ordinal, 1);
                var values = row.values();
                if (!(physical.read(values) instanceof ValidationKeyBinding.Bound bound)) throw protocol(table);
                var key = bound.key();
                if (previous != null && previous.compareTo(key) >= 0) throw protocol(table);
                previous = key;
                count = add(count, contribution.applyAsLong(values));
            }
        }
    }

    static long add(long count, long increment) {
        if (increment < 0 || count < 0 || increment > Long.MAX_VALUE - count)
            throw new TapstateException(ValidationError.VALUE_LIMIT_EXCEEDED, Map.of("limit", "validation.count"), null);
        return count + increment;
    }

    private static TapstateException protocol(String table) {
        return new TapstateException(ValidationError.READ_PROTOCOL_VIOLATION, Map.of("table", table), null);
    }

    static ValidationRootCheck check(ValidationObservation observation, ValidationMethod method,
            ValidationOrderedMerge.Pair pair, Limits limits, ValidationLinearRules rules,
            ValidationLinearRules.Identity identity, Runnable guard, ValidationRootReader.ContentCheck content) {
        return check(observation,method,pair,limits,source -> rules.classify(source.sampleValues(),source.key().physical(),
                observation,identity,guard),guard,content);
    }

    static ValidationRootCheck check(ValidationObservation observation, ValidationMethod method,
            ValidationOrderedMerge.Pair pair, Limits limits,
            java.util.function.Function<ValidationOrderedGroups.Group,ValidationRootReader.Source> classify,
            Runnable guard, ValidationRootReader.ContentCheck content) {
        guard.run();
        var source = pair.source().orElse(null);
        var target = pair.target().orElse(null);
        if (source == null) return ValidationRootReader.readOrderedDirect(observation, method, pair, limits, guard, content);
        var whole = new Location(observation.root(), List.of());
        var original = sample(source, pair.sourceRead());
        try (var root = ValidationRootCheck.pending(observation, method, limits)) {
            root.read(Side.SOURCE, pair.sourceRead());
            if(source.key().declarationOnly())root.declarationAfterEof();
            if (source.occurrences() > 1) {
                var duplicate = new Finding(Kind.SOURCE_DUPLICATE, whole, Optional.of(new Multiplicity(source.occurrences(), true)));
                return uncertain(root, duplicate, original, whole, guard);
            }
            var classified = classify.apply(source);
            for (var read : classified.evidence().reads()) root.read(Side.SOURCE,read);
            if (!classified.uncertainty().isEmpty())
                return uncertain(root, classified.uncertainty().getFirst(), original, whole, guard);
            boolean included = classified.row().disposition() == ValidationRelationRows.Disposition.INCLUDED;
            root.bindOutcome(included ? ValidationCheckEvent.Participation.SHOULD_EXIST : ValidationCheckEvent.Participation.SHOULD_NOT_EXIST,
                    target == null ? TargetPresence.ABSENT : TargetPresence.PRESENT).read(Side.TARGET, pair.targetRead());
            var actual = sample(target, pair.targetRead());
            if (target != null && target.occurrences() > 1) {
                var duplicate = new Finding(Kind.TARGET_DUPLICATE, whole, Optional.of(new Multiplicity(target.occurrences(), true)));
                root.finding(duplicate, original, actual);
                if (included) {
                    root.notApplicable(Check.STRUCTURE, whole, duplicate);
                    if (method == ValidationMethod.FULL_COLUMN) root.notApplicable(Check.VALUES, whole, duplicate);
                }
            }
            if (included != (target != null))
                root.finding(new Finding(included ? Kind.TARGET_MISSING : Kind.TARGET_EXTRA, whole), original, actual);
            root.checked(Check.IDENTITY).checked(Check.PARTICIPATION);
            if (included && target != null) {
                if (target.occurrences() == 1) {
                    guard.run();
                    content.check(new ValidationRootReader.Pair(
                            new ValidationRelationRows.Sample(original.map(SampledSide::row).orElse(source.sampleValues()), classified.row().working(), classified.row().physical()),
                            pair.sourceRead(), new ValidationRelationRows.Sample(target.sampleValues(), target.sampleValues(),
                            Optional.of(target.key().physical())), pair.targetRead(), classified.evidence()), root);
                }
                root.checked(Check.STRUCTURE);
                if (method == ValidationMethod.FULL_COLUMN) root.checked(Check.VALUES);
            } else {
                root.notApplicable(Check.STRUCTURE);
                if (method == ValidationMethod.FULL_COLUMN) root.notApplicable(Check.VALUES);
            }
            guard.run();
            return root.finish();
        }
    }

    private static ValidationRootCheck uncertain(Builder root, Finding cause, Optional<SampledSide> source,
                                                  Location whole, Runnable guard) {
        root.finding(cause, source, Optional.empty()).bindOutcome(ValidationCheckEvent.Participation.UNKNOWN, TargetPresence.NOT_READ);
        root.notCompared(Check.PARTICIPATION, whole, cause).notCompared(Check.STRUCTURE, whole, cause);
        if (cause.kind() == Kind.SOURCE_DUPLICATE) root.notCompared(Check.IDENTITY, whole, cause);
        if (root.method() == ValidationMethod.FULL_COLUMN) root.notCompared(Check.VALUES, whole, cause);
        root.checked(Check.IDENTITY);
        guard.run();
        return root.finish();
    }

    private static Optional<SampledSide> sample(ValidationOrderedGroups.Group group, ValidationCheckEvent.ReadBoundary read) {
        return group == null || group.key().declarationOnly() ? Optional.empty() : Optional.of(new SampledSide(group.key().physical(), group.key().original()==null?group.sampleValues():group.key().original(), read.readId()));
    }
}
