package io.tapstate.core.validation;

import static io.tapstate.core.validation.ValidationCheckEvent.Participation;
import static io.tapstate.core.validation.ValidationRootCheck.*;

/** Disjoint direct-copy outcomes for distinct ordered keys. Duplicate and source flags overlap them. */
public record ValidationAggregate(String mappingId, String outputId, long expectedRoots, long presentExpectedRoots,
        long matchedExpectedRoots, long extraRoots, long duplicateTargetRoots, long contentMismatchedRoots,
        long sourceProblemRoots, long uncomparedRoots, long unsettledRoots) {

    public ValidationAggregate {
        ValidationError.fieldName(mappingId, "aggregate.mapping");
        ValidationError.fieldName(outputId, "aggregate.output");
        if (expectedRoots < 0 || presentExpectedRoots < 0 || presentExpectedRoots > expectedRoots
                || matchedExpectedRoots < 0 || matchedExpectedRoots > presentExpectedRoots
                || contentMismatchedRoots < 0 || contentMismatchedRoots > presentExpectedRoots - matchedExpectedRoots
                || uncomparedRoots < 0 || uncomparedRoots != presentExpectedRoots - matchedExpectedRoots - contentMismatchedRoots
                || extraRoots < 0 || extraRoots > Long.MAX_VALUE - expectedRoots
                || duplicateTargetRoots < 0 || duplicateTargetRoots > uncomparedRoots + extraRoots
                || sourceProblemRoots < 0 || sourceProblemRoots > expectedRoots - matchedExpectedRoots
                || unsettledRoots < 0 || unsettledRoots > Long.MAX_VALUE - expectedRoots - extraRoots)
            throw ValidationError.invalid("aggregate.counts");
    }

    public long missingRoots() { return expectedRoots - presentExpectedRoots; }
    public long checkedRoots() { return expectedRoots + extraRoots + unsettledRoots; }
    public boolean clean() { return checkedRoots() == matchedExpectedRoots; }

    public static boolean supports(ValidationRunSpec spec, ValidationTaskSpec.Mapping mapping) {
        return spec.mode() == ValidationMode.FULL && spec.method() == ValidationMethod.FULL_COLUMN
                && mapping.outputKind() == ValidationTaskSpec.OutputKind.SYNC && mapping.operator() == null;
    }

    /** The ordered merge supplies each key once. No samples, findings or key sets are retained. */
    public static final class Counter {
        private long expected;
        private long present;
        private long matched;
        private long extra;
        private long duplicates;
        private long mismatched;
        private long sourceProblems;
        private long uncompared;
        private long unsettled;

        public void accept(ValidationRootCheck check) {
            if (check.method() != ValidationMethod.FULL_COLUMN || check.observation().run().mode() != ValidationMode.FULL)
                throw ValidationError.invalid("aggregate.method");
            if (check.participation() == Participation.UNKNOWN || check.targetPresence() == TargetPresence.NOT_READ) {
                unsettled++;
                return;
            }
            boolean duplicate = check.counts().containsKey(Kind.TARGET_DUPLICATE);
            if (duplicate) duplicates++;
            if (check.participation() == Participation.SHOULD_NOT_EXIST) {
                if (check.targetPresence() == TargetPresence.PRESENT) extra++;
                return;
            }
            expected++;
            boolean problem = !check.counts().isEmpty() && check.counts().keySet().stream().anyMatch(Kind::sourceProblem);
            if (problem) sourceProblems++;
            if (check.targetPresence() == TargetPresence.ABSENT) return;
            acceptPresent(check, duplicate, problem);
        }

        private void acceptPresent(ValidationRootCheck check, boolean duplicate, boolean problem) {
            present++;
            if (duplicate || problem || !check.notCompared().isEmpty()) uncompared++;
            else if (!check.observedAgreement()) mismatched++;
            else if (check.checks().containsValue(Status.NOT_APPLICABLE)) uncompared++;
            else matched++;
        }

        public ValidationAggregate finish(String mappingId, String outputId) {
            return new ValidationAggregate(mappingId, outputId, expected, present, matched, extra, duplicates,
                    mismatched, sourceProblems, uncompared, unsettled);
        }
    }
}
