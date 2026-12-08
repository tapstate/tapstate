package io.tapstate.core.alerting;

import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class ValidationFaultEvidenceTest {
    private static final Instant FIRST = Instant.parse("2026-09-29T10:00:00Z");
    private static final Instant LATER = FIRST.plusSeconds(10);
    private static final UUID GENERATION = UUID.fromString("c6d9adf9-17aa-4056-91d4-7cfaf7641685");
    private static final ValidationFaultEvidence.Task TASK =
            new ValidationFaultEvidence.Task("pipeline", "task", GENERATION, "TS0100001");
    private static final String FIRST_ID = fingerprint(1);
    private static final String NEXT_ID = fingerprint(2);

    @Test
    void anOriginalFaultKeepsItsIdentityAcrossDuplicateAndOutOfOrderObservations() {
        var first = ValidationFaultEvidence.first(TASK, FIRST_ID, null, FIRST, 5);
        assertThat(first.failed(FIRST_ID, "replay-with-run", LATER, 9)).isSameAs(first);
        var independent = first.failed(NEXT_ID, "later-observation", LATER, 7);

        assertThat(independent.occurrences()).containsExactlyInAnyOrder(FIRST_ID, NEXT_ID);
        assertThat(independent.firstRunId()).isNull();
        assertThat(independent.firstOccurredAt()).isEqualTo(FIRST);
        assertThat(independent.canRecover(6)).isFalse();
        assertThat(independent.canRecover(7)).isTrue();
        assertThatIllegalArgumentException().isThrownBy(() -> independent.recovered(6))
                .withMessage("unproven validation recovery");
    }

    @Test
    void recoveryFencesLateFailuresAndLetsANewEpisodeKeepItsOwnRun() {
        var recovered = ValidationFaultEvidence.first(TASK, FIRST_ID, "first", FIRST, 3).recovered(6);
        assertThat(recovered.canRecover(5)).isFalse();
        assertThat(recovered.failed(NEXT_ID, "late", FIRST, 6)).isSameAs(recovered);

        var next = recovered.failed(NEXT_ID, "new", LATER, 7);
        assertThat(next.firstRunId()).isEqualTo("new");
        assertThat(next.firstOccurredAt()).isEqualTo(LATER);
        assertThat(next.recoveredBy()).isEqualTo(6);
        assertThat(next.canRecover(6)).isFalse();
        assertThat(next.recovered(7).recoveredBy()).isEqualTo(7);
    }

    @Test
    void exhaustingOriginalIdentitiesPreventsAnUnprovableRecovery() {
        var all = occurrences(ValidationFaultEvidence.MAX_OCCURRENCES);
        var full = new ValidationFaultEvidence(TASK, all, 5, 0, "first", FIRST, false);
        var exhausted = full.failed(fingerprint(99), "unretained", LATER, 8);

        assertThat(exhausted.occurrences()).isEqualTo(all);
        assertThat(exhausted.firstRunId()).isEqualTo("first");
        assertThat(exhausted.firstOccurredAt()).isEqualTo(FIRST);
        assertThat(exhausted.recoveryFloor()).isEqualTo(8);
        assertThat(exhausted.exhausted()).isTrue();
        assertThat(exhausted.canRecover(Long.MAX_VALUE)).isFalse();
        assertThatIllegalArgumentException().isThrownBy(() -> exhausted.recovered(Long.MAX_VALUE));
    }

    @Test
    void oneTaskResourceSeparatesGenerationAndCauseFromFramedTaskIdentity() {
        var differentGeneration = new ValidationFaultEvidence.Task("pipeline", "task", UUID.randomUUID(), "TS0100001");
        var differentCause = new ValidationFaultEvidence.Task("pipeline", "task", GENERATION, "TS0100002");
        assertThat(TASK.resource().id()).isEqualTo(differentGeneration.resource().id())
                .isEqualTo(differentCause.resource().id());
        assertThat(TASK.resource()).isNotEqualTo(differentGeneration.resource()).isNotEqualTo(differentCause.resource());
        assertThat(ValidationFaultEvidence.digest(List.of("ab", "c")))
                .isNotEqualTo(ValidationFaultEvidence.digest(List.of("a", "bc")));
        assertThat(ValidationFaultEvidence.digest(List.of("a", "caf" + (char) 0x00e9)))
                .isEqualTo(ValidationFaultEvidence.digest(List.of("a", "caf\u00e9")));
    }

    @ParameterizedTest
    @ValueSource(strings = {"null-pipeline", "blank-pipeline", "long-pipeline", "null-task", "blank-task",
            "long-task", "null-generation", "null-cause", "space-in-cause", "long-cause"})
    void rejectsAnIdentityThatCannotBeCorrelatedSafely(String invalidPart) {
        String pipeline = switch (invalidPart) {
            case "null-pipeline" -> null;
            case "blank-pipeline" -> " ";
            case "long-pipeline" -> "p".repeat(513);
            default -> "p";
        };
        String task = switch (invalidPart) {
            case "null-task" -> null;
            case "blank-task" -> " ";
            case "long-task" -> "t".repeat(513);
            default -> "t";
        };
        UUID generation = invalidPart.equals("null-generation") ? null : GENERATION;
        String code = switch (invalidPart) {
            case "null-cause" -> null;
            case "space-in-cause" -> "untrusted text";
            case "long-cause" -> "a".repeat(129);
            default -> "TS0100001";
        };
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new ValidationFaultEvidence.Task(pipeline, task, generation, code))
                .withMessage("invalid original validation fault identity");
    }

    @ParameterizedTest
    @ValueSource(strings = {"too-many-identities", "invalid-fingerprint", "zero-floor", "negative-recovery",
            "empty-run", "long-run"})
    void invalidDurableEvidenceCannotBeReopened(String invalidPart) {
        Set<String> seen = switch (invalidPart) {
            case "too-many-identities" -> occurrences(ValidationFaultEvidence.MAX_OCCURRENCES + 1);
            case "invalid-fingerprint" -> Set.of("bad");
            default -> Set.of(FIRST_ID);
        };
        long floor = invalidPart.equals("zero-floor") ? 0 : 1;
        long recoveredBy = invalidPart.equals("negative-recovery") ? -1 : 0;
        String run = switch (invalidPart) {
            case "empty-run" -> " ";
            case "long-run" -> "r".repeat(513);
            default -> "run";
        };
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new ValidationFaultEvidence(TASK, seen, floor, recoveredBy, run, FIRST, false))
                .withMessage("invalid retained validation fault evidence");
    }

    @Test
    void validationInputsKeepOriginalTimeAndRequireFullSequenceAndRunProof() {
        var observed = new AlertInput.Validation(LATER,TASK,FIRST_ID,"run",FIRST,5,false);
        var retained = observed.apply(null);
        assertThat(retained.firstOccurredAt()).isEqualTo(FIRST);
        var tooEarly = new AlertInput.Validation(LATER,TASK,null,"full-4",LATER,4,true);
        var later = new AlertInput.Validation(LATER,TASK,null,"full-5",LATER,5,true);
        assertThat(tooEarly.apply(retained)).isNull();
        assertThat(later.apply(null)).isNull();
        assertThat(later.apply(retained).recoveredBy()).isEqualTo(5);
        var foreign = new ValidationFaultEvidence.Task("pipeline","task",GENERATION,"TS0100002");
        assertThat(new AlertInput.Validation(LATER,foreign,NEXT_ID,null,LATER,7,false).apply(retained)).isNull();
        assertThat(new AlertInput.Validation(LATER,TASK,NEXT_ID,"run",LATER,7,false).apply(retained).recoveryFloor())
                .isEqualTo(7);
    }

    @Test
    void rejectsAnIncompleteOrContradictoryValidationSignal() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new AlertInput.Validation(FIRST,TASK,FIRST_ID,"run",FIRST,0,false));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new AlertInput.Validation(FIRST,TASK,null,"run",FIRST,1,false));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new AlertInput.Validation(FIRST,TASK,FIRST_ID,"run",FIRST,1,true));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new AlertInput.Validation(FIRST,TASK,null,null,FIRST,1,true));
        assertThat(ValidationFaultEvidence.fingerprint(null)).isFalse();
        assertThatNullPointerException()
                .isThrownBy(() -> new AlertInput.Validation(FIRST,TASK,FIRST_ID,null,null,1,false));
    }

    private static Set<String> occurrences(int count) {
        return IntStream.range(0, count).mapToObj(ValidationFaultEvidenceTest::fingerprint)
                .collect(Collectors.toCollection(HashSet::new));
    }

    private static String fingerprint(int value) { return "%064x".formatted(value); }
}
