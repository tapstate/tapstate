package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.validation.ValidationValues;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceTable;
import io.tapstate.spi.store.ValidationRowCursor;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StoppedKeyPairsTest {
    private static final StoppedKeyPairs.Identity TARGET =
            new StoppedKeyPairs.Identity("copy", "orders", List.of("id"), List.of());
    private static final SourceTable MODEL = new SourceTable("orders",
            List.of(new SourceField("id", "int", TapstateType.INT64),
                    new SourceField("number", "int", TapstateType.INT64)), List.of("id"), List.of());
    private static final Map<String, Object> A = Map.of("id", 1, "number", 100);
    private static final Map<String, Object> B = Map.of("id", 2, "number", 101);

    @Test void pairsInAnyOrderAcrossSpillsAndDisregardsDestinationOnlyFields() {
        verify(List.of(A, B), List.of(B, Map.of("id", 1L, "number", 100L, "extra", "kept")));
        verify(List.of(), List.of());
    }

    @Test void rejectsMissingAndExtraRowsAndCrossedPairs() {
        var expected = List.of(A, B);
        reject(expected, List.of(A));
        reject(List.of(A), expected);
        reject(expected, List.of(Map.of("id", 1, "number", 101), Map.of("id", 2, "number", 100)));
        reject(expected, List.of(A, Map.of("id", 2)));
    }

    @Test void matchingMultisetsCannotHideDuplicatesInEitherKey() {
        var sameOriginal = List.of(A, Map.<String, Object>of("id", 1, "number", 101));
        var sameProposed = List.of(A, Map.<String, Object>of("id", 2, "number", 100));
        reject(sameOriginal, sameOriginal);
        reject(sameProposed, sameProposed);
        reject(List.of(Map.of("id", 1)), List.of(A));
    }

    @Test void matchingBothKeysCannotHideChangedSecondaryUniqueValues() {
        var target = new StoppedKeyPairs.Identity("copy", "orders", List.of("id"), List.of("id", "ref"));
        var model = new SourceTable("orders", List.of(MODEL.fields().get(0), MODEL.fields().get(1),
                new SourceField("ref", "int", TapstateType.INT64)), List.of("id"), List.of());
        var row = Map.<String, Object>of("id", 1, "number", 100, "ref", 9);
        verify(target, model, List.of(row), List.of(Map.of("id", 1L, "number", 100L, "ref", 9L)));
        for (var changed : List.of(A, Map.<String, Object>of("id", 1, "number", 100, "ref", 10))) {
            assertThatThrownBy(() -> verify(target, model, List.of(row), List.of(changed)))
                    .isInstanceOfSatisfying(TapstateException.class, failure ->
                            assertThat(failure.args()).containsEntry("table", "orders"));
        }
    }

    private static void reject(List<Map<String, Object>> expected, List<Map<String, Object>> actual) {
        assertThatThrownBy(() -> verify(expected, actual)).isInstanceOfSatisfying(TapstateException.class, failure ->
                assertThat(failure.args()).containsEntry("table", "orders"));
    }

    private static void verify(List<Map<String, Object>> expected, List<Map<String, Object>> actual) {
        verify(TARGET, MODEL, expected, actual);
    }

    private static void verify(StoppedKeyPairs.Identity target, SourceTable model,
            List<Map<String, Object>> expected, List<Map<String, Object>> actual) {
        try (var pairs = new StoppedKeyPairs("pipeline", target, List.of("number"), model, () -> {}, 1)) {
            expected.forEach(pairs::accept);
            pairs.verify(rows(actual));
        }
    }

    @Test void mixedDocumentIdentityUsesEachRowsDomainEvenWhenTheSampledModelChanges() {
        var first = fingerprint("object-id", "OBJECT_ID");
        assertThat(fingerprint("object-id", "STRING(100)")).isEqualTo(first);
        assertThat(fingerprint("text", "OBJECT_ID")).isNotEqualTo(first);
    }

    private static byte[] fingerprint(String domain, String sampledType) {
        var id = new ValidationValues.Typed(domain, sampledType, "codec", "64e001122334455667788990");
        try (var cursor = new StoppedTargetFingerprint(rows(List.of(Map.of("_id", id))), List.of("_id"))) {
            try (var row = cursor.next().orElseThrow()) {
                assertThatThrownBy(cursor::finish).isInstanceOf(TapstateException.class);
            }
            assertThat(cursor.next()).isEmpty();
            return cursor.finish();
        }
    }

    private static ValidationRowCursor rows(List<Map<String, Object>> actual) {
        return new ValidationRowCursor() {
            int position;

            @Override public Optional<Row> next() {
                if (position == actual.size()) return Optional.empty();
                int index = position++;
                return Optional.of(new Row() {
                    @Override public long ordinal() { return index; }
                    @Override public ValidationValues.Row values() {
                        return ValidationValues.ownRow(actual.get(index), StoppedKeyPairs.LIMITS);
                    }
                    @Override public void close() {}
                });
            }

            @Override public void close() {}
        };
    }
}
