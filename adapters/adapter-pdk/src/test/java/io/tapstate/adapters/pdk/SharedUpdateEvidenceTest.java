package io.tapstate.adapters.pdk;

import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.RowDelta;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class SharedUpdateEvidenceTest {
    private static final String PIN = "34def7fca33fdf80f9d7e5561b2a2d9b7a2733fd06da9974359bbb77066ca0e2";

    @Test void onlyDeclaredFixedColumnsCanUseUnmarkedAssignments() {
        var spec = """
                {"properties":{"tags":["Database"]},"configOptions":{"capabilities":[]}}
                """;
        assertThat(PdkCapturePort.fixedColumns(spec)).isTrue();
        assertThat(PdkCapturePort.fixedColumns(null)).isFalse();
        assertThat(PdkCapturePort.fixedColumns("{}")).isFalse();
        assertThat(PdkCapturePort.fixedColumns(spec.replace("Database", "File"))).isFalse();
        assertThat(PdkCapturePort.fixedColumns(spec.replace("Database", "Database\",\"schema-free"))).isFalse();
        assertThat(PdkCapturePort.fixedColumns(spec.replace("[]", "[{\"id\":\"dynamic_schema\"}]"))).isFalse();
    }

    @Test void onlyAnAttestedLogImageWithAnUnchangedDiscoveredKeyCanSupplyAssignments() {
        var schema = PdkRowSchema.of(new TapTable("customers")
                .add(new TapField("id", "int").isPrimaryKey(true).primaryKeyPos(1))
                .add(new TapField("name", "varchar")));
        var raw = TapUpdateRecordEvent.create();
        var current = new java.util.LinkedHashMap<String, Object>();
        current.put("id", 2);
        current.put("name", null);
        var before = Map.<String, Object>of("id", 2, "name", "bo");
        var change = Envelope.update(1, "customers", before, current, null);
        assertThat(SharedUpdateEvidence.attach(PIN, raw, change, schema).rowDelta())
                .isEqualTo(new RowDelta("id", List.of("name"), List.of(), true));
        assertThat(SharedUpdateEvidence.attach("other", raw, change, schema)).isSameAs(change);
        assertThat(SharedUpdateEvidence.attach(PIN, raw,
                Envelope.update(1, "customers", before, Map.of("id", 2), null), schema).rowDelta()).isNull();
        assertThat(SharedUpdateEvidence.attach(PIN, raw,
                Envelope.update(1, "customers", before, Map.of("id", 3, "name", "bea"), null), schema).rowDelta()).isNull();
        raw.removedFields(List.of("name"));
        assertThat(SharedUpdateEvidence.attach(PIN, raw, change, schema)).isSameAs(change);
    }

    @Test void completeImagesRequireEveryComponentOfACompositeKeyToRemainStable() {
        var schema = PdkRowSchema.of(new TapTable("cases")
                .add(new TapField("hospital", "varchar").isPrimaryKey(true).primaryKeyPos(1))
                .add(new TapField("number", "varchar").isPrimaryKey(true).primaryKeyPos(2))
                .add(new TapField("patient", "varchar")));
        var raw = TapUpdateRecordEvent.create();
        var before = Map.<String, Object>of("hospital", "H1", "number", "7", "patient", "P1");
        var after = Map.<String, Object>of("hospital", "H1", "number", "7", "patient", "P9");
        var change = Envelope.update(1, "cases", before, after, null);
        assertThat(SharedUpdateEvidence.attach(PIN, raw, change, schema).rowDelta()).isNotNull()
                .satisfies(delta -> {
                    assertThat(delta.completeImages()).isTrue();
                    delta.validateImages(change.op(), before, after);
                });
        assertThat(SharedUpdateEvidence.attach("other", raw, change, schema)).isSameAs(change);
        for (var field : List.of("hospital", "number", "patient")) {
            var missing = new java.util.LinkedHashMap<>(after);
            missing.remove(field);
            assertThat(SharedUpdateEvidence.attach(PIN, raw,
                    Envelope.update(1, "cases", before, missing, null), schema).rowDelta()).isNull();
        }
        for (var field : List.of("hospital", "number")) {
            var moved = new java.util.LinkedHashMap<>(after);
            moved.put(field, null);
            assertThat(SharedUpdateEvidence.attach(PIN, raw,
                    Envelope.update(1, "cases", moved, moved, null), schema).rowDelta()).isNull();
            moved.put(field, "changed");
            assertThat(SharedUpdateEvidence.attach(PIN, raw,
                    Envelope.update(1, "cases", before, moved, null), schema).rowDelta()).isNull();
        }
    }
}
