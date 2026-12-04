package io.tapstate.adapters.pdk;

import static org.assertj.core.api.Assertions.assertThat;

import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.RowDelta;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class MongoUpdateEvidenceTest {
    @Test
    void keepsReportedAssignmentsAndRemovalsSeparateFromTheLookupImage() {
        var image = new LinkedHashMap<String, Object>();
        image.put("_id", 7L);
        image.put("nullable", null);
        image.put("fromLaterUpdate", "later");
        var raw = TapUpdateRecordEvent.create().removedFields(List.of("retired", "nested.retired"));
        raw.setIsReplaceEvent(false);
        raw.setInfo(Map.of("updatedFields", Set.of("nullable")));
        var decoded = Envelope.update(1, "orders", Map.of("_id", 7L), image, null);

        var event = MongoUpdateEvidence.attach(raw, decoded);

        assertThat(event.rowDelta()).isEqualTo(new RowDelta("_id", List.of("nullable"), List.of("retired", "nested.retired")));
        assertThat(event.after()).containsEntry("nullable", null).containsEntry("fromLaterUpdate", "later");
        assertThat(event.removed()).isEmpty();
    }

    @Test
    void neverAttachesProofWhenAReportedAssignmentIsMissingOrTheOperationIsAReplacement() {
        var raw = TapUpdateRecordEvent.create();
        raw.setIsReplaceEvent(false);
        raw.setInfo(Map.of("updatedFields", Set.of("missing")));
        var decoded = Envelope.update(1, "orders", Map.of("_id", 7L), Map.of("_id", 7L, "other", 1), null);
        assertThat(MongoUpdateEvidence.attach(raw, decoded).rowDelta()).isNull();
        raw.setIsReplaceEvent(true);
        raw.setInfo(Map.of("updatedFields", Set.of("other")));
        assertThat(MongoUpdateEvidence.attach(raw, decoded).rowDelta()).isNull();
    }
}
