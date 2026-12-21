package io.tapstate.adapters.pdk;

import static org.assertj.core.api.Assertions.assertThat;

import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.RowDelta;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.spi.capture.CaptureConfig;
import io.tapstate.spi.capture.CaptureStart;
import io.tapstate.spi.capture.SharedNotes;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class MongoUpdateEvidenceTest {
    @Test
    void sharedCaptureKeepsReportedChangesAcrossCompatibleBuilds(@TempDir Path dir) throws Exception {
        var jar = Synthetic.mongoUpdateSource(dir);
        var node = new PipelineNode("orders", "source");
        var direct = new CaptureConfig("mongodb", Map.of(), List.of("items"), node);
        var shared = direct.sharing(new SharedNotes("mc-orders", List.of(node)));
        var digest = java.util.HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256")
                .digest(java.nio.file.Files.readAllBytes(jar)));
        for (String version : List.of("2.0.7", "2.0.11-SNAPSHOT")) {
            var ref = new ConnectorRef(List.of(jar), PdkBsonDecimal.MONGODB, version, null, null, digest, false);
            try (var port = new PdkCapturePort(id -> ref, new HeapKeyedState())) {
                assertThat(readUpdate(port, shared).rowDelta()).as(version)
                        .isEqualTo(new RowDelta("_id", List.of("sku"), List.of("obsolete")));
                assertThat(readUpdate(port, direct).rowDelta()).isNull();
            }
        }
    }

    @Test
    void aBoundCopyUsesTheDocumentKeyWithoutEnablingDirectResumeOrRejectionReceipts() {
        String digest = "a".repeat(64);
        var ref = new ConnectorRef(List.of(), PdkBsonDecimal.MONGODB, "2.0.11", null, null, digest, false);
        assertThat(PdkSinkPort.verifiedFieldRemovalKey("mongodb", digest)).isEqualTo("_id");
        assertThat(PdkSinkPort.verifiedFieldRemovalKey("mongodb", null)).isNull();
        assertThat(PdkSinkPort.verifiedFieldRemovalKey("other", digest)).isNull();
        assertThat(PdkCapturePort.supportsPositionedResume("mongodb", digest)).isFalse();
        assertThat(MongoUpdateEvidence.isVerifiedArtifact("mongodb", ref)).isFalse();
    }

    private static Envelope readUpdate(PdkCapturePort port, CaptureConfig config) throws Exception {
        var received = new LinkedBlockingQueue<Envelope>();
        try (var subscription = port.cdc(config, CaptureStart.present(), (events, pos) -> received.addAll(events))) {
            var event = received.poll(5, TimeUnit.SECONDS);
            assertThat(event).isNotNull();
            return event;
        }
    }

    @Test
    void anExplicitNullDocumentIdIsDistinctFromAnAbsentId() {
        var raw = TapUpdateRecordEvent.create();
        raw.setIsReplaceEvent(false);
        raw.setInfo(Map.of("updatedFields", Set.of("name")));
        var image = new LinkedHashMap<String, Object>();
        image.put("name", "new");
        assertThat(MongoUpdateEvidence.attach(raw, Envelope.update(1, "orders", null, image, null)).rowDelta()).isNull();
        image.put("_id", null);
        assertThat(MongoUpdateEvidence.attach(raw, Envelope.update(1, "orders", null, image, null)).rowDelta())
                .isEqualTo(new RowDelta("_id", List.of("name"), List.of()));
        assertThat(MongoUpdateEvidence.attach(raw, Envelope.update(1, "orders", Map.of("_id", 1), image, null))
                .rowDelta()).isNull();
    }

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
