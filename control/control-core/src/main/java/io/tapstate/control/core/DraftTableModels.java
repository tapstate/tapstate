package io.tapstate.control.core;

import io.tapstate.control.core.DraftModelRefresh.PlannedOutput;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.DraftModelStore.Output;
import io.tapstate.spi.store.DraftModelStore.Snapshot;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** A final table may receive several streams, each with its own schema and key domain. */
public final class DraftTableModels {
    private DraftTableModels() {}

    /** Summary plans follow their member plans so workers can consume their immutable snapshots. */
    public static List<PlannedOutput> withSummaries(List<PlannedOutput> streams) {
        var result = new ArrayList<>(streams);
        var groups = new LinkedHashMap<Output, List<PlannedOutput>>();
        for (var plan : streams) {
            var output = plan.output();
            if (output.table() != null && output.stream() != null) {
                groups.computeIfAbsent(new Output(output.node(), output.table(), null),
                        ignored -> new ArrayList<>()).add(plan);
            }
        }
        groups.forEach((table, members) -> {
            if (members.size() < 2) return;
            members.sort(Comparator.comparing(plan -> plan.output().stream()));
            var ids = members.stream().map(PlannedOutput::modelId).toList();
            var fingerprint = CanonicalHash.ofText(JsonWriter.write(ids));
            var blocked = members.stream().anyMatch(plan -> plan.diagnostic() != null);
            result.add(blocked ? new PlannedOutput(table, fingerprint, "member-model-unavailable", null)
                    : new PlannedOutput(table, fingerprint, null, null, ids));
        });
        return List.copyOf(result);
    }

    /** Field coverage describes the published schemas. Even the same primary key on two streams can collide. */
    static String render(PlannedOutput summary, Map<String, Snapshot> snapshots) {
        var streamModels = new TreeMap<String, String>();
        var physical = new TreeMap<String, String>();
        var coverage = new TreeMap<String, Map<String, Object>>();
        for (var id : summary.members()) {
            var member = snapshots.get(id);
            if (member == null || !summary.output().table().equals(member.targetTable())
                    || !summary.output().node().equals(member.node()) || member.stream() == null) {
                throw new IllegalStateException("table summary member unavailable");
            }
            var model = (Map<?, ?>) JsonReader.parse(member.modelJson());
            streamModels.put(member.stream(), id);
            physical.put(member.stream(), (String) model.get("physicalModelFingerprint"));
            for (Object field : (List<?>) model.get("fields")) {
                var fieldModel = (Map<?, ?>) field;
                String name = (String) fieldModel.get("name");
                coverage.computeIfAbsent(name, ignored -> new TreeMap<>()).put(member.stream(), fieldModel);
            }
        }
        var fields = new ArrayList<Map<String, Object>>();
        coverage.forEach((name, perStream) -> {
            var field = new LinkedHashMap<String, Object>();
            field.put("name", name);
            field.put("presentInEveryStreamModel", perStream.size() == streamModels.size());
            field.put("byStream", perStream);
            fields.add(field);
        });
        var model = new LinkedHashMap<String, Object>();
        model.put("table", summary.output().table());
        model.put("streamModels", streamModels);
        model.put("physicalModelFingerprint", CanonicalHash.ofText(JsonWriter.write(physical)));
        model.put("fields", fields);
        model.put("candidateKeys", List.of());
        model.put("keyDiagnostic", "cross-stream-uniqueness-unproven");
        return JsonWriter.write(model);
    }
}
