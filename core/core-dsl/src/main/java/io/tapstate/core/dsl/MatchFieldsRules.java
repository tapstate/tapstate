package io.tapstate.core.dsl;

import io.tapstate.core.common.TapstateType;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.ServeResource;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.WriteMode;

import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

/** Validates explicit target match-field declarations that can be judged from the DSL alone. */
public final class MatchFieldsRules {

    private MatchFieldsRules() {
    }

    static void validate(Collection<Resource> resources) {
        for (Resource resource : resources) {
            if (resource instanceof PipelineResource pipeline) {
                if (pipeline.serve() instanceof ServeBlock.Inline inline) {
                    validateSync(inline.sync(), "serve.sync");
                }
            } else if (resource instanceof ServeResource serve) {
                validateSync(serve.sync(), "sync");
            }
        }
    }

    private static void validateSync(List<SyncElement> sync, String path) {
        if (sync == null) {
            return;
        }
        for (int index = 0; index < sync.size(); index++) {
            validateElement(sync.get(index), path + "[" + index + "]");
        }
    }

    /** Checks an authored selection before canonical serialization can omit an empty collection. */
    public static void validateElement(SyncElement element, String elementPath) {
        if (!element.hasMatchFields() && !element.createsMatchIndex()) {
            return;
        }
        if (element.writeMode() != null && element.writeMode() != WriteMode.UPSERT) {
            throw invalid(elementPath + ".write_mode", element.writeMode().yaml(), "upsert");
        }
        if (!element.hasMatchFields()) {
            return;
        }
        validateFields(element.matchFields(), elementPath + ".match_fields");
        Map<String, List<String>> byTable = element.matchFieldsByTable();
        if (byTable != null) {
            if (byTable.isEmpty()) {
                throw invalid(elementPath + ".match_fields_by_table", "{}", "a nonempty table map");
            }
            for (Map.Entry<String, List<String>> entry : byTable.entrySet()) {
                String table = entry.getKey();
                if (table == null || table.isBlank()) {
                    throw invalid(elementPath + ".match_fields_by_table", String.valueOf(table),
                            "a nonblank final table name");
                }
                if (entry.getValue() == null) {
                    throw invalid(elementPath + ".match_fields_by_table." + table, "(absent)",
                            "a nonempty ordered field list");
                }
                validateFields(entry.getValue(), elementPath + ".match_fields_by_table." + table);
            }
        }
    }

    public static DslException unavailableOutput(String node, String table, String reason) {
        String path = table == null ? node + ".match_fields" : node + "." + table + ".match_fields";
        return invalid(path, reason, "an output model for this target table");
    }

    /**
     * Validates a selection against the current producer model for one final target table.
     *
     * @return {@code true} when every field is a required non-null integer or string and the ordered tuple
     *         matches a proven unique candidate identity on this output; {@code false} for an accepted
     *         non-unique top-level scalar match key.
     */
    public static boolean validateOutput(String node, String table, List<String> fields, NodeModelEvidence evidence) {
        String path = node + "." + table + ".match_fields";
        boolean allUniqueScalars = true;
        for (var name : fields) {
            var field = evidence.fields().get(name);
            if (field == null || field.type() == TapstateType.JSON
                    || field.type() == TapstateType.MAP || field.type() == TapstateType.ARRAY) {
                throw invalid(path, name, "a top-level non-container output field");
            }
            boolean uniqueScalar = field.presence() == NodeModelEvidence.Presence.REQUIRED
                    && field.nullability() == NodeModelEvidence.Nullability.NON_NULL
                    && (field.type() == TapstateType.INT64 || field.type() == TapstateType.STRING);
            if (!uniqueScalar) {
                allUniqueScalars = false;
            }
        }
        return allUniqueScalars && evidence.identities().stream().anyMatch(candidate -> candidate.matches(fields));
    }

    private static void validateFields(List<String> fields, String path) {
        if (fields == null) {
            return;
        }
        if (fields.isEmpty()) {
            throw invalid(path, "[]", "a nonempty ordered field list");
        }
        HashSet<String> seen = new HashSet<>();
        for (String field : fields) {
            if (field == null || field.isBlank()) {
                throw invalid(path, String.valueOf(field), "a nonblank field name");
            }
            if (!seen.add(field)) {
                throw invalid(path, field, "a list without duplicate fields");
            }
        }
    }

    private static DslException invalid(String path, String value, String expected) {
        return new DslException(DslError.ILLEGAL_VALUE, path, 0, 0, null,
                Map.of("value", value, "expected", expected));
    }
}
