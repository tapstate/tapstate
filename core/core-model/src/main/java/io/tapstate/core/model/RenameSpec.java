package io.tapstate.core.model;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Sink-side table rename (§8, X4): explicit per-table map (highest priority)
 * plus bulk rules applied in order: literal replacement, case, then prefix and suffix.
 */
@Doc("Explicit map entries take precedence. Otherwise replace literal text, convert case, then add the prefix and suffix.")
public record RenameSpec(
        @Doc("Explicit per-table rename map from source name to target name; takes highest priority.")
        Map<String, String> map,
        @Doc(value = "Case transform applied to table names before prefix/suffix rules.", key = "case")
        RenameCase caseMode,
        @Doc("Prefix prepended to each target table name.")
        String prefix,
        @Doc("Suffix appended to each target table name.")
        String suffix,
        @Doc("Replace every literal, case-sensitive match in the source name before converting case.")
        Replacement replace,
        @Doc(value = "Dotted map keys that denote physical table names only, never qualified aliases.", key = "literalTables")
        List<String> literalTables) {

    public RenameSpec(Map<String, String> map, RenameCase caseMode, String prefix, String suffix) {
        this(map, caseMode, prefix, suffix, null);
    }

    public RenameSpec(Map<String, String> map, RenameCase caseMode, String prefix, String suffix, Replacement replace) {
        this(map, caseMode, prefix, suffix, replace, null);
    }

    @Doc("One literal substitution in the source table name.")
    public record Replacement(
            @Doc(value = "Non-empty text to find.", required = true, pattern = "[\\s\\S]")
            String from,
            @Doc(value = "Literal replacement text. Use an empty string to delete matches.", required = true)
            String to) {
        public Replacement {
            if (from == null || from.isEmpty() || to == null) {
                throw new IllegalArgumentException("A replacement requires non-empty search text and replacement text");
            }
        }
    }

    public RenameSpec {
        map = map == null ? null : Collections.unmodifiableMap(new LinkedHashMap<>(map));
        literalTables = literalTables == null || literalTables.isEmpty() ? null : List.copyOf(literalTables);
    }
}
