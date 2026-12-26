package io.tapstate.control.core;

import io.tapstate.core.model.SourceResource;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

/** Internal table bindings inside the encrypted, opaque dependency set. */
public final class ConversationDependencies {
    // Source identifiers cannot contain control characters. Empty table means known source-only metadata.
    private static final String PREFIX = "\u0000table\u0000";
    private ConversationDependencies() {}

    public static Set<String> capture(Set<String> sources, Map<String, Set<String>> tables) {
        var result = new LinkedHashSet<>(sources);
        result.addAll(tables.keySet());
        for (String source : Set.copyOf(result)) result.add(binding(source, ""));
        tables.forEach((source, names) -> names.forEach(table -> result.add(binding(source, table))));
        return Set.copyOf(result);
    }

    public static Set<String> sourceIds(Set<String> dependencies) {
        return dependencies.stream().filter(value -> !value.startsWith(PREFIX))
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
    }

    private static String binding(String source, String table) {
        if (source.indexOf(0) >= 0 || table.indexOf(0) >= 0) throw ConversationState.invalid();
        return PREFIX + source + '\u0000' + table;
    }

    static Predicate<Set<String>> visibility(Map<String, SourceResource> sources) {
        return dependencies -> dependencies.stream().allMatch(value -> visible(value, dependencies, sources));
    }

    private static boolean visible(String value, Set<String> dependencies, Map<String, SourceResource> sources) {
        if (!value.startsWith(PREFIX)) {
            var source = sources.get(value);
            // Old rows have no table evidence. A closed scope cannot safely disclose them.
            return source != null && (source.tables() == null || dependencies.contains(binding(value, "")));
        }
        int separator = value.indexOf('\u0000', PREFIX.length());
        if (separator < 0 || value.indexOf('\u0000', separator + 1) >= 0) return false;
        String id = value.substring(PREFIX.length(), separator);
        var source = sources.get(id);
        if (source == null || !dependencies.contains(id)) return false;
        String table = value.substring(separator + 1);
        return table.isEmpty() || SourceTableScope.permits(source, table);
    }
}
