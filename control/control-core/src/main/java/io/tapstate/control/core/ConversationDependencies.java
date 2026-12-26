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

    public static Snapshot visibility(Map<String, SourceResource> sources) {
        return new Snapshot(Map.copyOf(sources));
    }

    // Revalidate the used input schemas as well as verified output fields. A missing rename
    // source can compile as a no-op without changing the direct child comparison.
    static String proposalDigest(String connections, Map<String,Object> candidate,
                                 Map<String,Object> inputs, ConversationAccess access) {
        var outputs = new java.util.TreeMap<String, Object>();
        if (candidate.get("outputFields") instanceof java.util.List<?> fields) {
            for (var field : fields) {
                var row = ConversationCodec.object(field);
                outputs.put((String) row.get("path"), row.get("after"));
            }
        }
        return access.digest(java.util.List.of(connections, outputs, inputs));
    }

    /** In-memory only. A table grant can survive replacement of the connection behind its ID. */
    public static final class Snapshot implements Predicate<Set<String>> {
        private final Map<String, SourceResource> sources;

        private Snapshot(Map<String, SourceResource> sources) { this.sources = sources; }

        @Override public boolean test(Set<String> dependencies) {
            return dependencies.stream().allMatch(value -> visible(value, dependencies, sources));
        }

        Map<String, SourceSchemaQueryService.DiscoveryBinding> discoveryBindings(Set<String> dependencies) {
            var result = new java.util.LinkedHashMap<String, SourceSchemaQueryService.DiscoveryBinding>();
            for (String id : sourceIds(dependencies)) {
                var source = sources.get(id);
                if (source == null) throw ConversationState.missing();
                result.put(id, SourceSchemaQueryService.DiscoveryBinding.capture(source));
            }
            return Map.copyOf(result);
        }

        // Bind just the connections used by this proposal. Table grants are checked independently.
        String connectionDigest(Set<String> dependencies, ConversationAccess access) {
            var bindings = new java.util.TreeMap<String, Object>();
            for (String id : sourceIds(dependencies)) {
                var source = sources.get(id);
                if (source == null) throw ConversationState.missing();
                bindings.put(id, java.util.List.of(source.connector(), source.config()));
            }
            return access.digest(bindings);
        }

        Predicate<Set<String>> checkedAgainst(Snapshot validated) {
            return dependencies -> {
                if (!test(dependencies)) return false;
                for (String id : sourceIds(dependencies)) {
                    var expected = validated.sources.get(id);
                    var actual = sources.get(id);
                    if (expected == null || !expected.connector().equals(actual.connector())
                            || !expected.config().equals(actual.config())) throw ConversationState.changed();
                }
                return true;
            };
        }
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
