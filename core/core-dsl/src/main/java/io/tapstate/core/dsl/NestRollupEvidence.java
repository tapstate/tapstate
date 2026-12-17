package io.tapstate.core.dsl;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.aggregate.RollupError;
import io.tapstate.core.dsl.aggregate.RollupScope;
import io.tapstate.core.dsl.aggregate.RollupSpec;
import io.tapstate.core.dsl.aggregate.ValueType;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.RollupFunction;

import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Types visible to a Nest rollup over the captured inputs of one derivation. */
final class NestRollupEvidence {
    private final Map<String, NodeModelEvidence> inputs;
    private final Map<String, Map<String, ValueType>> columns = new HashMap<>();
    private final Map<Embed, Map<String, NodeModelEvidence.Field>> results = new IdentityHashMap<>();

    NestRollupEvidence(Map<String, NodeModelEvidence> inputs) {
        this.inputs = inputs;
    }

    Map<String, NodeModelEvidence.Field> fields(Embed embed) {
        if (embed.rollupFields().isEmpty()) return Map.of();
        var existing = results.get(embed);
        if (existing != null) return existing;
        var element = new RollupScope.Element(columns(embed.from()));
        if (embed.embed() != null) {
            for (var child : embed.embed()) {
                var direction = direction(embed, child);
                // Until the parent key is resolved the path could be a missing reference.
                var types = direction == Direction.UNKNOWN && child.path() != null ? Map.<String, ValueType>of() : columns(child.from());
                element.addChild(child, types, direction != Direction.GATHERED);
                fields(child).forEach((name, field) -> element.addResult(name, ValueType.of(field.type())));
            }
        }
        var scope = element.build();
        var output = new LinkedHashMap<String, NodeModelEvidence.Field>();
        embed.rollupFields().forEach((name, declaration) -> {
            try {
                var spec = RollupCompiler.compile(name, declaration, scope);
                output.put(name, new NodeModelEvidence.Field(spec.resultType().type(), nullability(spec),
                        NodeModelEvidence.Presence.REQUIRED, null));
            } catch (TapstateException error) {
                if (error.code() != RollupError.TYPE_UNKNOWN) throw error;
                output.put(name, new NodeModelEvidence.Field(TapstateType.UNKNOWN, NodeModelEvidence.Nullability.UNKNOWN,
                        NodeModelEvidence.Presence.REQUIRED, null));
            }
        });
        results.put(embed, output);
        return output;
    }

    private Map<String, ValueType> columns(String alias) {
        return columns.computeIfAbsent(alias, key -> {
            var input = inputs.get(key);
            if (input == null) return Map.of();
            var types = new LinkedHashMap<String, ValueType>();
            input.fields().forEach((name, field) -> types.put(name, ValueType.of(field.type())));
            return types;
        });
    }

    private enum Direction { REFERENCE, GATHERED, UNKNOWN }

    private Direction direction(Embed parent, Embed child) {
        if (child.as() == EmbedAs.FLAT || child.as() == EmbedAs.ROLLUP) return Direction.GATHERED;
        if (child.hasAlternatives()) return Direction.REFERENCE;
        var parentKey = resolveKey(parent);
        if (parentKey.isEmpty()) return Direction.UNKNOWN;
        var childKey = resolveKey(child);
        return NestJoinSplit.split(child.on(), parentKey.get(), childKey.orElse(null))
                .map(split -> split.isReference() ? Direction.REFERENCE : Direction.GATHERED)
                .orElse(Direction.REFERENCE);
    }

    private Optional<List<String>> resolveKey(Embed embed) {
        var declared = embed.key();
        if (declared != null && !declared.isEmpty()) {
            return Optional.of(declared);
        }
        var input = inputs.get(embed.from());
        if (input == null) return Optional.empty();
        var available = input.identities().stream().filter(candidate -> candidate.unavailable() == null).toList();
        var key = available.stream().filter(candidate -> candidate.sourceIdentity().kind() == NodeModelEvidence.Kind.PRIMARY_KEY)
                .findFirst().orElse(available.size() == 1 ? available.getFirst() : null);
        if (key == null || key.outputNames().stream().anyMatch(names -> names.size() != 1)) return Optional.empty();
        return Optional.of(key.outputNames().stream().map(List::getFirst).toList());
    }

    private static NodeModelEvidence.Nullability nullability(RollupSpec spec) {
        boolean count = spec.function() == RollupFunction.COUNT || spec.function() == RollupFunction.COUNT_DISTINCT;
        boolean pick = spec.function() == RollupFunction.FIRST || spec.function() == RollupFunction.LAST;
        // A missing reference yields null even with a default. A winning first/last value can itself be null.
        return spec.references().isEmpty() && (count || spec.defaultValue() != null && !pick)
                ? NodeModelEvidence.Nullability.NON_NULL : NodeModelEvidence.Nullability.MAY_BE_NULL;
    }
}
