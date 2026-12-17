package io.tapstate.app;

import io.tapstate.core.dsl.ValidationDeclarations;
import io.tapstate.core.model.*;
import io.tapstate.core.validation.*;
import io.tapstate.spi.store.ArtifactStore;
import java.util.*;
import java.util.regex.Pattern;

/** Content-only arrays assembled from explicitly tagged, independently readable physical tables. */
record ValidationNestBranches(Map<String, Part> parts, Optional<Selection> selection) {
    record Part(String alias, String field, String tag) {}
    record Selection(String path, String projected, String output) {}
    static final ValidationNestBranches NONE = new ValidationNestBranches(Map.of(), Optional.empty());
    private static final String FIELD = "([a-zA-Z_][a-zA-Z_0-9]*)";
    // Only a complete two-component key can select a single member independent of array order.
    private static final Pattern PICK = Pattern.compile("after\\."+FIELD+"\\.filter\\("+FIELD+
            ", *\\2\\."+FIELD+" *== *'([^'\\\\]{1,256})' *&& *\\2\\."+FIELD+
            " *== *-?[0-9]{1,18}\\)\\.map\\("+FIELD+", *\\6\\."+FIELD+"\\)");

    static Optional<ValidationNestPreflight.Declaration> declare(ValidationDeclarations.Inspection output,
            ValidationTaskSpec.Mapping mapping, ArtifactStore artifacts) {
        if (output.steps().size()>=ValidationOperatorBinding.MAX_RULES || !ValidationOperatorProgram.countViewParents(output, mapping)
                || output.routes().size() > ValidationOperatorBinding.MAX_RELATIONS + 1) return Optional.empty();
        var nest = output.steps().values().stream().filter(step -> step.body() instanceof TransformBody.Nest)
                .findFirst().orElseThrow();
        var aliases = ((FromClause.Aliases) nest.from()).aliases();
        var root = ((TransformBody.Nest) nest.body()).root();
        var branches = new LinkedHashMap<String,Part>();
        var inputs = new LinkedHashMap<String,ValidationTaskSpec.Table>();
        inputs.put(root.from(),mapping.source());
        var children = new LinkedHashMap<FromRef,Embed>();
        for (var child : root.embed()) {
            if (child.key()!=null || child.hasAlternatives() || !child.rollupFields().isEmpty()
                    || child.embed()!=null && !child.embed().isEmpty() || !child.path().matches("[a-zA-Z_][a-zA-Z_0-9]*")
                    || child.arrayKey()==null || child.arrayKey().size()!=2 || child.on().size()!=1
                    || !child.on().containsValue(root.key().getFirst())
                    || children.put(aliases.get(child.from()),child)!=null) return Optional.empty();
        }
        var parent = output.routes().stream().filter(r -> r.selector().equals(aliases.get(root.from()))
                && !r.steps().isEmpty() && r.steps().getFirst().equals(nest))
                .findFirst().orElseThrow();
        var tail = parent.steps();
        if (tail.size()>2) return Optional.empty();
        var tags = new HashSet<List<String>>();
        for (var route : output.routes()) {
            if (route.equals(parent)) continue;
            int count = route.steps().size()-tail.size();
            if (count<1 || count>2 || !route.steps().subList(count,route.steps().size()).equals(tail)
                    || count==2 && !(route.steps().get(1).body() instanceof TransformBody.Union)) return Optional.empty();
            var child = children.get(FromRef.literal(route.steps().get(count-1).id()));
            if (child==null || !(route.steps().getFirst().body() instanceof TransformBody.MapProjection map)
                    || map.softDelete()!=null || map.fields().size()!=1) return Optional.empty();
            String field = child.arrayKey().getFirst();
            String tag = switch (map.fields().get(field)) {
                case FieldRule.Literal literal when literal.value() instanceof String value -> value;
                case FieldRule.Computed expr when expr.celExpr().equals("src") -> route.table();
                case null, default -> null;
            };
            if (tag==null || field.equals(child.arrayKey().getLast()) || tag.isBlank() || tag.length()>256 || child.on().containsKey(field)
                    || !tags.add(List.of(child.from(),tag))) return Optional.empty();
            var source = StoredArtifacts.requireSource(artifacts,route.source());
            if (!SourceTableSelection.selectsTableName(source,route.table())) return Optional.empty();
            String id = branches.values().stream().noneMatch(b -> b.alias().equals(child.from()))
                    ? child.from() : "branch_"+branches.size();
            if (inputs.containsKey(id) || !id.equals(child.from()) && aliases.containsKey(id)) return Optional.empty();
            branches.put(id,new Part(child.from(),field,tag));
            inputs.put(id,ValidationSelectedDeclarations.table(id,source,route.table()));
        }
        if (branches.isEmpty() || branches.size() < children.size() || !inputs.keySet().containsAll(aliases.keySet())) return Optional.empty();
        Optional<Selection> pick = Optional.empty();
        if (tail.size()==2) {
            var map = (TransformBody.MapProjection)tail.getLast().body();
            if (map.fields().size()!=1) return Optional.empty();
            var field = map.fields().entrySet().iterator().next();
            if (!(field.getValue() instanceof FieldRule.Computed expression) || expression.celExpr().length()>1024
                    || root.embed().stream().anyMatch(child -> child.path().equals(field.getKey()))) return Optional.empty();
            var match = PICK.matcher(expression.celExpr());
            if (!match.matches() || root.embed().stream().noneMatch(child -> child.path().equals(match.group(1))
                    && child.arrayKey().equals(List.of(match.group(3),match.group(5)))
                    && tags.contains(List.of(child.from(),match.group(4))))) return Optional.empty();
            pick = Optional.of(new Selection(match.group(1),match.group(7),field.getKey()));
        }
        return Optional.of(new ValidationNestPreflight.Declaration(nest,root,Collections.unmodifiableMap(inputs),
                List.of(),List.of(),tail.size()==2 ? Optional.of(tail.getLast()) : Optional.empty(),0,
                new ValidationNestBranches(Collections.unmodifiableMap(branches),pick)));
    }

    ValidationKeyBinding.Component tagKey(String id) {
        return new ValidationKeyBinding.Component(List.of(parts.get(id).field()),ValidationKey.Kind.TEXT,
                Set.of("text"),ValidationKeyBinding.NumericPolicy.EXACT_ONLY);
    }
}
