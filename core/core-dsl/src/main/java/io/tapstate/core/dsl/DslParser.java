package io.tapstate.core.dsl;

import io.tapstate.core.common.TapstateType;
import io.tapstate.core.model.BatchSpec;
import io.tapstate.core.model.DdlPolicy;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.RollupField;
import io.tapstate.core.model.RollupFunction;
import io.tapstate.core.model.RollupPick;
import io.tapstate.core.model.RollupResultType;
import io.tapstate.core.model.ErrorPolicy;
import io.tapstate.core.model.ExecutionSpec;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.JoinEngine;
import io.tapstate.core.model.Metadata;
import io.tapstate.core.model.NestOrder;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.NestStateStorage;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.PushElement;
import io.tapstate.core.model.PushFormat;
import io.tapstate.core.model.QueryElement;
import io.tapstate.core.model.QueryType;
import io.tapstate.core.model.ReadMode;
import io.tapstate.core.model.RenameCase;
import io.tapstate.core.model.RenameSpec;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.ServeResource;
import io.tapstate.core.model.Settings;
import io.tapstate.core.model.SourceMode;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.Srs;
import io.tapstate.core.model.SrsSchemaEvolution;
import io.tapstate.core.model.StartFromResolution;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.Storage;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.common.ReservedField;
import io.tapstate.core.model.InternalFields;
import io.tapstate.core.model.OnFullLoad;
import io.tapstate.core.model.TableRef;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.TransformResource;
import io.tapstate.core.model.ViewBlock;
import io.tapstate.core.model.ViewResource;
import io.tapstate.core.model.WriteMode;
import org.yaml.snakeyaml.DumperOptions;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;
import org.yaml.snakeyaml.error.MarkedYAMLException;
import org.yaml.snakeyaml.error.YAMLException;
import org.yaml.snakeyaml.nodes.MappingNode;
import org.yaml.snakeyaml.nodes.Node;
import org.yaml.snakeyaml.nodes.NodeTuple;
import org.yaml.snakeyaml.nodes.ScalarNode;
import org.yaml.snakeyaml.nodes.SequenceNode;
import org.yaml.snakeyaml.representer.Representer;

import io.tapstate.core.sql.SqlFrontEnd;
import io.tapstate.core.sql.SqlFrontEndException;
import io.tapstate.core.sql.Unsupported;

import java.io.StringReader;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

/**
 * Parses a single {@code .tap.yml} document into its resource model (plan poc1 B3). The
 * inverse of {@code CanonicalWriter}: parse accepts any legal YAML style, rejects fields
 * outside the tapstate/v1 schema (§11.5) at every nesting level, and normalizes sugar
 * (string use-references, omitted natural-order wiring, anonymous id generation, source
 * scalar/list). The resulting model is the post-normalization form (canonical-form.md §1).
 * It composes the snakeyaml node tree (rather than {@code load()}) so every error can
 * carry a source position.
 */
public final class DslParser {

    private static final String VERSION_FIELD = "version";
    private static final String METADATA_FIELD = "metadata";
    private static final String EXPERIMENTAL_FIELD = "experimental";
    private static final String CONNECTOR_FIELD = "connector";
    private static final String OPTIONS_FIELD = "options";
    private static final String EXPECTED_TOKEN = "expected";
    private static final String VALUE_TOKEN = "value";
    private static final String SOURCE_ID_FIELD_TOKEN = "source_id_field";
    private static final String SOURCE_TOKEN = "source";
    private static final String TRANSFORMS_FIELD = "transforms";
    private static final String SERVE_TOKEN = "serve";
    private static final String PRIMARY_KEY_FIELD = "primary_key";
    private static final String STORAGE_FIELD = "storage";
    private static final String FILTER_TOKEN = "filter";
    private static final String FORMAT_FIELD = "format";
    private static final String EXECUTION_FIELD = "execution";

    static final Set<String> SOURCE_KEYS = Set.of(
            VERSION_FIELD, "kind", "id", METADATA_FIELD, CONNECTOR_FIELD, "config", "mode",
            "tables", OPTIONS_FIELD, "srs", EXECUTION_FIELD, EXPERIMENTAL_FIELD);
    static final Set<String> PIPELINE_KEYS = Set.of(
            VERSION_FIELD, "kind", "id", METADATA_FIELD, SOURCE_TOKEN, TRANSFORMS_FIELD, "view", SERVE_TOKEN,
            "settings", EXPERIMENTAL_FIELD);
    static final Set<String> METADATA_KEYS = Set.of("labels", "description", "cloud", "user_id");
    static final Set<String> SRS_KEYS = Set.of("key", "retention", "schema_evolution", "queryable", "enabled");
    /**
     * The engine options a source accepts. Options are the engine's own configuration, so the key
     * set is a closed vocabulary the product owns - unlike config, whose keys belong to the
     * connector and stay free. Every key that used to be accepted here had no reader anywhere in
     * the product, so the vocabulary is empty and each of them is now rejected by name. Adding an
     * engine option means adding a typed component to the owning record and naming it here.
     */
    private static final Set<String> NO_ENGINE_OPTIONS = Set.of();
    static final Set<String> TABLE_SPEC_KEYS = Set.of("name", FILTER_TOKEN, "pk", OPTIONS_FIELD);
    static final Set<String> STEP_BASE_KEYS =
            Set.of("id", "type", "from", OPTIONS_FIELD, EXECUTION_FIELD, EXPERIMENTAL_FIELD);
    static final Set<String> STEP_USE_KEYS = Set.of("id", "use", "from", OPTIONS_FIELD, EXECUTION_FIELD);
    private static final Set<String> NEST_ROOT_KEYS =
            Set.of("from", "key", "mode", "trackKeyChanges", "embed");
    static final Set<String> NEST_STATE_KEYS = Set.of("database");
    static final Set<String> REQUIRED_NEST_STATE_KEYS = Set.of("database");
    private static final Set<String> EMBED_KEYS = Set.of(
            "from", "on", "orOn", "as", "path", "key", "arrayKey", "ignoreUpdates", "trackKeyChanges", "embed",
            "rollup");
    /** The keys that qualify a rollup field's one function rather than naming it. */
    static final Set<String> ROLLUP_OPTION_KEYS = Set.of("filter", "type", "default");
    static final Set<String> ROLLUP_PICK_KEYS = Set.of("value", "by");
    private static final Set<String> VIEW_INLINE_KEYS = Set.of(
            "id", "from", PRIMARY_KEY_FIELD, STORAGE_FIELD, "write_mode", "on_full_load", EXECUTION_FIELD);
    private static final Set<String> VIEW_USE_KEYS = Set.of("id", "use", "from");
    private static final Set<String> STORAGE_KEYS = Set.of("hot", "warm", "cold");
    private static final Set<String> HOT_KEYS = Set.of("ttl");
    private static final Set<String> WARM_KEYS = Set.of("collection", "indexes");
    private static final Set<String> COLD_KEYS = Set.of("partition_by");
    private static final Set<String> SERVE_USE_KEYS = Set.of("id", "use", "from");
    private static final Set<String> SERVE_INLINE_KEYS = Set.of("id", "from", "sync", "query", "push");
    static final Set<String> SOURCE_REF_KEYS = Set.of("id", "srs", "nodeConfig", "as", "start_from");
    static final Set<String> SYNC_KEYS = Set.of(
            "id", SOURCE_TOKEN, "write_mode", "rename", "ddl", "on_full_load", "internal_fields", OPTIONS_FIELD,
            EXECUTION_FIELD, "match_fields", "match_fields_by_table", "create_match_index");
    static final Set<String> EXECUTION_KEYS = Set.of("parallelism", "batch");
    static final Set<String> BATCH_KEYS = Set.of("max_records", "max_wait");
    private static final String SOFT_DELETE_TOKEN = "soft_delete";
    private static final String FIELDS_TOKEN = "fields";
    private static final Set<String> RENAME_KEYS = Set.of("map", "case", "prefix", "suffix");
    private static final Set<String> QUERY_KEYS = Set.of("type", "backend");
    static final Set<String> PUSH_KEYS = Set.of("id", SOURCE_TOKEN, "topic", FORMAT_FIELD, OPTIONS_FIELD);
    private static final Set<String> SETTINGS_KEYS = Set.of(
            "error_policy", "batch_size", "parallelism", "schedule", "read_mode", "start_from");
    static final Set<String> TRANSFORM_DEF_KEYS = Set.of(
            VERSION_FIELD, "kind", "id", METADATA_FIELD, "type", OPTIONS_FIELD, EXPERIMENTAL_FIELD);
    private static final Set<String> VIEW_DEF_KEYS = Set.of(
            VERSION_FIELD, "kind", "id", METADATA_FIELD, PRIMARY_KEY_FIELD, STORAGE_FIELD,
            "write_mode", "on_full_load", EXECUTION_FIELD, EXPERIMENTAL_FIELD);
    private static final Set<String> SERVE_DEF_KEYS = Set.of(
            VERSION_FIELD, "kind", "id", METADATA_FIELD, "sync", "query", "push", EXPERIMENTAL_FIELD);

    /*
     * What each position must carry, checked against the map right after its keys are closed.
     *
     * These are the model's required components minus the ones the parser supplies itself - a
     * generated id, a from: taken from natural order - so they are a subset of the record's non-null
     * contract rather than a reading of it. StructuralKeyDerivationTest re-derives each from its
     * record and names the parser-supplied exceptions, so a component that becomes required without
     * reaching this list turns red there instead of becoming a NullPointerException at the boundary.
     */
    static final Set<String> REQUIRED_SOURCE_KEYS = Set.of("id", CONNECTOR_FIELD);
    static final Set<String> REQUIRED_PIPELINE_KEYS = Set.of("id", SOURCE_TOKEN);
    /** Every definition body: the rest of what they require is supplied or checked by shape. */
    static final Set<String> REQUIRED_DEFINITION_KEYS = Set.of("id");
    // A view carries a key of its own; the other two definition bodies do not, so they cannot share
    // one set. The key is what the sink indexes uniquely, so a view without it cannot be built.
    static final Set<String> REQUIRED_VIEW_DEF_KEYS = Set.of("id", PRIMARY_KEY_FIELD);
    // Only the key: an inline view's id is generated when omitted and its from comes from natural
    // order, so neither is required of the document even though the model requires both.
    static final Set<String> REQUIRED_VIEW_INLINE_KEYS = Set.of(PRIMARY_KEY_FIELD);
    static final Set<String> REQUIRED_TABLE_SPEC_KEYS = Set.of("name");
    static final Set<String> REQUIRED_SYNC_KEYS = Set.of(SOURCE_TOKEN);
    static final Set<String> REQUIRED_PUSH_KEYS = Set.of(SOURCE_TOKEN);
    static final Set<String> REQUIRED_QUERY_KEYS = Set.of("type");
    static final Set<String> REQUIRED_HOT_KEYS = Set.of("ttl");
    static final Set<String> REQUIRED_WARM_KEYS = Set.of("collection");
    static final Set<String> REQUIRED_NEST_ROOT_KEYS = Set.of("from");
    static final Set<String> REQUIRED_EMBED_KEYS = Set.of("from", "on", "as");

    /** Parses one YAML document into its {@link Resource} model. */
    public Resource parse(String yaml) {
        return bind(rootMapping(yaml));
    }

    /** Parses once while retaining which top-level fields the author actually supplied. */
    public ParsedResource parseWithDeclaredFields(String yaml) {
        MappingNode mapping = rootMapping(yaml);
        Set<String> fields = Set.copyOf(YamlMap.of(mapping, "").keys());
        return new ParsedResource(bind(mapping), fields);
    }

    public record ParsedResource(Resource resource, Set<String> declaredFields) {
        public ParsedResource {
            Objects.requireNonNull(resource, "resource");
            declaredFields = Set.copyOf(declaredFields);
        }
    }

    /**
     * Parses text an earlier release wrote, dropping the keys this build has retired since.
     *
     * <p>A release that stops accepting a field it used to emit leaves behind stored text this build's
     * grammar refuses. The only thing that reads that text is the upgrade, so refusing it there strands
     * the store with no forward path at all: the server does not start, and the one component that
     * would repair the document is the one throwing. Dropping the retired key is the whole of what
     * carrying it forward could mean -- this build has nowhere to put the value.
     *
     * <p>The keys are named by the caller and kept nowhere here, because what a given upgrade retired
     * is a fact about that upgrade rather than about the grammar. This is not a leniency switch for
     * ordinary parsing: nothing on the authoring path may call it, and a document reaching a user is
     * still read by {@link #parse}.
     *
     * <p>It drops only what it is given. A field this build newly *requires* is the opposite fact with
     * a different answer -- nothing here can invent the value -- so such a document is still refused,
     * and the refusal names the field.
     */
    public Resource parseDropping(String yaml, Set<String> retiredKeys) {
        return parseDropping(yaml, retiredKeys, Map.of());
    }

    /**
     * As {@link #parseDropping(String, Set)}, also dropping exact paths retired from particular
     * artifact kinds. Qualifying a path by kind keeps a spelling that belongs elsewhere -- for
     * example a connector-owned {@code config.schema} -- in the document that is bound.
     */
    public Resource parseDropping(String yaml, Set<String> retiredKeys,
            Map<String, Set<List<String>>> retiredPathsByKind) {
        Objects.requireNonNull(retiredKeys, "retiredKeys");
        Objects.requireNonNull(retiredPathsByKind, "retiredPathsByKind");
        MappingNode mapping = rootMapping(yaml);
        String kind = scalarValue(mapping, "kind");
        drop(mapping, Set.copyOf(retiredKeys));
        Set<List<String>> retiredPaths = kind == null
                ? Set.of() : retiredPathsByKind.getOrDefault(kind, Set.of());
        for (List<String> retiredPath : retiredPaths) {
            if (retiredPath.isEmpty()) {
                throw new IllegalArgumentException("a retired field path must not be empty");
            }
            drop(mapping, List.copyOf(retiredPath), 0);
        }
        return bind(mapping);
    }

    /** Reads a discriminator without validating it before the ordinary binding order reaches it. */
    private static String scalarValue(MappingNode mapping, String wanted) {
        for (NodeTuple tuple : mapping.getValue()) {
            if (tuple.getKeyNode() instanceof ScalarNode key && key.getValue().equals(wanted)
                    && tuple.getValueNode() instanceof ScalarNode value) {
                return value.getValue();
            }
        }
        return null;
    }

    private static MappingNode rootMapping(String yaml) {
        Node root = compose(yaml);
        if (!(root instanceof MappingNode mapping)) {
            throw YamlMap.error(DslError.ILLEGAL_VALUE, "", root,
                    Map.of(VALUE_TOKEN, YamlMap.nodeTypeName(root), EXPECTED_TOKEN, "a mapping"));
        }
        return mapping;
    }

    /** Removes the named keys wherever they sit in a composed document, at any depth. */
    private static void drop(Node node, Set<String> keys) {
        if (node instanceof MappingNode mapping) {
            List<NodeTuple> kept = new ArrayList<>(mapping.getValue().size());
            for (NodeTuple tuple : mapping.getValue()) {
                if (tuple.getKeyNode() instanceof ScalarNode key && keys.contains(key.getValue())) {
                    continue;
                }
                drop(tuple.getValueNode(), keys);
                kept.add(tuple);
            }
            mapping.setValue(kept);
        } else if (node instanceof SequenceNode sequence) {
            sequence.getValue().forEach(item -> drop(item, keys));
        }
    }

    /** Removes one exact mapping path, leaving the same key at every other position untouched. */
    private static void drop(Node node, List<String> path, int depth) {
        if (!(node instanceof MappingNode mapping)) {
            return;
        }
        List<NodeTuple> kept = new ArrayList<>(mapping.getValue().size());
        for (NodeTuple tuple : mapping.getValue()) {
            if (tuple.getKeyNode() instanceof ScalarNode key && key.getValue().equals(path.get(depth))) {
                if (depth == path.size() - 1) {
                    continue;
                }
                drop(tuple.getValueNode(), path, depth + 1);
            }
            kept.add(tuple);
        }
        mapping.setValue(kept);
    }

    /**
     * Reads a document that is already structured -- plain maps, lists and scalars, the shape a
     * document store returns -- into its {@link Resource} model, parsing no text on the way.
     *
     * <p>It is the same binding as {@link #parse}, entered one step later: the declared grammar version
     * is settled first and every structural rule applies unchanged, because a stored document has to
     * satisfy the grammar it claims exactly as a written one does. What it does not have is a position:
     * diagnostics name the field and report no line, which is all a stored document can be pointed at.
     */
    public Resource fromTree(Map<String, Object> document) {
        Objects.requireNonNull(document, "document");
        return bind(TreeNodes.mapping(document, ""));
    }

    private Resource bind(MappingNode mapping) {
        YamlMap doc = YamlMap.of(mapping, "");
        requireSupportedVersion(doc, mapping);
        String kind = doc.string("kind");
        return switch (kind) {
            case SOURCE_TOKEN -> source(doc);
            case "pipeline" -> pipeline(doc);
            case "transform" -> transformDefinition(doc);
            case "view" -> viewDefinition(doc);
            case SERVE_TOKEN -> serveDefinition(doc);
            case null, default -> throw YamlMap.error(DslError.ILLEGAL_VALUE, "kind", mapping,
                    Map.of(VALUE_TOKEN, kind == null ? "(absent)" : kind,
                            EXPECTED_TOKEN, "one of: source, pipeline, transform, view, serve"));
        };
    }

    /**
     * Settles the declared grammar version before anything else is read. It decides which grammar
     * reads the rest, so nothing downstream means anything until it holds -- including what counts as
     * a kind. A document that declares nothing is refused under the same code as one declaring a
     * version this build cannot read: to whoever wrote it those are one situation, and the argument
     * says which happened.
     *
     * <p>One version exists today. When a successor ships, this becomes the set of versions still
     * readable -- a version stays readable for two further minor releases after its successor.
     */
    private static void requireSupportedVersion(YamlMap doc, MappingNode at) {
        String declared = doc.string(VERSION_FIELD);
        // Absent is checked on its own: an immutable list refuses to be asked whether it contains null,
        // so folding the two together turns a document that declares no version -- the commonest way to
        // get this wrong -- from a diagnostic into a bare crash.
        if (declared == null || !Resource.SUPPORTED_VERSIONS.contains(declared)) {
            throw YamlMap.error(DslError.UNSUPPORTED_VERSION, VERSION_FIELD, at,
                    Map.of("got", declared == null ? "(absent)" : declared,
                            "supported", String.join(", ", Resource.SUPPORTED_VERSIONS)));
        }
    }

    // ---- source -------------------------------------------------------------------

    private SourceResource source(YamlMap m) {
        m.requireOnly(SOURCE_KEYS);
        m.requirePresent(REQUIRED_SOURCE_KEYS);
        requireKnownOptions(m, NO_ENGINE_OPTIONS);
        return new SourceResource(
                m.require("id", idOf(m)),
                metadata(m),
                m.requireString(CONNECTOR_FIELD),
                m.freeMap("config"),
                mode(m, "mode"),
                tables(m.seq("tables")),
                srs(m.mapping("srs")),
                execution(m.mapping(EXECUTION_FIELD)),
                m.freeMap(EXPERIMENTAL_FIELD));
    }

    /**
     * Rejects every option key outside the owner's engine-option vocabulary, the same way
     * {@code requireOnly} closes the structural keys one level up. An option nothing reads is
     * worse accepted than rejected: it looks configured and does nothing, and no run reports it.
     */
    private static void requireKnownOptions(YamlMap owner, Set<String> allowed) {
        YamlMap options = owner.mapping(OPTIONS_FIELD);
        if (options != null) {
            options.requireOnly(allowed);
        }
    }

    private List<TableRef> tables(List<Node> items) {
        if (items == null) {
            return null;
        }
        List<TableRef> refs = new ArrayList<>();
        for (Node n : items) {
            if (n instanceof ScalarNode sc) {
                String t = sc.getValue();
                refs.add(isRegex(t) ? TableRef.regex(unslash(t)) : TableRef.literal(t));
            } else {
                YamlMap ts = YamlMap.requireMapping(n, "tables[" + refs.size() + "]");
                ts.requireOnly(TABLE_SPEC_KEYS);
                ts.requirePresent(REQUIRED_TABLE_SPEC_KEYS);
                requireKnownOptions(ts, NO_ENGINE_OPTIONS);
                // tables[].filter is a source-row CEL predicate bound to source columns (§12),
                // not the event envelope. Its type environment is the source schema, unknown
                // offline — so its compile / type-check is deferred to the engine, unlike the
                // envelope-rooted expressions (filter node / map / push) checked at parse time.
                refs.add(TableRef.spec(ts.requireString("name"), ts.string(FILTER_TOKEN),
                        scalarList(ts.seq("pk"), "tables.pk")));
            }
        }
        return refs;
    }

    private Srs srs(YamlMap r) {
        if (r == null) {
            return null;
        }
        r.requireOnly(SRS_KEYS);
        return new Srs(r.string("key"), r.string("retention"),
                enumByYaml(SrsSchemaEvolution.values(), SrsSchemaEvolution::yaml, r, "schema_evolution"),
                boolValue(r, "queryable"),
                boolValue(r, "enabled"));
    }

    // ---- pipeline -----------------------------------------------------------------

    private PipelineResource pipeline(YamlMap m) {
        m.requireOnly(PIPELINE_KEYS);
        m.requirePresent(REQUIRED_PIPELINE_KEYS);
        List<Step> transforms = transforms(m.seq(TRANSFORMS_FIELD));
        String lastTransform = lastId(transforms);
        ViewBlock view = view(m, lastTransform);
        String beforeServe = view != null ? viewId(view) : lastTransform;
        ServeBlock serve = serve(m, beforeServe);
        return new PipelineResource(
                m.require("id", idOf(m)), metadata(m), sources(m), transforms, view, serve, settings(m),
                m.freeMap(EXPERIMENTAL_FIELD));
    }

    private static List<SourceRef> sources(YamlMap m) {
        Node n = m.node(SOURCE_TOKEN);
        if (n instanceof ScalarNode || n instanceof MappingNode) {
            return List.of(sourceRef(n, SOURCE_TOKEN));
        }
        List<SourceRef> refs = new ArrayList<>();
        if (n instanceof SequenceNode seq) {
            for (Node item : seq.getValue()) {
                refs.add(sourceRef(item, SOURCE_TOKEN + "[" + refs.size() + "]"));
            }
        }
        return refs;
    }

    private static SourceRef sourceRef(Node item, String path) {
        if (item instanceof ScalarNode sc) {
            return SourceRef.bare(sc.getValue());
        }
        YamlMap ref = YamlMap.requireMapping(item, path);
        ref.requireOnly(SOURCE_REF_KEYS);
        Boolean srs = boolValue(ref, "srs");
        String alias = ref.string("as");
        if (alias != null && (alias.isBlank() || alias.contains("."))) {
            throw ref.errorAt("as", DslError.ILLEGAL_VALUE,
                    Map.of(VALUE_TOKEN, alias, EXPECTED_TOKEN, "a non-blank alias without dots"));
        }
        String startFrom = ref.string("start_from");
        if (startFrom != null && !StartFromResolution.isValidSyntax(startFrom)) {
            throw ref.errorAt("start_from", DslError.ILLEGAL_VALUE,
                    Map.of(VALUE_TOKEN, startFrom, EXPECTED_TOKEN, StartFromResolution.EXPECTED_FORMAT));
        }
        return SourceRef.of(ref.requireString("id"), srs, ref.freeMap("nodeConfig"), alias, startFrom);
    }

    // ---- transforms ---------------------------------------------------------------

    private List<Step> transforms(List<Node> items) {
        if (items == null) {
            return null;
        }
        List<Step> steps = new ArrayList<>();
        String prevId = null;
        int index = 0;
        for (Node n : items) {
            index++;
            Step step;
            if (n instanceof ScalarNode sc) {
                step = Step.use(null, sc.getValue(), naturalFrom(prevId, n));
            } else {
                YamlMap s = YamlMap.requireMapping(n, "transforms[" + (index - 1) + "]");
                if (s.has("use")) {
                    s.requireOnly(STEP_USE_KEYS);
                    requireKnownOptions(s, NO_ENGINE_OPTIONS);
                    step = Step.use(idOf(s), s.string("use"), fromFlow(s, prevId, n),
                            execution(s.mapping(EXECUTION_FIELD)));
                } else {
                    step = inlineStep(s, index, prevId, n);
                }
            }
            steps.add(step);
            prevId = step.id();
        }
        return steps;
    }

    private Step inlineStep(YamlMap s, int index, String prevId, Node at) {
        String type = s.string("type");
        if (type == null) {
            throw YamlMap.error(DslError.COMPOSITION, s.childPath("type"), at,
                    Map.of("detail", "a transforms step needs either a type: (inline) or a use: (reference)"));
        }
        Set<String> allowed = new HashSet<>(STEP_BASE_KEYS);
        allowed.addAll(payloadKeys(type));
        s.requireOnly(allowed);
        s.requirePresent(requiredPayloadKeys(type));
        String id = idOf(s);
        if (id == null) {
            id = type + "_" + index;
        }
        boolean aliased = type.equals("nest") || type.equals("join");
        FromClause from = aliased ? fromAliases(s, at) : fromFlow(s, prevId, at);
        requireKnownOptions(s, NO_ENGINE_OPTIONS);
        return Step.inline(id, from, body(type, s), execution(s.mapping(EXECUTION_FIELD)),
                s.freeMap(EXPERIMENTAL_FIELD));
    }

    private static Set<String> payloadKeys(String type) {
        return switch (type) {
            case "js" -> Set.of("script");
            case "map" -> Set.of(FIELDS_TOKEN, SOFT_DELETE_TOKEN);
            case FILTER_TOKEN -> Set.of("expr");
            case "unwind" -> Set.of("path", "include_array_index",
                    "preserve_null_and_empty_arrays", "element_key", "element_type", SOURCE_ID_FIELD_TOKEN);
            case "union" -> Set.of();
            case "aggregate" -> Set.of("key", "where", "groupBy", "fields");
            case "nest" -> Set.of(
                    PRIMARY_KEY_FIELD, "order", "entries_in_memory", "max_elements_per_document",
                    "state", "root");
            case "join" -> Set.of("engine", "sql");
            default -> Set.of();
        };
    }

    /**
     * The payload keys a body of this type must carry, a subset of {@link #payloadKeys}. A union has
     * none — it is wiring alone — and an unknown type gets none because {@link #body} refuses it by
     * name a moment later, which is the diagnostic its author needs.
     */
    static Set<String> requiredPayloadKeys(String type) {
        return switch (type) {
            case "js" -> Set.of("script");
            // fields, unless soft_delete stands in for it; body() refuses a map carrying neither
            case "map" -> Set.of();
            case FILTER_TOKEN -> Set.of("expr");
            case "unwind" -> Set.of("path");
            case "aggregate" -> Set.of("fields");
            case "nest" -> Set.of("root");
            case "join" -> Set.of("engine", "sql");
            default -> Set.of();
        };
    }

    private TransformBody body(String type, YamlMap s) {
        return switch (type) {
            case "js" -> new TransformBody.Js(s.requireString("script"));
            case "map" -> mapProjection(type, s);
            case FILTER_TOKEN -> {
                String expr = s.requireString("expr");
                checkPredicate(s, "expr", expr);
                yield new TransformBody.Filter(expr);
            }
            case "unwind" -> new TransformBody.Unwind(
                    s.requireString("path"),
                    s.string("include_array_index"),
                    boolValue(s, "preserve_null_and_empty_arrays"),
                    s.string("element_key"),
                    elementType(s),
                    sourceIdField(s));
            case "union" -> new TransformBody.Union();
            case "aggregate" -> aggregate(s);
            case "nest" -> new TransformBody.Nest(
                    s.string(PRIMARY_KEY_FIELD),
                    enumByYaml(NestOrder.values(), NestOrder::yaml, s, "order"),
                    positiveIntValue(s, "entries_in_memory"),
                    positiveIntValue(s, "max_elements_per_document"),
                    nestStateStorage(s.mapping("state")),
                    nestRoot(s.require("root", s.mapping("root"))));
            case "join" -> {
                JoinEngine engine =
                        s.require("engine", enumByYaml(JoinEngine.values(), JoinEngine::yaml, s, "engine"));
                String sql = s.requireString("sql");
                checkJoinSql(s, sql);
                yield new TransformBody.Join(engine, sql);
            }
            default -> throw YamlMap.error(DslError.ILLEGAL_VALUE, "type", s.node("type"),
                    Map.of(VALUE_TOKEN, type, EXPECTED_TOKEN, "a known transform type (js, map, filter, unwind, union, aggregate, nest, join)"));
        };
    }

    /** What a step is called in a diagnostic: its id where it wrote one, its type otherwise. */
    private static String stepName(String type, YamlMap step) {
        String id = step.string("id");
        return id == null ? type : id;
    }

    /**
     * A map's body. {@code fields} may be left out only where {@code soft_delete} is given, since a
     * step adding the deleted-row column is a whole step on its own. The column may not also be a
     * declared field: two values for one column, one of them silently losing on every row, is a
     * mistake the author should hear about where they wrote it.
     */
    private TransformBody.MapProjection mapProjection(String type, YamlMap s) {
        String softDelete = s.string(SOFT_DELETE_TOKEN);
        YamlMap fields = s.mapping(FIELDS_TOKEN);
        if (softDelete == null) {
            s.require(FIELDS_TOKEN, fields);
        } else if (softDelete.isBlank()) {
            throw s.errorAt(SOFT_DELETE_TOKEN, DslError.ILLEGAL_VALUE,
                    Map.of(VALUE_TOKEN, softDelete, EXPECTED_TOKEN, "a column name"));
        } else if (ReservedField.is(softDelete)) {
            throw s.errorAt(SOFT_DELETE_TOKEN, DslError.RESERVED_FIELD_DECLARED,
                    Map.of("step", stepName(type, s), "field", softDelete));
        }
        Map<String, FieldRule> rules = fields == null ? Map.of() : fieldRules(fields, stepName(type, s));
        if (softDelete != null && rules.containsKey(softDelete)) {
            throw s.errorAt(SOFT_DELETE_TOKEN, DslError.ILLEGAL_VALUE,
                    Map.of(VALUE_TOKEN, softDelete,
                            EXPECTED_TOKEN, "a column not also declared under fields"));
        }
        return new TransformBody.MapProjection(rules, softDelete);
    }

    private Map<String, FieldRule> fieldRules(YamlMap fields, String step) {
        Map<String, FieldRule> rules = new LinkedHashMap<>();
        for (String name : fields.keys()) {
            if (ReservedField.is(name)) {
                // Dropping it is declaring it too: no customer column carries this name past capture,
                // so a rule about it can only be about the product's own data, which no step may touch.
                throw fields.errorAt(name, DslError.RESERVED_FIELD_DECLARED,
                        Map.of("step", step, "field", name));
            }
            FieldRule rule = fieldRule(YamlMap.nodeValue(fields.node(name)));
            if (rule instanceof FieldRule.Rename rename && ReservedField.is(rename.sourceField())) {
                throw fields.errorAt(name, DslError.ILLEGAL_EXPRESSION, Map.of(
                        "expr", "$" + rename.sourceField(),
                        "detail", "the field " + rename.sourceField() + " is reserved and cannot be read"));
            }
            if (rule instanceof FieldRule.Computed computed) {
                checkValue(fields, name, computed.celExpr());
            }
            rules.put(name, rule);
        }
        return rules;
    }

    private static FieldRule fieldRule(Object value) {
        if (Boolean.FALSE.equals(value)) {
            return FieldRule.drop();
        }
        if (value instanceof String s) {
            if (s.startsWith("$")) {
                return FieldRule.rename(s.substring(1));
            }
            if (s.startsWith("=")) {
                return FieldRule.computed(s.substring(1));
            }
        }
        return FieldRule.literal(value);
    }

    private NestRoot nestRoot(YamlMap r) {
        r.requireOnly(NEST_ROOT_KEYS);
        r.requirePresent(REQUIRED_NEST_ROOT_KEYS);
        return new NestRoot(
                r.requireString("from"),
                scalarList(r.seq("key"), "key"),
                r.string("mode"),
                boolValue(r, "trackKeyChanges"),
                embeds(r.seq("embed"), r.childPath("embed")));
    }

    private NestStateStorage nestStateStorage(YamlMap state) {
        if (state == null) {
            return null;
        }
        state.requireOnly(NEST_STATE_KEYS);
        state.requirePresent(REQUIRED_NEST_STATE_KEYS);
        return new NestStateStorage(state.requireString("database"));
    }

    private List<Embed> embeds(List<Node> items, String path) {
        if (items == null) {
            return null;
        }
        List<Embed> out = new ArrayList<>();
        for (Node n : items) {
            YamlMap e = YamlMap.requireMapping(n, path + "[" + out.size() + "]");
            e.requireOnly(EMBED_KEYS);
            e.requirePresent(REQUIRED_EMBED_KEYS);
            EmbedAs as = e.require("as", enumByYaml(EmbedAs.values(), EmbedAs::yaml, e, "as"));
            if (as == EmbedAs.FLAT && e.has("path")) {
                throw e.errorAt("path", DslError.FORBIDDEN_FIELD, Map.of("field", "path"));
            }
            if (as == EmbedAs.FLAT && e.has("arrayKey")) {
                throw e.errorAt("arrayKey", DslError.FORBIDDEN_FIELD, Map.of("field", "arrayKey"));
            }
            if (as == EmbedAs.ROLLUP && e.has("path")) {
                throw e.errorAt("path", DslError.FORBIDDEN_FIELD, Map.of("field", "path"));
            }
            if ((as == EmbedAs.OBJECT || as == EmbedAs.FLAT) && e.has("rollup")) {
                throw e.errorAt("rollup", DslError.ROLLUP_ON_SINGLE_ROW_EMBED, Map.of("as", as.yaml()));
            }
            Map<String, RollupField> rollup = rollupFields(e);
            if (as == EmbedAs.ROLLUP && (rollup == null || rollup.isEmpty())) {
                throw e.errorAt("as", DslError.ROLLUP_LEVEL_WITHOUT_FIELDS, Map.of());
            }
            out.add(new Embed(
                    e.requireString("from"),
                    e.require("on", stringMap(e, "on")),
                    as,
                    as == EmbedAs.FLAT || as == EmbedAs.ROLLUP ? null : e.requireString("path"),
                    scalarList(e.seq("key"), "key"),
                    scalarList(e.seq("arrayKey"), "arrayKey"),
                    boolValue(e, "ignoreUpdates"),
                    boolValue(e, "trackKeyChanges"),
                    embeds(e.seq("embed"), e.childPath("embed")),
                    rollup,
                    alternatives(e, "orOn")));
        }
        return out;
    }

    /**
     * An embed's further ways of matching its child, each a mapping of child field to parent field like
     * {@code on}. An empty list, or an alternative that maps nothing, is refused rather than read as absent:
     * either is an author who meant to write an alternative and did not, and dropping it silently would
     * leave the embed matching on fewer conditions than written.
     */
    private static List<Map<String, String>> alternatives(YamlMap owner, String key) {
        List<Node> items = owner.seq(key);
        if (items == null) {
            return null;
        }
        String expected = "a list of non-empty mappings from child field to parent field";
        if (items.isEmpty()) {
            throw owner.errorAt(key, DslError.ILLEGAL_VALUE, Map.of(VALUE_TOKEN, "[]", EXPECTED_TOKEN, expected));
        }
        List<Map<String, String>> out = new ArrayList<>(items.size());
        for (Node item : items) {
            Object raw = YamlMap.nodeValue(item);
            if (!(raw instanceof Map<?, ?> pairs) || pairs.isEmpty()) {
                throw owner.errorAt(key, DslError.ILLEGAL_VALUE,
                        Map.of(VALUE_TOKEN, String.valueOf(raw), EXPECTED_TOKEN, expected));
            }
            Map<String, String> alternative = new LinkedHashMap<>();
            for (Map.Entry<?, ?> pair : pairs.entrySet()) {
                if (!(pair.getValue() instanceof String parentField)) {
                    throw owner.errorAt(key, DslError.ILLEGAL_VALUE,
                            Map.of(VALUE_TOKEN, String.valueOf(pair.getValue()), EXPECTED_TOKEN, "a string"));
                }
                alternative.put(String.valueOf(pair.getKey()), parentField);
            }
            out.add(alternative);
        }
        return out;
    }

    /**
     * An embed's {@code rollup:} map, in the order written. Shape is all that is judged here: each field
     * names exactly one known function, its argument is a {@code $column}, an {@code =expression} or (for a
     * count) {@code true}, and every expression compiles over a row. Whether the expressions type-check
     * against the level's columns and references is judged where the tree and its models are known.
     */
    /**
     * Reads a {@code rollup:} map that arrives already structured, as plain maps, lists and scalars, under
     * exactly the rules of a written embed's. {@code path} names where it sits, for diagnostics.
     */
    public Map<String, RollupField> rollupFieldsFromTree(Map<String, Object> rollup, String path) {
        Objects.requireNonNull(rollup, "rollup");
        Map<String, Object> owner = new LinkedHashMap<>();
        owner.put("rollup", rollup);
        return rollupFields(YamlMap.of(TreeNodes.mapping(owner, path), path));
    }

    private Map<String, RollupField> rollupFields(YamlMap embed) {
        return rollupFields(embed, "rollup");
    }

    /**
     * An aggregate step's payload. Shape only, as for a rollup: every expression compiles over a row,
     * and whether it type-checks against the input's columns is judged where the input model is known.
     */
    private TransformBody.Aggregate aggregate(YamlMap s) {
        List<String> key = s.has("key") ? scalarList(s.seq("key"), "key") : null;
        if (key != null && key.isEmpty()) {
            throw s.errorAt("key", DslError.ILLEGAL_VALUE,
                    Map.of(VALUE_TOKEN, "[]", EXPECTED_TOKEN, "at least one column identifying an input row"));
        }
        String where = s.string("where");
        if (where != null) {
            checkRollupExpression(s, "where", where, true);
        }
        Map<String, String> groupBy = new LinkedHashMap<>();
        YamlMap groups = s.mapping("groupBy");
        if (groups != null) {
            for (String name : groups.keys()) {
                if (ReservedField.is(name)) {
                    throw groups.errorAt(name, DslError.RESERVED_FIELD_DECLARED,
                            Map.of("step", stepName("aggregate", s), "field", name));
                }
                groupBy.put(name, rollupExpression(groups, name));
            }
        }
        Map<String, RollupField> fields = rollupFields(s, "fields");
        if (fields.isEmpty()) {
            throw s.errorAt("fields", DslError.ILLEGAL_VALUE,
                    Map.of(VALUE_TOKEN, "{}", EXPECTED_TOKEN, "at least one output field"));
        }
        return new TransformBody.Aggregate(key, where, groupBy, fields);
    }

    private Map<String, RollupField> rollupFields(YamlMap owner, String fieldsKey) {
        YamlMap fields = owner.mapping(fieldsKey);
        if (fields == null) {
            return null;
        }
        Map<String, RollupField> out = new LinkedHashMap<>();
        for (String name : fields.keys()) {
            if (ReservedField.is(name)) {
                // A computed field is a column of the row it is written to, and that name is the product's.
                throw fields.errorAt(name, DslError.RESERVED_FIELD_DECLARED,
                        Map.of("step", stepName(fieldsKey, owner), "field", name));
            }
            YamlMap f = YamlMap.requireMapping(fields.node(name), fields.childPath(name));
            List<String> functions = new ArrayList<>();
            for (String key : f.keys()) {
                if (!ROLLUP_OPTION_KEYS.contains(key)) {
                    functions.add(key);
                }
            }
            if (functions.size() != 1 || RollupFunction.byYaml(functions.getFirst()).isEmpty()) {
                throw fields.errorAt(name, DslError.ROLLUP_FUNCTION_UNKNOWN, Map.of(
                        "field", name,
                        "function", functions.isEmpty() ? "(none)" : String.join(", ", functions),
                        "known", String.join(", ", RollupFunction.spellings())));
            }
            RollupFunction function = RollupFunction.byYaml(functions.getFirst()).orElseThrow();
            String key = function.yaml();
            Object argument = switch (function) {
                case FIRST, LAST -> rollupPick(f.mapping(key));
                case COUNT -> {
                    Object value = YamlMap.nodeValue(f.node(key));
                    if (Boolean.TRUE.equals(value)) {
                        yield Boolean.TRUE;
                    }
                    yield rollupExpression(f, key);
                }
                default -> rollupExpression(f, key);
            };
            String filter = f.string("filter");
            if (filter != null) {
                checkRollupExpression(f, "filter", filter);
            }
            out.put(name, RollupField.of(function, argument, filter,
                    enumByYaml(RollupResultType.values(), RollupResultType::yaml, f, "type"),
                    f.has("default") ? YamlMap.nodeValue(f.node("default")) : null));
        }
        return out;
    }

    private RollupPick rollupPick(YamlMap pick) {
        pick.requireOnly(ROLLUP_PICK_KEYS);
        pick.requirePresent(ROLLUP_PICK_KEYS);
        String value = rollupExpression(pick, "value");
        List<String> by = new ArrayList<>();
        Node byNode = pick.node("by");
        if (byNode instanceof SequenceNode byList) {
            for (Node item : byList.getValue()) {
                String written = YamlMap.requireScalar(item, "by");
                checkRollupExpression(pick, "by", written);
                by.add(written);
            }
        } else {
            by.add(rollupExpression(pick, "by"));
        }
        if (by.isEmpty()) {
            throw pick.errorAt("by", DslError.ILLEGAL_VALUE,
                    Map.of("value", "[]", "expected", "at least one ordering expression"));
        }
        return new RollupPick(value, by);
    }

    /** A rollup argument as written, after checking it is a {@code $column} or an {@code =expression}. */
    private static String rollupExpression(YamlMap owner, String key) {
        String written = owner.requireString(key);
        checkRollupExpression(owner, key, written);
        return written;
    }

    private static void checkRollupExpression(YamlMap owner, String key, String written) {
        checkRollupExpression(owner, key, written, "filter".equals(key));
    }

    private static void checkRollupExpression(YamlMap owner, String key, String written, boolean predicate) {
        if (written.startsWith("$")) {
            String column = written.substring(1);
            if (!RollupExpressions.isColumnName(column)) {
                throw owner.errorAt(key, DslError.ILLEGAL_VALUE, Map.of("value", written,
                        "expected", "$<column> naming one field of the element, or =<expression>"));
            }
            return;
        }
        if (!written.startsWith("=")) {
            throw owner.errorAt(key, DslError.ILLEGAL_VALUE, Map.of("value", written,
                    "expected", "$<column> naming one field of the element, or =<expression>"));
        }
        String expr = written.substring(1);
        String detail = predicate
                ? RollupExpressions.untypedPredicateError(expr)
                : RollupExpressions.untypedValueError(expr);
        failExpression(owner, key, expr, detail);
    }

    // ---- view / serve -------------------------------------------------------------

    private ViewBlock view(YamlMap m, String prevId) {
        Node n = m.node("view");
        if (n == null) {
            return null;
        }
        if (n instanceof ScalarNode sc) {
            return new ViewBlock.Use(null, sc.getValue(), naturalRef(prevId, n));
        }
        YamlMap v = m.mapping("view");
        if (v.has("use")) {
            v.requireOnly(VIEW_USE_KEYS);
            return new ViewBlock.Use(idOf(v), v.string("use"), blockFrom(v, prevId, n));
        }
        v.requireOnly(VIEW_INLINE_KEYS);
        v.requirePresent(REQUIRED_VIEW_INLINE_KEYS);
        String id = idOf(v);
        return new ViewBlock.Inline(
                id != null ? id : "view",
                blockFrom(v, prevId, n),
                v.string(PRIMARY_KEY_FIELD),
                storage(v.mapping(STORAGE_FIELD)),
                enumByYaml(WriteMode.values(), WriteMode::yaml, v, "write_mode"),
                enumByYaml(OnFullLoad.values(), OnFullLoad::yaml, v, "on_full_load"),
                execution(v.mapping(EXECUTION_FIELD)));
    }

    private Storage storage(YamlMap st) {
        if (st == null) {
            return null;
        }
        st.requireOnly(STORAGE_KEYS);
        Storage.Hot hot = null;
        if (st.has("hot")) {
            YamlMap h = st.mapping("hot");
            h.requireOnly(HOT_KEYS);
            hot = new Storage.Hot(h.requireString("ttl"));
        }
        Storage.Warm warm = null;
        if (st.has("warm")) {
            YamlMap w = st.mapping("warm");
            w.requireOnly(WARM_KEYS);
            warm = new Storage.Warm(w.requireString("collection"), scalarList(w.seq("indexes"), "indexes"));
        }
        Storage.Cold cold = null;
        if (st.has("cold")) {
            YamlMap c = st.mapping("cold");
            c.requireOnly(COLD_KEYS);
            cold = new Storage.Cold(scalarList(c.seq("partition_by"), "partition_by"));
        }
        return new Storage(hot, warm, cold);
    }

    private ServeBlock serve(YamlMap m, String prevId) {
        Node n = m.node(SERVE_TOKEN);
        if (n == null) {
            return null;
        }
        if (n instanceof ScalarNode sc) {
            return new ServeBlock.Use(null, sc.getValue(), naturalFrom(prevId, n));
        }
        YamlMap s = m.mapping(SERVE_TOKEN);
        if (s.has("use")) {
            s.requireOnly(SERVE_USE_KEYS);
            return new ServeBlock.Use(idOf(s), s.string("use"), serveFrom(s, prevId, n));
        }
        s.requireOnly(SERVE_INLINE_KEYS);
        String id = idOf(s);
        return new ServeBlock.Inline(
                id != null ? id : SERVE_TOKEN,     // anonymous serve block -> 'serve' (2026-06-15)
                serveFrom(s, prevId, n),
                syncList(s.seq("sync"), "serve."),
                queryList(s.seq("query"), "serve."),
                pushList(s.seq("push"), "serve."));
    }

    private List<SyncElement> syncList(List<Node> items, String pathPrefix) {
        if (items == null) {
            return null;
        }
        List<SyncElement> out = new ArrayList<>();
        for (int i = 0; i < items.size(); i++) {
            YamlMap s = YamlMap.requireMapping(items.get(i), pathPrefix + "sync[" + i + "]");
            s.requireOnly(SYNC_KEYS);
            s.requirePresent(REQUIRED_SYNC_KEYS);
            requireKnownOptions(s, NO_ENGINE_OPTIONS);
            String id = s.string("id");
            out.add(new SyncElement(
                    id != null ? id : "sync_" + (i + 1),     // anonymous sync element -> sync_<N> (2026-06-15)
                    s.requireString(SOURCE_TOKEN),
                    enumByYaml(WriteMode.values(), WriteMode::yaml, s, "write_mode"),
                    rename(s.mapping("rename")),
                    enumByYaml(DdlPolicy.values(), DdlPolicy::yaml, s, "ddl"),
                    enumByYaml(OnFullLoad.values(), OnFullLoad::yaml, s, "on_full_load"),
                    execution(s.mapping(EXECUTION_FIELD)),
                    s.stringList("match_fields"),
                    s.stringListMap("match_fields_by_table"),
                    boolValue(s, "create_match_index"),
                    enumByYaml(InternalFields.values(), InternalFields::yaml, s, "internal_fields")));
        }
        return out;
    }

    private RenameSpec rename(YamlMap r) {
        if (r == null) {
            return null;
        }
        r.requireOnly(RENAME_KEYS);
        return new RenameSpec(
                stringMap(r, "map"),
                enumByYaml(RenameCase.values(), RenameCase::yaml, r, "case"),
                r.string("prefix"),
                r.string("suffix"));
    }

    private List<QueryElement> queryList(List<Node> items, String pathPrefix) {
        if (items == null) {
            return null;
        }
        List<QueryElement> out = new ArrayList<>();
        int i = 0;
        for (Node n : items) {
            YamlMap q = YamlMap.requireMapping(n, pathPrefix + "query[" + i++ + "]");
            q.requireOnly(QUERY_KEYS);
            q.requirePresent(REQUIRED_QUERY_KEYS);
            out.add(new QueryElement(
                    q.require("type", enumByYaml(QueryType.values(), QueryType::yaml, q, "type")),
                    q.string("backend")));
        }
        return out;
    }

    private List<PushElement> pushList(List<Node> items, String pathPrefix) {
        if (items == null) {
            return null;
        }
        List<PushElement> out = new ArrayList<>();
        for (int i = 0; i < items.size(); i++) {
            YamlMap p = YamlMap.requireMapping(items.get(i), pathPrefix + "push[" + i + "]");
            p.requireOnly(PUSH_KEYS);
            p.requirePresent(REQUIRED_PUSH_KEYS);
            requireKnownOptions(p, NO_ENGINE_OPTIONS);
            String id = p.string("id");
            out.add(new PushElement(
                    id != null ? id : "push_" + (i + 1),     // anonymous push element -> push_<N> (2026-06-15)
                    p.requireString(SOURCE_TOKEN), p.string("topic"),
                    pushFormat(p)));
        }
        return out;
    }

    private PushFormat pushFormat(YamlMap owner) {
        Node n = owner.node(FORMAT_FIELD);
        if (n == null) {
            return null;
        }
        if (n instanceof ScalarNode sc) {
            String v = sc.getValue();
            String expr = v.startsWith("=") ? v.substring(1) : v;   // optional '=' marker (X11)
            checkValue(owner, FORMAT_FIELD, expr);
            return PushFormat.cel(expr);
        }
        return PushFormat.fields(fieldRules(YamlMap.requireMapping(n, owner.childPath(FORMAT_FIELD)), "format"));
    }

    private Settings settings(YamlMap m) {
        YamlMap s = m.mapping("settings");
        if (s == null) {
            return null;
        }
        s.requireOnly(SETTINGS_KEYS);
        String startFrom = s.string("start_from");
        if (startFrom != null && !StartFromResolution.isValidSyntax(startFrom)) {
            throw s.errorAt("start_from", DslError.ILLEGAL_VALUE,
                    Map.of(VALUE_TOKEN, startFrom, EXPECTED_TOKEN, StartFromResolution.EXPECTED_FORMAT));
        }
        return new Settings(
                enumByYaml(ErrorPolicy.values(), ErrorPolicy::yaml, s, "error_policy"),
                intValue(s, "batch_size"),
                intValue(s, "parallelism"),
                s.string("schedule"),
                enumByYaml(ReadMode.values(), ReadMode::yaml, s, "read_mode"),
                startFrom);
    }

    private Metadata metadata(YamlMap m) {
        YamlMap md = m.mapping(METADATA_FIELD);
        if (md == null) {
            return null;
        }
        md.requireOnly(METADATA_KEYS);
        return new Metadata(
                stringMap(md, "labels"), md.string("description"),
                boolValue(md, "cloud"), md.string("user_id"));
    }

    // ---- definition bodies (kind: transform / view / serve) -----------------------

    /** A reusable transform body (§5, X19): same payload grammar as an inline step, no wiring. */
    private TransformResource transformDefinition(YamlMap m) {
        forbidFrom(m);
        String type = m.string("type");
        if (type == null) {
            throw m.errorAt("type", DslError.COMPOSITION,
                    Map.of("detail", "a kind: transform definition needs a type:"));
        }
        Set<String> allowed = new HashSet<>(TRANSFORM_DEF_KEYS);
        allowed.addAll(payloadKeys(type));
        m.requireOnly(allowed);
        m.requirePresent(REQUIRED_DEFINITION_KEYS);
        m.requirePresent(requiredPayloadKeys(type));
        requireKnownOptions(m, NO_ENGINE_OPTIONS);
        return new TransformResource(
                m.require("id", idOf(m)), metadata(m), body(type, m), m.freeMap(EXPERIMENTAL_FIELD));
    }

    /** A reusable MDM sink definition (§7, X19): where/how to materialize, no wiring. */
    private ViewResource viewDefinition(YamlMap m) {
        forbidFrom(m);
        m.requireOnly(VIEW_DEF_KEYS);
        m.requirePresent(REQUIRED_VIEW_DEF_KEYS);
        return new ViewResource(
                m.require("id", idOf(m)), metadata(m), m.string(PRIMARY_KEY_FIELD),
                storage(m.mapping(STORAGE_FIELD)),
                enumByYaml(WriteMode.values(), WriteMode::yaml, m, "write_mode"),
                enumByYaml(OnFullLoad.values(), OnFullLoad::yaml, m, "on_full_load"),
                execution(m.mapping(EXECUTION_FIELD)),
                m.freeMap(EXPERIMENTAL_FIELD));
    }

    /** A reusable publish-surface definition (§8, X19): sync / query / push, no wiring. */
    private ServeResource serveDefinition(YamlMap m) {
        forbidFrom(m);
        m.requireOnly(SERVE_DEF_KEYS);
        m.requirePresent(REQUIRED_DEFINITION_KEYS);
        return new ServeResource(
                m.require("id", idOf(m)), metadata(m),
                syncList(m.seq("sync"), ""), queryList(m.seq("query"), ""), pushList(m.seq("push"), ""),
                m.freeMap(EXPERIMENTAL_FIELD));
    }

    /** X19: a definition body is pure logic; {@code from:} wiring belongs to the referencing step. */
    private static void forbidFrom(YamlMap m) {
        if (m.has("from")) {
            throw m.errorAt("from", DslError.FORBIDDEN_FIELD, Map.of("field", "from"));
        }
    }

    // ---- from: wiring -------------------------------------------------------------

    /** Streaming {@code from:} (js/map/filter/union/use): scalar or list, always a Flow. */
    private FromClause fromFlow(YamlMap owner, String prevId, Node at) {
        Node fn = owner.node("from");
        if (fn == null) {
            return naturalFrom(prevId, at);
        }
        if (fn instanceof ScalarNode sc) {
            return FromClause.list(fromRefToken(sc.getValue()));
        }
        if (!(fn instanceof SequenceNode seq)) {
            throw owner.errorAt("from", DslError.ILLEGAL_VALUE,
                    Map.of(VALUE_TOKEN, YamlMap.nodeTypeName(fn), EXPECTED_TOKEN, "a scalar or list for a streaming step"));
        }
        List<FromRef> refs = new ArrayList<>();
        for (Node item : seq.getValue()) {
            refs.add(fromRefToken(YamlMap.requireScalar(item, owner.childPath("from"))));
        }
        return new FromClause.Flow(refs);
    }

    /** Alias-map {@code from:} (nest/join); must be authored explicitly. */
    private FromClause fromAliases(YamlMap owner, Node at) {
        YamlMap am = owner.mapping("from");
        if (am == null) {
            throw YamlMap.error(DslError.COMPOSITION, owner.childPath("from"), at,
                    Map.of("detail", "nest/join require an explicit alias-map from:"));
        }
        Map<String, FromRef> aliases = new LinkedHashMap<>();
        for (String alias : am.keys()) {
            aliases.put(alias, fromRef(am.node(alias)));
        }
        return FromClause.aliases(aliases);
    }

    /** A view {@code from:} — a single ref, explicit or natural-order. */
    private FromRef blockFrom(YamlMap owner, String prevId, Node at) {
        Node fn = owner.node("from");
        return fn != null ? fromRef(fn) : naturalRef(prevId, at);
    }

    /** A serve {@code from:} — a scalar or list of refs, explicit or natural-order. */
    private FromClause serveFrom(YamlMap owner, String prevId, Node at) {
        return owner.node("from") == null
                ? naturalFrom(prevId, at)
                : fromFlow(owner, prevId, at);
    }

    private static FromClause naturalFrom(String prevId, Node at) {
        if (prevId == null) {
            throw YamlMap.error(DslError.COMPOSITION, TRANSFORMS_FIELD, at,
                    Map.of("detail", "the first transforms step must declare from: (no predecessor to wire from)"));
        }
        return FromClause.list(FromRef.literal(prevId));
    }

    private static FromRef naturalRef(String prevId, Node at) {
        if (prevId == null) {
            throw YamlMap.error(DslError.COMPOSITION, "from", at,
                    Map.of("detail", "from: omitted but there is no upstream output to wire from"));
        }
        return FromRef.literal(prevId);
    }

    private static FromRef fromRef(Node node) {
        return fromRefToken(YamlMap.requireScalar(node, "from"));
    }

    private static FromRef fromRefToken(String token) {
        return isRegex(token) ? FromRef.regex(unslash(token)) : FromRef.literal(token);
    }

    // ---- shared helpers -----------------------------------------------------------

    private static boolean isRegex(String token) {
        return token.length() >= 2 && token.startsWith("/") && token.endsWith("/");
    }

    private static String unslash(String token) {
        return token.substring(1, token.length() - 1);
    }

    private static String lastId(List<Step> steps) {
        return steps == null || steps.isEmpty() ? null : steps.get(steps.size() - 1).id();
    }

    private static String viewId(ViewBlock view) {
        return switch (view) {
            case ViewBlock.Inline i -> i.id();
            case ViewBlock.Use u -> u.id();
        };
    }

    private static SourceMode mode(YamlMap m, String key) {
        return enumByYaml(SourceMode.values(), SourceMode::yaml, m, key);
    }

    private static List<String> scalarList(List<Node> items, String path) {
        if (items == null) {
            return null;
        }
        List<String> out = new ArrayList<>();
        for (Node n : items) {
            out.add(YamlMap.requireScalar(n, path));
        }
        return out;
    }

    private static Map<String, String> stringMap(YamlMap owner, String key) {
        Map<String, Object> raw = owner.freeMap(key);
        if (raw == null) {
            return null;
        }
        Map<String, String> out = new LinkedHashMap<>();
        for (Map.Entry<String, Object> e : raw.entrySet()) {
            if (!(e.getValue() instanceof String s)) {
                throw owner.errorAt(key, DslError.ILLEGAL_VALUE,
                        Map.of(VALUE_TOKEN, String.valueOf(e.getValue()), EXPECTED_TOKEN, "a string"));
            }
            out.put(e.getKey(), s);
        }
        return out;
    }

    private static Integer intValue(YamlMap m, String key) {
        Object v = m.value(key);
        if (v == null) {
            return null;
        }
        if (!(v instanceof Number num)) {
            throw m.errorAt(key, DslError.ILLEGAL_VALUE, Map.of(VALUE_TOKEN, v, EXPECTED_TOKEN, "an integer"));
        }
        if (v instanceof Long l && (l < Integer.MIN_VALUE || l > Integer.MAX_VALUE)) {
            throw m.errorAt(key, DslError.ILLEGAL_VALUE, Map.of(VALUE_TOKEN, l, EXPECTED_TOKEN, "a 32-bit integer"));
        }
        return num.intValue();
    }

    /**
     * How one node runs, or null where the node carries no {@code execution} block. The parallelism is
     * the target total across the cluster, so it is a whole number and nothing else: a word such as
     * {@code auto} is refused here rather than read as a request to guess, because a guess that changes
     * with a restart or a resize would change how wide the node runs without anybody changing its artifact.
     * The per-member count is worked out when a run is built and is never written, so a key naming it is
     * refused as unknown like any other key outside the block.
     */
    private static ExecutionSpec execution(YamlMap e) {
        if (e == null) {
            return null;
        }
        e.requireOnly(EXECUTION_KEYS);
        Integer parallelism = boundedIntValue(e, "parallelism", 1, ExecutionSpec.MAX_PARALLELISM);
        BatchSpec batch = null;
        YamlMap b = e.mapping("batch");
        if (b != null) {
            b.requireOnly(BATCH_KEYS);
            Integer maxRecords = boundedIntValue(b, "max_records", 1, BatchSpec.MAX_RECORDS_LIMIT);
            String maxWait = waitValue(b, "max_wait");
            // A block that says nothing is read as no block, so that it reads back from the canonical
            // form - which writes nothing for it - as the same thing it was parsed into.
            batch = maxRecords == null && maxWait == null ? null : new BatchSpec(maxRecords, maxWait);
        }
        return parallelism == null && batch == null ? null : new ExecutionSpec(parallelism, batch);
    }

    /** A whole number from {@code min} to {@code max}, or null where the key is absent. */
    private static Integer boundedIntValue(YamlMap m, String key, int min, int max) {
        Object v = m.value(key);
        if (v == null) {
            return null;
        }
        String expected = "a whole number from " + min + " to " + max;
        if (!(v instanceof Integer || v instanceof Long)) {
            throw m.errorAt(key, DslError.ILLEGAL_VALUE, Map.of(VALUE_TOKEN, String.valueOf(v), EXPECTED_TOKEN, expected));
        }
        long value = ((Number) v).longValue();
        if (value < min || value > max) {
            throw m.errorAt(key, DslError.ILLEGAL_VALUE, Map.of(VALUE_TOKEN, value, EXPECTED_TOKEN, expected));
        }
        return (int) value;
    }

    /**
     * A wait written as a whole number and a unit ({@code ms}, {@code s} or {@code m}), at most a minute's
     * worth of 60s, or null where the key is absent. A bare number is refused rather than read in some unit:
     * {@code 50} could be meant as milliseconds or as seconds, and the two differ by a factor of a thousand.
     */
    private static String waitValue(YamlMap m, String key) {
        Object v = m.value(key);
        if (v == null) {
            return null;
        }
        String expected = "a duration from 0ms to 60s, such as 0ms, 50ms or 2s";
        if (!(v instanceof String text)) {
            throw m.errorAt(key, DslError.ILLEGAL_VALUE, Map.of(VALUE_TOKEN, String.valueOf(v), EXPECTED_TOKEN, expected));
        }
        long millis = BatchSpec.durationMillis(text);
        if (millis < 0 || millis > BatchSpec.MAX_WAIT_LIMIT_MILLIS) {
            throw m.errorAt(key, DslError.ILLEGAL_VALUE, Map.of(VALUE_TOKEN, text, EXPECTED_TOKEN, expected));
        }
        return text;
    }

    /**
     * As {@link #intValue}, and refused at zero and below. A capacity of none is not a small capacity:
     * it admits nothing at all, so it fails every run rather than some, and the author is told where the
     * number was written rather than where it is later enforced.
     */
    private static Integer positiveIntValue(YamlMap m, String key) {
        Integer value = intValue(m, key);
        if (value != null && value <= 0) {
            throw m.errorAt(key, DslError.ILLEGAL_VALUE,
                    Map.of(VALUE_TOKEN, value, EXPECTED_TOKEN, "a count above zero"));
        }
        return value;
    }

    /**
     * The declared type of an unwind's expanded column, held against the shared type vocabulary.
     *
     * <p>Leaving it out is a real answer here - it hands the choice to the target, the same way any
     * column nobody resolved a type for does - which is exactly why a name outside the vocabulary
     * cannot be folded into that answer. Resolved leniently it would read as "unresolved", making a
     * misspelling indistinguishable from an omission the author never wrote, and the column would
     * silently become whatever the target guessed. Kept as the string the model carries: what
     * travels downstream is the token, not the enum.
     */
    private static String sourceIdField(YamlMap s) {
        String field = s.string(SOURCE_ID_FIELD_TOKEN);
        if (field != null && (field.isBlank() || field.contains(".") || field.startsWith("$")
                || field.indexOf('\0') >= 0)) {
            throw s.errorAt(SOURCE_ID_FIELD_TOKEN, DslError.ILLEGAL_VALUE,
                    Map.of(VALUE_TOKEN, field, EXPECTED_TOKEN, "a nonblank top-level field name without dots or a dollar prefix"));
        }
        return field;
    }

    private static String elementType(YamlMap s) {
        TapstateType declared = enumByYaml(
                TapstateType.values(), t -> t.name().toLowerCase(Locale.ROOT), s, "element_type");
        return declared == null ? null : declared.name().toLowerCase(Locale.ROOT);
    }

    private static Boolean boolValue(YamlMap m, String key) {
        Object v = m.value(key);
        if (v == null) {
            return null;
        }
        if (!(v instanceof Boolean b)) {
            throw m.errorAt(key, DslError.ILLEGAL_VALUE, Map.of(VALUE_TOKEN, v, EXPECTED_TOKEN, "true or false"));
        }
        return b;
    }

    /**
     * Reads a resource id and enforces the §2 charset rule: it must not contain the reserved
     * addressing separator {@code '.'} (used for {@code <id>.<table>} stream addressing and the
     * runtime {@code <pipeline_id>.<id>} qualified form). Applies to every id — top-level and inline.
     */
    private static String idOf(YamlMap m) {
        String id = m.string("id");
        if (id != null) {
            var required = idCharacterRequirement(id);
            if (required.isPresent()) {
                throw m.errorAt("id", DslError.ILLEGAL_VALUE,
                        Map.of(VALUE_TOKEN, id, EXPECTED_TOKEN, required.orElseThrow()));
            }
        }
        return id;
    }

    /** The canonical DSL character requirement an id violates, excluding presence checks. */
    public static java.util.Optional<String> idCharacterRequirement(String id) {
        if (id.indexOf('.') >= 0) {
            return java.util.Optional.of("an id without '.', the reserved addressing separator (§2)");
        }
        // An id travels into places that write it as a line of text and read it back by splitting on
        // lines, so one carrying a newline is recorded as several and read back as names that were never
        // used. Refused here rather than encoded around downstream: every such place would have to be
        // found, and one missed is state left behind or another id's state dropped in its place.
        return hasControlCharacter(id) ? java.util.Optional.of("an id without control characters")
                : java.util.Optional.empty();
    }

    private static boolean hasControlCharacter(String id) {
        for (int i = 0; i < id.length(); i++) {
            if (Character.isISOControl(id.charAt(i))) {
                return true;
            }
        }
        return false;
    }

    /** Coerces a scalar field to an enum by its {@code yaml()} value; illegal-value on miss. */
    private static <E> E enumByYaml(E[] values, Function<E, String> yaml, YamlMap owner, String key) {
        String raw = owner.string(key);
        if (raw == null) {
            return null;
        }
        for (E e : values) {
            if (yaml.apply(e).equals(raw)) {
                return e;
            }
        }
        throw owner.errorAt(key, DslError.ILLEGAL_VALUE,
                Map.of(VALUE_TOKEN, raw, EXPECTED_TOKEN, allowedValues(values, yaml)));
    }

    /** Renders an enum's accepted {@code yaml()} tokens as {@code "one of: a, b, c"} for error reporting. */
    private static <E> String allowedValues(E[] values, Function<E, String> yaml) {
        StringBuilder sb = new StringBuilder("one of: ");
        for (int i = 0; i < values.length; i++) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append(yaml.apply(values[i]));
        }
        return sb.toString();
    }

    // ---- join SQL checking (§5.2) --------------------------------------------------

    /**
     * Refuses join SQL this release cannot run, while the artifact is being read rather than when
     * a pipeline is assembled from it.
     *
     * <p>Everything refused here is valid SQL that type-checks; what it is not is expressible in
     * the plan a carrier is handed. A carrier given a plan that dropped half of what the statement
     * said does not fail -- it publishes rows that read exactly like the answer, and nothing
     * downstream can tell the difference. So the refusal has to happen before anything runs, which
     * is here.
     *
     * <p>The two outcomes stay separate deliberately. "This is not SQL" and "this release does not
     * do that" send a reader to opposite places, and folding them into one code sends everyone who
     * mistyped off to read a support matrix.
     */
    private static void checkJoinSql(YamlMap owner, String sql) {
        if (sql == null) {
            return;
        }
        Optional<Unsupported> refused;
        try {
            refused = SqlFrontEnd.unsupported(sql);
        } catch (SqlFrontEndException e) {
            throw owner.errorAt("sql", DslError.JOIN_SQL_NOT_PARSABLE,
                    Map.of("detail", firstLine(e.getMessage())));
        }
        if (refused.isPresent()) {
            Unsupported found = refused.get();
            throw owner.errorAt("sql", DslError.JOIN_SQL_UNSUPPORTED, Map.of(
                    "shape", found.shape(),
                    "line", found.line(),
                    "column", found.column()));
        }
    }

    /**
     * The parser's diagnosis is its first line; what follows is a dump of every token that would
     * have been accepted, which is longer than the artifact and tells a reader nothing they can act
     * on.
     */
    private static String firstLine(String message) {
        if (message == null) {
            return "";
        }
        int end = message.indexOf('\n');
        return (end < 0 ? message : message.substring(0, end)).trim();
    }

    // ---- CEL expression checking (§12) --------------------------------------------

    /** A {@code filter} predicate (§12): must compile to {@code bool} against the §6 envelope (B4). */
    private static void checkPredicate(YamlMap owner, String key, String expr) {
        if (expr != null) {
            failExpression(owner, key, expr, RowExpressions.predicateError(expr));
        }
    }

    /** A computed value — {@code map} field or push {@code format} (§12): must compile against the envelope (B4). */
    private static void checkValue(YamlMap owner, String key, String expr) {
        if (expr != null) {
            failExpression(owner, key, expr, RowExpressions.valueError(expr));
        }
    }

    private static void failExpression(YamlMap owner, String key, String expr, String detail) {
        if (detail != null) {
            throw owner.errorAt(key, DslError.ILLEGAL_EXPRESSION,
                    Map.of("expr", expr, "detail", detail));
        }
    }

    // ---- yaml ---------------------------------------------------------------------

    private static Node compose(String yaml) {
        LoaderOptions options = new LoaderOptions();
        options.setAllowDuplicateKeys(false);
        Yaml parser = new Yaml(new SafeConstructor(options),
                new Representer(new DumperOptions()), new DumperOptions(), options,
                new TapstateDialectResolver());
        try {
            return parser.compose(new StringReader(yaml));
        } catch (MarkedYAMLException e) {
            // a located syntax error: surface it coded, with its 1-based line / column (snakeyaml is 0-based)
            int line = e.getProblemMark() != null ? e.getProblemMark().getLine() + 1 : 0;
            int column = e.getProblemMark() != null ? e.getProblemMark().getColumn() + 1 : 0;
            throw new DslException(DslError.MALFORMED_YAML, "", line, column, null,
                    Map.of("detail", detailOf(e)));
        } catch (YAMLException e) {
            // an unlocated YAML fault — still coded, never a raw stack trace at the user boundary
            throw new DslException(DslError.MALFORMED_YAML, "", 0, 0, null,
                    Map.of("detail", detailOf(e)));
        }
    }

    /** A single-line parser diagnostic for {@code detail}: the short problem if any, else the first message line. */
    private static String detailOf(YAMLException e) {
        if (e instanceof MarkedYAMLException marked && marked.getProblem() != null) {
            return marked.getProblem();
        }
        String message = e.getMessage();
        if (message == null || message.isBlank()) {
            return "could not parse YAML";
        }
        return message.lines().findFirst().orElse(message).trim();
    }
}
