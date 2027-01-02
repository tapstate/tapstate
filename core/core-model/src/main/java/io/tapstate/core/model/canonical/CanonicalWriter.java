package io.tapstate.core.model.canonical;

import io.tapstate.core.model.BatchSpec;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.RollupField;
import io.tapstate.core.model.RollupPick;
import io.tapstate.core.model.ExecutionSpec;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.Metadata;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.NestStateStorage;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.PushElement;
import io.tapstate.core.model.PushFormat;
import io.tapstate.core.model.QueryElement;
import io.tapstate.core.model.ReadMode;
import io.tapstate.core.model.RenameSpec;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.ServeResource;
import io.tapstate.core.model.Settings;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.Srs;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.Storage;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.TableRef;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.TransformResource;
import io.tapstate.core.model.ViewBlock;
import io.tapstate.core.model.ViewResource;
import io.tapstate.core.model.WriteMode;
import io.tapstate.core.model.DdlPolicy;
import io.tapstate.core.model.OnFullLoad;
import io.tapstate.core.model.ErrorPolicy;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Serializes a resource model to its canonical {@code .tap.yml} text — the single
 * deterministic form defined by {@code docs/reference/canonical-form.md} (locked
 * 2026-06-12). Key order, default omission, sugar normalization, quoting and layout are
 * all fixed there; changing any of it means changing that document plus golden review.
 */
public final class CanonicalWriter {

    public String write(Resource resource) {
        return new YamlEmitter().emit(render(resource));
    }

    /**
     * The same canonical form as {@link #write}, carried as plain maps, lists and scalars instead of
     * text. Key order, default omission and sugar normalization are decided in one place and shared:
     * this is the tree the emitter renders, not a second arrangement of the model that happens to
     * agree with it today.
     *
     * <p>Only plain values come out -- {@link String}, {@link Integer}, {@link Long}, {@link Double},
     * {@link Boolean}, {@code null}, and maps and lists of those -- because the caller is a document
     * store, and a render node reaching one would fail at the storage boundary rather than here.
     *
     * <p>Numbers are narrowed to those three because a free-form config may hold any {@link Number} the
     * JSON face accepted, and the three are what a document store hands back: a byte, a short and a
     * float widen on the way through, a {@link java.math.BigDecimal} comes back as a decimal type of the
     * store's own, and a {@link java.math.BigInteger} cannot be written at all. Nothing is lost that was
     * not already lost -- the canonical text has always read back to these same three -- and a value
     * that changes type between writing and reading would change the resource's identity by being
     * stored.
     */
    public Map<String, Object> tree(Resource resource) {
        return plainMap(render(resource));
    }

    private Node.MapN render(Resource resource) {
        return switch (resource) {
            case SourceResource s -> source(s);
            case PipelineResource p -> pipeline(p);
            case TransformResource t -> transformDefinition(t);
            case ViewResource v -> viewDefinition(v);
            case ServeResource s -> serveDefinition(s);
        };
    }

    private static Map<String, Object> plainMap(Node.MapN map) {
        // Insertion-ordered: the tree's key order is the canonical key order, and a store that keeps
        // the document as written keeps it. Nothing downstream reads order, but a document whose
        // fields move between writes makes every diff of the stored form unreadable.
        Map<String, Object> out = new LinkedHashMap<>();
        for (Node.Entry entry : map.entries()) {
            out.put(entry.key(), plain(entry.value()));
        }
        return out;
    }

    private static Object plain(Node node) {
        return switch (node) {
            case Node.MapN m -> plainMap(m);
            case Node.SeqN s -> s.items().stream().map(CanonicalWriter::plain).toList();
            // Style is presentation -- quoting and block form -- so it is dropped here and rebuilt by
            // the emitter from the same tree. A carrier that has no notion of quoting has no use for it.
            case Node.ScalarN sc -> plainScalar(sc.value());
        };
    }

    private static Object plainScalar(Object value) {
        return switch (value) {
            case Byte b -> b.intValue();
            case Short s -> s.intValue();
            case Float f -> f.doubleValue();
            // The two wide types below are refused rather than narrowed, and reaching either is an
            // invariant violation rather than an authoring mistake: a number no store can hold is
            // refused where it is admitted -- the JSON face against the list of types it accepts, the
            // parser against the widths a whole number may take -- both of which name the field and the
            // position the caller wrote. What is left here is the case those two missed, and a crash is
            // the only honest answer to it. Storing a different number than the one configured is the
            // outcome worth refusing: it reads back as a value somebody chose.
            case BigDecimal d -> exactly(d);
            case BigInteger i -> i.longValueExact();
            case null, default -> value;
        };
    }

    /** The decimal as a double, refusing one that would not survive the narrowing. */
    private static double exactly(BigDecimal value) {
        double narrowed = value.doubleValue();
        if (BigDecimal.valueOf(narrowed).compareTo(value) != 0) {
            throw new ArithmeticException("BigDecimal " + value + " does not fit in a double");
        }
        return narrowed;
    }

    // ---- top-level resources ------------------------------------------------------

    private Node.MapN source(SourceResource s) {
        B b = new B();
        header(b, s);
        b.scalar("connector", s.connector());
        b.freeMap("config", s.config());
        if (s.mode() != null) {
            b.scalar("mode", s.mode().yaml());
        }
        if (s.tables() != null) {
            b.put("tables", tables(s.tables()));
        }
        if (s.srs() != null) {
            b.put("srs", srs(s.srs()));
        }
        execution(b, s.execution());
        b.freeMap("experimental", s.experimental());
        return b.build();
    }

    private Node.MapN pipeline(PipelineResource p) {
        B b = new B();
        header(b, p);
        b.putRequired("source", sources(p.sources()));
        if (p.transforms() != null) {
            List<Node> steps = new ArrayList<>();
            for (Step st : p.transforms()) {
                steps.add(step(st));
            }
            b.put("transforms", new Node.SeqN(steps));
        }
        if (p.view() != null) {
            b.put("view", view(p.view()));
        }
        if (p.serve() != null) {
            b.put("serve", serve(p.serve()));
        }
        if (p.settings() != null) {
            b.put("settings", settings(p.settings()));
        }
        b.freeMap("experimental", p.experimental());
        return b.build();
    }

    private Node.MapN transformDefinition(TransformResource t) {
        B b = new B();
        header(b, t);
        b.scalar("type", t.body().type());
        body(b, t.body());
        b.freeMap("experimental", t.experimental());
        return b.build();
    }

    private Node.MapN viewDefinition(ViewResource v) {
        B b = new B();
        header(b, v);
        b.scalar("primary_key", v.primaryKey());
        viewWriteSettings(b, v.writeMode(), v.onFullLoad());
        if (v.storage() != null) {
            b.put("storage", storage(v.storage()));
        }
        execution(b, v.execution());
        b.freeMap("experimental", v.experimental());
        return b.build();
    }

    private Node.MapN serveDefinition(ServeResource s) {
        B b = new B();
        header(b, s);
        serveElements(b, s.sync(), s.query(), s.push());
        b.freeMap("experimental", s.experimental());
        return b.build();
    }

    private void header(B b, Resource r) {
        b.scalar("version", Resource.VERSION);
        b.scalar("kind", r.kind());
        b.scalar("id", r.id());
        Metadata md = r.metadata();
        if (md != null && !md.isEmpty()) {
            B m = new B();
            if (!md.labels().isEmpty()) {
                m.freeMap("labels", new TreeMap<>(md.labels()));
            }
            m.scalar("description", md.description());
            m.scalar("cloud", md.cloud());
            m.scalar("user_id", md.userId());
            b.put("metadata", m.build());
        }
    }

    // ---- source pieces ------------------------------------------------------------

    private Node tables(List<TableRef> tables) {
        List<Node> items = new ArrayList<>();
        for (TableRef t : tables) {
            switch (t) {
                case TableRef.Literal l -> items.add(scalar(l.name()));
                case TableRef.Regex r -> items.add(scalar("/" + r.pattern() + "/"));
                case TableRef.Spec sp -> {
                    B e = new B();
                    e.scalar("name", sp.name());
                    e.expression("filter", sp.filter());
                    e.scalarSeq("pk", sp.pk());
                    items.add(e.build());
                }
            }
        }
        return new Node.SeqN(items);
    }

    private Node sources(List<SourceRef> refs) {
        // X13: one source carrying no switch of its own is a bare scalar; every other shape is a
        // list, in which a reference carrying no switch is still a bare string. The switch itself is
        // never omitted when present -- reading it back as absent would mean "take the source's
        // value", which is the link this field exists to cut.
        if (refs.size() == 1 && refs.get(0) instanceof SourceRef.Bare only) {
            return scalar(only.id());
        }
        List<Node> items = new ArrayList<>();
        for (SourceRef ref : refs) {
            switch (ref) {
                case SourceRef.Bare bare -> items.add(scalar(bare.id()));
                case SourceRef.Spec spec -> {
                    B e = new B();
                    e.scalar("id", spec.id());
                    e.scalar("as", spec.alias());
                    e.scalar("srs", spec.srs());
                    // Explicit per-source start_from has no constant default (it overrides settings.start_from)
                    // and is therefore never omitted, even when set to "latest".
                    e.scalar("start_from", spec.startFrom());
                    e.freeMap("nodeConfig", spec.nodeConfig().isEmpty() ? null : spec.nodeConfig());
                    items.add(e.build());
                }
            }
        }
        return new Node.SeqN(items);
    }

    private Node srs(Srs srs) {
        B b = new B();
        b.scalar("key", srs.key());
        b.scalar("retention", srs.retention());
        if (srs.schemaEvolution() != null) {
            b.scalar("schema_evolution", srs.schemaEvolution().yaml());
        }
        b.scalar("queryable", srs.queryable());
        if (Boolean.FALSE.equals(srs.enabled())) {
            b.scalar("enabled", false);     // default true -> omit; only the off switch is written
        }
        return b.build();
    }

    // ---- pipeline pieces ----------------------------------------------------------

    private Node.MapN step(Step st) {
        B b = new B();
        switch (st) {
            case Step.Inline s -> {
                b.scalar("id", s.id());
                b.scalar("type", s.body().type());
                b.put("from", fromClause(s.from()));
                body(b, s.body());
                execution(b, s.execution());
                b.freeMap("experimental", s.experimental());
            }
            case Step.Use u -> {
                if (!u.id().equals(u.use())) {
                    b.scalar("id", u.id());
                }
                b.scalar("use", u.use());
                b.put("from", fromClause(u.from()));
                execution(b, u.execution());
            }
        }
        return b.build();
    }

    private void body(B b, TransformBody body) {
        switch (body) {
            case TransformBody.Js js -> b.literal("script", js.script());
            // An omitted fields block stays omitted: only a soft-delete map may leave it out, and writing
            // an empty one would change the identity of an artifact its author never edited.
            case TransformBody.MapProjection mp -> {
                if (!mp.fields().isEmpty() || mp.softDelete() == null) {
                    b.put("fields", fieldRules(mp.fields()));
                }
                b.scalar("soft_delete", mp.softDelete());
            }
            case TransformBody.Filter f -> b.expression("expr", f.expr());
            // Declared order, which is the order the grammar declares them in: the one required key,
            // then the two an author already knows from a document store's own unwind, then the two
            // this side adds. An omitted optional key writes nothing rather than its default - the
            // canonical form is what the author said, and a default written out reads as a choice.
            case TransformBody.Unwind u -> {
                b.scalar("path", u.path());
                b.scalar("include_array_index", u.includeArrayIndex());
                b.scalar("preserve_null_and_empty_arrays", u.preserveNullAndEmptyArrays());
                b.scalar("element_key", u.elementKey());
                b.scalar("element_type", u.elementType());
                b.scalar("source_id_field", u.sourceIdField());
            }
            case TransformBody.Union ignored -> {
            }
            // The order the step is read in: which rows, then how they are grouped, then what is
            // computed. Group names and fields keep the order written, which is the output's.
            case TransformBody.Aggregate a -> {
                b.scalarSeq("key", a.key());
                b.scalar("where", a.where());
                if (!a.groupBy().isEmpty()) {
                    B g = new B();
                    a.groupBy().forEach((name, expression) -> g.putRequired(name, scalar(expression)));
                    b.put("groupBy", g.build());
                }
                b.put("fields", rollupFields(a.fields()));
            }
            case TransformBody.Nest n -> {
                b.scalar("primary_key", n.primaryKey());
                if (n.order() != null) {
                    b.scalar("order", n.order().yaml());
                }
                b.scalar("entries_in_memory", n.entriesInMemory());
                b.scalar("max_elements_per_document", n.maxElementsPerDocument());
                if (n.state() != null) {
                    b.put("state", nestStateStorage(n.state()));
                }
                b.put("root", nestRoot(n.root()));
            }
            case TransformBody.Join j -> {
                b.scalar("engine", j.engine().yaml());
                b.literal("sql", j.sql());
            }
        }
    }

    private Node fieldRules(Map<String, FieldRule> fields) {
        B b = new B();
        for (Map.Entry<String, FieldRule> e : fields.entrySet()) {
            b.putRequired(e.getKey(), switch (e.getValue()) {
                case FieldRule.Rename r -> scalar("$" + r.sourceField());
                case FieldRule.Drop ignored -> scalar(Boolean.FALSE);
                case FieldRule.Literal l -> literalValue(l.value());
                case FieldRule.Computed c -> new Node.ScalarN("=" + c.celExpr(), Node.Style.EXPRESSION);
            });
        }
        return b.build();
    }

    private Node nestRoot(NestRoot root) {
        B b = new B();
        b.scalar("from", root.from());
        b.scalarSeq("key", root.key());
        b.scalar("mode", root.mode());
        b.scalar("trackKeyChanges", root.trackKeyChanges());
        b.put("embed", embeds(root.embed()));
        return b.build();
    }

    private Node nestStateStorage(NestStateStorage state) {
        B b = new B();
        b.scalar("database", state.database());
        return b.build();
    }

    private Node embeds(List<Embed> embeds) {
        if (embeds == null) {
            return new Node.SeqN(List.of());
        }
        List<Node> items = new ArrayList<>();
        for (Embed e : embeds) {
            B b = new B();
            b.scalar("from", e.from());
            b.freeMap("on", new TreeMap<>(e.on()));
            if (e.orOn() != null) {
                // The alternatives keep the order they were written in: it is the order they are tried in, so
                // it is part of what the embed means. Each one's own pairs are sorted like on's.
                b.put("orOn", fromValue(e.orOn()));
            }
            b.scalar("as", e.as().yaml());
            if (e.as() != EmbedAs.FLAT && e.as() != EmbedAs.ROLLUP) {
                b.scalar("path", e.path());
            }
            b.scalarSeq("key", e.key());
            b.scalarSeq("arrayKey", e.arrayKey());
            b.scalar("ignoreUpdates", e.ignoreUpdates());
            b.scalar("trackKeyChanges", e.trackKeyChanges());
            if (e.embed() != null) {
                b.put("embed", embeds(e.embed()));
            }
            if (e.rollup() != null) {
                b.put("rollup", rollupFields(e.rollup()));
            }
            items.add(b.build());
        }
        return new Node.SeqN(items);
    }

    /**
     * Rollup fields in declaration order: the order is where the author put them and is what the document
     * shows, so sorting would rewrite a source nobody edited.
     */
    private Node rollupFields(Map<String, RollupField> fields) {
        B b = new B();
        for (Map.Entry<String, RollupField> entry : fields.entrySet()) {
            RollupField field = entry.getValue();
            B f = new B();
            Object argument = field.argument();
            if (argument instanceof RollupPick pick) {
                B p = new B();
                p.scalar("value", pick.value());
                if (pick.by().size() == 1) {
                    p.scalar("by", pick.by().getFirst());
                } else {
                    p.scalarSeq("by", pick.by());
                }
                f.putRequired(field.function().yaml(), p.build());
            } else {
                f.putRequired(field.function().yaml(), scalar(argument));
            }
            f.scalar("filter", field.filter());
            f.scalar("type", field.type() == null ? null : field.type().yaml());
            if (field.defaultValue() != null) {
                f.put("default", literalValue(field.defaultValue()));
            }
            b.putRequired(entry.getKey(), f.build());
        }
        return b.build();
    }

    private Node fromClause(FromClause from) {
        return switch (from) {
            case FromClause.Flow f -> {
                List<Node> items = new ArrayList<>();
                for (FromRef r : f.refs()) {
                    items.add(scalar(fromRef(r)));
                }
                yield new Node.SeqN(items);
            }
            case FromClause.Aliases a -> {
                B b = new B();
                for (Map.Entry<String, FromRef> e : new TreeMap<>(a.aliases()).entrySet()) {
                    b.scalar(e.getKey(), fromRef(e.getValue()));
                }
                yield b.build();
            }
        };
    }

    private String fromRef(FromRef ref) {
        return switch (ref) {
            case FromRef.Literal l -> l.ref();
            case FromRef.Regex r -> "/" + r.pattern() + "/";
        };
    }

    private Node view(ViewBlock view) {
        B b = new B();
        switch (view) {
            case ViewBlock.Inline v -> {
                b.scalar("id", v.id());
                b.scalar("from", fromRef(v.from()));
                b.scalar("primary_key", v.primaryKey());
                viewWriteSettings(b, v.writeMode(), v.onFullLoad());
                if (v.storage() != null) {
                    b.put("storage", storage(v.storage()));
                }
                execution(b, v.execution());
            }
            case ViewBlock.Use u -> {
                if (!u.id().equals(u.use())) {
                    b.scalar("id", u.id());
                }
                b.scalar("use", u.use());
                b.scalar("from", fromRef(u.from()));
            }
        }
        return b.build();
    }

    private Node serve(ServeBlock serve) {
        B b = new B();
        switch (serve) {
            case ServeBlock.Inline s -> {
                b.scalar("id", s.id());
                b.put("from", serveFrom(s.from()));
                serveElements(b, s.sync(), s.query(), s.push());
            }
            case ServeBlock.Use u -> {
                if (!u.id().equals(u.use())) {
                    b.scalar("id", u.id());
                }
                b.scalar("use", u.use());
                b.put("from", serveFrom(u.from()));
            }
        }
        return b.build();
    }

    /** Preserve the legacy scalar spelling for one serve input and use a sequence for multiple inputs. */
    private Node serveFrom(FromClause from) {
        if (from instanceof FromClause.Flow flow && flow.refs().size() == 1) {
            return scalar(fromRef(flow.refs().getFirst()));
        }
        return fromClause(from);
    }

    private void serveElements(B b, List<SyncElement> sync, List<QueryElement> query,
                               List<PushElement> push) {
        if (sync != null) {
            List<Node> items = new ArrayList<>();
            for (SyncElement e : sync) {
                items.add(syncElement(e));
            }
            b.put("sync", new Node.SeqN(items));
        }
        if (query != null) {
            List<Node> items = new ArrayList<>();
            for (QueryElement e : query) {
                B q = new B();
                q.scalar("type", e.type().yaml());
                q.scalar("backend", e.backend());
                items.add(q.build());
            }
            b.put("query", new Node.SeqN(items));
        }
        if (push != null) {
            List<Node> items = new ArrayList<>();
            for (PushElement e : push) {
                items.add(pushElement(e));
            }
            b.put("push", new Node.SeqN(items));
        }
    }

    /**
     * A view's write settings, each left out at its documented default exactly as a sync element's are, so
     * a view that declares neither -- every view written before views could -- hashes as it always did.
     */
    private static void viewWriteSettings(B b, WriteMode writeMode, OnFullLoad onFullLoad) {
        if (writeMode != null && writeMode != WriteMode.UPSERT) {
            b.scalar("write_mode", writeMode.yaml());
        }
        if (onFullLoad != null && onFullLoad != OnFullLoad.APPEND) {
            b.scalar("on_full_load", onFullLoad.yaml());
        }
    }

    private Node syncElement(SyncElement e) {
        B b = new B();
        b.scalar("id", e.id());
        b.scalar("source", e.source());
        if (e.writeMode() != null && e.writeMode() != WriteMode.UPSERT) {
            b.scalar("write_mode", e.writeMode().yaml());
        }
        if (e.rename() != null) {
            b.put("rename", rename(e.rename()));
        }
        if (e.ddl() != null && e.ddl() != DdlPolicy.FAIL) {
            b.scalar("ddl", e.ddl().yaml());
        }
        if (e.onFullLoad() != null && e.onFullLoad() != OnFullLoad.APPEND) {
            b.scalar("on_full_load", e.onFullLoad().yaml());
        }
        execution(b, e.execution());
        b.scalarSeq("match_fields", e.matchFields());
        if (e.matchFieldsByTable() != null && !e.matchFieldsByTable().isEmpty()) {
            B byTable = new B();
            new TreeMap<>(e.matchFieldsByTable()).forEach(byTable::scalarSeq);
            b.put("match_fields_by_table", byTable.build());
        }
        if (e.createsMatchIndex()) {
            b.scalar("create_match_index", true);
        }
        return b.build();
    }

    /**
     * A node's {@code execution} block, written exactly as far as the author wrote it. Unlike the sync
     * element's other policies, a value equal to its default is kept rather than dropped: whether a
     * parallelism was written or left to the node type is itself reported when the node runs, and
     * dropping a written default here would make the artifact say the author left it out.
     */
    private static void execution(B b, ExecutionSpec execution) {
        if (execution == null) {
            return;
        }
        B e = new B();
        e.scalar("parallelism", execution.parallelism());
        BatchSpec batch = execution.batch();
        if (batch != null) {
            B t = new B();
            t.scalar("max_records", batch.maxRecords());
            t.scalar("max_wait", batch.maxWait());
            e.put("batch", t.build());
        }
        b.put("execution", e.build());
    }

    private Node rename(RenameSpec r) {
        B b = new B();
        if (r.map() != null && !r.map().isEmpty()) {
            b.freeMap("map", new TreeMap<>(r.map()));
        }
        b.scalarSeq("literalTables", r.literalTables());
        if (r.replace() != null) {
            B replacement = new B();
            replacement.scalar("from", r.replace().from());
            replacement.scalar("to", r.replace().to());
            b.put("replace", replacement.build());
        }
        if (r.caseMode() != null) {
            b.scalar("case", r.caseMode().yaml());
        }
        b.scalar("prefix", r.prefix());
        b.scalar("suffix", r.suffix());
        return b.build();
    }

    private Node pushElement(PushElement e) {
        B b = new B();
        b.scalar("id", e.id());
        b.scalar("source", e.source());
        b.scalar("topic", e.topic());
        switch (e.format()) {
            case PushFormat.Cel c -> b.put("format",
                    new Node.ScalarN("=" + c.expr(), Node.Style.EXPRESSION));
            case PushFormat.Fields f -> b.put("format", fieldRules(f.fields()));
            case null -> {
            }
        }
        return b.build();
    }

    private Node settings(Settings s) {
        B b = new B();
        if (s.errorPolicy() != null && s.errorPolicy() != ErrorPolicy.FAIL) {
            b.scalar("error_policy", s.errorPolicy().yaml());
        }
        if (s.batchSize() != null && s.batchSize() != 1000) {
            b.scalar("batch_size", s.batchSize());
        }
        if (s.parallelism() != null && s.parallelism() != 1) {
            b.scalar("parallelism", s.parallelism());
        }
        b.scalar("schedule", s.schedule());
        if (s.readMode() != null && s.readMode() != ReadMode.SNAPSHOT_AND_CDC) {
            b.scalar("read_mode", s.readMode().yaml());
        }
        if (s.startFrom() != null && !"latest".equals(s.startFrom())) {
            b.scalar("start_from", s.startFrom());
        }
        return b.build();
    }

    private Node storage(Storage st) {
        B b = new B();
        if (st.hot() != null) {
            B t = new B();
            t.scalar("ttl", st.hot().ttl());
            b.put("hot", t.build());
        }
        if (st.warm() != null) {
            B t = new B();
            t.scalar("collection", st.warm().collection());
            t.scalarSeq("indexes", st.warm().indexes());
            b.put("warm", t.build());
        }
        if (st.cold() != null) {
            B t = new B();
            t.scalarSeq("partition_by", st.cold().partitionBy());
            b.put("cold", t.build());
        }
        return b.build();
    }

    // ---- shared helpers -----------------------------------------------------------

    /** Drops an entry whose value equals its documented constant default (§4). */
    private static Map<String, Object> dropDefault(Map<String, Object> map, String key, Object def) {
        if (map == null || !def.equals(map.get(key))) {
            return map;
        }
        Map<String, Object> copy = new TreeMap<>(map);
        copy.remove(key);
        return copy;
    }

    /** Free-form value (config / options / labels / experimental): maps sort by key (§6). */
    private static Node fromValue(Object v) {
        if (v instanceof Map<?, ?> m) {
            B b = new B();
            for (Map.Entry<String, Object> e : new TreeMap<>(asStringMap(m)).entrySet()) {
                b.put(e.getKey(), fromValue(e.getValue()));
            }
            return b.build();
        }
        if (v instanceof List<?> l) {
            List<Node> items = new ArrayList<>();
            for (Object o : l) {
                items.add(fromValue(o));
            }
            return new Node.SeqN(items);
        }
        return scalar(v);
    }

    /** Literal collection values are data, so their empty members must survive serialization. */
    private static Node literalValue(Object value) {
        if (value instanceof Map<?, ?> map) {
            B builder = new B();
            for (Map.Entry<String, Object> entry : new TreeMap<>(asStringMap(map)).entrySet()) {
                builder.putRequired(entry.getKey(), literalValue(entry.getValue()));
            }
            return builder.build();
        }
        if (value instanceof List<?> list) {
            return new Node.SeqN(list.stream().map(CanonicalWriter::literalValue).toList());
        }
        return scalar(value);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asStringMap(Map<?, ?> m) {
        return (Map<String, Object>) m;
    }

    private static Node.ScalarN scalar(Object v) {
        return new Node.ScalarN(v, Node.Style.AUTO);
    }

    /** Ordered map builder; optional null / empty values are silently skipped (§4 empty-container rule). */
    private static final class B {
        private final List<Node.Entry> entries = new ArrayList<>();

        void putRequired(String key, Node value) {
            entries.add(new Node.Entry(key, value));
        }

        void put(String key, Node value) {
            if (value instanceof Node.MapN m && m.entries().isEmpty()) {
                return;
            }
            if (value instanceof Node.SeqN q && q.items().isEmpty()) {
                return;
            }
            entries.add(new Node.Entry(key, value));
        }

        void scalar(String key, Object value) {
            if (value != null) {
                put(key, CanonicalWriter.scalar(value));
            }
        }

        void expression(String key, String cel) {
            if (cel != null) {
                put(key, new Node.ScalarN(cel, Node.Style.EXPRESSION));
            }
        }

        void literal(String key, String text) {
            if (text != null) {
                put(key, new Node.ScalarN(text, Node.Style.LITERAL));
            }
        }

        void scalarSeq(String key, List<String> values) {
            if (values != null && !values.isEmpty()) {
                List<Node> items = new ArrayList<>();
                for (String v : values) {
                    items.add(CanonicalWriter.scalar(v));
                }
                put(key, new Node.SeqN(items));
            }
        }

        void freeMap(String key, Map<String, Object> map) {
            if (map != null && !map.isEmpty()) {
                put(key, fromValue(map));
            }
        }

        Node.MapN build() {
            return new Node.MapN(List.copyOf(entries));
        }
    }
}
