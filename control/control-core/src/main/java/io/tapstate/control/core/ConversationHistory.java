package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Predicate;

import static io.tapstate.control.core.ConversationState.*;
import static io.tapstate.control.core.ConversationAccess.*;
import static io.tapstate.spi.store.AiConversationStore.*;

/** Scoped management operations. Reads do not acknowledge, re-run or select anything. */
public final class ConversationHistory {
    private static final int MESSAGE_PAGE_BYTES = 1024 * 1024;
    private final ConversationAccess access;
    private static final class ReadScope {
        private final Predicate<Set<String>> visibleSources;
        // Preserve each row's evidence. A table on one row cannot authorize another row.
        private final Set<Set<String>> exposed = new LinkedHashSet<>();

        ReadScope(Predicate<Set<String>> visibleSources) { this.visibleSources = visibleSources; }

        boolean visible(Set<String> dependencies) {
            return dependencies.isEmpty() || visibleSources.test(dependencies);
        }

        void expose(Set<String> dependencies) {
            if (!dependencies.isEmpty()) exposed.add(Set.copyOf(dependencies));
        }
    }

    private <T> T readResponse(BiFunction<Read,ReadScope,T> action) {
        var scope = new ReadScope(access.visibility());
        T result = access.read(db -> action.apply(db, scope));
        access.requireVisibleScopes(scope.exposed);
        return result;
    }

    public ConversationHistory(ConversationAccess access) { this.access = access; }

    public record Create(String createKey, String title, String draftETag) {}
    record Position(long activity, String id) {}
    record Previous(String tip, String branch, long before) {}
    record Offset(long seq, long through, String state) {}
    public record Frames(List<Map<String,Object>> parts, long throughSeq, String resumeAfter, String state, String nextCursor) {}
    public record Batch(Frames frames, Runnable requireActive) {}

    public Object create(Create input) {
        if (input.draftETag() == null || input.draftETag().isBlank()) throw invalid();
        String key = key(input.createKey());
        int sep = key.indexOf(':');
        if (sep != 13 || !key.substring(0, sep).matches("[0-9]+") || key.length() < 30) throw invalid();
        long age = System.currentTimeMillis() - Long.parseLong(key.substring(0, sep));
        if (age < -300_000 || age > 86_400_000) throw conflict();
        String digest = access.digest(input);
        Head initial = Head.empty(input.title(), digest);
        access.guard().run();
        String code = access.digest(key);
        var result = access.create(db -> {
            requireWizard(db);
            var old = db.created(code).orElse(null);
            if (old != null) {
                if (old.data() == null || !access.head(old).creationDigest().equals(digest)) throw conflict();
                return old.id();
            }
            // Recover an acknowledged write in this epoch even after an edit. A new write
            // must still refer to the exact saved draft the caller started from.
            if (!DraftVersionTag.format(db.draft()).equals(input.draftETag())) throw changed();
            var h = new Header(uuid(), code, 1, System.currentTimeMillis(), access.encode(initial));
            db.create(h);
            return h.id();
        });
        return detail(result);
    }

    public Object rename(String id, long expected, String title) {
        access.write(db -> {
            Header h = access.header(db, id);
            version(h, expected);
            return access.update(db, h, access.head(h).rename(title), false);
        });
        return detail(id);
    }

    public void delete(String id, long expected) {
        access.write(db -> {
            Header h = db.deletionTarget(id).orElseThrow(ConversationState::missing);
            if (h.data() == null) return null;
            version(h, expected);
            Head state = access.head(h);
            var active = state.generation();
            if (active.active()) {
                h = ConversationTurns.terminate(access, db, h, state, "cancelled", null);
            }
            db.delete(h);
            return null;
        });
    }

    public Object list(int limit, String cursor) {
        if (limit < 1 || limit > 50) throw invalid();
        return readResponse((db, scope) -> {
            var from = cursor == null ? new Position(0, null) : access.cursor(db, "list", cursor, Position.class);
            var rows = db.list(from.activity(), from.id(), limit + 1);
            boolean more = rows.size() > limit;
            var items = new ArrayList<Map<String,Object>>();
            var page = rows.subList(0, Math.min(limit, rows.size()));
            var decoded = new LinkedHashMap<Header,Head>();
            var refs = new ArrayList<Ref>();
            for (Header h : page) {
                var head = access.head(h);
                decoded.put(h, head);
                var p = head.path().proposal();
                if (p != null && scope.visible(p.dependencies())) refs.add(new Ref(h.id(), p.turn(), p.attempt()));
            }
            var runs = access.runs(db, refs);
            decoded.forEach((h, head) -> items.add(view(db, scope, h, head, runs)));
            var last = more ? rows.get(limit - 1) : null;
            return page(items, last == null ? null : access.cursor(db, "list", new Position(last.activity(), last.id())));
        });
    }

    public Object detail(String id) {
        return readResponse((db, scope) -> {
            Header h = access.header(db, id);
            return view(db, scope, h, access.head(h), null);
        });
    }

    private Map<String,Object> view(Read db, ReadScope scope, Header h, Head head, Map<Ref,Run> runs) {
        boolean detail = runs == null;
        var result = new LinkedHashMap<String,Object>();
        result.put("id", h.id());
        result.put("version", h.version());
        result.put("activity", Instant.ofEpochMilli(h.activity()).toString());
        result.put("scope", Map.of("pipelineId", db.draft().pipelineId(), "epoch", db.epoch()));
        result.put("draftETag", DraftVersionTag.format(db.draft()));
        result.put("draftRevision", db.draft().revision());
        result.put("branchId", head.path().branch());
        boolean title = scope.visible(head.titleDependencies());
        result.put("title", title ? head.title() : "Tapstate AI");
        if (title) {
            scope.expose(head.titleDependencies());
            result.put("titleSource", head.titleSource());
        }
        if (!scope.visible(head.dependencies())) return result;
        scope.expose(head.dependencies());
        // A rejected proposal can predate a reply made with a narrower set of tables.
        var p = head.path().proposal();
        String status = null;
        if (p != null && scope.visible(p.dependencies())) {
            scope.expose(p.dependencies());
            status = detail ? access.status(db, h.id(), head)
                    : proposalStatus(p, access.basis(db, head.path()),
                            runs.get(new Ref(h.id(), p.turn(), p.attempt())).disposition());
            result.put("proposal", Map.of("id", p.id(), "baseRevision", p.baseRevision(), "status", status));
        }
        result.put("generation", head.generation());
        result.put("nextAction", nextAction(head, status));
        if (head.path().pendingClarification() != null) result.put("clarificationTurnId", head.path().pendingClarification());
        if (detail) result.put("requirements", requirements(db, h.id(), head.path(), scope::visible, scope::expose)
                .stream().map(ResolvedRequirement::summary).toList());
        return result;
    }

    record ResolvedRequirement(String id, String sourceTurnId, String text, List<Reference> references) {
        Map<String,Object> summary() {
            return Map.of("id", id, "sourceTurnId", sourceTurnId, "text", text);
        }

        Map<String,Object> modelContext() {
            if (references.isEmpty()) return summary();
            var context = new LinkedHashMap<>(summary());
            context.put("references", references.stream()
                    .map(ref -> Map.of("sourceId", ref.sourceId(), "table", ref.table())).toList());
            return Map.copyOf(context);
        }
    }

    List<ResolvedRequirement> requirements(Read db, String id, Path path,
            Predicate<Set<String>> visible, Consumer<Set<String>> include) {
        var result = new ArrayList<ResolvedRequirement>();
        if (path.requirements().isEmpty()) return List.of();
        var sources = new LinkedHashMap<String,Turn>();
        db.byIds(id, path.requirements().stream().map(Requirement::sourceTurnId).toList())
                .forEach(turn -> sources.put(turn.id(), turn));
        var runs = access.runs(db, path.requirements().stream()
                .map(ref -> new Ref(id, ref.sourceTurnId(), ref.attemptId())).toList());
        for (Requirement ref : path.requirements()) {
            var source = sources.get(ref.sourceTurnId());
            if (source == null) throw missing();
            var run = runs.get(new Ref(id, source.id(), ref.attemptId()));
            if (!run.dependencies().isEmpty() && !visible.test(run.dependencies())) throw changed();
            include.accept(run.dependencies());
            var question = access.question(source);
            result.add(new ResolvedRequirement(ref.id(), source.id(), question.text(), question.references()));
        }
        return List.copyOf(result);
    }

    public Object messages(String id, String branch, String before, int limit) {
        if (limit < 1 || limit > 50) throw invalid();
        return readResponse((db, scope) -> {
            var head = access.head(access.header(db, id));
            var position = messagePosition(db, id, head, branch, before);
            var batch = branch(access, db, id, position.tip(), position.before(), limit);
            var page = messagePage(db, scope, batch, position);
            return page(page.items(), page.next().tip() == null ? null
                    : access.cursor(db, "messages/" + id, page.next()));
        });
    }

    private record MessagePage(List<Map<String,Object>> items, Previous next) {}

    private MessagePage messagePage(Read db, ReadScope scope, List<Row> batch, Previous position) {
        var runs = access.runs(db, batch.stream().map(Row::ref).toList());
        var preload = messagePreload(scope, batch, runs);
        var parts = db.initialParts(preload, 64);
        var items = new ArrayList<Map<String,Object>>();
        int remaining = MESSAGE_PAGE_BYTES;
        for (Row row : batch) {
            var run = runs.get(row.ref());
            boolean readable = scope.visible(run.dependencies());
            // Leave visible rows beyond this preload at the next page's cursor.
            if (readable && !preload.contains(row.ref())) break;
            var item = messageView(db, row, run, readable, parts);
            remaining -= access.encode(item).getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
            if (remaining < 0 && !items.isEmpty()) break;
            items.add(item);
            if (readable) scope.expose(run.dependencies());
            position = new Previous(row.question().parent(), position.branch(), row.turn().seq());
        }
        Collections.reverse(items);
        return new MessagePage(items, position);
    }

    private Previous messagePosition(Read db, String id, Head head, String branch, String before) {
        String selected = branch == null ? head.path().branch() : branch;
        if (before != null) {
            var position = access.cursor(db, "messages/" + id, before, Previous.class);
            if (!position.branch().equals(selected)) throw changed();
            return position;
        }
        if (selected.equals(head.path().branch())) {
            return new Previous(head.path().tip(), selected, head.lastSeq() + 1);
        }
        if (!selected.startsWith("previous.")) throw changed();
        var original = db.turn(id, key(selected.substring("previous.".length())))
                .orElseThrow(ConversationState::missing);
        return new Previous(original.id(), selected, original.seq() + 1);
    }

    private List<Ref> messagePreload(ReadScope scope, List<Row> batch, Map<Ref,Run> runs) {
        var selected = new ArrayList<Ref>();
        long budget = MESSAGE_PAGE_BYTES;
        for (Row row : batch) {
            Run run = runs.get(row.ref());
            if (!scope.visible(run.dependencies())) continue;
            budget -= run.bytes() + row.turn().data().length();
            if (budget < 0 && !selected.isEmpty()) break;
            selected.add(row.ref());
        }
        return selected;
    }

    private Map<String,Object> messageView(Read db, Row row, Run run, boolean readable,
                                           Map<Ref,List<Part>> parts) {
        var question = row.question();
        var item = new LinkedHashMap<String,Object>();
        item.put("turnId", row.turn().id());
        item.put("parentTurnId", question.parent());
        item.put("attemptId", question.selected());
        if (question.previousBranchId() != null) item.put("previousBranchId", question.previousBranchId());
        if (!"1".equals(question.selected())) {
            item.put("previousAttemptId", Long.toString(Long.parseLong(question.selected()) - 1));
        }
        if (!readable) {
            item.put("state", "unavailable");
            item.put("parts", List.of());
            item.put("text", "");
            return item;
        }
        var frames = frames(db, row.ref(), run, null, null, parts.getOrDefault(row.ref(), List.of()));
        item.put("text", question.text());
        if (!question.references().isEmpty()) item.put("references", question.references());
        item.put("state", run.state());
        item.put("parts", frames.parts());
        item.put("throughSeq", frames.throughSeq());
        item.put("resumeAfter", frames.resumeAfter());
        item.put("nextCursor", frames.nextCursor());
        if (question.decision() != null) item.put("decision", question.decision());
        return item;
    }

    record Row(Turn turn, Question question, Ref ref) {}

    static List<Row> branch(ConversationAccess a, Read db, String id, String tip, long before, int limit) {
        return branch(a, db, id, tip, before, limit, () -> true);
    }

    static List<Row> branch(ConversationAccess a, Read db, String id, String tip, long before,
                            int limit, BooleanSupplier takeRead) {
        var result = new ArrayList<Row>();
        while (tip != null && result.size() < limit && takeRead.getAsBoolean()) {
            var batch = db.turns(id, before, limit - result.size());
            int start = result.size();
            for (Turn row : batch) {
                if (!row.id().equals(tip)) continue;
                Question q = a.question(row);
                result.add(new Row(row, q, new Ref(id, row.id(), q.selected())));
                tip = q.parent();
                before = row.seq();
            }
            if (start == result.size() && takeRead.getAsBoolean()) {
                Turn target = db.turn(id, tip).orElseThrow(ConversationState::missing);
                if (target.seq() >= before) throw changed();
                Question q = a.question(target);
                result.add(new Row(target, q, new Ref(id, tip, q.selected())));
                tip = q.parent();
                before = target.seq();
            }
        }
        return result;
    }

    public Frames snapshot(String id, String turn, String attempt, String cursor, String after) {
        return readResponse((db, scope) -> snapshot(db, scope, id, turn, attempt, cursor, after));
    }

    /** Validates the request now and retains the batch's dependencies for authorization at delivery. */
    public Batch delivery(String id, String turn, String attempt, String after) {
        var scope = new ReadScope(access.visibility());
        var frames = access.read(db -> snapshot(db, scope, id, turn, attempt, null, after));
        var exposed = Set.copyOf(scope.exposed);
        return new Batch(frames, () -> {
            access.read(db -> { access.header(db, id); return null; });
            access.requireVisibleScopes(exposed);
        });
    }

    private Frames snapshot(Read db, ReadScope scope, String id, String turn, String attempt,
                            String cursor, String after) {
        access.header(db, id);
        String selected = attempt == null
                ? access.question(db.turn(id, turn).orElseThrow(ConversationState::missing)).selected() : attempt;
        var run = access.run(db, id, turn, selected);
        if (!scope.visible(run.dependencies())) throw missing();
        scope.expose(run.dependencies());
        return frames(db, new Ref(id, turn, selected), run, cursor, after, null);
    }

    public String eventId(String turn, String attempt, long seq) { return turn + "." + attempt + "." + seq; }

    private static long resumeSequence(Ref ref, String after) {
        if (after == null) return 0;
        String prefix = ref.turn() + "." + ref.attempt() + ".";
        if (!after.startsWith(prefix)) throw invalid();
        String seq = after.substring(prefix.length());
        if (!seq.matches("[0-9]{1,12}")) throw invalid();
        return Long.parseLong(seq);
    }

    private Frames frames(Read db, Ref ref, Run run, String cursor, String after, List<Part> preload) {
        String turn = ref.turn();
        String attempt = ref.attempt();
        String purpose = "snapshot/" + ref.conversation() + "/" + turn + "/" + attempt;
        long seq = resumeSequence(ref, after);
        var offset = cursor == null ? new Offset(seq, run.through(), run.state())
                : access.cursor(db, purpose, cursor, Offset.class);
        if (offset.seq() > offset.through() || offset.through() > run.through()) throw changed();
        var parts = frameParts(db, ref, offset, preload);
        long last = offset.seq() + parts.size();
        String next = last < offset.through()
                ? access.cursor(db, purpose, new Offset(last, offset.through(), offset.state())) : null;
        return new Frames(parts, offset.through(), last == 0 ? null : eventId(turn, attempt, last), offset.state(), next);
    }

    static TapstateException unreadableSequence(Ref ref) {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE,
                Map.of("id", ref.turn() + "/" + ref.attempt(), "field", "seq"), null);
    }

    private List<Map<String,Object>> frameParts(Read db, Ref ref, Offset offset, List<Part> preload) {
        String turn = ref.turn();
        String attempt = ref.attempt();
        var parts = new ArrayList<Map<String,Object>>();
        long last = offset.seq();
        if (last < offset.through()) {
            for (var p : preload != null ? preload : db.parts(ref.conversation(), turn, attempt, last, offset.through(), 64)) {
                if (p.seq() != ++last || last > offset.through()
                        || !turn.equals(p.turn()) || !attempt.equals(p.attempt())) throw unreadableSequence(ref);
                var entry = access.json().readPart(p);
                if (entry.get("code") instanceof String code) {
                    // A conflict belongs to the authorized draft, even for older events stored with only a code.
                    if (PipelineDraftError.REVISION_CONFLICT.code().equals(code))
                        entry.put("params", Map.of("id", access.scope().pipelineId()));
                    entry.putAll(access.assistant().localizedFailure(code,
                            ConversationCodec.object(entry.get("params")), access.locale()));
                }
                entry.put("partSeq", last);
                parts.add(entry);
            }
            // A full page can stop before the high water. A short page must reach it.
            if (last < offset.through() && parts.size() < 64) throw unreadableSequence(ref);
        }
        return parts;
    }
}
