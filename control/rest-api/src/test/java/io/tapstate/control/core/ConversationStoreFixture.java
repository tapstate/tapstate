package io.tapstate.control.core;

import io.tapstate.spi.store.AiConversationStore;
import io.tapstate.spi.store.AiConversationStore.*;
import io.tapstate.spi.store.PipelineDraftSummary;
import java.util.*;
import java.util.function.Function;

import static org.mockito.Mockito.*;

/** One actor and one active thread per test. Isolation, fencing and rollback use the real store tests. */
public class ConversationStoreFixture {
    public final AiConversationStore store = mock(AiConversationStore.class);
    public final Write db = mock(Write.class);
    final Map<String, Header> headers = new LinkedHashMap<>();
    final Map<String, Turn> turns = new LinkedHashMap<>();
    final Map<Ref, Attempt> attempts = new HashMap<>();
    private final List<Part> parts = new ArrayList<>();
    private final Map<String, String> receipts = new HashMap<>();

    static ConversationDependencies.Snapshot visibility(java.util.function.Predicate<Set<String>> granted) {
        var snapshot = mock(ConversationDependencies.Snapshot.class);
        when(snapshot.test(anySet())).thenAnswer(call -> granted.test(call.getArgument(0)));
        when(snapshot.checkedAgainst(any())).thenReturn(snapshot);
        when(snapshot.connectionDigest(anySet(), any(), any())).thenReturn("test-connections");
        return snapshot;
    }

    public ConversationStoreFixture(PipelineDraftSummary draft) {
        when(db.draft()).thenReturn(draft);
        when(db.epoch()).thenReturn("epoch");
        when(db.sourceProofs(anySet())).thenAnswer(call -> {
            Set<String> ids = call.getArgument(0);
            return ids.stream().collect(java.util.stream.Collectors.toMap(id -> id, id -> "creation-" + id));
        });
        when(store.read(any(), any())).thenAnswer(call -> read(call.getArgument(1)));
        when(store.create(any(), any(), any())).thenAnswer(call -> write(call.getArgument(1), call.getArgument(2)));
        when(store.write(any(), any(), any())).thenAnswer(call -> write(call.getArgument(1), call.getArgument(2)));
        when(db.seal(anyString(), anyString())).thenAnswer(call -> call.getArgument(0) + "\n" + call.getArgument(1));
        when(db.unseal(anyString(), anyString())).thenAnswer(call -> {
            String prefix = call.getArgument(0) + "\n";
            String raw = call.getArgument(1);
            if (!raw.startsWith(prefix)) throw ConversationState.invalid();
            return raw.substring(prefix.length());
        });
        headers();
        questions();
        replies();
    }

    private synchronized Object read(Function<Read, ?> action) { return action.apply(db); }

    private synchronized Object write(Runnable guard, Function<Write, ?> action) {
        guard.run();
        Object result = action.apply(db);
        guard.run();
        return result;
    }

    private void headers() {
        when(db.header(anyString())).thenAnswer(call -> Optional.ofNullable(headers.get(call.getArgument(0)))
                .filter(header -> header.data() != null));
        when(db.deletionTarget(anyString())).thenAnswer(call -> Optional.ofNullable(headers.get(call.getArgument(0))));
        when(db.created(anyString())).thenAnswer(call -> headers.values().stream()
                .filter(header -> header.createKey().equals(call.getArgument(0))).findFirst());
        when(db.list(anyLong(), nullable(String.class), anyInt())).thenAnswer(call -> List.copyOf(headers.values()));
        var save = (org.mockito.stubbing.Answer<Void>) call -> {
            Header header = call.getArgument(0);
            headers.put(header.id(), header);
            return null;
        };
        doAnswer(save).when(db).create(any());
        doAnswer(save).when(db).update(any(), anyLong());
        doAnswer(call -> {
            Header header = call.getArgument(0);
            headers.put(header.id(), new Header(header.id(), header.createKey(), header.version(), header.activity(), null));
            return null;
        }).when(db).delete(any());
    }

    private void questions() {
        when(db.submitted(anyString(), anyString())).thenAnswer(call -> turns.values().stream()
                .filter(turn -> turn.clientKey().equals(call.getArgument(1))).findFirst());
        when(db.turn(anyString(), anyString())).thenAnswer(call -> Optional.ofNullable(turns.get(call.getArgument(1))));
        when(db.turns(anyString(), anyLong(), anyInt())).thenAnswer(call -> turns.values().stream()
                .filter(turn -> turn.seq() < (long) call.getArgument(1))
                .sorted(Comparator.comparingLong(Turn::seq).reversed()).limit((int) call.getArgument(2)).toList());
        when(db.byIds(anyString(), anyList())).thenAnswer(call -> {
            List<String> ids = call.getArgument(1);
            return ids.stream().filter(turns::containsKey).map(turns::get).toList();
        });
        var save = (org.mockito.stubbing.Answer<Void>) call -> {
            Turn turn = call.getArgument(1);
            turns.put(turn.id(), turn);
            return null;
        };
        doAnswer(save).when(db).append(anyString(), any(Turn.class));
        doAnswer(save).when(db).select(anyString(), any());
    }

    private void replies() {
        when(db.attempts(anyList())).thenAnswer(call -> {
            List<Ref> refs = call.getArgument(0);
            var result = new HashMap<Ref, Attempt>();
            refs.stream().filter(attempts::containsKey).forEach(ref -> result.put(ref, attempts.get(ref)));
            return result;
        });
        when(db.attempt(anyString(), anyString(), anyString())).thenAnswer(call -> Optional.ofNullable(
                attempts.get(new Ref(call.getArgument(0), call.getArgument(1), call.getArgument(2)))));
        doAnswer(call -> {
            Attempt attempt = call.getArgument(1);
            attempts.put(new Ref(call.getArgument(0), attempt.turn(), attempt.id()), attempt);
            return null;
        }).when(db).save(anyString(), any());
        doAnswer(call -> parts.add(call.getArgument(1, Part.class))).when(db).append(anyString(), any(Part.class));
        when(db.parts(anyString(), anyString(), anyString(), anyLong(), anyLong(), anyInt()))
                .thenAnswer(call -> parts.stream().filter(part -> part.turn().equals(call.getArgument(1))
                        && part.attempt().equals(call.getArgument(2)) && part.seq() > (long) call.getArgument(3)
                        && part.seq() <= (long) call.getArgument(4)).limit((int) call.getArgument(5)).toList());
        when(db.initialParts(anyList(), anyInt())).thenAnswer(call -> {
            List<Ref> refs = call.getArgument(0);
            var result = new HashMap<Ref, List<Part>>();
            for (Ref ref : refs) result.put(ref, parts.stream().filter(part -> ref.turn().equals(part.turn())
                    && ref.attempt().equals(part.attempt()) && part.seq() <= (int) call.getArgument(1)).toList());
            return result;
        });
        when(db.receipt(anyString(), anyString())).thenAnswer(call -> Optional.ofNullable(receipts.get(call.getArgument(1))));
        doAnswer(call -> receipts.put(call.getArgument(1), call.getArgument(2)))
                .when(db).recordReceipt(anyString(), anyString(), anyString());
    }
}
