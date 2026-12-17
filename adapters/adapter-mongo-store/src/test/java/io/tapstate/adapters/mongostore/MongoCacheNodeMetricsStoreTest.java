package io.tapstate.adapters.mongostore;

import static io.tapstate.core.lifecycle.PipelineNodeMetrics.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.mongodb.client.ClientSession;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.MongoIterable;
import com.mongodb.client.model.BulkWriteOptions;
import com.mongodb.client.model.UpdateOneModel;
import com.mongodb.client.model.UpdateOptions;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentScope;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.Test;

/** Exercise production BSON and paging against captured driver commands. Real transactions are covered separately. */
class MongoCacheNodeMetricsStoreTest {
    private static final Instant START = Instant.parse("2026-01-01T00:00:00Z");
    private static final Instant END = START.plusSeconds(60);
    private static final Duration BUDGET = Duration.ofSeconds(2);
    private static final Execution RUN = new Execution(7, 8);
    private static final Graph GRAPH = new Graph(RUN, "rev", START,
            List.of(new Node("in", NodeKind.SOURCE), new Node("map", NodeKind.TRANSFORM)),
            List.of(new Edge("in", "map")), Map.of("map", 2, "in", 1));
    private static final Minute FACT = new Minute(RUN, "map", "worker", START, START, END,
            new Counts(3L, 2L, 1L, null, null), List.of(
                    new Timing(Metric.PROCESSING, Unit.EVENT, Outcome.SUCCESS, 2, 80, new Distribution(1, List.of(1L, 1L))),
                    new Timing(Metric.PROCESSING, Unit.EVENT, Outcome.FAILURE, 1, 45, null)));
    private final List<Document> graphs = new ArrayList<>();
    private final List<Document> minutes = new ArrayList<>();
    private final ClientSession session = mock(ClientSession.class);
    private final MongoDatabase database = mock(MongoDatabase.class);
    private final MongoCachePipelineAccess access = spy(new MongoCachePipelineAccess(mock(MongoClient.class), database,
            new PipelineIntentScope("cluster", 1, "cache", "orders", 2), null, () -> {}));
    private final MongoCacheNodeMetricsStore store = new MongoCacheNodeMetricsStore(access);
    private final List<Document> queries = new ArrayList<>();

    @org.junit.jupiter.api.BeforeEach
    void captureDriverCommands() {
        doAnswer(call -> call.<Function<ClientSession, ?>>getArgument(2).apply(session))
                .when(access).nodeMetricsTransaction(any(), anyBoolean(), any());
        var topology = collection(SystemCollections.CACHE_PIPELINE_EXECUTION_GRAPHS, graphs);
        var facts = collection(SystemCollections.CACHE_PIPELINE_NODE_MINUTES, minutes);
        when(topology.updateOne(eq(session), any(Bson.class), any(Bson.class), any(UpdateOptions.class)))
                .thenAnswer(call -> {
                    Document update = call.getArgument(2);
                    assertThat(call.<UpdateOptions>getArgument(3).isUpsert()).isTrue();
                    var row = new Document(update.get("$setOnInsert", Document.class));
                    row.putAll(update.get("$max", Document.class));
                    graphs.add(row);
                    return null;
                });
        when(facts.bulkWrite(eq(session), anyList(), any(BulkWriteOptions.class))).thenAnswer(call -> {
            List<UpdateOneModel<Document>> writes = call.getArgument(1);
            for (var write : writes) {
                assertThat(write.getOptions().isUpsert()).isTrue();
                Document value = ((Document) write.getUpdate()).get("$setOnInsert", Document.class);
                assertThat(write.getFilter()).isEqualTo(value);
                minutes.add(value);
            }
            return null;
        });
    }

    @SuppressWarnings("unchecked")
    private MongoCollection<Document> collection(SystemCollections key, List<Document> data) {
        MongoCollection<Document> collection = mock(MongoCollection.class);
        when(database.getCollection(key.collectionName())).thenReturn(collection);
        when(collection.find(eq(session), any(Bson.class))).thenAnswer(query -> {
            Document filter = query.getArgument(1);
            queries.add(filter);
            FindIterable<Document> cursor = mock(FindIterable.class, RETURNS_SELF);
            when(cursor.map(any())).thenAnswer(mapping -> {
                var decode = mapping.<com.mongodb.Function<Document, Object>>getArgument(0);
                var rows = data.stream().filter(row -> !filter.containsKey("_id") || filter.get("_id").equals(row.get("_id")))
                        .map(decode::apply).toList();
                MongoIterable<Object> result = mock(MongoIterable.class);
                when(result.first()).thenReturn(rows.isEmpty() ? null : rows.getFirst());
                when(result.into(anyList())).thenAnswer(into -> {
                    List<Object> target = into.getArgument(0);
                    target.addAll(rows);
                    return target;
                });
                return result;
            });
            return cursor;
        });
        return collection;
    }

    @Test void retainsExactCountsHistogramsAndScopedPageKeys() {
        store.append(GRAPH, END, List.of(FACT), BUDGET);
        assertThat(graphs.getFirst()).containsEntry("expiresAt", Date.from(END.plus(RETENTION)));
        assertThat(minutes.getFirst()).containsEntry("expiresAt", Date.from(START.plus(RETENTION)));
        assertThat(store.graphs(START, END, 1, BUDGET).entries())
                .containsExactly(new MongoCacheNodeMetricsStore.GraphEntry(GRAPH, END));
        var cursor = new MongoCacheNodeMetricsStore.MinuteKey(START, "previous");
        var page = store.minutes(RUN, "map", START, END, cursor, 1, BUDGET);
        assertThat(page.entries()).containsExactly(FACT);
        assertThat(page.hasMore()).isFalse();
        Document filter = queries.getLast();
        assertThat(filter).containsEntry("_id.node", "map").containsEntry("_id.scope", minutes.getFirst()
                .get("_id", Document.class).get("scope"));
        assertThat(filter.getList("$or", Document.class)).containsExactly(
                new Document("_id.minute", new Document("$gt", Date.from(START))),
                new Document("_id.minute", Date.from(START)).append("_id.collector", new Document("$gt", "previous")));
        var selected = store.select(START.plusSeconds(9), END, RUN, List.of("map", "missing", "map"), 3, BUDGET);
        assertThat(selected.minutes()).containsExactly(FACT);
        assertThat(selected.truncated()).isFalse();
        assertThat(queries.getLast()).containsEntry("_id.node", new Document("$in", List.of("map")))
                .containsEntry("_id.minute", new Document("$gte", Date.from(START)).append("$lt", Date.from(END)));
    }

    @Test void doesNotExposeASplitMinuteAsAnAggregate() {
        store.append(GRAPH, END, List.of(FACT), BUDGET);
        var template = minutes.removeFirst();
        for (int i = 0; i <= MongoCacheNodeMetricsStore.MAX_MINUTE_PAGE; i++) {
            var key = new Document(template.get("_id", Document.class)).append("collector", "c%04d".formatted(i));
            minutes.add(new Document(template).append("_id", key));
        }
        var page = store.select(START, END, null, List.of("map"), 2, BUDGET);
        assertThat(page.truncated()).isTrue();
        assertThat(page.minutes()).isEmpty();
        var single = store.minutes(RUN, "map", START, END, null, 1, BUDGET);
        assertThat(single.hasMore()).isTrue();
        assertThat(single.entries()).extracting(Minute::collector).containsExactly("c0000");
    }

    @Test void graphOnlyReadDistinguishesUnobservedAttemptsAndUnknownCollectors() {
        var old = new Graph(RUN, "old", START, GRAPH.nodes(), GRAPH.edges());
        store.append(old, END, List.of(), BUDGET);
        assertThat(store.select(START, END, null, List.of(), 1, BUDGET).truncated()).isTrue();
        queries.clear();
        var unknown = store.select(START, END, RUN, List.of("missing"), 1, BUDGET);
        assertThat(unknown.selected().graph()).isEqualTo(old);
        assertThat(unknown.minutes()).isEmpty();
        var absent = store.select(START, END, new Execution(7, 9), List.of(), 1, BUDGET);
        assertThat(absent.selected()).isNull();
        assertThat(absent.truncated()).isFalse();
        assertThat(queries).hasSize(2);
    }

    @Test void rejectsCrossScopeOrNoncanonicalPersistedFacts() {
        store.append(GRAPH, END, List.of(FACT), BUDGET);
        var graph = graphs.getFirst();
        graph.put("formatVersion", 2);
        assertUnreadable(() -> store.graphs(START, END, 1, BUDGET));
        graph.put("formatVersion", 1);
        var expected = graph.get("fact", Document.class).getList("expectedCollectors", Document.class);
        graph.get("fact", Document.class).put("expectedCollectors", List.of(expected.getFirst(), expected.getFirst()));
        assertUnreadable(() -> store.graphs(START, END, 1, BUDGET));
        var row = minutes.getFirst();
        row.get("fact", Document.class).append("unknown", 1);
        assertUnreadable(() -> store.minutes(RUN, "map", START, END, null, 1, BUDGET));
        row.get("fact", Document.class).remove("unknown");
        row.get("_id", Document.class).put("scope", new Document());
        assertUnreadable(() -> store.minutes(RUN, "map", START, END, null, 1, BUDGET));
        row.put("fact", "malformed");
        assertUnreadable(() -> store.minutes(RUN, "map", START, END, null, 1, BUDGET));
    }

    private static void assertUnreadable(Runnable read) {
        assertThatThrownBy(read::run).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
    }

    @Test void rejectsInvalidWritesAndUnboundedReadsBeforeAnyTransaction() {
        var wrong = new Graph(new Execution(7, 9), "other", START, GRAPH.nodes(), GRAPH.edges());
        var batch = List.of(FACT);
        var tooMany = java.util.Collections.nCopies(MongoCacheNodeMetricsStore.MAX_APPEND + 1, FACT);
        var cutoff = START.minusSeconds(1);
        var tooEarly = END.minusSeconds(1);
        var expired = END.minus(RETENTION).minusSeconds(1);
        var after = new MongoCacheNodeMetricsStore.MinuteKey(END, "c");
        assertThatThrownBy(() -> store.append(wrong, END, batch, BUDGET)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.append(GRAPH, cutoff, batch, BUDGET)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.append(GRAPH, tooEarly, batch, BUDGET)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.append(GRAPH, END, tooMany, BUDGET)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.graphs(expired, END, 1, BUDGET)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.graphs(START, START, 1, BUDGET)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.graphs(START, END, 0, BUDGET)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.graphs(START, END, 65, BUDGET)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.minutes(RUN, "map", START, END, after, 1, BUDGET))
                .isInstanceOf(IllegalArgumentException.class);
        verify(access, never()).nodeMetricsTransaction(any(), anyBoolean(), any());
    }
}
