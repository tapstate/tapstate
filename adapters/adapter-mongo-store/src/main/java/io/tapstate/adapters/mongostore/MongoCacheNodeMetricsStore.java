package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.model.BulkWriteOptions;
import com.mongodb.client.model.UpdateOneModel;
import com.mongodb.client.model.UpdateOptions;
import io.tapstate.core.lifecycle.PipelineNodeMetrics;
import io.tapstate.core.lifecycle.PipelineNodeMetrics.Counts;
import io.tapstate.core.lifecycle.PipelineNodeMetrics.Distribution;
import io.tapstate.core.lifecycle.PipelineNodeMetrics.Edge;
import io.tapstate.core.lifecycle.PipelineNodeMetrics.Execution;
import io.tapstate.core.lifecycle.PipelineNodeMetrics.Graph;
import io.tapstate.core.lifecycle.PipelineNodeMetrics.Minute;
import io.tapstate.core.lifecycle.PipelineNodeMetrics.Node;
import io.tapstate.core.lifecycle.PipelineNodeMetrics.Timing;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.bson.Document;

/** Optional, claim-fenced history of sealed node minutes and the graphs they were measured against. */
public final class MongoCacheNodeMetricsStore {
    public static final int MAX_APPEND = 32;
    public static final int MAX_MINUTE_PAGE = 1024;
    public static final int MAX_GRAPH_PAGE = 64;
    private static final int FORMAT = 1;
    private static final String ID = "_id";
    private static final String ID_SCOPE = "_id.scope";
    private static final String ID_EXECUTION = "_id.execution";
    private static final String ID_NODE = "_id.node";
    private static final String ID_MINUTE = "_id.minute";
    private static final String ID_COLLECTOR = "_id.collector";
    private static final String STARTED = "startedAt";
    private static final String OBSERVED = "observedThrough";
    private static final String EXPIRES = "expiresAt";
    private static final String FACT = "fact";
    private static final String VERSION = "formatVersion";
    private final MongoCachePipelineAccess access;

    MongoCacheNodeMetricsStore(MongoCachePipelineAccess access) {
        this.access = Objects.requireNonNull(access, "access");
    }

    public record GraphEntry(Graph graph, Instant observedThrough) {}
    public record MinuteKey(Instant start, String collector) {}
    public record Page<T>(List<T> entries, boolean hasMore) {
        public Page { entries = List.copyOf(entries); }
    }

    public void append(Graph graph, Instant observedThrough, List<Minute> source, Duration allowance) {
        Objects.requireNonNull(graph, "graph");
        Objects.requireNonNull(observedThrough, "observedThrough");
        var minutes = List.copyOf(source);
        Set<String> nodes = graph.nodes().stream().map(Node::id).collect(Collectors.toSet());
        if (observedThrough.isBefore(graph.startedAt()) || minutes.size() > MAX_APPEND
                || minutes.stream().anyMatch(minute -> !graph.execution().equals(minute.execution())
                        || !nodes.contains(minute.node()) || minute.coveredFrom().isBefore(graph.startedAt())
                        || observedThrough.isBefore(minute.coveredTo()))) {
            throw new IllegalArgumentException("node minutes must have the original graph and verified coverage");
        }
        var graphId = executionKey(graph.execution());
        var graphFact = encode(graph);
        var graphFilter = body(graphId, graphFact).append(STARTED, Date.from(graph.startedAt()));
        var extendedExpiry = Date.from(observedThrough.plus(PipelineNodeMetrics.RETENTION));
        var graphUpdate = new Document("$setOnInsert", graphFilter)
                .append("$max", new Document(OBSERVED, Date.from(observedThrough)).append(EXPIRES, extendedExpiry));
        var writes = new ArrayList<UpdateOneModel<Document>>(minutes.size());
        for (Minute minute : minutes) {
            var key = executionKey(minute.execution()).append("node", minute.node()).append("minute", Date.from(minute.start()))
                    .append("collector", minute.collector());
            var fact = body(key, encode(minute)).append(EXPIRES, Date.from(minute.start().plus(PipelineNodeMetrics.RETENTION)));
            writes.add(new UpdateOneModel<>(fact, new Document("$setOnInsert", fact), new UpdateOptions().upsert(true)));
        }

        // Session commands inherit the transaction timeout. Only out-of-session metadata probes
        // apply an individual timeout from the remaining allowance.
        var budget = new MongoReadBudget(allowance).withoutCallbackRetries();
        Function<ClientSession, Void> append = session -> {
            var graphs = SystemCollections.CACHE_PIPELINE_EXECUTION_GRAPHS.on(access.database);
            graphs.updateOne(session, graphFilter, graphUpdate, new UpdateOptions().upsert(true));
            if (!writes.isEmpty()) {
                var rows = SystemCollections.CACHE_PIPELINE_NODE_MINUTES.on(access.database);
                rows.bulkWrite(session, writes, new BulkWriteOptions().ordered(true));
            }
            return null;
        };
        try {
            access.nodeMetricsTransaction(budget, true, append);
        } catch (MongoReadBudget.MaintenanceConflict conflict) {
            // Retry one known-aborted transaction under the same deadline and fresh owner proof.
            access.nodeMetricsTransaction(budget, true, append);
        }
    }

    public Page<GraphEntry> graphs(Instant from, Instant to, int limit, Duration allowance) {
        requireRange(from, to, limit, MAX_GRAPH_PAGE);
        var filter = new Document(ID_SCOPE, scope()).append(STARTED, new Document("$lt", Date.from(to)))
                .append(OBSERVED, new Document("$gte", Date.from(from)));
        var budget = new MongoReadBudget(allowance);
        return access.nodeMetricsTransaction(budget, false, session -> {
            var rows = SystemCollections.CACHE_PIPELINE_EXECUTION_GRAPHS.on(access.database);
            var found = rows.find(session, filter).sort(new Document(STARTED, -1).append(ID, -1))
                    .limit(limit + 1)
                    .map(this::decodeGraph).into(new ArrayList<>());
            return page(found, limit);
        });
    }

    public Page<Minute> minutes(Execution execution, String node, Instant from, Instant to, MinuteKey after,
            int limit, Duration allowance) {
        requireRange(from, to, limit, MAX_MINUTE_PAGE);
        if (node == null || node.isBlank() || after != null
                && (after.start() == null || !after.start().isBefore(to) || after.collector() == null)) {
            throw new IllegalArgumentException("invalid node metrics selection");
        }
        var filter = new Document(ID_SCOPE, scope()).append(ID_EXECUTION, execution(execution))
                .append(ID_NODE, node).append(ID_MINUTE, new Document("$gte", Date.from(from)).append("$lt", Date.from(to)));
        if (after != null) {
            var at = Date.from(after.start());
            filter.append("$or", List.of(new Document(ID_MINUTE, new Document("$gt", at)),
                    new Document(ID_MINUTE, at).append(ID_COLLECTOR, new Document("$gt", after.collector()))));
        }
        var sort = new Document(ID_MINUTE, 1).append(ID_COLLECTOR, 1);
        var budget = new MongoReadBudget(allowance);
        return access.nodeMetricsTransaction(budget, false, session -> {
            var rows = SystemCollections.CACHE_PIPELINE_NODE_MINUTES.on(access.database);
            var found = rows.find(session, filter).sort(sort).limit(limit + 1)
                    .map(this::decodeMinute).into(new ArrayList<>());
            return page(found, limit);
        });
    }

    public record Selection(List<GraphEntry> executions, GraphEntry selected, List<Minute> minutes, boolean truncated) {
        public Selection {
            executions = List.copyOf(executions);
            minutes = List.copyOf(minutes);
        }
    }

    /** One authorized CACHE transaction, independent of the number of selected nodes. */
    public Selection select(Instant from, Instant to, Execution execution, List<String> requestedNodes, int nodeLimit,
            Duration allowance) {
        requireRange(from, to, MAX_MINUTE_PAGE, MAX_MINUTE_PAGE);
        if (nodeLimit < 1 || nodeLimit > MAX_GRAPH_PAGE || requestedNodes.size() > nodeLimit) {
            throw new IllegalArgumentException("node history selected too many nodes");
        }
        var historyFilter = new Document(ID_SCOPE, scope()).append(STARTED, new Document("$lt", Date.from(to)))
                .append(OBSERVED, new Document("$gte", Date.from(from)));
        var budget = new MongoReadBudget(allowance);
        return access.nodeMetricsTransaction(budget, false, session -> {
            var graphs = SystemCollections.CACHE_PIPELINE_EXECUTION_GRAPHS.on(access.database);
            var candidates = page(graphs.find(session, historyFilter)
                    .sort(new Document(STARTED, -1).append(ID, -1)).limit(MAX_GRAPH_PAGE + 1)
                    .map(this::decodeGraph).into(new ArrayList<>()), MAX_GRAPH_PAGE);
            GraphEntry selected = candidates.entries().stream()
                    .filter(entry -> execution == null || execution.equals(entry.graph().execution())).findFirst().orElse(null);
            if (selected == null && execution != null && candidates.hasMore()) {
                selected = graphs.find(session, new Document(historyFilter).append(ID, executionKey(execution)))
                        .map(this::decodeGraph).first();
            }
            if (selected == null) return new Selection(candidates.entries(), null, List.of(), candidates.hasMore());
            var graph = selected.graph();
            List<String> graphNodes = graph.nodes().stream().map(Node::id).toList();
            List<String> nodes = requestedNodes.isEmpty()
                    ? graphNodes.stream().limit(nodeLimit).toList()
                    : requestedNodes.stream().filter(graphNodes::contains).distinct().toList();
            if (nodes.isEmpty()) return new Selection(candidates.entries(), selected, List.of(), candidates.hasMore());
            // Read minute positions that overlap the requested interval, including its first partial minute.
            Instant firstMinute = from.truncatedTo(java.time.temporal.ChronoUnit.MINUTES);
            var filter = new Document(ID_SCOPE, scope()).append(ID_EXECUTION, execution(graph.execution()))
                    .append(ID_NODE, new Document("$in", nodes))
                    .append(ID_MINUTE, new Document("$gte", Date.from(firstMinute)).append("$lt", Date.from(to)));
            var rows = SystemCollections.CACHE_PIPELINE_NODE_MINUTES.on(access.database);
            var facts = rows.find(session, filter).sort(new Document(ID_NODE, 1).append(ID_MINUTE, 1).append(ID_COLLECTOR, 1))
                    .limit(MAX_MINUTE_PAGE + 1).map(this::decodeMinute).into(new ArrayList<>());
            boolean omittedFacts = facts.size() > MAX_MINUTE_PAGE;
            if (omittedFacts) {
                // A page boundary may bisect one node minute. Do not project its incomplete collector totals.
                var omitted = facts.removeLast();
                while (!facts.isEmpty() && omitted.node().equals(facts.getLast().node())
                        && omitted.start().equals(facts.getLast().start())) {
                    facts.removeLast();
                }
            }
            boolean omittedNodes = requestedNodes.isEmpty() && graphNodes.size() > nodes.size();
            return new Selection(candidates.entries(), selected, List.copyOf(facts),
                    candidates.hasMore() || omittedFacts || omittedNodes);
        });
    }

    private Document executionKey(Execution execution) {
        return new Document("scope", scope()).append("execution", execution(execution));
    }

    private Document scope() {
        return MongoPipelinePreparationFacts.scope(access.scope);
    }

    private static Document execution(Execution execution) {
        return new Document("job", execution.jobId()).append("attempt", execution.executionId());
    }

    private static Document body(Document id, Document fact) {
        return new Document(ID, id).append(VERSION, FORMAT).append(FACT, fact);
    }

    private static Document encode(Graph graph) {
        var fact = new Document("definition", graph.definition())
                .append("nodes", graph.nodes().stream().map(node -> new Document("id", node.id())
                        .append("kind", node.kind().name())).toList())
                .append("edges", graph.edges().stream().map(edge -> new Document("from", edge.from())
                        .append("to", edge.to())).toList());
        if (!graph.expectedCollectors().isEmpty()) {
            var collectors = graph.expectedCollectors().entrySet().stream().sorted(java.util.Map.Entry.comparingByKey())
                    .map(entry -> new Document("node", entry.getKey()).append("count", entry.getValue())).toList();
            fact.append("expectedCollectors", collectors);
        }
        return fact;
    }

    private static Document encode(Minute minute) {
        var counts = minute.counts();
        var quantities = new Document("attemptedInputs", counts.attemptedInputs())
                .append("successfulInputs", counts.successfulInputs()).append("outputRecords", counts.outputRecords())
                .append("confirmedRecords", counts.confirmedRecords()).append("confirmedBatches", counts.confirmedBatches());
        return new Document("coveredFrom", Date.from(minute.coveredFrom())).append("coveredTo", Date.from(minute.coveredTo()))
                .append("counts", quantities).append("timings", minute.timings().stream().map(MongoCacheNodeMetricsStore::encode).toList());
    }

    private static Document encode(Timing timing) {
        var value = new Document("metric", timing.metric().name()).append("unit", timing.unit().name())
                .append("outcome", timing.outcome().name()).append("count", timing.count()).append("sumNanos", timing.sumNanos());
        if (timing.distribution() != null) {
            value.append("distribution", new Document("version", timing.distribution().version())
                    .append("bins", timing.distribution().bins()));
        }
        return value;
    }

    private Execution readExecution(Document row) {
        var key = row.get(ID, Document.class);
        if (!Integer.valueOf(FORMAT).equals(row.get(VERSION)) || !scope().equals(key.get("scope"))) {
            throw access.unreadable("node-metrics-scope");
        }
        var execution = key.get("execution", Document.class);
        return new Execution(execution.getLong("job"), execution.getLong("attempt"));
    }

    private GraphEntry decodeGraph(Document row) {
        try {
            var fact = row.get(FACT, Document.class);
            var nodes = fact.getList("nodes", Document.class).stream()
                    .map(node -> new Node(node.getString("id"), PipelineNodeMetrics.NodeKind.valueOf(node.getString("kind")))).toList();
            var edges = fact.getList("edges", Document.class).stream()
                    .map(edge -> new Edge(edge.getString("from"), edge.getString("to"))).toList();
            var expected = fact.getList("expectedCollectors", Document.class, List.of()).stream()
                    .collect(Collectors.toMap(collector -> collector.getString("node"), collector -> collector.getInteger("count"),
                            (first, second) -> { throw new IllegalArgumentException("duplicate graph collector count"); }));
            var graph = new Graph(readExecution(row), fact.getString("definition"), row.getDate(STARTED).toInstant(), nodes, edges, expected);
            var observed = row.getDate(OBSERVED).toInstant();
            if (!fact.equals(encode(graph)) || observed.isBefore(graph.startedAt())) throw access.unreadable("node-metrics-graph");
            return new GraphEntry(graph, observed);
        } catch (IllegalArgumentException | NullPointerException | ClassCastException invalid) {
            throw access.unreadable("node-metrics-graph");
        }
    }

    private Minute decodeMinute(Document row) {
        try {
            var key = row.get(ID, Document.class);
            var fact = row.get(FACT, Document.class);
            var quantities = fact.get("counts", Document.class);
            var counts = new Counts(quantities.getLong("attemptedInputs"), quantities.getLong("successfulInputs"),
                    quantities.getLong("outputRecords"), quantities.getLong("confirmedRecords"), quantities.getLong("confirmedBatches"));
            var timings = fact.getList("timings", Document.class).stream().map(MongoCacheNodeMetricsStore::decodeTiming).toList();
            var minute = new Minute(readExecution(row), key.getString("node"), key.getString("collector"),
                    key.getDate("minute").toInstant(), fact.getDate("coveredFrom").toInstant(), fact.getDate("coveredTo").toInstant(),
                    counts, timings);
            if (!fact.equals(encode(minute))) throw access.unreadable("node-metrics-minute");
            return minute;
        } catch (IllegalArgumentException | NullPointerException | ClassCastException invalid) {
            throw access.unreadable("node-metrics-minute");
        }
    }

    private static Timing decodeTiming(Document value) {
        var distribution = value.get("distribution", Document.class);
        return new Timing(PipelineNodeMetrics.Metric.valueOf(value.getString("metric")),
                PipelineNodeMetrics.Unit.valueOf(value.getString("unit")), PipelineNodeMetrics.Outcome.valueOf(value.getString("outcome")),
                value.getLong("count"), value.getLong("sumNanos"), distribution == null ? null
                        : new Distribution(distribution.getInteger("version"), distribution.getList("bins", Long.class)));
    }

    private static void requireRange(Instant from, Instant to, int limit, int maximum) {
        Objects.requireNonNull(from, "from");
        Objects.requireNonNull(to, "to");
        if (!from.isBefore(to) || Duration.between(from, to).compareTo(PipelineNodeMetrics.RETENTION) > 0
                || limit < 1 || limit > maximum) {
            throw new IllegalArgumentException("node history requires a nonempty bounded range and page");
        }
    }

    private static <T> Page<T> page(List<T> rows, int limit) {
        return new Page<>(rows.size() > limit ? rows.subList(0, limit) : rows, rows.size() > limit);
    }
}
