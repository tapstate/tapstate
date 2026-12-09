package io.tapstate.core.lifecycle;

import java.io.Serializable;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/** Immutable facts attributed to one concrete execution and its original logical graph. */
public final class PipelineNodeMetrics {
    public static final Duration WINDOW = Duration.ofMinutes(1);
    public static final Duration RETENTION = Duration.ofDays(15);
    private static final int MAX_TEXT_LENGTH = 256;

    private PipelineNodeMetrics() {}

    public record Execution(long jobId, long executionId) {
        public Execution {
            if (jobId == 0 || executionId == 0) throw new IllegalArgumentException("missing execution identity");
        }
    }

    public enum NodeKind { SOURCE, TRANSFORM, JOIN, NEST, MERGE, SINK }

    public record Node(String id, NodeKind kind) implements Serializable {
        public Node {
            requireText(id, "node");
            Objects.requireNonNull(kind, "kind");
        }
    }

    public record Edge(String from, String to) implements Serializable {
        public Edge {
            requireText(from, "upstream node");
            requireText(to, "downstream node");
            if (from.equals(to)) throw new IllegalArgumentException("an edge must connect different nodes");
        }
    }

    /** A definition pinned when compiling the graph, before Jet allocates an attempt. */
    public record Definition(String revision, List<Node> nodes, List<Edge> edges, int plannedMembers,
            Map<String, String> sourceNodes, Map<String, Integer> expectedCollectors) implements Serializable {
        public Definition(String revision, List<Node> nodes, List<Edge> edges, int plannedMembers,
                Map<String, String> sourceNodes) {
            this(revision, nodes, edges, plannedMembers, sourceNodes, Map.of());
        }

        public Definition {
            requireText(revision, "definition");
            nodes = List.copyOf(nodes);
            edges = List.copyOf(edges);
            sourceNodes = Map.copyOf(sourceNodes == null ? Map.of() : sourceNodes);
            expectedCollectors = Map.copyOf(expectedCollectors == null ? Map.of() : expectedCollectors);
            if (plannedMembers < 1) throw new IllegalArgumentException("an execution graph needs a member");
        }

        public Graph forExecution(Execution execution, Instant startedAt) {
            return new Graph(execution, revision, startedAt, nodes, edges, expectedCollectors);
        }
    }

    public record Graph(Execution execution, String definition, Instant startedAt, List<Node> nodes, List<Edge> edges,
            Map<String, Integer> expectedCollectors) {
        public Graph(Execution execution, String definition, Instant startedAt, List<Node> nodes, List<Edge> edges) {
            this(execution, definition, startedAt, nodes, edges, Map.of());
        }

        public Graph {
            Objects.requireNonNull(execution, "execution");
            requireText(definition, "definition");
            Objects.requireNonNull(startedAt, "startedAt");
            nodes = List.copyOf(nodes);
            edges = List.copyOf(edges);
            Set<String> ids = nodes.stream().map(Node::id).collect(Collectors.toSet());
            expectedCollectors = Map.copyOf(expectedCollectors);
            if (!ids.containsAll(expectedCollectors.keySet()) || expectedCollectors.values().stream().anyMatch(count -> count < 1)) {
                throw new IllegalArgumentException("invalid execution graph collector counts");
            }
            if (ids.isEmpty() || ids.size() != nodes.size() || new HashSet<>(edges).size() != edges.size()
                    || edges.stream().anyMatch(edge -> !ids.contains(edge.from()) || !ids.contains(edge.to()))) {
                throw new IllegalArgumentException("invalid logical execution graph");
            }
        }
    }

    public enum Metric { PROCESSING, QUEUE, BACKPRESSURE, ACKNOWLEDGEMENT, SUBMISSION }

    public enum Unit { EVENT, BATCH, SHARED_WORK, OUTPUT }

    public enum Outcome { SUCCESS, FAILURE, RETRY, NOT_APPLICABLE }

    /** Bins represent nonnegative counts for one immutable set of bounds, including the overflow bin. */
    public record Distribution(int version, List<Long> bins) {
        public Distribution {
            bins = List.copyOf(bins);
            if (version < 1 || bins.size() < 2 || bins.size() > 64 || bins.stream().anyMatch(value -> value < 0)) {
                throw new IllegalArgumentException("invalid timing distribution");
            }
        }
    }

    public record Timing(Metric metric, Unit unit, Outcome outcome, long count, long sumNanos,
            Distribution distribution) {
        public Timing {
            Objects.requireNonNull(metric, "metric");
            Objects.requireNonNull(unit, "unit");
            Objects.requireNonNull(outcome, "outcome");
            if (count < 0 || sumNanos < 0 || count == 0 && sumNanos != 0) {
                throw new IllegalArgumentException("invalid timing totals");
            }
            if (distribution != null) {
                long remaining = count;
                for (long bin : distribution.bins()) {
                    if (bin > remaining) throw new IllegalArgumentException("distribution exceeds sample count");
                    remaining -= bin;
                }
                if (remaining != 0) throw new IllegalArgumentException("distribution does not cover its sample count");
            }
        }
    }

    private record Series(Metric metric, Unit unit, Outcome outcome) {}

    /** An absent quantity was not measured. A present zero is an observation. */
    public record Counts(Long attemptedInputs, Long successfulInputs, Long outputRecords, Long confirmedRecords,
            Long confirmedBatches) {
        public Counts {
            requireCount(attemptedInputs);
            requireCount(successfulInputs);
            requireCount(outputRecords);
            requireCount(confirmedRecords);
            requireCount(confirmedBatches);
            if (attemptedInputs != null && successfulInputs != null && successfulInputs > attemptedInputs) {
                throw new IllegalArgumentException("successful inputs exceed attempts");
            }
        }

        private static void requireCount(Long value) {
            if (value != null && value < 0) throw new IllegalArgumentException("counts must be nonnegative");
        }
    }

    public record Minute(Execution execution, String node, String collector, Instant start,
            Instant coveredFrom, Instant coveredTo, Counts counts, List<Timing> timings) {
        public Minute {
            Objects.requireNonNull(execution, "execution");
            requireText(node, "node");
            requireText(collector, "collector");
            Objects.requireNonNull(start, "start");
            Objects.requireNonNull(coveredFrom, "coveredFrom");
            Objects.requireNonNull(coveredTo, "coveredTo");
            if (start.getNano() != 0 || Math.floorMod(start.getEpochSecond(), WINDOW.toSeconds()) != 0
                    || coveredFrom.isBefore(start) || !coveredFrom.isBefore(coveredTo)
                    || coveredTo.isAfter(start.plus(WINDOW))) {
                throw new IllegalArgumentException("invalid minute coverage");
            }
            Objects.requireNonNull(counts, "counts");
            timings = List.copyOf(timings);
            var series = new HashSet<Series>();
            for (var timing : timings) {
                if (!series.add(new Series(timing.metric(), timing.unit(), timing.outcome()))) {
                    throw new IllegalArgumentException("duplicate timing series");
                }
            }
        }
    }

    private static void requireText(String value, String field) {
        if (value == null || value.isBlank() || value.length() > MAX_TEXT_LENGTH) {
            throw new IllegalArgumentException("invalid " + field);
        }
    }
}
