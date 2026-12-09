package io.tapstate.spi.store;

import io.tapstate.core.lifecycle.CdcDeliveryTotals;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.lifecycle.MetricAttributes;
import io.tapstate.core.lifecycle.MetricFact;
import io.tapstate.core.lifecycle.MetricPoint;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Private checkpoint evidence. A bound baseline belongs to one intent and allocator fence. */
public final class ResumeMetrics {
    private ResumeMetrics() {}

    public enum Action { PAUSE, REBUILD, IN_PLACE }

    /** In-memory provenance for facts projected by an earlier ordinary resume. */
    public record PauseProjection(Baseline baseline, Window window) {}

    public record Transition(Action action, long revision, long jobId, List<MetricFact> raw,
            Map<Producer, Long> starts, PauseProjection ordinaryProjection) {
        public Transition(Action action, long revision, long jobId, List<MetricFact> raw, Map<Producer, Long> starts) {
            this(action, revision, jobId, raw, starts, null);
        }

        public Transition {
            Objects.requireNonNull(action);
            raw = List.copyOf(raw);
            starts = Map.copyOf(starts);
            if (revision < 1) throw new IllegalArgumentException("missing intent revision");
        }

        public Transition(Action action, long revision, long jobId, List<MetricFact> raw) {
            this(action, revision, jobId, raw, Map.of());
        }
    }

    public record Baseline(long pauseRevision, long epoch, WorkloadClaimFence origin, long jobId,
            List<MetricFact> facts, boolean unavailable) {
        public Baseline {
            Objects.requireNonNull(origin);
            facts = List.copyOf(facts);
            if (pauseRevision < 1 || epoch < 0) throw new IllegalArgumentException("invalid pause identity");
        }
    }

    public record Binding(Baseline baseline, long revision, WorkloadClaimFence fence) {
        public Binding {
            Objects.requireNonNull(baseline);
            Objects.requireNonNull(fence);
            if (revision < 1) throw new IllegalArgumentException("missing resume intent");
        }
    }

    public record Handoff(Binding applied, Baseline candidate) {
        public static final Handoff EMPTY = new Handoff(null, null);

        public Handoff transition(Transition command, WorkloadClaimFence claim, long epoch,
                List<MetricFact> observed, Window window) {
            if (command == null) return EMPTY;
            var prior = applied != null && applied.fence().equals(claim) ? applied : null;
            return switch (command.action()) {
                case PAUSE -> {
                    var ordinary = command.ordinaryProjection();
                    var facts = pauseFacts(command, observed, window, prior, ordinary);
                    boolean unavailable = prior != null && prior.baseline().unavailable();
                    yield new Handoff(prior, facts.isEmpty() && !unavailable ? null :
                            new Baseline(command.revision(), epoch, claim, command.jobId(), facts, unavailable));
                }
                case REBUILD -> candidate != null && candidate.origin().equals(claim)
                        && candidate.jobId() == command.jobId() && candidate.epoch() + 1 == epoch
                        && candidate.pauseRevision() + 1 == command.revision()
                        ? new Handoff(new Binding(candidate, command.revision(), claim), null) : EMPTY;
                case IN_PLACE -> new Handoff(prior == null ? null :
                        new Binding(prior.baseline(), command.revision(), claim), null);
            };
        }

        public Handoff advance(WorkloadClaimFence before, WorkloadClaimFence after, long revision) {
            if (applied == null || applied.revision() != revision || !applied.fence().equals(before)) return EMPTY;
            return new Handoff(new Binding(applied.baseline(), revision, after), null);
        }
    }

    public enum Producer {
        IN, OUT, STAGE;

        public static Producer of(MetricFact fact, MetricPoint point) {
            var direction = point.attributes().get(MetricAttributes.DIRECTION);
            if (direction != null) return "in".equals(direction) ? IN : OUT;
            return switch (fact.name()) {
                case "tapstate.pipeline.record.delivery.duration", CdcDeliveryTotals.COUNT_METRIC,
                        CdcDeliveryTotals.TOTAL_MILLIS_METRIC -> OUT;
                default -> STAGE;
            };
        }
    }

    public record Slot(long startMillis, boolean carry) {}

    public record Window(long intentRevision, long jobId, Map<Producer, Slot> slots) {
        public Window {
            if (intentRevision < 1) throw new IllegalArgumentException("missing resume intent");
            slots = Map.copyOf(slots);
        }
    }

    /** A checked read of the observation at the checkpoint's complete original key. */
    public record Prior(boolean exists, Instant observedAt, Window window, Set<Producer> cumulative) {
        public static final Prior ABSENT = new Prior(false, null, null, Set.of());
        public Prior { cumulative = Set.copyOf(cumulative); }
    }

    public record ObservationKey(PipelineIntentScope scope, long epoch, WorkloadClaimFence fence) {
        public ObservationKey { Objects.requireNonNull(scope); Objects.requireNonNull(fence); }
    }

    public record Publication(ObservationKey key, Prior expected, Window window) {
        public Publication {
            Objects.requireNonNull(key);
            Objects.requireNonNull(expected);
            if (window == null && expected.exists())
                throw new IllegalArgumentException("a provisional observation requires a proved empty key");
        }
    }

    public record Checkpoint(CheckpointDoc state, Binding applied, long unavailableRevision, Prior prior,
            Baseline pauseCandidate, PendingPipelineResume resume, StopReservation stopReservation) {
        public Checkpoint(CheckpointDoc state, Binding applied, long unavailableRevision, Prior prior,
                Baseline pauseCandidate, StopReservation stopReservation) {
            this(state, applied, unavailableRevision, prior, pauseCandidate, null, stopReservation);
        }
        public Checkpoint(CheckpointDoc state, Binding applied, long unavailableRevision, Prior prior,
                Baseline pauseCandidate) {
            this(state, applied, unavailableRevision, prior, pauseCandidate, null);
        }

        public Checkpoint(CheckpointDoc state, Binding applied, long unavailableRevision, Prior prior) {
            this(state, applied, unavailableRevision, prior, null);
        }

        public Checkpoint(CheckpointDoc state, Binding applied, long unavailableRevision) {
            this(state, applied, unavailableRevision, null);
        }
        public Checkpoint(CheckpointDoc state, Binding applied) { this(state, applied, 0); }
    }

    private static List<MetricFact> pauseFacts(Transition command, List<MetricFact> observed, Window window,
            Binding prior, PauseProjection ordinary) {
        if (ordinary != null) {
            var measured = qualified(observed, ordinary.window(), command, ordinary.baseline(),
                    ordinary.window().intentRevision());
            return retainKnown(measured, ordinary);
        }
        var baseline = prior == null ? null : prior.baseline();
        long revision = prior == null ? 0 : prior.revision();
        return qualified(observed, window, command, baseline, revision);
    }

    /** Select only the saved stable series identified by the captured native producer. */
    private static List<MetricFact> qualified(List<MetricFact> saved, Window window, Transition command,
            Baseline previous, long previousRevision) {
        var measured = index(command.raw());
        var applied = previous == null ? Map.<Series, MetricPoint>of() : index(previous.facts());
        var slots = previous != null && window != null && window.jobId() == command.jobId()
                && window.intentRevision() == previousRevision ? window.slots() : Map.<Producer, Slot>of();
        var selected = new ArrayList<MetricFact>();
        for (var fact : saved) {
            var points = fact.points().stream()
                    .filter(point -> qualifies(fact, point, measured, applied, slots, command.starts())).toList();
            if (!points.isEmpty()) selected.add(new MetricFact(fact.name(), fact.type(), fact.unit(), points));
        }
        return List.copyOf(selected);
    }

    private static boolean qualifies(MetricFact fact, MetricPoint point, Map<Series, MetricPoint> measured,
            Map<Series, MetricPoint> applied, Map<Producer, Slot> slots, Map<Producer, Long> starts) {
        if (point.startTime() == null) return false;
        var key = new Series(fact.name(), point.attributes());
        var nativePoint = measured.get(key);
        if (nativePoint != null && point.startTime().equals(nativePoint.startTime())) return true;
        // A carried fact needs native provenance in addition to its logical start.
        var baseline = applied.get(key);
        if (baseline == null || !point.startTime().equals(baseline.startTime())) return false;
        var producer = Producer.of(fact, point);
        var slot = slots.get(producer);
        var currentStart = starts.get(producer);
        return slot != null && slot.carry() && currentStart != null && slot.startMillis() == currentStart;
    }

    /** An unmeasured resumed execution cannot erase the already confirmed part of its cumulative series. */
    private static List<MetricFact> retainKnown(List<MetricFact> qualified, PauseProjection prior) {
        var measured = index(qualified);
        var result = new LinkedHashMap<String, MetricFact>();
        qualified.forEach(fact -> result.put(fact.name(), fact));
        for (var fact : prior.baseline().facts()) {
            var retained = fact.points().stream().filter(point -> {
                var slot = prior.window().slots().get(Producer.of(fact, point));
                return slot != null && slot.carry() && point.startTime() != null
                        && !measured.containsKey(new Series(fact.name(), point.attributes()));
            }).toList();
            if (retained.isEmpty()) continue;
            var sampled = result.get(fact.name());
            var points = new ArrayList<>(sampled == null ? List.<MetricPoint>of() : sampled.points());
            points.addAll(retained);
            result.put(fact.name(), new MetricFact(fact.name(), fact.type(), fact.unit(), points));
        }
        return List.copyOf(result.values());
    }

    public record Series(String name, Map<String, String> attributes) {}

    public static Map<Series, MetricPoint> index(List<MetricFact> facts) {
        var result = new HashMap<Series, MetricPoint>();
        for (var fact : facts) for (var point : fact.points())
            result.put(new Series(fact.name(), point.attributes()), point);
        return result;
    }
}
