package io.tapstate.control.core;

import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.DraftModelStore;
import io.tapstate.spi.store.DraftModelStore.Output;
import io.tapstate.spi.store.DraftModelStore.Phase;
import io.tapstate.spi.store.DraftModelStore.Progress;
import io.tapstate.spi.store.DraftModelStore.Refresh;
import io.tapstate.spi.store.DraftModelStore.Snapshot;
import io.tapstate.spi.store.PipelineDraft;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/** Materializes saved outputs; a valid immutable model can be shared even after an edit is undone. */
public final class DraftModelRefresh {
    public enum ModelRule {
        ORDERED_KEYS(3), JAVASCRIPT(4);

        private final int version;
        ModelRule(int version) { this.version = version; }
    }
    private final Duration lease;
    private final DraftModelStore store;
    private final Function<PipelineDraft, List<PlannedOutput>> planner;
    private final Clock clock;

    public DraftModelRefresh(DraftModelStore store, Function<PipelineDraft, List<PlannedOutput>> planner, Clock clock) {
        this(store, planner, clock, DraftModelComputation.LEASE);
    }

    public DraftModelRefresh(DraftModelStore store, Function<PipelineDraft, List<PlannedOutput>> planner, Clock clock, Duration lease) {
        if (lease.toMillis() < 3) throw new IllegalArgumentException("lease too short for renewal");
        this.lease = lease;
        this.store = Objects.requireNonNull(store);
        this.planner = Objects.requireNonNull(planner);
        this.clock = Objects.requireNonNull(clock);
    }

    public interface StageCheckpoint {
        Map<String, Consumer<DraftModelStore.SavedStage>> upstream(Set<String> available);
        String encode();
    }

    /** The fingerprint covers the model's logical dependencies and physical key evidence for this one stream. */
    public record PlannedOutput(Output output, String inputFingerprint, String diagnostic, Supplier<String> deriveJson,
            List<String> members, ModelRule rule, StageCheckpoint checkpoint) {
        public PlannedOutput(Output output, String inputFingerprint, String diagnostic, Supplier<String> deriveJson,
                List<String> members, ModelRule rule) {
            this(output, inputFingerprint, diagnostic, deriveJson, members, rule, null);
        }

        public PlannedOutput(Output output, String inputFingerprint, String diagnostic, Supplier<String> deriveJson) {
            this(output, inputFingerprint, diagnostic, deriveJson, List.of(), ModelRule.ORDERED_KEYS);
        }

        public PlannedOutput(Output output, String inputFingerprint, String diagnostic, Supplier<String> deriveJson,
                List<String> members) {
            this(output, inputFingerprint, diagnostic, deriveJson, members, ModelRule.ORDERED_KEYS);
        }

        public PlannedOutput {
            Objects.requireNonNull(output);
            Objects.requireNonNull(rule);
            Objects.requireNonNull(inputFingerprint);
            members = List.copyOf(members);
            if (members.isEmpty() ? (diagnostic == null) == (deriveJson == null) : diagnostic != null || deriveJson != null) {
                throw new IllegalArgumentException("expected a stream derivation, table summary or diagnostic");
            }
        }

        public Snapshot snapshot(String modelId, String json) {
            return new Snapshot(modelId, output.node(), output.stream(), output.table(), inputFingerprint, rule.version, json);
        }

        public String modelId() {
            return CanonicalHash.ofText(JsonWriter.write(Arrays.asList(rule.version, output.node(), output.table(),
                    output.stream(), inputFingerprint)));
        }
    }

    /** A non-null deadline asks the dispatcher to revisit a superseded job or an active lease. */
    public Instant refresh(PipelineDraft draft) {
        String pipeline = draft.pipelineId();
        Refresh previous = store.current(pipeline).orElse(null);
        if (previous != null && (previous.revision() > draft.revision()
                || previous.retired() && previous.revision() == draft.revision())) return null;
        var outputs = planner.apply(draft);
        var byId = new LinkedHashMap<String, PlannedOutput>();
        var outputSlots = new java.util.HashSet<Output>();
        for (var plan : outputs) {
            if (!outputSlots.add(plan.output())) throw new IllegalArgumentException("duplicate draft model output");
            byId.put(plan.modelId(), plan);
        }
        var fingerprints = new ArrayList<>(byId.keySet());
        fingerprints.sort(String::compareTo);
        String fingerprint = CanonicalHash.ofText(JsonWriter.write(fingerprints));
        var generation = previous;
        if (previous == null || previous.revision() != draft.revision() || !fingerprint.equals(previous.planFingerprint())) {
            generation = new Refresh(draft.revision(), UUID.randomUUID(), fingerprint);
            if (!store.begin(pipeline, previous, generation)) return clock.instant();
        }

        var observed = new HashMap<Output, Progress>();
        store.progress(pipeline, generation, Set.of()).forEach(row -> observed.put(row.output(), row));
        var pending = new LinkedHashMap<String, PlannedOutput>();
        Instant nextVisit = null;
        for (var entry : byId.entrySet()) {
            var plan = entry.getValue();
            var row = observed.get(plan.output());
            if (row == null) {
                row = progress(plan, plan.diagnostic() == null ? Phase.QUEUED : Phase.BLOCKED, null, plan.diagnostic(), null);
                if (!store.recordProgress(pipeline, generation, null, row)) return clock.instant();
                observed.put(plan.output(), row);
            }
            if (row.phase() == Phase.DERIVING && row.leaseUntil().isAfter(clock.instant())) {
                if (nextVisit == null || nextVisit.isAfter(row.leaseUntil())) nextVisit = row.leaseUntil();
            } else if (row.phase() == Phase.QUEUED || row.phase() == Phase.DERIVING) {
                pending.put(entry.getKey(), plan);
            }
        }
        if (!store.sealManifest(pipeline, generation)) return clock.instant();
        var existing = store.existing(pipeline, pending.keySet());
        restoreUpstream(pipeline, observed, existing, pending);
        for (var entry : pending.entrySet()) {
            var plan = entry.getValue();
            var predecessor = observed.get(plan.output()).version();
            if (!plan.members().isEmpty()) {
                var phases = plan.members().stream().map(id -> observed.get(byId.get(id).output()).phase()).toList();
                if (phases.contains(Phase.FAILED) || phases.contains(Phase.BLOCKED)) {
                    var blocked = progress(plan, Phase.BLOCKED, null, "member-model-unavailable", null);
                    if (!store.recordProgress(pipeline, generation, predecessor, blocked)) return clock.instant();
                    continue;
                }
                if (phases.stream().anyMatch(phase -> phase != Phase.READY)) continue;
            }
            if (!existing.contains(entry.getKey())) {
                var working = progress(plan, Phase.DERIVING, null, null, clock.instant().plus(lease));
                if (!store.recordProgress(pipeline, generation, predecessor, working)) return clock.instant();
                var version = new java.util.concurrent.atomic.AtomicReference<>(working.version());
                var owner = generation;
                var result = DraftModelComputation.run(store, pipeline, draft.revision(), plan,
                        () -> store.get(pipeline, Set.copyOf(plan.members())), lease, () -> {
                            var renewed = progress(plan, Phase.DERIVING, null, null, clock.instant().plus(lease));
                            if (!store.recordProgress(pipeline, owner, version.get(), renewed)) return false;
                            version.set(renewed.version());
                            return true;
                        });
                predecessor = version.get();
                if (result.phase() != Phase.READY) {
                    Instant retry = result.phase() == Phase.DERIVING ? clock.instant().plusSeconds(1) : null;
                    var state = progress(plan, result.phase(), null, result.diagnostic(), retry);
                    if (!store.recordProgress(pipeline, generation, predecessor, state)) return clock.instant();
                    observed.put(plan.output(), state);
                    if (retry != null && (nextVisit == null || retry.isBefore(nextVisit))) nextVisit = retry;
                    continue;
                }
            }
            var ready = progress(plan, Phase.READY, entry.getKey(), null, null);
            observed.put(plan.output(), ready);
            if (!store.recordProgress(pipeline, generation, predecessor, ready)) {
                return clock.instant();
            }
        }
        return nextVisit;
    }

    private void restoreUpstream(String pipeline, Map<Output, Progress> observed, Set<String> existing,
            Map<String, PlannedOutput> pending) {
        var available = new HashSet<>(existing);
        observed.values().stream().filter(row -> row.phase() == Phase.READY).forEach(row -> available.add(row.modelId()));
        if (available.isEmpty()) return;
        var readers = new LinkedHashMap<String, List<Consumer<DraftModelStore.SavedStage>>>();
        pending.forEach((id, plan) -> {
            if (!existing.contains(id) && plan.checkpoint() != null) {
                plan.checkpoint().upstream(available).forEach((source, accept) ->
                        readers.computeIfAbsent(source, ignored -> new ArrayList<>()).add(accept));
            }
        });
        if (!readers.isEmpty()) store.stages(pipeline, readers.keySet()).forEach((id, stage) ->
                readers.get(id).forEach(reader -> reader.accept(stage)));
    }

    static String failureCode(RuntimeException failure) {
        return failure instanceof io.tapstate.core.common.TapstateException coded ? coded.code().code() : "derivation-failed";
    }

    private static Progress progress(PlannedOutput plan, Phase phase, String model, String diagnostic, Instant lease) {
        return new Progress(plan.output(), plan.inputFingerprint(), UUID.randomUUID(), phase, model, diagnostic, lease);
    }
}
