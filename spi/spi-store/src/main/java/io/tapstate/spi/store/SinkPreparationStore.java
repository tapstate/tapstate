package io.tapstate.spi.store;

import io.tapstate.core.model.OnFullLoad;
import io.tapstate.core.model.PipelineNode;
import java.util.*;

/** Original target preparation receipts, separate from operator state and necessary connector notes. */
public interface SinkPreparationStore {
    /** Historical threshold retained for binary and source compatibility. */
    long MAX_MODEL_ROW_BYTES=1048576;
    long MAX_SCOPE_MODEL_BYTES=8388608;
    default boolean hasPreparedModels(){return false;}
    /** A reset following an explicit selection still needs a clearing snapshot before capture starts. */
    default boolean requiresFullReplacement() { return false; }
    /** Original v2 body, before any assessment of a new observation; changed authoring cannot use this shortcut. */
    default Optional<Prepared> retainedModel(Key key,OnFullLoad policy,boolean fullLoad,PipelinePreparationInputs authoring){return Optional.empty();}
    default Map<Key,Prepared> retainedModels(Collection<Key> keys,OnFullLoad policy,boolean fullLoad,PipelinePreparationInputs authoring) {
        var result = new LinkedHashMap<Key, Prepared>();
        for (var key : keys) {
            retainedModel(key, policy, fullLoad, authoring)
                    .ifPresent(model -> result.put(key, model));
        }
        return Map.copyOf(result);
    }

    /** Read-only original model resolution; a legacy candidate must exactly match its recorded hash. */
    default Prepared resolveModel(Prepared candidate,PipelinePreparationInputs authoring) {
        throw new io.tapstate.core.common.TapstateException(IoError.PIPELINE_STATE_REBUILD_REQUIRED,Map.of("pipeline",candidate.input().key().scope().pipelineId()),null);
    }
    default List<Prepared> resolveModels(List<Prepared> candidates,PipelinePreparationInputs authoring) {
        return candidates.stream().map(candidate -> resolveModel(candidate,authoring)).toList();
    }
    /** Freezes the complete roster and bodies, or atomically backfills exact-hash legacy candidates. */
    default void prepareModels(List<Prepared> originalTargets) {
        if(originalTargets.isEmpty()){prepareTargets(List.of());return;}
        throw new io.tapstate.core.common.TapstateException(IoError.PIPELINE_STATE_REBUILD_REQUIRED,Map.of("pipeline",originalTargets.getFirst().input().key().scope().pipelineId()),null);
    }
    default void prepareTargets(List<Input> originalTargets,List<Prepared> models) {
        if(models.isEmpty())prepareTargets(originalTargets);
        else if(originalTargets.size()==models.size())prepareModels(models);
        else throw new io.tapstate.core.common.TapstateException(IoError.PIPELINE_STATE_REBUILD_REQUIRED,Map.of("pipeline",originalTargets.getFirst().key().scope().pipelineId()),null);
    }
    record Prepared(Input input,byte[] canonical) {
        public Prepared { Objects.requireNonNull(input,"input");canonical=Objects.requireNonNull(canonical,"canonical").clone(); }
        @Override public byte[] canonical(){return canonical.clone();}
        @Override public boolean equals(Object other){return other instanceof Prepared p && input.equals(p.input) && Arrays.equals(canonical,p.canonical);}
        @Override public int hashCode(){return 31*input.hashCode()+Arrays.hashCode(canonical);}

        @Override
        public String toString() {
            return "Prepared[input=" + input + ", canonical=" + Arrays.toString(canonical) + "]";
        }
    }
    /** Controlled planning freezes one complete original target roster before a target may be opened. */
    void prepareTargets(List<Input> originalTargets);
    Snapshot load(Input originalTarget);
    default List<Snapshot> loadMany(List<Input> originalTargets) {
        return originalTargets.stream().map(this::load).toList();
    }
    /** Issues the target call once; an already issued unknown attempt is never another permission. */
    Attempt begin(Input originalTarget);
    Snapshot complete(Attempt originalAttempt,Result originalResult);

    /** Keep the authored default even if every table overrides it. The receipts already hold override values. */
    record MatchLayout(String node, List<String> defaults, List<String> overrides) {
        public MatchLayout {
            defaults = List.copyOf(defaults);
            overrides = List.copyOf(overrides);
            if (node.isBlank() || defaults.isEmpty() && overrides.isEmpty()
                    || defaults.stream().anyMatch(String::isBlank) || new HashSet<>(defaults).size() != defaults.size()
                    || overrides.stream().anyMatch(String::isBlank) || !overrides.equals(overrides.stream().distinct().sorted().toList())) {
                throw new IllegalArgumentException("invalid sync match layout");
            }
        }

        public static List<MatchLayout> of(io.tapstate.core.model.ServeBlock serve) {
            if (!(serve instanceof io.tapstate.core.model.ServeBlock.Inline inline) || inline.sync() == null) return List.of();
            var result = new ArrayList<MatchLayout>();
            for (var sync : inline.sync()) {
                if (!sync.hasMatchFields()) continue;
                result.add(new MatchLayout(io.tapstate.core.model.PipelineConnectorNodes.syncNodeId(sync),
                        sync.matchFields() == null ? List.of() : sync.matchFields(),
                        sync.matchFieldsByTable() == null ? List.of() : sync.matchFieldsByTable().keySet().stream().sorted().toList()));
            }
            return List.copyOf(result);
        }
    }

    default void prepareTargets(List<Input> targets, List<Prepared> models, List<MatchLayout> layout) {
        if (!layout.isEmpty()) throw new io.tapstate.core.common.TapstateException(IoError.PIPELINE_STATE_REBUILD_REQUIRED,
                Map.of("pipeline", targets.getFirst().key().scope().pipelineId()), null);
        prepareTargets(targets, models);
    }

    /** A model body is optional for legacy receipts. Losing one invalidates the stopped comparison. */
    record StoppedBatch(PipelinePreparationInputs authoring, List<Snapshot> receipts, Set<Key> modeled,
            List<MatchLayout> layout) {
        public StoppedBatch {
            receipts = List.copyOf(receipts);
            modeled = Set.copyOf(modeled);
            layout = List.copyOf(layout);
            Objects.requireNonNull(authoring);
        }
    }

    /** Store-issued proof for replacing a verified Nest image in the successor transaction. */
    interface NestReplacement {}

    /** Inputs to a selection-only switch, rechecked against the original receipts at the capture boundary. */
    record MatchFieldChange(StoppedBatch baseline, PipelinePreparationInputs candidate, List<Input> targets,
            List<MatchLayout> layout, NestReplacement nest) {
        public MatchFieldChange(StoppedBatch baseline, PipelinePreparationInputs candidate, List<Input> targets,
                List<MatchLayout> layout) {
            this(baseline, candidate, targets, layout, null);
        }

        public MatchFieldChange withNest(NestReplacement replacement) {
            return new MatchFieldChange(baseline, candidate, targets, layout, Objects.requireNonNull(replacement));
        }

        public PipelinePreparationInputs original() { return baseline.authoring(); }

        public MatchFieldChange {
            targets = List.copyOf(targets);
            layout = List.copyOf(layout);
            var original = baseline.authoring();
            if (baseline.receipts().isEmpty() || targets.size() != baseline.receipts().size()
                    || original.pipelineHash().equals(candidate.pipelineHash())
                    || !original.sourceHashes().equals(candidate.sourceHashes())
                    || !original.selectedTables().equals(candidate.selectedTables())
                    || !original.directChannels().equals(candidate.directChannels())) {
                throw new IllegalArgumentException("a match-field switch must preserve the complete source preparation");
            }
        }
    }

    record Key(PipelineIntentScope scope,PipelineNode.Purpose purpose,String nodeId,String target) {
        public Key {
            Objects.requireNonNull(scope,"scope"); Objects.requireNonNull(purpose,"purpose");
            if (purpose == PipelineNode.Purpose.CAPTURE || nodeId == null || nodeId.isBlank() || target == null || target.isBlank())
                throw new IllegalArgumentException("target preparation requires one original view or sync node and table");
        }
    }
    /** An empty selection is the original inferred-key contract. The physical model hash stays independent. */
    record Input(Key key, String modelHash, OnFullLoad policy, boolean fullLoad, List<String> matchFields,
            String matchOriginHash) {
        public Input(Key key, String modelHash, OnFullLoad policy, boolean fullLoad) {
            this(key, modelHash, policy, fullLoad, List.of(), null);
        }

        public Input {
            matchFields = List.copyOf(matchFields);
            // Old development receipts can be inspected, but cannot authorize an explicit selection.
            if (matchOriginHash != null && (matchFields.isEmpty() || !matchOriginHash.matches("[0-9a-f]{64}"))) {
                throw new IllegalArgumentException("invalid match origin digest");
            }
            if (!matchFields.isEmpty() && (key.purpose() != PipelineNode.Purpose.SYNC
                    || matchFields.stream().anyMatch(String::isBlank)
                    || new HashSet<>(matchFields).size() != matchFields.size())) {
                throw new IllegalArgumentException("invalid ordered sync match fields");
            }
            Objects.requireNonNull(key,"key"); Objects.requireNonNull(policy,"policy");
            if (modelHash == null || !modelHash.matches("[0-9a-f]{64}")) throw new IllegalArgumentException("target preparation requires a complete model hash");
        }
    }
    enum Phase { PREPARING, READY }
    record Result(boolean created) {}
    record Snapshot(Input input,String operationId,long revision,Phase phase,WorkloadClaimFence originalClaim,Result result) {
        public Snapshot {
            Objects.requireNonNull(input,"input"); Objects.requireNonNull(operationId,"operationId"); Objects.requireNonNull(phase,"phase");
            if (!UUID.fromString(operationId).toString().equals(operationId)
                    || phase == Phase.PREPARING && (revision < 0 || revision > 1 || result != null || (revision == 0) != (originalClaim == null))
                    || phase == Phase.READY && (revision != 2 || originalClaim == null || result == null))
                throw new IllegalArgumentException("invalid original target preparation phase");
            if (originalClaim != null && (originalClaim.key().type() != WorkloadClaimType.PIPELINE_ACTUATION
                    || originalClaim.executionGeneration() < 1 || !originalClaim.key().clusterId().equals(input.key().scope().clusterId())
                    || !originalClaim.key().resourceId().equals(input.key().scope().pipelineId())))
                throw new IllegalArgumentException("target preparation belongs to a different Pipeline claim");
        }
    }
    interface Attempt { Snapshot original(); }
}
