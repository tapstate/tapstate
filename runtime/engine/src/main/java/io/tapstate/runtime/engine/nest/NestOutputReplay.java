package io.tapstate.runtime.engine.nest;

import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.spi.transform.TransformPort;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Reconstructs one stopped root using the original, image-replayable Map/Filter ports.
 * The caller must also verify the target rows, writer confirmations and source coverage.
 * A filtered row has an empty image. Missing history cannot establish that a row was filtered.
 */
public record NestOutputReplay(Optional<Map<String, Object>> image, Map<String, ChainPosition> positions,
        Set<NestBinding.OutputTarget> targets, boolean rootPresent) {

    @Override public String toString() {
        return "NestOutputReplay[visible=" + image.isPresent() + ", sources=" + positions.size()
                + ", targets=" + targets.size() + "]";
    }

    /** Validate the physical root address before a projection can rename or discard its key. */
    public static NestOutputReplay inspectStored(String stateKey, byte[] state, NestTopology topology, String stream,
            List<TransformPort> stages) {
        return readStored(stateKey, state, topology, stream, stages).replay();
    }

    public static Stored readStored(String stateKey, byte[] state, NestTopology topology, String stream,
            List<TransformPort> stages) {
        var vertex = topology.assembler();
        var root = decode(stateKey, state, vertex);
        return new Stored(root, vertex, stream, inspect(root, topology, stream, stages));
    }

    private static RootAssembly decode(String stateKey, byte[] state, NestVertex vertex) {
        if (!(NestStateMapStore.decodeState(vertex.mapName(), state) instanceof RootAssembly root)
                || !root.matchesStoredKey(vertex, stateKey)) throw RootMoveAcks.unconfirmed(vertex);
        return root;
    }

    /**
     * Only for an independently verified inferred-key roster. The retained orders can disprove
     * coverage, but cannot supply a resume token or prove that the writer applied this image.
     */
    public static Optional<Map<String, Object>> inferredImage(String stateKey, byte[] state, NestTopology topology,
            String stream, List<TransformPort> stages, Map<List<String>, ChainPosition> confirmedByPath) {
        return inferredImage(decode(stateKey, state, topology.assembler()), topology, stream, stages, confirmedByPath);
    }

    private static Optional<Map<String, Object>> inferredImage(RootAssembly root, NestTopology topology, String stream,
            List<TransformPort> stages, Map<List<String>, ChainPosition> confirmedByPath) {
        var vertex = topology.assembler();
        if (root.outputHistory() != null) throw RootMoveAcks.unconfirmed(vertex);
        root.visitStoredOrders((path, order) -> {
            var confirmed = confirmedByPath.get(path);
            if (order == null || order.epoch() < 1 || confirmed == null || confirmed.order() == null
                    || order.compareTo(confirmed.order()) > 0) throw RootMoveAcks.unconfirmed(vertex);
        });
        return render(root, topology, stream, stages).map(Envelope::after);
    }

    /**
     * First selection starts a new baseline at the writers' common durable cutoff. An old element's
     * order is only a coverage check. Never attach a later token to that element's original order.
     * The caller must keep every candidate private until all destinations have matched.
     */
    public static final class InferredCutoff {
        private final NestTopology topology;
        private final Map<List<String>, ChainPosition> byPath;
        private final Map<String, ChainPosition> positions;
        private final Set<NestBinding.OutputTarget> previous;

        public InferredCutoff(NestBinding.CompiledStep compiled, Map<String, String> chainsByAlias,
                Map<String, ChainPosition> confirmations) {
            topology = compiled.topology();
            previous = Set.copyOf(compiled.outputs());
            var paths = new LinkedHashMap<List<String>, ChainPosition>();
            var inputs = new LinkedHashMap<String, ChainPosition>();
            for (var input : topology.streams()) {
                var chain = chainsByAlias.get(input.alias());
                var point = chain == null ? null : confirmations.get(chain);
                if (point == null || point.order() == null || point.order().epoch() < 1
                        || paths.put(input.pathId(), point) != null) throw RootMoveAcks.unconfirmed(topology.assembler());
                inputs.put(chain, point);
            }
            if (previous.isEmpty() || !paths.containsKey(List.of())) throw RootMoveAcks.unconfirmed(topology.assembler());
            byPath = Map.copyOf(paths);
            positions = Map.copyOf(inputs);
        }

        public Stored candidate(String stateKey, byte[] state, String stream, List<TransformPort> stages) {
            var vertex = topology.assembler();
            var root = decode(stateKey, state, vertex);
            var image = inferredImage(root, topology, stream, stages, byPath);
            return new Stored(root, vertex, stream, new NestOutputReplay(image, positions, previous, root.rootPresent()));
        }
    }

    /** A private decode of one original root. Candidate bytes have no authority to replace active state. */
    public static final class Stored {
        private final RootAssembly root;
        private final NestVertex vertex;
        private final String stream;
        private final NestOutputReplay replay;

        private Stored(RootAssembly root, NestVertex vertex, String stream, NestOutputReplay replay) {
            this.root = root;
            this.vertex = vertex;
            this.stream = stream;
            this.replay = replay;
        }

        public NestOutputReplay replay() { return replay; }

        public byte[] prepare(List<NestBinding.OutputTarget> candidates) {
            return prepare(candidates, true);
        }

        /** An inferred writer will not advance explicit history, so retaining it would leave stale keys. */
        public byte[] prepareInferred(List<NestBinding.OutputTarget> candidates) {
            return prepare(candidates, false);
        }

        private byte[] prepare(List<NestBinding.OutputTarget> candidates, boolean trackHistory) {
            var remaining = new LinkedHashMap<String, String>();
            for (var target : replay.targets()) {
                if (remaining.put(target.node(), target.table()) != null) throw RootMoveAcks.unconfirmed(vertex);
            }
            var next = new LinkedHashMap<NestBinding.OutputTarget, NestOutputHistory.Last>();
            for (var target : candidates) {
                if (!target.table().equals(remaining.remove(target.node()))) throw RootMoveAcks.unconfirmed(vertex);
                var values = replay.image().map(row -> NestOutputHistory.values(target, stream, row)).orElse(Map.of());
                next.put(target, new NestOutputHistory.Last(replay.image().isPresent(), values, replay.positions()));
            }
            if (!remaining.isEmpty()) throw RootMoveAcks.unconfirmed(vertex);
            return root.encodeCandidate(trackHistory ? NestOutputHistory.initialized(next) : null);
        }
    }

    public static NestOutputReplay inspect(RootAssembly root, NestTopology topology, String stream,
            List<TransformPort> stages) {
        var vertex = topology.assembler();
        var history = root.outputHistory();
        if (history == null || history.outputs().isEmpty()) throw RootMoveAcks.unconfirmed(vertex);
        var row = render(root, topology, stream, stages);
        var positions = history.outputs().values().iterator().next().positions();
        if (positions.isEmpty()) throw RootMoveAcks.unconfirmed(vertex);
        for (var entry : history.outputs().entrySet()) {
            var last = entry.getValue();
            if (!positions.equals(last.positions()) || row.isPresent() != last.visible()) {
                throw RootMoveAcks.unconfirmed(vertex);
            }
            if (last.visible() && !last.values().equals(
                    NestOutputHistory.values(entry.getKey(), stream, row.orElseThrow().after()))) {
                throw RootMoveAcks.unconfirmed(vertex);
            }
        }
        return new NestOutputReplay(row.map(Envelope::after), positions, history.outputs().keySet(), root.rootPresent());
    }

    private static Optional<Envelope> render(RootAssembly root, NestTopology topology, String stream,
            List<TransformPort> stages) {
        var vertex = topology.assembler();
        // External references need their own snapshot at this same boundary.
        if (!topology.foldingAllowed() || !topology.lookups().isEmpty() || root.hasUnreleasedOutput()) {
            throw RootMoveAcks.unconfirmed(vertex);
        }
        return root.render(topology.slots())
                .map(fields -> AssemblerProcessor.outputDocument(0, stream, root, topology.slots(), fields))
                .map(document -> project(document, stages, vertex));
    }

    // A root deletion and a filtered image both retract the last visible output.
    static Envelope project(Envelope document, List<? extends TransformPort> stages, NestVertex vertex) {
        if (document.after() == null) return null;
        for (var port : stages) {
            var rows = port.transform(document);
            if (rows.isEmpty()) return null;
            if (rows.size() != 1) throw RootMoveAcks.unconfirmed(vertex);
            document = rows.getFirst();
        }
        return document;
    }
}
