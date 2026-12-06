package io.tapstate.runtime.engine.nest;

import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.spi.transform.TransformPort;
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
        var vertex = topology.assembler();
        if (!(NestStateMapStore.decodeState(vertex.mapName(), state) instanceof RootAssembly root)
                || !root.matchesStoredKey(vertex, stateKey)) throw RootMoveAcks.unconfirmed(vertex);
        return inspect(root, topology, stream, stages);
    }

    public static NestOutputReplay inspect(RootAssembly root, NestTopology topology, String stream,
            List<TransformPort> stages) {
        var vertex = topology.assembler();
        var history = root.outputHistory();
        // External references need their own snapshot at this same boundary.
        if (history == null || history.outputs().isEmpty() || !topology.foldingAllowed()
                || !topology.lookups().isEmpty() || root.hasUnreleasedOutput()) {
            throw RootMoveAcks.unconfirmed(vertex);
        }
        var rendered = root.render(topology.slots());
        var row = rendered.map(fields -> AssemblerProcessor.outputDocument(0, stream, root, topology.slots(), fields))
                .map(document -> project(document, stages, vertex));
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

    // A root deletion and a filtered image both retract the last visible output.
    static Envelope project(Envelope document, List<TransformPort> stages, NestVertex vertex) {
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
