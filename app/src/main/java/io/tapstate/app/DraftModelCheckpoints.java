package io.tapstate.app;

import io.tapstate.control.core.DraftModelRefresh.StageCheckpoint;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.dsl.NodeModelDerivation.EditGraph;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.DraftModelStore.SavedStage;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.Supplier;

/** Finds exact producer snapshots across the separately compiled node selections of one edit. */
final class DraftModelCheckpoints<T> {
    // A merged target consumes each upstream stage, but is not itself a restorable single-route stage.
    static StageCheckpoint combine(List<StageCheckpoint> routes) {
        if (routes.isEmpty()) return null;
        return new StageCheckpoint() {
            @Override public Map<String, Consumer<SavedStage>> upstream(Set<String> available) {
                var readers = new LinkedHashMap<String, Consumer<SavedStage>>();
                for (var route : routes) {
                    route.upstream(available).forEach((id, reader) -> readers.merge(id, reader, Consumer::andThen));
                }
                return readers;
            }

            @Override public String encode() { return null; }
        };
    }

    private record Producer(String step, String stream) {}
    private final Map<Producer, Map<String, List<String>>> producers = new HashMap<>();
    private final Map<String, T> decoded = new HashMap<>();
    private final Function<SavedStage, T> decode;

    DraftModelCheckpoints(Function<SavedStage, T> decode) {
        this.decode = decode;
    }

    void register(String step, String stream, String fingerprint, String modelId) {
        producers.computeIfAbsent(new Producer(step, stream), ignored -> new HashMap<>())
                .computeIfAbsent(fingerprint, ignored -> new ArrayList<>()).add(modelId);
    }

    StageCheckpoint checkpoint(EditGraph edit, List<FromRef> outputs, EditGraph.StreamPath path, String stream,
            Map<String, String> physical, Map<String, Object> statements, BiConsumer<String, T> restore, Supplier<String> encode) {
        return checkpoint(edit, outputs, path, stream, physical, statements, restore, encode, List::of);
    }

    StageCheckpoint checkpoint(EditGraph edit, List<FromRef> outputs, EditGraph.StreamPath path, String stream,
            Map<String, String> physical, Map<String, Object> statements, BiConsumer<String, T> restore, Supplier<String> encode,
            Supplier<List<StageCheckpoint>> assemblyInputs) {
        return new StageCheckpoint() {
            @Override public Map<String, Consumer<SavedStage>> upstream(Set<String> available) {
                var selected = new LinkedHashMap<String, Consumer<SavedStage>>();
                boolean hasAssembly = edit.visitUpstreamStages(outputs, path, step -> {
                    var candidates = producers.get(new Producer(step, stream));
                    if (candidates == null || candidates.values().stream().noneMatch(ids -> ids.stream().anyMatch(available::contains))) {
                        return false;
                    }
                    // A Wizard relation and a target can compile different reference scopes. Compare the
                    // physical model and this step's ordered, per-stream upstream wiring before restoring.
                    var terminal = List.<FromRef>of(FromRef.literal(step));
                    var prefix = edit.streamPaths(terminal).apply(stream);
                    var program = new TreeMap<String, Object>();
                    for (String id : prefix.dependencies()) {
                        if (statements.containsKey(id)) program.put(id, statements.get(id));
                    }
                    var fingerprint = CanonicalHash.ofText(JsonWriter.write(List.of(physical, program, List.of(List.of(step)))));
                    for (String id : candidates.getOrDefault(fingerprint, List.of())) {
                        if (!available.contains(id)) continue;
                        selected.put(id, stage -> {
                            T value = decoded.computeIfAbsent(id, ignored -> decode.apply(stage));
                            if (value != null) restore.accept(step, value);
                        });
                        return true;
                    }
                    return false;
                });
                if (!hasAssembly) {
                    for (var input : assemblyInputs.get()) selected.putAll(input.upstream(available));
                }
                return selected;
            }

            @Override public String encode() {
                return encode == null ? null : encode.get();
            }
        };
    }
}
