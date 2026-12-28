package io.tapstate.adapters.pdk;

import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.sink.UnwindIdentity;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

/** The logical stream and its assessed physical projection form one writer-local unit. */
final class PdkWriterModels implements AutoCloseable {
    private final PdkRuntimeModels cache = new PdkRuntimeModels();
    private final Map<String, Supplier<Model>> entries = new LinkedHashMap<>();

    private final Object writer = new Object();
    private final Map<String, java.lang.ref.WeakReference<Model>> touched = new LinkedHashMap<>();
    record Version(String stream, String digest, Shape shape, TargetIdentityPlan plan, Shape input, String logicalDigest) {}

    static final class Model {
        final TargetTable logical;
        final TargetIdentityPlan identity;
        private final Map<Object, PdkSinkWriter.TableDescriptors> descriptors = new java.util.concurrent.ConcurrentHashMap<>();

        Model(TargetTable logical, TargetIdentityPlan identity) {
            this.logical = logical;
            this.identity = identity;
        }
    }

    private record Shape(UnwindIdentity unwind, List<String> match, String origin, boolean unique, boolean create) {
        Shape(TargetTable table) {
            this(table.unwindIdentity(), table.matchFields(), table.matchOriginHash(),
                    table.uniqueMatchKey(), table.createMatchIndex());
        }

        TargetTable restore(byte[] body) {
            var value = PdkSinkPreparations.target(body, unwind);
            return new TargetTable(value.name(), value.fields(), value.indexes(), unwind, match, origin, unique, create);
        }
    }

    private static TargetIdentityPlan project(TargetIdentityPlan plan, TargetTable target) {
        return plan == null ? null : new TargetIdentityPlan(plan.status(), plan.reason(), target,
                plan.sourceField(), plan.preservedField(), plan.writeKey(), plan.requireSignedInt64Keys(),
                plan.requireDocumentKeys());
    }

    // Keep only the inverse rename when the assessed physical model proves an exact round trip.
    static Optional<UnaryOperator<TargetTable>> logicalView(TargetTable input, TargetIdentityPlan plan) {
        if (plan == null || input.equals(plan.target())) return Optional.of(UnaryOperator.identity());
        var source = plan.sourceField();
        var preserved = plan.preservedField();
        if (!plan.isAutomatic() || source == null || source.isBlank() || preserved == null
                || plan.target().fields().stream().anyMatch(field -> field.name().equals(source))) {
            return Optional.empty();
        }
        var unwind = input.unwindIdentity();
        UnaryOperator<String> rename = name -> name.equals(preserved) ? source : name;
        var match = plan.target().matchFields() == null ? null : plan.target().matchFields().stream().map(rename).toList();
        UnaryOperator<TargetTable> restore = target -> TargetIdentityResolver.renameColumns(target, rename, unwind, match);
        return input.equals(restore.apply(plan.target())) ? Optional.of(restore) : Optional.empty();
    }

    static PdkSinkPreparations.FrozenTargets compact(Map<String, TargetTable> targets,
            Map<String, TargetIdentityPlan> identities) {
        var logical = new LinkedHashMap<String, Supplier<TargetTable>>();
        var physical = new LinkedHashMap<String, Supplier<TargetIdentityPlan>>();
        if (targets != null) targets.forEach((stream, target) -> {
            var identity = identities == null ? null : identities.get(stream);
            if (identity == null) {
                logical.put(stream, compact(target));
                return;
            }
            var projected = compact(identity.target());
            var restore = logicalView(target, identity);
            logical.put(stream, restore.isPresent() ? () -> restore.get().apply(projected.get()) : compact(target));
            var plan = project(identity, null);
            physical.put(stream, () -> project(plan, projected.get()));
        });
        return new PdkSinkPreparations.FrozenTargets(new ModelView<>(logical, value -> value),
                identities == null ? null : new ModelView<>(physical, value -> value));
    }

    private static Supplier<TargetTable> compact(TargetTable target) {
        var shape = new Shape(target);
        var bytes = PdkSinkPreparations.model(target).canonical();
        if (bytes.length > io.tapstate.spi.store.SinkPreparationStore.MAX_SCOPE_MODEL_BYTES) return () -> target;
        var frozen = new FrozenModel(bytes);
        return () -> shape.restore(frozen.get());
    }

    void bind(String stream, TargetTable logical, TargetIdentityPlan identity, PdkSinkPreparations receipts, String connector) {
        var physical = identity == null ? logical : identity.target();
        var shape = new Shape(physical);
        var body = PdkSinkPreparations.model(physical).canonical();
        Supplier<FrozenModel> fallback = () -> cache.freeze(body, connector, ConnectorError.WRITE_FAILED);
        var reload = receipts == null ? fallback.get() : receipts.reload(physical, fallback);
        var plan = project(identity, null);
        var inverse = logicalView(logical, identity);
        var restore = inverse.orElseGet(() -> {
            var original = cache.freeze(PdkSinkPreparations.model(logical).canonical(), connector, ConnectorError.WRITE_FAILED);
            var input = new Shape(logical);
            return ignored -> input.restore(original.get());
        });
        var initial = new Model(logical, identity);
        java.util.function.Function<byte[], Model> decode = bytes -> {
            var target = shape.restore(bytes);
            return new Model(restore.apply(target), project(plan, target));
        };
        if (receipts != null && receipts.runModels() != null) {
            var version = new Version(stream, io.tapstate.core.common.PreparedTargetModel.hash(body), shape, plan,
                    new Shape(logical), inverse.isPresent() ? null : PdkSinkPreparations.modelHash(logical));
            var shared = receipts.runModels().bind(version, body, initial);
            if (shared != null) {
                entries.put(stream, () -> shared.get(reload, decode));
                return;
            }
        }
        entries.put(stream, cache.bind(body, initial, reload, decode));
    }

    PdkSinkWriter.TableDescriptors descriptors(String stream, Supplier<PdkSinkWriter.TableDescriptors> create) {
        var model = get(stream);
        var previous = touched.get(stream);
        if (previous == null || previous.get() != model) {
            detach(previous);
            touched.put(stream, new java.lang.ref.WeakReference<>(model));
        }
        return model.descriptors.computeIfAbsent(writer, ignored -> create.get());
    }

    private void detach(java.lang.ref.WeakReference<Model> reference) {
        var model = reference == null ? null : reference.get();
        if (model != null) model.descriptors.remove(writer);
    }

    Map<String, TargetTable> targets() { return new ModelView<>(entries, model -> model.logical); }
    Map<String, TargetIdentityPlan> identities() { return new ModelView<>(entries, model -> model.identity); }
    Model get(String stream) { return entries.get(stream).get(); }

    @Override public void close() {
        touched.values().forEach(this::detach);
        touched.clear();
        cache.close();
    }
}
