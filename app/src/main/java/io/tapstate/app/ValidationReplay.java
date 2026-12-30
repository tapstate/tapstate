package io.tapstate.app;

import io.tapstate.adapters.transform.*;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.ValidationDeclarations;
import io.tapstate.core.dsl.UnwindWriteKeys;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.model.*;
import io.tapstate.core.validation.*;
import io.tapstate.spi.transform.TransformPort;
import java.util.*;

import static io.tapstate.app.ValidationOperatorProgram.ROW;

/** A per-run, bounded source expansion. No produced envelope is sent to a sink. */
final class ValidationReplay implements AutoCloseable {
    private static final long WINDOW = 4L * 1024 * 1024;
    private final List<Operation> operations=new ArrayList<>();
    private final List<AutoCloseable> resources=new ArrayList<>();
    private final String source;
    private final String connector;
    private final List<String> parentFields;
    private final List<String> projectedParentFields;
    private final Set<String> directKeyCopies = new HashSet<>();
    private final List<String> outputFields;
    private final boolean append;
    private final boolean pairByElementKey;
    private final boolean reportElementDuplicates;
    private final Runnable guard;

    private record Operation(TransformBody body, boolean jsonArray, java.util.function.Function<Envelope,List<Envelope>> apply) {}

    static boolean needed(ValidationDeclarations.Inspection inspection) {
        if (inspection.steps().values().stream().anyMatch(step -> step.body() instanceof TransformBody.Nest)) return false;
        return inspection.steps().values().stream().anyMatch(step -> step.body() instanceof TransformBody.Js
                || step.body() instanceof TransformBody.Unwind || step.body() instanceof TransformBody.MapProjection map
                && map.fields().values().stream().anyMatch(FieldRule.Computed.class::isInstance));
    }

    ValidationReplay(ValidationDeclarations.Inspection output,List<String> primary,String source,Runnable guard) {
        this(output, primary, source, guard, Set.of());
    }

    ValidationReplay(ValidationDeclarations.Inspection output, List<String> primary, String source, Runnable guard,
                     Set<String> jsonExpansions) {
        this(output, primary, source, guard, jsonExpansions, "JSON");
    }

    ValidationReplay(ValidationDeclarations.Inspection output, List<String> primary, String source, Runnable guard,
                     Set<String> jsonExpansions, String connector) {
        this(output, primary, source, guard, jsonExpansions, connector,
                io.tapstate.core.model.TableRename.apply(source, output.sync().rename()));
    }

    ValidationReplay(ValidationDeclarations.Inspection output, List<String> primary, String source, Runnable guard,
                     Set<String> jsonExpansions, String connector, String destination) {
        this.connector = connector;
        this.source=source;
        parentFields=List.copyOf(primary);
        append=output.sync().writeMode()==WriteMode.APPEND;
        this.guard=guard;
        var keys=new ArrayList<>(primary);
        var steps = output.routes().getFirst().steps();
        List<String> parentAtExpansion = null;
        boolean locatorWritten = false;
        try {
            for(var step:steps) {
                var body=step.body();
                if(body instanceof TransformBody.Js js) {
                    if (parentAtExpansion != null) locatorWritten = true;
                    var script=new ValidationScript(js.script(),guard,WINDOW,256);
                    resources.add(script);
                    operations.add(new Operation(body, false, event->script.replay(event.src(),event.after())));
                    continue;
                }
                TransformPort port=switch(body){
                    case TransformBody.Unwind unwind -> {
                        String locator = UnwindWriteKeys.elementLocator(unwind);
                        if (locator == null || keys.contains(locator)) throw identity();
                        if (!append && parentAtExpansion == null) parentAtExpansion = List.copyOf(keys);
                        var spec=UnwindSpec.from(unwind,keys);
                        keys.add(locator);
                        yield StatelessTransforms.unwind(spec);
                    }
                    case TransformBody.MapProjection map -> {
                        if (parentAtExpansion != null && !Collections.disjoint(
                                keys.subList(primary.size(), keys.size()), map.outputFields().keySet())) locatorWritten = true;
                        if (!append) renameParentKeys(keys, map);
                        if (steps.size() == 1 && map.softDelete() == null) {
                            for (String key : parentFields) {
                                if (map.fields().get(key) instanceof FieldRule.Computed copy
                                        && key.matches("[a-zA-Z_][a-zA-Z_0-9]*") && copy.celExpr().equals("after." + key))
                                    directKeyCopies.add(key);
                            }
                        }
                        yield StatelessTransforms.map(MapSpec.from(map));
                    }
                    case TransformBody.Filter filter -> StatelessTransforms.filter(filter.expr());
                    default -> throw new TapstateException(ValidationError.FULL_REPLAY_UNAVAILABLE,Map.of("node",step.id()),null);
                };
                resources.add(port);
                operations.add(new Operation(body, jsonExpansions.contains(step.id()), port::transform));
            }
            outputFields=output.sync().matchFieldsForTable(destination).orElse(List.copyOf(keys));
            projectedParentFields = List.copyOf(keys.subList(0, primary.size()));
            // A post-expansion parent rename must leave every declared locator intact.
            if (parentAtExpansion != null && !parentAtExpansion.equals(projectedParentFields)
                    && (locatorWritten || !outputFields.equals(keys))) throw identity();
            pairByElementKey = !append && steps.stream().anyMatch(step -> step.body() instanceof TransformBody.Unwind unwind
                    && unwind.elementKey() != null && outputFields.contains(unwind.elementKey()));
            reportElementDuplicates = pairByElementKey && outputFields.equals(keys) && keys.size() == primary.size() + 1
                    && steps.stream().allMatch(step -> step.body() instanceof TransformBody.Unwind
                            || step.body() instanceof TransformBody.Filter
                            || ValidationSelectedDeclarations.staticMap(step)
                            && !((TransformBody.MapProjection) step.body()).fields().containsKey(keys.getLast()));
            if(!append && (outputFields.size()<primary.size() || !outputFields.subList(0,primary.size()).equals(projectedParentFields)))
                throw identity();
        } catch (RuntimeException | Error failure) {
            closeResources(failure);
            throw failure;
        }
    }

    List<String> outputFields() {
        return outputFields;
    }

    boolean pairsByElementKey() {
        return pairByElementKey;
    }

    boolean replacesParentId() {
        return parentFields.contains("_id") && acceptsGeneratedId();
    }

    boolean acceptsGeneratedId() {
        var writer = operations.reversed().stream().map(Operation::body)
                .filter(body -> !(body instanceof TransformBody.Filter)).findFirst().orElse(null);
        if (append || projectedParentFields.contains("_id") || outputFields.contains("_id")
                || !(writer instanceof TransformBody.Unwind unwind)
                || "_id".equals(unwind.path()) || unwind.elementKey()!=null) return false;
        for (var operation : operations) {
            if (operation.body() instanceof TransformBody.Filter || operation.body()==unwind) continue;
            if (!(operation.body() instanceof TransformBody.MapProjection map) || map.softDelete()!=null
                    || map.outputFields().containsKey("_id") ||
                    map.fields().values().stream().anyMatch(FieldRule.Computed.class::isInstance)) return false;
        }
        return true;
    }

    private void renameParentKeys(List<String> keys, TransformBody.MapProjection map) {
        var renamed = new ArrayList<String>(keys.size());
        // Element locators keep their declared names even when a later map renames the parent.
        var locators = keys.subList(parentFields.size(), keys.size());
        for (String key : keys.subList(0, parentFields.size())) {
            var destinations = map.outputFields().entrySet().stream()
                    .filter(entry -> entry.getValue() instanceof FieldRule.Rename rename && rename.sourceField().equals(key))
                    .map(Map.Entry::getKey).toList();
            if (destinations.size() > 1) throw identity();
            String destination = destinations.isEmpty() ? key : destinations.getFirst();
            if (renamed.contains(destination) || locators.contains(destination)) throw identity();
            renamed.add(destination);
        }
        for (int i = 0; i < renamed.size(); i++) keys.set(i, renamed.get(i));
    }

    List<ValidationValues.Row> apply(ValidationValues.Row row) {
        return apply(row, false);
    }

    List<ValidationValues.Row> applyForPairing(ValidationValues.Row row) {
        // The ordered root check needs every occurrence. A count cannot choose an upsert winner.
        return apply(row, reportElementDuplicates);
    }

    private List<ValidationValues.Row> apply(ValidationValues.Row row, boolean retainDuplicates) {
        guard.run();
        var carriers=new IdentityHashMap<ConvertedValue,ValidationValues.Typed>();
        var batch=List.of(Envelope.read(0,source,carry(row.fields(),carriers),null));
        long remaining=WINDOW;
        for(var step:operations){
            guard.run();
            var next=new ArrayList<Envelope>();
            for(var record:batch){
                guard.run();
                if (step.jsonArray() && step.body() instanceof TransformBody.Unwind unwind)
                    record = DeclaredJsonUnwind.decode(record, unwind.path(), connector, ROW);
                var fields=record.after();
                long count=1;
                if(step.body() instanceof TransformBody.Unwind unwind && ConvertedValue.unwrap(fields.get(unwind.path())) instanceof List<?> list)
                    count=Math.max(1,list.size());
                long size=512L+128L*fields.size()+row.accountedBytes();
                if(count>4096-next.size() || count*size>remaining) throw limit();
                remaining-=count*size;
                var emitted=step.apply().apply(record);
                if(emitted.size()>4096-next.size())throw limit();
                for(var item:emitted){
                    guard.run();
                    long bytes=ValidationValues.ownRow(restore(item.after(),carriers),ROW).accountedBytes();
                    if(bytes>remaining)throw limit();
                    remaining-=bytes;
                    next.add(item);
                }
            }
            batch=next;
        }
        guard.run();
        var result=new ArrayList<ValidationValues.Row>();
        var seen=new HashSet<List<Object>>();
        for(var event:batch) {
            var output=ValidationValues.ownRow(restore(event.after(),carriers),ROW);
            if(!append) {
                for (int i = 0; i < parentFields.size(); i++) {
                    String original = parentFields.get(i);
                    String projected = projectedParentFields.get(i);
                    if (!row.fields().containsKey(original) || !output.fields().containsKey(projected)
                            || !sameParentKey(original, row.fields().get(original), output.fields().get(projected))) throw identity();
                }
                var key=outputFields.stream().map(name->plainValue(output.fields().get(name))).toList();
                if (key.stream().anyMatch(Objects::isNull) || !retainDuplicates && !seen.add(key)) throw identity();
            }
            result.add(output);
        }
        return result;
    }

    private boolean sameParentKey(String field, Object input, Object output) {
        if (Objects.equals(input, output)) return true;
        // A direct CEL read returns the widened integer without its physical codec wrapper.
        if (!directKeyCopies.contains(field) || !(output instanceof Long) || !(input instanceof ValidationValues.Typed))
            return false;
        while (input instanceof ValidationValues.Typed typed) {
            if (!typed.logicalType().equals("exact-number")) return false;
            input = typed.value();
        }
        return output.equals(expressionScalar(input));
    }

    private static TapstateException identity() {
        return new TapstateException(ValidationError.INVALID_CONTRACT,Map.of("field","validation.replayIdentity"),null);
    }

    private static Map<String,Object> carry(Map<?,?> fields,IdentityHashMap<ConvertedValue,ValidationValues.Typed> carriers){
        var result=new LinkedHashMap<String,Object>();
        fields.forEach((name,value)->result.put((String)name,carryValue(value,carriers)));
        return result;
    }
    private static Object carryValue(Object value,IdentityHashMap<ConvertedValue,ValidationValues.Typed> carriers){
        if(value instanceof ValidationValues.Typed typed) {
            if(typed.value()==null)return null;
            var carrier=new ConvertedValue(carryValue(typed.value(),carriers),typed.nativeType());
            carriers.put(carrier,typed);
            return carrier;
        }
        if(value instanceof Map<?,?> fields)return carry(fields,carriers);
        if(value instanceof List<?> list)return list.stream().map(item->carryValue(item,carriers)).toList();
        return expressionScalar(value);
    }

    private static Object expressionScalar(Object value) {
        // CEL operates on the widened integer used by the pipeline. Restoring the
        // carrier still returns the original physical width for unchanged fields.
        if (value instanceof Integer || value instanceof Short || value instanceof Byte)
            return ((Number) value).longValue();
        return value;
    }
    private static Map<String,Object> restore(Map<?,?> fields,IdentityHashMap<ConvertedValue,ValidationValues.Typed> carriers){
        var result=new LinkedHashMap<String,Object>();
        fields.forEach((name,value)->result.put((String)name,restoreValue(value,carriers)));
        return result;
    }
    private static Object restoreValue(Object value,IdentityHashMap<ConvertedValue,ValidationValues.Typed> carriers){
        if(value instanceof ConvertedValue carrier) {
            var original=carriers.get(carrier);
            if(original==null)throw identity();
            return original;
        }
        if(value instanceof Map<?,?> fields)return restore(fields,carriers);
        if(value instanceof List<?> list)return list.stream().map(item->restoreValue(item,carriers)).toList();
        return value;
    }

    static Map<String,Object> plain(Map<?,?> fields) {
        var result=new LinkedHashMap<String,Object>();
        fields.forEach((key,value)->result.put((String)key,plainValue(value)));
        return result;
    }
    private static Object plainValue(Object value) {
        if(value instanceof ValidationValues.Typed typed)return plainValue(typed.value());
        if(value instanceof Map<?,?> object)return plain(object);
        if(value instanceof List<?> list)return list.stream().map(ValidationReplay::plainValue).toList();
        return expressionScalar(value);
    }
    @Override public void close() {
        closeResources(null);
    }

    private void closeResources(Throwable original) {
        var failures = new ValidationFailureLatch();
        if (original != null) failures.record(original);
        for (var resource : resources) {
            try { resource.close(); }
            catch (Exception | Error failure) {
                failures.record(failure);
                ValidationFailureLatch.addContext(failures.get(), failure);
            }
        }
        var primary = failures.get();
        if (primary instanceof Error fatal) throw fatal;
        if (primary instanceof RuntimeException failure) throw failure;
        if (primary != null) throw new IllegalStateException(primary);
    }
    private static TapstateException limit(){
        return new TapstateException(ValidationError.VALUE_LIMIT_EXCEEDED,Map.of("limit","validation.replay"),null);
    }
}
