package io.tapstate.runtime.engine.validation;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * One complete ordered scan of the fixed mappings, on admitted blocking I/O. The scan selects root
 * identities for rule-based rereads, or lends complete ordered pairs to a direct-table checker.
 * Each completed observation is handed to the original publisher before advancing. Neither EOF nor
 * successful publication is strong timing confirmation, and no production operator value is used.
 * The assembly owns native reads, their actual drain and all retained memory until physical exit.
 */
public final class ValidationFullScan {
    @FunctionalInterface public interface Checker {
        ValidationRootCheck read(ValidationObservation observation,Runnable requireCurrent);
    }
    @FunctionalInterface public interface PairedChecker {
        ValidationRootCheck read(ValidationObservation observation,ValidationOrderedMerge.Pair pair,Runnable requireCurrent);
    }
    public record Mapping(String id,Function<Runnable,ValidationOrderedMerge> open,Checker checker,PairedChecker pairedChecker) {
        public Mapping(String id,Function<Runnable,ValidationOrderedMerge> open,Checker checker){this(id,open,checker,null);}
        public static Mapping paired(String id,Function<Runnable,ValidationOrderedMerge> open,PairedChecker checker){
            return new Mapping(id,open,null,Objects.requireNonNull(checker));
        }
        public Mapping {
            ValidationError.fieldName(id,"fullScan.mapping");Objects.requireNonNull(open);
            if((checker==null)==(pairedChecker==null))throw new IllegalArgumentException("exactly one validation checker is required");
        }
    }
    /** Callbacks applied after the ordered readers have drained and closed. */
    public record Completion(java.util.function.BiConsumer<String, ValidationPairException> publishFailure,
            Runnable finishMapping, Consumer<ValidationAggregate> publishAggregate) {
        public Completion {
            Objects.requireNonNull(publishFailure);
            Objects.requireNonNull(finishMapping);
            Objects.requireNonNull(publishAggregate);
        }
    }
    private final ValidationRunIdentity identity;
    private final ValidationRunSpec spec;
    private final List<Mapping> mappings;
    private final Runnable requireCurrent;
    private final Consumer<ValidationRootCheck> publish;
    private final java.util.function.BiConsumer<String, ValidationPairException> publishFailure;
    private final Runnable finishMapping;
    private final Consumer<ValidationAggregate> publishAggregate;
    private final AtomicBoolean attempted=new AtomicBoolean(),cancelled=new AtomicBoolean();
    // Publishes the current merge; its stateLock serializes close with consumption.
    @SuppressWarnings("java:S3077")
    private volatile ValidationOrderedMerge active;
    private volatile boolean complete;
    private volatile int completedMappings;
    private volatile String readingMapping;
    private final ValidationFailureLatch failure=new ValidationFailureLatch();

    public ValidationFullScan(ValidationRunIdentity identity,ValidationRunSpec spec,List<Mapping> mappings,
            Runnable requireCurrent,Consumer<ValidationRootCheck> publish) {
        this(identity, spec, mappings, requireCurrent, publish, (mapping, failed) -> { throw failed.diagnosis(); }, () -> {});
    }
    public ValidationFullScan(ValidationRunIdentity identity, ValidationRunSpec spec, List<Mapping> mappings,
            Runnable requireCurrent, Consumer<ValidationRootCheck> publish,
            java.util.function.BiConsumer<String, ValidationPairException> publishFailure, Runnable finishMapping) {
        this(identity, spec, mappings, requireCurrent, publish,
                new Completion(publishFailure, finishMapping, ignored -> {}));
    }
    public ValidationFullScan(ValidationRunIdentity identity, ValidationRunSpec spec, List<Mapping> mappings,
            Runnable requireCurrent, Consumer<ValidationRootCheck> publish,
            Completion completion) {
        this.publishAggregate = completion.publishAggregate();
        this.publishFailure = completion.publishFailure();
        this.finishMapping = completion.finishMapping();
        this.identity=Objects.requireNonNull(identity);this.spec=Objects.requireNonNull(spec);
        this.mappings=List.copyOf(mappings);this.requireCurrent=Objects.requireNonNull(requireCurrent);this.publish=Objects.requireNonNull(publish);
        if(identity.mode()!=ValidationMode.FULL||spec.mode()!=ValidationMode.FULL||spec.method()==ValidationMethod.COUNT
                ||!identity.specHash().equals(spec.fingerprint()))throw invalid("identity");
        if(this.mappings.size()!=spec.task().mappings().size())throw invalid("mappings");
        for(int index=0;index<this.mappings.size();index++)
            if(!this.mappings.get(index).id().equals(spec.task().mappings().get(index).mappingId()))throw invalid("mappings");
    }
    /** Signal only. Cleanup dispatch and native cancellation belong to the assembly's admitted I/O. */
    public void cancel(){cancelled.set(true);}
    /** May block in the original readers; never invoke on a tasklet or deadline thread. */
    public void closeActive(){var current=active;if(current!=null)current.close();}
    public boolean complete(){return complete;}
    public int completedMappings(){return completedMappings;}
    public String readingMapping(){return readingMapping;}
    public void run() {
        if(!attempted.compareAndSet(false,true))throw invalid("alreadyAttempted");
        for(int index=0;index<mappings.size();index++) {
            check();var mapping=mappings.get(index);var declared=spec.task().mappings().get(index);
            readingMapping=mapping.id();
            runMapping(mapping, declared);
            completedMappings=index+1;readingMapping=null;
        }
        check();complete=true;
    }
    private void runMapping(Mapping mapping, ValidationTaskSpec.Mapping declared) {
        ValidationPairException failed = null;
        var counter = mapping.pairedChecker() != null && ValidationAggregate.supports(spec, declared)
                ? new ValidationAggregate.Counter() : null;
        try {
            scanMapping(mapping, declared, counter);
        } catch (ValidationPairException readFailure) {
            failed = readFailure;
        }
        try {
            finishMapping.run();
        } catch (ValidationPairException lateFailure) {
            if (failed == null) failed = lateFailure;
        }
        check();
        if (failed != null) {
            if (declared.operator() != null) throw failed.diagnosis();
            publishFailure.accept(mapping.id(), failed);
        } else if (counter != null) {
            publishAggregate.accept(counter.finish(mapping.id(), declared.outputId()));
            check();
        }
    }
    private void scanMapping(Mapping mapping, ValidationTaskSpec.Mapping declared, ValidationAggregate.Counter counter) {
        var merge=Objects.requireNonNull(mapping.open().apply(this::check),"ordered readers");
        try {
            active=merge;check();
            while(true) {
                check();
                var next = next(merge);
                if (next.isEmpty()) break;
                scanPair(mapping, declared, counter, next.orElseThrow());
            }
            check();
        }catch(ValidationPairException failed){throw failed;}
        catch(RuntimeException|Error failed){record(failed);throw failed;}
        finally{
            try{merge.close();}catch(RuntimeException|Error cleanup){record(cleanup);}
            finally{active=null;}
            throwFailure();
        }
    }
    private Optional<ValidationOrderedMerge.Pair> next(ValidationOrderedMerge merge) {
        try {
            return merge.next();
        } catch (TapstateException failed) {
            if (failed.code() == ValidationError.READ_PROTOCOL_VIOLATION)
                throw new ValidationPairException(ValidationTableFailure.Side.PAIR, failed);
            throw failed;
        }
    }
    private void scanPair(Mapping mapping, ValidationTaskSpec.Mapping declared,
            ValidationAggregate.Counter counter, ValidationOrderedMerge.Pair next) {
        ValidationRoot root;
        try (var pair = next) {
            var source = pair.source();
            var target = pair.target();
            source.ifPresent(group -> sourceIdentity(group.key(), declared));
            target.ifPresent(group -> physical(group.key().physical(), declared.target()));
            var key = source.isPresent() ? source.orElseThrow().key().comparison() : target.orElseThrow().key().comparison();
            root = new ValidationRoot(declared.mappingId(), declared.outputId(), key, List.of());
            if (mapping.pairedChecker() != null) {
                check();
                var observation = new ValidationObservation(identity, root, 1);
                var result = mapping.pairedChecker().read(observation, pair, this::check);
                publish(observation, result);
                if (counter != null) counter.accept(result);
                return;
            }
        }
        check();
        var observation = new ValidationObservation(identity, root, 1);
        publish(observation, mapping.checker().read(observation, this::check));
    }
    private static void sourceIdentity(ValidationOrderedGroups.Key key, ValidationTaskSpec.Mapping declared) {
        if (key.declarationOnly()) {
            if (declared.operator() == null || declared.operator().comparisonKey().stream().noneMatch(
                    component -> component.origin() == ValidationOperatorBinding.Origin.DECLARATION))
                throw invalid("declarationKey");
            return;
        }
        var actual = key.physical();
        if (declared.operator() != null && declared.operator().branches().stream().anyMatch(branch ->
                matches(actual, branch.table()) && actual.keyFields().equals(branch.read().physicalKey().stream()
                        .map(ValidationKeyBinding.Component::path).toList()))) return;
        physical(actual, declared.source());
    }
    private void publish(ValidationObservation observation,ValidationRootCheck result){
        Objects.requireNonNull(result,"complete root result");
        if(!observation.equals(result.observation())||result.method()!=spec.method())throw invalid("rootResult");
        check();publish.accept(result);check();
    }
    private static void physical(ValidationPhysicalIdentity actual,ValidationTaskSpec.Table expected) {
        if(!matches(actual,expected))throw invalid("physicalTable");
    }
    private static boolean matches(ValidationPhysicalIdentity actual,ValidationTaskSpec.Table expected) {
        return actual.sourceId().equals(expected.sourceId()) && Objects.equals(actual.database(),expected.database())
                && Objects.equals(actual.schema(),expected.schema()) && actual.table().equals(expected.table());
    }
    private void record(Throwable failed){failure.record(failed);ValidationFailureLatch.addContext(failure.get(),failed);}
    private void throwFailure(){if(failure.get() instanceof Error fatal)throw fatal;if(failure.get() instanceof RuntimeException failed)throw failed;}
    private void check(){
        throwFailure();
        if(cancelled.get())throw new TapstateException(ValidationError.EXECUTION_CANCELLED,Map.of("node",identity.owner().nodeId()),null);
        requireCurrent.run();
        if(cancelled.get())throw new TapstateException(ValidationError.EXECUTION_CANCELLED,Map.of("node",identity.owner().nodeId()),null);
    }
    private static TapstateException invalid(String field){return new TapstateException(ValidationError.INVALID_CONTRACT,Map.of("field","fullScan."+field),null);}
}
