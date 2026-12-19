package io.tapstate.runtime.engine.validation;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;

class ValidationCountScanTest {
    private static final ValidationTaskSpec.Table SOURCE=new ValidationTaskSpec.Table("input","input","db",null,"left",null,null);
    private static final ValidationTaskSpec.Table TARGET=new ValidationTaskSpec.Table("out","target","db",null,"right",null,null);
    private static final ValidationRunSpec SPEC=new ValidationRunSpec(new ValidationTaskSpec("flow",Map.of("flow","a".repeat(64),"input","b".repeat(64),"target","c".repeat(64)),
            1,"rules",List.of(new ValidationTaskSpec.Mapping("mapping",ValidationTaskSpec.OutputKind.SYNC,"out",SOURCE,TARGET,null))),ValidationMode.FULL,ValidationMethod.COUNT);
    private static final ValidationRunIdentity RUN=new ValidationRunIdentity(new ValidationOwner("cluster","flow","node","boot",1,1,0),"task","run",ValidationMode.FULL,SPEC.fingerprint(),1,"rules");
    private static ValidationCountScan.Scalar scalar(ValidationTaskSpec.Table table,long count) {
        return new ValidationCountScan.Scalar(table,count,new ValidationCheckEvent.ReadBoundary("native","native-count-v1",Instant.EPOCH,Instant.EPOCH));
    }
    @Test void completePublicationIsRequiredAndExactCountsDoNotBecomeRowOrContentClaims() {
        var observed=new ArrayList<ValidationCountCheck>();
        var scan=new ValidationCountScan(RUN,SPEC,List.of(new ValidationCountScan.Mapping("mapping",guard->scalar(SOURCE,9007199254740993L),guard->scalar(TARGET,9007199254740992L))),()->{},observed::add);
        assertThat(scan.completedMappings()).isZero();assertThat(scan.readingMapping()).isNull();
        scan.run();assertThat(scan.complete()).isTrue();assertThat(scan.completedMappings()).isOne();assertThat(scan.readingMapping()).isNull();assertThat(observed).singleElement().satisfies(value->{
            assertThat(value.sourceCount()).isEqualTo(9007199254740993L);assertThat(value.difference()).isOne();assertThat(value.sameCount()).isFalse();
        });
        var failed=new ValidationCountScan(RUN,SPEC,List.of(new ValidationCountScan.Mapping("mapping",guard->scalar(SOURCE,0),guard->scalar(TARGET,0))),()->{},value->{throw new IllegalStateException("unknown publication");});
        assertThatThrownBy(failed::run).hasMessage("unknown publication");assertThat(failed.complete()).isFalse();
        assertThat(failed.completedMappings()).isZero();assertThat(failed.readingMapping()).isEqualTo("mapping");
        assertThatThrownBy(scan::run).isInstanceOf(TapstateException.class);
    }
    @Test void aForeignPhysicalScalarCannotBePublishedOrAdvanceToTheTargetRead() {
        var target=new AtomicInteger();var published=new AtomicInteger();
        var scan=new ValidationCountScan(RUN,SPEC,List.of(new ValidationCountScan.Mapping("mapping",guard->scalar(TARGET,0),guard->{target.incrementAndGet();return scalar(TARGET,0);})),()->{},value->published.incrementAndGet());
        assertThatThrownBy(scan::run).isInstanceOf(TapstateException.class).hasMessageContaining("sourceTable");
        assertThat(target).hasValue(0);assertThat(published).hasValue(0);assertThat(scan.complete()).isFalse();
    }
    @Test void cancellationBetweenTheTwoCountsDoesNotPublishAnEmptyOrPartialTable() {
        var holder=new ValidationCountScan[1];var published=new AtomicInteger();var target=new AtomicInteger();
        holder[0]=new ValidationCountScan(RUN,SPEC,List.of(new ValidationCountScan.Mapping("mapping",guard->{holder[0].cancel();return scalar(SOURCE,0);},
                guard->{target.incrementAndGet();return scalar(TARGET,0);})),()->{},value->published.incrementAndGet());
        assertThatThrownBy(holder[0]::run).isInstanceOf(TapstateException.class);assertThat(target).hasValue(0);assertThat(published).hasValue(0);
        assertThat(holder[0].complete()).isFalse();
    }
    @Test void recoverableNativeFailureDoesNotPreventTheNextCount() {
        var secondSource = new ValidationTaskSpec.Table("input", "input", "db", null, "later", null, null);
        var secondTarget = new ValidationTaskSpec.Table("out", "target", "db", null, "later", null, null);
        var task = new ValidationTaskSpec("flow", SPEC.task().dependencyHashes(), 1, "rules", List.of(
                SPEC.task().mappings().getFirst(),
                new ValidationTaskSpec.Mapping("later", ValidationTaskSpec.OutputKind.SYNC, "out", secondSource, secondTarget, null)));
        var spec = new ValidationRunSpec(task, ValidationMode.FULL, ValidationMethod.COUNT);
        var run = new ValidationRunIdentity(RUN.owner(), "task", "run", ValidationMode.FULL, spec.fingerprint(), 1, "rules");
        var seen = new ArrayList<String>();
        var scan = new ValidationCountScan(run, spec, List.of(
                new ValidationCountScan.Mapping("mapping", guard -> scalar(SOURCE, 0), guard -> {
                    throw new ValidationPairException(ValidationTableFailure.Side.TARGET,
                            new TapstateException(ValidationError.READ_FAILED, Map.of("table", "right"), null));
                }),
                new ValidationCountScan.Mapping("later", guard -> scalar(secondSource, 4), guard -> scalar(secondTarget, 4))),
                () -> {}, success -> seen.add(success.mappingId()),
                (mapping, failed) -> seen.add(mapping + ":" + failed.side()));
        scan.run();
        assertThat(seen).containsExactly("mapping:TARGET", "later");
        assertThat(scan.complete()).isTrue();
    }


    @Test void selectedScanFailureStopsBeforeOpeningTheNextPairEvenWhenAnotherPairIsNative() {
        var hash = "1".repeat(64);
        var scanSide = new ValidationOperatorBinding.Side(ValidationOperatorBinding.Strategy.ORDERED_SCAN,List.of(),hash,hash);
        var nativeSide = new ValidationOperatorBinding.Side(ValidationOperatorBinding.Strategy.NATIVE_COUNT,List.of(),hash,hash);
        var plan = new ValidationOperatorBinding(scanSide,nativeSide,List.of(),List.of(),List.of());
        var mappings = new ArrayList<ValidationTaskSpec.Mapping>();
        var readers = new ArrayList<ValidationCountScan.Mapping>();
        var reads = new ArrayList<String>();
        var published = new ArrayList<String>();
        var cause = new TapstateException(ValidationError.READ_PROTOCOL_VIOLATION,Map.of("table","b"),null);
        for (var name : List.of("a","b","c")) {
            var source = new ValidationTaskSpec.Table("input","input","db",null,name,null,null);
            var target = new ValidationTaskSpec.Table("out","target","db",null,name,null,null);
            mappings.add(new ValidationTaskSpec.Mapping(name,ValidationTaskSpec.OutputKind.SYNC,"out",source,target,null,
                    name.equals("b") ? plan : null));
            readers.add(new ValidationCountScan.Mapping(name, guard -> {
                reads.add(name);
                if (name.equals("b")) throw new ValidationPairException(ValidationTableFailure.Side.SOURCE,cause);
                return scalar(source,1);
            }, guard -> scalar(target,1)));
        }
        var task = new ValidationTaskSpec("flow",SPEC.task().dependencyHashes(),1,"rules",mappings);
        var spec = new ValidationRunSpec(task,ValidationMode.FULL,ValidationMethod.COUNT);
        var run = new ValidationRunIdentity(RUN.owner(),"task","run",ValidationMode.FULL,spec.fingerprint(),1,"rules");
        var scan = new ValidationCountScan(run,spec,readers,()->{},value->published.add(value.mappingId()),
                (mapping,failure)->published.add(mapping + "-failed"));
        assertThatThrownBy(scan::run).isSameAs(cause);
        assertThat(reads).containsExactly("a","b");
        assertThat(published).containsExactly("a");
        assertThat(scan.complete()).isFalse();
        assertThat(scan.readingMapping()).isEqualTo("b");
    }
}
