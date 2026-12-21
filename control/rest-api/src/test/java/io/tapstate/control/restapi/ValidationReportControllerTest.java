package io.tapstate.control.restapi;

import io.tapstate.control.core.ValidationReportService;
import io.tapstate.core.validation.*;
import io.tapstate.spi.store.*;
import jakarta.servlet.ServletOutputStream;
import jakarta.servlet.WriteListener;
import java.io.*;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.mock.web.MockHttpServletResponse;
import tools.jackson.databind.json.JsonMapper;
import static org.assertj.core.api.Assertions.*;

class ValidationReportControllerTest {
    @Test void slowSerializationRetainsTheOriginalFrameUntilTheWriterActuallyFinishes()throws Exception{
        var budget=new ValidationMetadataBudget();var controller=controller(budget);var entered=new CountDownLatch(1);var release=new CountDownLatch(1);
        var output=new ServletOutputStream(){
            @Override public boolean isReady(){return true;}
            @Override public void setWriteListener(WriteListener listener){throw new UnsupportedOperationException();}
            @Override public void write(int value)throws IOException{entered.countDown();try{if(!release.await(5,TimeUnit.SECONDS))throw new AssertionError("serialization barrier timeout");}
                catch(InterruptedException interrupted){Thread.currentThread().interrupt();throw new IOException(interrupted);}}
        };
        var response=new MockHttpServletResponse(){@Override public ServletOutputStream getOutputStream(){return output;}};
        try(var writer=Executors.newSingleThreadExecutor()){
            var writing=writer.submit(()->{try{controller.history("flow","task","0","10",response);}catch(IOException failed){throw new UncheckedIOException(failed);}});
            try{assertThat(entered.await(2,TimeUnit.SECONDS)).isTrue();assertThat(budget.inUse()).isOne();release.countDown();writing.get(2,TimeUnit.SECONDS);}
            finally{release.countDown();}
        }
        assertThat(budget.inUse()).isZero();assertThat(response.getHeader("Cache-Control")).isEqualTo("no-store");
    }
    @Test void aDisconnectedWriterReturnsItsFrameAndPreservesTheTransportFailure(){
        var budget=new ValidationMetadataBudget();var controller=controller(budget);var disconnect=new IOException("fixture client disconnected");
        var response=new MockHttpServletResponse(){@Override public ServletOutputStream getOutputStream(){return new ServletOutputStream(){
            @Override public boolean isReady(){return true;}
            @Override public void setWriteListener(WriteListener listener){throw new UnsupportedOperationException();}
            @Override public void write(int value)throws IOException{throw disconnect;}
        };}};
        assertThatThrownBy(()->controller.history("flow","task","0","10",response)).hasRootCause(disconnect);
        assertThat(budget.inUse()).isZero();
    }
    @Test void cancellationIsNotAReadExitReceiptAndTheControllerClosesOnlyAfterActualReturn()throws Exception{
        var budget=new ValidationMetadataBudget();var entered=new CountDownLatch(1);var release=new CountDownLatch(1);var finished=new CountDownLatch(1);
        var controller=controller(budget,()->{entered.countDown();while(release.getCount()!=0)try{release.await();}catch(InterruptedException ignored){/* Original I/O may ignore cancellation. */}});
        try(var caller=Executors.newSingleThreadExecutor()){
            var work=caller.submit(()->{try{controller.history("flow","task","0","10",new MockHttpServletResponse());}catch(IOException failed){throw new UncheckedIOException(failed);}finally{finished.countDown();}});
            try{
                assertThat(entered.await(2,TimeUnit.SECONDS)).isTrue();work.cancel(true);assertThat(work.isCancelled()).isTrue();
                assertThat(finished.getCount()).isOne();assertThat(budget.inUse()).isOne();release.countDown();assertThat(finished.await(2,TimeUnit.SECONDS)).isTrue();
            }finally{release.countDown();}
        }
        assertThat(budget.inUse()).isZero();
    }
    @Test void originalOperatorReportExposesItsSavedPlanAndExactRootEvidence()throws Exception{
        var digest="a".repeat(64);
        var key=new ValidationKeyBinding.Component(List.of("id"),ValidationKey.Kind.EXACT_NUMBER,Set.of("exact-number"));
        var remoteKey=new ValidationKeyBinding.Component(List.of("order_id"),ValidationKey.Kind.EXACT_NUMBER,Set.of("exact-number"));
        var side=new ValidationOperatorBinding.Side(ValidationOperatorBinding.Strategy.ORDERED_SCAN,List.of(key),digest,digest);
        var source=new ValidationTaskSpec.Table("orders","input","core",null,"orders","source-model","source-codec");
        var target=new ValidationTaskSpec.Table("out","output","core",null,"checked_orders","target-model","target-codec");
        var child=new ValidationTaskSpec.Table("items","input","core",null,"items","item-model","item-codec");
        var relation=new ValidationOperatorBinding.Relation("items",null,List.of("items"),ValidationOperatorBinding.Shape.ARRAY,
                child,List.of(key),List.of(remoteKey),List.of(key),List.of(key),digest,digest);
        var operator=new ValidationOperatorBinding(side,side,List.of(new ValidationOperatorBinding.Component(
                ValidationOperatorBinding.Origin.FIELD,"nest",key)),List.of(relation),
                List.of(new ValidationOperatorBinding.Rule("nest","nest","nest-1",digest)));
        var comparison=new ValidationTaskSpec("flow",Map.of("flow",digest,"input",digest,"output",digest),1,"rules-1",
                List.of(new ValidationTaskSpec.Mapping("orders",ValidationTaskSpec.OutputKind.SYNC,"out",source,target,null,operator)));
        var spec=new ValidationRunSpec(comparison,ValidationMode.FULL,ValidationMethod.FULL_COLUMN);
        var task=new ValidationReportAdmission.Task("cluster","flow","task",UUID.randomUUID());
        var owner=new ValidationOwner("cluster","flow","node","boot",1,1,1);
        var run=new ValidationRunIdentity(owner,"task","original",ValidationMode.FULL,spec.fingerprint(),1,"rules-1");
        var start=new ValidationReportAdmission.Start(task,1,1,UUID.randomUUID().toString(),run);
        var snapshot=new ValidationReports.Snapshot(start,spec,true,ValidationRunState.COMPLETED,
                Instant.EPOCH,Instant.EPOCH,null,null,1,0,List.of());
        var root=new ValidationRoot("orders","out",new ValidationKey(List.of(ValidationKey.Part.number(102))),List.of());
        var id="b".repeat(64);
        var detail=new ValidationReports.RootDetail(id,1,root,Map.of("evidenceVersion",2,"operands",
                List.of(Map.of("ruleStepId","nest","value",9007199254740993L)),"noSourceRow",false));
        var reports=new ValidationReports(){
            @Override public Optional<Snapshot> find(Reference reference){return Optional.of(snapshot);}
            @Override public Optional<RootDetail> root(Reference reference,String hash){
                assertThat(hash).isEqualTo(id);
                return Optional.of(detail);
            }
            @Override public Page<Summary> history(String pipeline,String task,ValidationMode mode,Paging page){throw new AssertionError("unused");}
            @Override public Page<RootSummary> roots(Reference reference,Paging page){throw new AssertionError("unused");}
            @Override public Mirror mirror(TerminalMirror command){throw new AssertionError("read cannot mirror");}
            @Override public Mirror observe(Observation command){throw new AssertionError("read cannot publish");}
            @Override public Cleanup retain(Retention command){throw new AssertionError("read cannot expire");}
        };
        var budget=new ValidationMetadataBudget();
        var mapper=JsonMapper.builder().build();
        var beans=new DefaultListableBeanFactory();
        beans.registerSingleton("reports",new ValidationReportService(reports,budget));
        var controller=new ValidationReportController(beans.getBeanProvider(ValidationReportService.class),mapper,io.tapstate.messages.MessageCatalog.bundled());
        var report=new MockHttpServletResponse();
        controller.report("flow","task","original",task.generation().toString(),"1",report);
        var original=mapper.readTree(report.getContentAsString());
        assertThat(original.path("fingerprint").asString()).isEqualTo(spec.fingerprint());
        var binding=original.path("mappings").path(0).path("operator");
        assertThat(binding.path("source").path("strategy").asString()).isEqualTo("ORDERED_SCAN");
        assertThat(binding.path("relations").path(0).path("source").path("table").asString()).isEqualTo("items");
        assertThat(binding.path("relations").path(0).path("lookupKey").path(0).path("path").path(0).asString()).isEqualTo("order_id");
        assertThat(binding.path("rules").path(0).path("version").asString()).isEqualTo("nest-1");
        assertThat(binding.path("comparisonKey").path(0).path("stepId").asString()).isEqualTo("nest");
        var result=new MockHttpServletResponse();
        controller.root("flow","task","original",id,task.generation().toString(),"1",result);
        assertThat(result.getContentAsString()).contains("evidenceVersion","ruleStepId","noSourceRow","\"9007199254740993\"");
        assertThat(budget.inUse()).isZero();
    }

    private static ValidationReportController controller(ValidationMetadataBudget budget){return controller(budget,()->{});}
    private static ValidationReportController controller(ValidationMetadataBudget budget,Runnable beforeRead){
        var reports=new ValidationReports(){
            @Override public Page<Summary> history(String pipeline,String task,ValidationMode mode,Paging page){beforeRead.run();return new Page<>(List.of(),0,page);}
            @Override public Optional<Snapshot> find(Reference reference){throw new AssertionError("unused");}
            @Override public Page<RootSummary> roots(Reference reference,Paging page){throw new AssertionError("unused");}
            @Override public Optional<RootDetail> root(Reference reference,String hash){throw new AssertionError("unused");}
            @Override public Mirror mirror(TerminalMirror command){throw new AssertionError("read cannot publish");}
            @Override public Mirror observe(Observation command){throw new AssertionError("read cannot publish");}
            @Override public Cleanup retain(Retention command){throw new AssertionError("read cannot expire");}
        };
        var beans=new DefaultListableBeanFactory();beans.registerSingleton("reports",new ValidationReportService(reports,budget));
        return new ValidationReportController(beans.getBeanProvider(ValidationReportService.class),JsonMapper.builder().build(),io.tapstate.messages.MessageCatalog.bundled());
    }
}
