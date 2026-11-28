package io.tapstate.runtime.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.hazelcast.config.Config;
import com.hazelcast.config.JoinConfig;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.HazelcastInstanceNotActiveException;
import com.hazelcast.function.SupplierEx;
import com.hazelcast.jet.Job;
import com.hazelcast.jet.core.AbstractProcessor;
import com.hazelcast.jet.core.DAG;
import com.hazelcast.jet.core.Edge;
import com.hazelcast.jet.core.JobStatus;
import com.hazelcast.jet.core.Processor;
import com.hazelcast.jet.core.ProcessorMetaSupplier;
import com.hazelcast.jet.core.ProcessorSupplier;
import com.hazelcast.jet.core.Vertex;
import io.tapstate.core.common.Severity;
import io.tapstate.core.common.TapstateErrorCode;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.WriteResult;
import io.tapstate.spi.store.IoError;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Exercises the Jet job lifecycle actuator against an embedded single member with a synthetic
 * never-ending job, so the lifecycle operations have a live streaming job to act on. Every job is
 * named by its pipeline id, so the actuator can find it again to suspend / resume / cancel; the real
 * source -> sink topology is built elsewhere (this test carries no SRS or connector dependency).
 */
class EngineTest {

    private HazelcastInstance member;

    @BeforeEach
    void startMember() {
        Config config = new Config();
        config.getJetConfig().setEnabled(true).setCooperativeThreadCount(2);
        config.setProperty("hazelcast.phone.home.enabled", "false");
        config.setProperty("hazelcast.shutdownhook.enabled", "false");
        JoinConfig join = config.getNetworkConfig().getJoin();
        join.getMulticastConfig().setEnabled(false);
        join.getTcpIpConfig().setEnabled(false);
        join.getAutoDetectionConfig().setEnabled(false);
        config.getNetworkConfig().getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        // Job metrics are read live off the member's last collection, so collect once a second rather
        // than the multi-second default to keep the record-count assertions prompt.
        config.getMetricsConfig().setCollectionFrequencySeconds(1);
        member = Hazelcast.newHazelcastInstance(config);
    }

    @AfterEach
    void stopMember() {
        if (member != null) {
            member.shutdown();
        }
    }

    @Test
    void submit_starts_the_job_under_the_pipeline_id_name() {
        Engine engine = new Engine(member);

        engine.submit("orders-pipe", foreverDag());

        Job job = member.getJet().getJob("orders-pipe");
        assertThat(job).isNotNull();
        awaitStatus(job, JobStatus.RUNNING);
    }

    @Test
    void suspend_pauses_a_running_job() {
        Engine engine = new Engine(member);
        engine.submit("orders-pipe", foreverDag());
        awaitStatus(member.getJet().getJob("orders-pipe"), JobStatus.RUNNING);

        engine.suspend("orders-pipe");

        awaitStatus(member.getJet().getJob("orders-pipe"), JobStatus.SUSPENDED);
    }

    @Test
    void resume_restarts_a_suspended_job() {
        Engine engine = new Engine(member);
        engine.submit("orders-pipe", foreverDag());
        awaitStatus(member.getJet().getJob("orders-pipe"), JobStatus.RUNNING);
        engine.suspend("orders-pipe");
        awaitStatus(member.getJet().getJob("orders-pipe"), JobStatus.SUSPENDED);

        engine.resume("orders-pipe");

        awaitStatus(member.getJet().getJob("orders-pipe"), JobStatus.RUNNING);
    }

    @Test
    void cancel_terminates_a_running_job() {
        Engine engine = new Engine(member);
        engine.submit("orders-pipe", foreverDag());
        Job job = member.getJet().getJob("orders-pipe");
        awaitStatus(job, JobStatus.RUNNING);

        engine.cancel("orders-pipe");

        awaitStatus(job, JobStatus.FAILED);
    }

    @Test
    void awaitTerminal_says_no_while_the_job_is_still_running_and_yes_once_it_is_over() {
        Engine engine = new Engine(member);
        engine.submit("orders-pipe", foreverDag());
        awaitStatus(member.getJet().getJob("orders-pipe"), JobStatus.RUNNING);

        // A cancel only asks. Anything that lets go of what the job was writing to has to be told the
        // difference between "asked to stop" and "stopped", which is the whole reason this exists.
        assertThat(engine.awaitTerminal("orders-pipe", Duration.ofMillis(200)))
                .describedAs("a job still running is not over, however long it has been asked to stop")
                .isFalse();

        engine.cancel("orders-pipe");

        assertThat(engine.awaitTerminal("orders-pipe", Duration.ofSeconds(15)))
                .describedAs("a cancelled job is over - how it ended is not the caller's question")
                .isTrue();
    }

    @Test void originalRunDoesNotBecomeTerminalUntilProcessorCloseActuallyReturns() throws Exception {
        CloseHeldProcessor.entered=new CountDownLatch(1);CloseHeldProcessor.release=new CountDownLatch(1);
        var dag=new DAG();dag.newVertex("held-close",ProcessorMetaSupplier.forceTotalParallelismOne(ProcessorSupplier.of((SupplierEx<Processor>) CloseHeldProcessor::new)));
        var engine=new Engine(member);var identity=new TestRunIdentity("cache-a",1,"boot-a",1,1);
        var original=engine.submitRun("held-close",dag,Map.of(),io.tapstate.runtime.engine.nest.NestSettings.defaults(),identity);
        try {
            awaitStatus(member.getJet().getJob("held-close"),JobStatus.RUNNING);original.cancel();
            assertThat(CloseHeldProcessor.entered.await(10,TimeUnit.SECONDS)).isTrue();
            assertThat(original.awaitTerminal(Duration.ofMillis(200))).isFalse();
        } finally {CloseHeldProcessor.release.countDown();}
        assertThat(original.awaitTerminal(Duration.ofSeconds(10))).isTrue();
    }

    @Test
    void awaitTerminal_says_yes_for_a_pipeline_that_has_no_job_at_all() {
        // Nothing was ever submitted, so there is nothing still writing: a caller waiting to clear up after
        // this pipeline may go ahead rather than sit out its whole budget for a job that does not exist.
        assertThat(new Engine(member).awaitTerminal("never-ran", Duration.ofSeconds(15))).isTrue();
    }

    @Test
    void failureOf_reports_the_cause_of_a_job_that_died_on_its_own() {
        Engine engine = new Engine(member);
        engine.submit("orders-pipe", failingDag());
        awaitStatus(member.getJet().getJob("orders-pipe"), JobStatus.FAILED);

        assertThat(engine.failureOf("orders-pipe"))
                .get()
                .satisfies(cause -> assertThat(cause).hasStackTraceContaining("boom in the source"));
    }

    @Test
    void failureOf_reports_the_real_coded_cause_a_sink_threw_even_well_after_the_job_settles() {
        // A dead job's coded cause is only reliably reachable through this SinkProcessor -> Engine
        // handoff in a narrow window right after failure (Hazelcast tears down the live job context that
        // still carries it; once gone, Jet's own API can only reconstruct a cause-free mock from the
        // failure's stored text). This sleeps well past that window before asking, so the assertion only
        // passes if the real cause was captured up front rather than recovered from Jet after the fact.
        Engine engine = new Engine(member);
        engine.submit("orders-pipe", failingSinkDag());
        awaitStatus(member.getJet().getJob("orders-pipe"), JobStatus.FAILED);
        sleepPastTheTeardownWindow();

        assertThat(engine.failureOf("orders-pipe"))
                .get()
                .isInstanceOfSatisfying(TapstateException.class, coded -> {
                    assertThat(coded.code().code()).isEqualTo("test.sink-write-failed");
                    assertThat(coded.args()).containsEntry("detail", "the target refused the batch");
                });
    }

    @Test
    void cancel_of_a_failed_pipeline_releases_its_recorded_cause() {
        // A stop is the terminal verb for a failed pipeline: once the operator stops it, the run and its
        // reason are over, so the registry must not keep the exception (and its whole cause graph) alive
        // for the rest of the member's life. The job here is already terminal when cancel is called --
        // there is no live job to cancel -- so the release must not hide behind the live-job guard.
        Engine engine = new Engine(member);
        engine.submit("orders-pipe", failingSinkDag());
        awaitStatus(member.getJet().getJob("orders-pipe"), JobStatus.FAILED);
        assertThat(JobFailureRegistry.of(member).get("orders-pipe")).isPresent();

        engine.cancel("orders-pipe");

        assertThat(JobFailureRegistry.of(member).get("orders-pipe")).isEmpty();
    }

    @Test
    void failureOf_is_empty_for_a_job_a_stop_cancelled_so_a_stop_is_not_a_failure() {
        Engine engine = new Engine(member);
        engine.submit("orders-pipe", foreverDag());
        Job job = member.getJet().getJob("orders-pipe");
        awaitStatus(job, JobStatus.RUNNING);
        engine.cancel("orders-pipe");
        awaitStatus(job, JobStatus.FAILED); // Jet marks a cancelled job FAILED, but it did not fail on its own

        assertThat(engine.failureOf("orders-pipe")).isEmpty();
    }

    @Test
    void failureOf_is_empty_while_a_job_is_running_and_for_an_unknown_pipeline() {
        Engine engine = new Engine(member);
        engine.submit("orders-pipe", foreverDag());
        awaitStatus(member.getJet().getJob("orders-pipe"), JobStatus.RUNNING);

        assertThat(engine.failureOf("orders-pipe")).isEmpty();
        assertThat(engine.failureOf("ghost")).isEmpty();
    }

    @Test
    void failureOf_reports_a_member_lost_to_out_of_memory_as_the_failure_of_the_pipeline_it_ran() {
        // The member's own out-of-memory handling takes it down, and every job it ran with it. From then on the
        // member refuses every question with an error that says nothing about why, so a pipeline that was
        // running over it has to be told why it stopped here, or it goes on reading as running.
        Engine engine = new Engine(member);
        engine.submit("orders-pipe", foreverDag());
        awaitStatus(member.getJet().getJob("orders-pipe"), JobStatus.RUNNING);
        MemberOutOfMemory.watch(member);

        OutOfMemoryError error = OutOfMemoryOnAMemberThread.raise(member);

        assertThat(engine.failureOf("orders-pipe"))
                .get()
                .isInstanceOfSatisfying(TapstateException.class, coded -> {
                    assertThat(coded.code().code()).isEqualTo("TS0440009");
                    assertThat(coded.args()).containsEntry("pipeline", "orders-pipe");
                    assertThat(coded.getCause()).isSameAs(error);
                });
        assertThat(engine.hasLiveJob("orders-pipe"))
                .describedAs("the job went with the member, so there is no live job to answer for")
                .isFalse();
        assertThat(engine.awaitTerminal("orders-pipe", Duration.ofSeconds(15)))
                .describedAs("and nothing is left running to wait for")
                .isTrue();
    }

    @Test
    void failureOf_keeps_the_cause_a_job_died_of_before_its_member_was_lost_to_out_of_memory() {
        // The job had already died of a cause its sink recorded, and the member went down before anyone asked why.
        // The loss of the member came after that death, so it is not what the pipeline failed of, and answering
        // with it would throw away the one cause that names what an operator has to change.
        Engine engine = new Engine(member);
        engine.submit("orders-pipe", failingSinkDag());
        awaitStatus(member.getJet().getJob("orders-pipe"), JobStatus.FAILED);
        MemberOutOfMemory.watch(member);

        OutOfMemoryOnAMemberThread.raise(member);

        assertThat(engine.isLost()).isTrue();
        assertThat(engine.failureOf("orders-pipe"))
                .get()
                .isInstanceOfSatisfying(TapstateException.class, coded ->
                        assertThat(coded.code().code()).isEqualTo("test.sink-write-failed"));
    }

    @Test
    void failureOf_reports_the_loss_when_what_a_job_recorded_was_the_heap_running_out() {
        // The heap running out on a processor's own thread is caught and recorded like any other cause on its
        // way out, and it is also what takes the member down. What was recorded then is the loss itself, and the
        // loss is reported by its code, rather than as the bare error that says nothing about the member.
        Engine engine = new Engine(member);
        engine.submit("orders-pipe", foreverDag());
        awaitStatus(member.getJet().getJob("orders-pipe"), JobStatus.RUNNING);
        JobFailureRegistry.of(member).record("orders-pipe",
                new IllegalStateException("the write did not finish", new OutOfMemoryError("Java heap space")));
        MemberOutOfMemory.watch(member);

        OutOfMemoryOnAMemberThread.raise(member);

        assertThat(engine.failureOf("orders-pipe"))
                .get()
                .isInstanceOfSatisfying(TapstateException.class, coded ->
                        assertThat(coded.code().code()).isEqualTo("TS0440009"));
    }

    @Test
    void lostRunKeepsItsEarlierFailureWhenShutdownAlsoInterruptsTheStore() {
        var engine = new Engine(member);
        var identity = new TestRunIdentity("cache-a", 1, "boot-a", 1, 1);
        var job = engine.submitRun("orders", failingSinkDag(), Map.of(),
                io.tapstate.runtime.engine.nest.NestSettings.defaults(), identity);
        awaitStatus(member.getJet().getJob("orders"), JobStatus.FAILED);
        var record = JobFailureRegistry.of(member).existing("orders", job.jobId(), identity);
        var earlier = record.get().orElseThrow();
        assertThat(earlier).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(TestWriteFailed.CODE));
        MemberOutOfMemory.watch(member);

        OutOfMemoryOnAMemberThread.raise(member);
        var interruption = new TapstateException(IoError.STORE_UNAVAILABLE,
                Map.of("detail", "MongoInterruptedException"), null);
        record.record(interruption);

        assertThat(engine.failureOfLostRun("orders", identity)).containsSame(earlier);
        assertThat(record.get()).containsSame(interruption);
        assertThat(engine.failureOfLostRun("unrelated", identity)).isEmpty();
        assertThat(engine.failureOfLostRun("orders", new TestRunIdentity("cache-a", 1, "boot-a", 1, 2))).isEmpty();
    }

    @Test
    void lostRunKeepsItsEarlierInterruptionWhileOrdinaryReadersStillSeeALaterTimeout() {
        var engine = new Engine(member);
        var identity = new TestRunIdentity("cache-a", 1, "boot-a", 1, 1);
        var job = engine.submitRun("orders", foreverDag(), Map.of(),
                io.tapstate.runtime.engine.nest.NestSettings.defaults(), identity);
        var record = JobFailureRegistry.of(member).existing("orders", job.jobId(), identity);
        var earlier = new TapstateException(IoError.STORE_UNAVAILABLE,
                Map.of("detail", "MongoInterruptedException"), null);
        record.record(earlier);
        MemberOutOfMemory.watch(member);

        OutOfMemoryOnAMemberThread.raise(member);
        assertThat(engine.failureOfLostRun("orders", identity)).containsSame(earlier);

        var unavailable = new TapstateException(IoError.STORE_UNAVAILABLE,
                Map.of("detail", "MongoTimeoutException"), null);
        record.record(unavailable);
        assertThat(engine.failureOfLostRun("orders", identity)).containsSame(earlier);
        assertThat(record.get()).containsSame(unavailable);
    }

    @Test
    void a_member_its_out_of_memory_handling_is_still_shutting_down_already_reads_as_lost()
            throws InterruptedException {
        // Partway through its shutdown a member stops answering, and the shutdown then waits for every job on it
        // to end, which one slow to let go, like a connector stuck in a read, can drag out for minutes. All that
        // time the member refuses every question with an error that says nothing about why, so the engine has to
        // be answering with the reason already, not once the shutdown is over.
        Engine engine = new Engine(member);
        SlowToEndSource.ready();
        engine.submit("orders-pipe", slowToEndDag());
        awaitStatus(member.getJet().getJob("orders-pipe"), JobStatus.RUNNING);
        MemberOutOfMemory.watch(member);

        OutOfMemoryOnAMemberThread.Escaping escaping = OutOfMemoryOnAMemberThread.escape(member);
        try {
            SlowToEndSource.awaitToldToEnd();
            assertThatThrownBy(() -> member.getJet().getJob("orders-pipe"))
                    .describedAs("the shutdown has got as far as refusing questions")
                    .isInstanceOf(HazelcastInstanceNotActiveException.class);

            assertThat(engine.failureOf("orders-pipe"))
                    .get()
                    .isInstanceOfSatisfying(TapstateException.class, coded -> {
                        assertThat(coded.code().code()).isEqualTo("TS0440009");
                        assertThat(coded.getCause()).isSameAs(escaping.error());
                    });
            assertThat(engine.hasLiveJob("orders-pipe")).isFalse();
            assertThat(engine.recordCount("orders-pipe")).isEmpty();
            assertThat(engine.isLost())
                    .describedAs("lost already, while a job on the member may still be ending")
                    .isTrue();
            refusedForWantOfMemory(() -> engine.refuseIfLost("orders-pipe"));
            assertThat(escaping.stillHandling())
                    .describedAs("every answer above was given while the shutdown was still held open")
                    .isTrue();
        } finally {
            SlowToEndSource.letGo();
        }
        escaping.handled();
    }

    @Test
    void a_member_lost_to_out_of_memory_refuses_every_job_operation_with_that_cause_but_lets_a_stop_through() {
        Engine engine = new Engine(member);
        engine.submit("orders-pipe", foreverDag());
        awaitStatus(member.getJet().getJob("orders-pipe"), JobStatus.RUNNING);
        MemberOutOfMemory.watch(member);

        OutOfMemoryOnAMemberThread.raise(member);

        DAG again = foreverDag();
        refusedForWantOfMemory(() -> engine.refuseIfLost("orders-pipe"));
        refusedForWantOfMemory(() -> engine.submit("orders-pipe", again));
        refusedForWantOfMemory(() -> engine.suspend("orders-pipe"));
        refusedForWantOfMemory(() -> engine.resume("orders-pipe"));
        // A stop is how the pipeline is let go of, and there is nothing left for it to stop.
        assertThatCode(() -> engine.cancel("orders-pipe")).doesNotThrowAnyException();
    }

    @Test
    void a_member_shut_down_on_purpose_is_not_mistaken_for_one_lost_to_out_of_memory() {
        // Stopping the server shuts its member down too, and a pipeline failed then would stay failed across
        // the restart. So a member shut down any other way than by its out-of-memory handling is reported as
        // the failure of nothing: it refuses to be asked, as it always has.
        Engine engine = new Engine(member);
        engine.submit("orders-pipe", foreverDag());
        awaitStatus(member.getJet().getJob("orders-pipe"), JobStatus.RUNNING);
        var identity = new TestRunIdentity("cache-a", 1, "boot-a", 1, 1);
        engine.submitRun("scoped-orders", foreverDag(), Map.of(),
                io.tapstate.runtime.engine.nest.NestSettings.defaults(), identity);
        MemberOutOfMemory.watch(member);

        member.shutdown();

        assertThat(engine.isLost()).isFalse();
        assertThat(engine.failureOfLostRun("scoped-orders", identity)).isEmpty();
        assertThatCode(() -> engine.refuseIfLost("orders-pipe")).doesNotThrowAnyException();
        assertThatThrownBy(() -> engine.failureOf("orders-pipe"))
                .isInstanceOf(HazelcastInstanceNotActiveException.class);
    }

    @Test
    void scopedRunIdentitySurvivesSubmissionAndOldHandlesLeaveTheNewExecutionRunning() {
        Engine engine = new Engine(member);
        var firstIdentity = new TestRunIdentity("cache-a", 1, "boot-a", 1, 1);
        var nextIdentity = new TestRunIdentity("cache-a", 1, "boot-a", 1, 2);
        var first = engine.submitRun("scoped-pipe", foreverDag(), Map.of(), io.tapstate.runtime.engine.nest.NestSettings.defaults(), firstIdentity);
        awaitStatus(member.getJet().getJob("scoped-pipe"), JobStatus.RUNNING);
        assertThat((Object) member.getJet().getJob("scoped-pipe").getConfig().getArgument(Engine.RUN_IDENTITY_ARGUMENT)).isEqualTo(firstIdentity);
        assertThat(engine.submitRun("scoped-pipe", foreverDag(), Map.of(), io.tapstate.runtime.engine.nest.NestSettings.defaults(), firstIdentity).jobId()).isEqualTo(first.jobId());
        assertThatThrownBy(() -> engine.submitRun("scoped-pipe", foreverDag(), Map.of(), io.tapstate.runtime.engine.nest.NestSettings.defaults(), nextIdentity))
                .isInstanceOfSatisfying(TapstateException.class, failure -> assertThat(failure.code()).isEqualTo(EngineError.EXECUTION_NOT_AUTHORIZED));
        first.cancel(); assertThat(first.awaitTerminal(Duration.ofSeconds(10))).isTrue();
        var next = engine.submitRun("scoped-pipe", foreverDag(), Map.of(), io.tapstate.runtime.engine.nest.NestSettings.defaults(), nextIdentity);
        awaitStatus(member.getJet().getJob("scoped-pipe"), JobStatus.RUNNING);
        assertThat(next.jobId()).isNotEqualTo(first.jobId());
        first.cancel(); assertThat(first.awaitTerminal(Duration.ZERO)).isTrue();
        assertThatThrownBy(first::suspend).isInstanceOf(TapstateException.class);
        assertThat(next.isCarryingAJob()).isTrue();
        assertThat(engine.findRun("scoped-pipe", firstIdentity)).isEmpty();
        assertThat(engine.findRun("scoped-pipe", nextIdentity)).isPresent();
    }

    @Test
    void aScopedSinkFailureIsCapturedUnderItsActualJobAndNeverReadOrClearedThroughTheBareId() {
        Engine engine = new Engine(member); var identity = new TestRunIdentity("cache-a", 1, "boot-a", 1, 1);
        var run = engine.submitRun("scoped-failed", failingSinkDag(), Map.of(), io.tapstate.runtime.engine.nest.NestSettings.defaults(), identity);
        awaitStatus(member.getJet().getJob("scoped-failed"), JobStatus.FAILED);
        var registry = JobFailureRegistry.of(member);
        assertThat(registry.existing("scoped-failed", run.jobId(), identity).get()).get().isInstanceOf(TapstateException.class);
        assertThat(registry.get("scoped-failed")).isEmpty();
        registry.record("scoped-failed", new IllegalStateException("legacy")); registry.clear("scoped-failed");
        assertThat(run.failure()).get().isInstanceOfSatisfying(TapstateException.class, error -> assertThat(error.code().code()).isEqualTo("test.sink-write-failed"));
        run.cancel(); assertThat(registry.existing("scoped-failed", run.jobId(), identity).get()).isEmpty();
    }

    @Test
    void originalOperatorManifestsSurviveRealJobSerializationAndCannotBeReplacedOnAnActiveRun() {
        var engine = new Engine(member); var identity = new TestRunIdentity("cache-a",1,"boot-a",1,1);
        var scope = new io.tapstate.spi.store.PipelineIntentScope("cluster",1,"cache-a","operator-run",1);
        var place = new io.tapstate.spi.store.OperatorPlacement(scope,"cache",io.tapstate.spi.store.OperatorPlacement.Resource.JOIN_FACTS,"join","root","facts");
        var original = new OperatorRunManifest("operator-run",identity,List.of(new OperatorMapBinding(place,identity,"1".repeat(64))));
        var run = engine.submitRun("operator-run",foreverDag(),Map.of(),io.tapstate.runtime.engine.nest.NestSettings.defaults(),original);
        awaitStatus(member.getJet().getJob("operator-run"),JobStatus.RUNNING);
        assertThat(run.operatorManifest()).isEqualTo(original); assertThat(engine.operatorManifests()).containsExactly(original);
        var captured = engine.captureRun("operator-run").orElseThrow();
        assertThat(captured.jobId()).isEqualTo(run.jobId()); assertThat(captured.operatorManifest()).isEqualTo(original);
        assertThat(engine.submitRun("operator-run",foreverDag(),Map.of(),io.tapstate.runtime.engine.nest.NestSettings.defaults(),original).jobId()).isEqualTo(run.jobId());
        var changed = new OperatorRunManifest("operator-run",identity,List.of());
        assertThatThrownBy(() -> engine.submitRun("operator-run",foreverDag(),Map.of(),io.tapstate.runtime.engine.nest.NestSettings.defaults(),changed))
                .isInstanceOfSatisfying(TapstateException.class,failure -> assertThat(failure.code()).isEqualTo(EngineError.EXECUTION_NOT_AUTHORIZED));
        assertThatThrownBy(() -> engine.submitRun("operator-run",foreverDag(),Map.of(),io.tapstate.runtime.engine.nest.NestSettings.defaults(),identity)).isInstanceOf(TapstateException.class);
        assertThat(run.operatorManifest()).isEqualTo(original); assertThat(run.isCarryingAJob()).isTrue();
        run.cancel(); assertThat(run.awaitTerminal(Duration.ofSeconds(10))).isTrue(); assertThat(engine.operatorManifests()).isEmpty();
        var nextIdentity = new TestRunIdentity("cache-a", 1, "boot-a", 1, 2);
        var nextManifest = new OperatorRunManifest("operator-run", nextIdentity, List.of());
        var next = engine.submitRun("operator-run", foreverDag(), Map.of(), io.tapstate.runtime.engine.nest.NestSettings.defaults(), nextManifest);
        awaitStatus(member.getJet().getJob("operator-run"), JobStatus.RUNNING);
        captured.cancel(); assertThat(captured.awaitTerminal(Duration.ofSeconds(10))).isTrue();
        assertThat(captured.operatorManifest()).isEqualTo(original); assertThat(next.isCarryingAJob()).isTrue();
        next.cancel(); assertThat(next.awaitTerminal(Duration.ofSeconds(10))).isTrue();
    }

    @Test
    void aMissingManifestOnAScopedJobCannotBeReconstructedFromItsNameOrIdentity() {
        var engine = new Engine(member); var identity = new TestRunIdentity("cache-a",1,"boot-a",1,1);
        var run = engine.submitRun("missing-manifest",foreverDag(),Map.of(),io.tapstate.runtime.engine.nest.NestSettings.defaults(),identity);
        awaitStatus(member.getJet().getJob("missing-manifest"),JobStatus.RUNNING);
        assertThatThrownBy(run::operatorManifest).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(EngineError.EXECUTION_NOT_AUTHORIZED));
        assertThatThrownBy(engine::operatorManifests).isInstanceOf(TapstateException.class);
        run.cancel(); assertThat(run.awaitTerminal(Duration.ofSeconds(10))).isTrue(); assertThat(engine.operatorManifests()).isEmpty();
    }

    private record TestRunIdentity(String incarnation, long stateGeneration, String boot, long claim, long execution) implements java.io.Serializable {}

    @Test
    void submit_is_idempotent_and_does_not_start_a_second_job() {
        Engine engine = new Engine(member);
        engine.submit("orders-pipe", foreverDag());
        Job first = member.getJet().getJob("orders-pipe");
        awaitStatus(first, JobStatus.RUNNING);

        engine.submit("orders-pipe", foreverDag());

        Job second = member.getJet().getJob("orders-pipe");
        assertThat(second.getId()).isEqualTo(first.getId());
        long named = member.getJet().getJobs().stream()
                .filter(j -> "orders-pipe".equals(j.getName()))
                .count();
        assertThat(named).isEqualTo(1);
    }

    @Test
    void suspend_of_an_unknown_pipeline_is_a_coded_error() {
        Engine engine = new Engine(member);

        assertThatThrownBy(() -> engine.suspend("ghost"))
                .isInstanceOf(io.tapstate.core.common.TapstateException.class)
                .satisfies(e -> {
                    io.tapstate.core.common.TapstateException coded = (io.tapstate.core.common.TapstateException) e;
                    assertThat(coded.code().code()).isEqualTo("TS0440001");
                    assertThat(coded.args()).containsEntry("pipeline", "ghost");
                });
    }

    @Test
    void cancel_of_an_unknown_pipeline_is_a_noop() {
        Engine engine = new Engine(member);

        engine.cancel("ghost");

        assertThat(member.getJet().getJob("ghost")).isNull();
    }

    @Test
    void resume_of_an_unknown_pipeline_is_a_coded_error() {
        Engine engine = new Engine(member);

        assertThatThrownBy(() -> engine.resume("ghost"))
                .isInstanceOf(io.tapstate.core.common.TapstateException.class)
                .satisfies(e -> assertThat(((io.tapstate.core.common.TapstateException) e).code().code())
                        .isEqualTo("TS0440001"));
    }

    @Test
    void submitted_jobs_carry_no_snapshot_so_jet_is_not_the_source_of_truth() {
        Engine engine = new Engine(member);

        engine.submit("orders-pipe", foreverDag());

        assertThat(member.getJet().getJob("orders-pipe").getConfig().getProcessingGuarantee())
                .isEqualTo(com.hazelcast.jet.config.ProcessingGuarantee.NONE);
        assertThat(member.getJet().getJob("orders-pipe").getConfig().isSplitBrainProtectionEnabled())
                .isTrue();
    }

    @Test
    void submitted_jobs_are_not_re_planned_by_the_engine_when_the_cluster_changes() {
        Engine engine = new Engine(member);

        engine.submit("orders-pipe", foreverDag());

        assertThat(member.getJet().getJob("orders-pipe").getConfig().isAutoScaling())
                .as("who re-plans a run for a changed cluster is this product's decision, not the engine's")
                .isFalse();
    }

    @Test
    void a_start_right_after_a_stop_runs_a_new_job_rather_than_the_one_that_was_ending() {
        Engine engine = new Engine(member);
        engine.submit("orders-pipe", foreverDag());
        Job ending = member.getJet().getJob("orders-pipe");
        awaitStatus(ending, JobStatus.RUNNING);
        long endingId = ending.getId();

        engine.cancel("orders-pipe");
        // Straight away, with no wait of the caller's own: submitting by name is documented as
        // absent-safe, and a job that has just been cancelled is exactly the case where "absent" and
        // "here but finished with" look the same from the outside.
        engine.submit("orders-pipe", foreverDag());

        Job started = member.getJet().getJob("orders-pipe");
        assertThat(started.getId())
                .as("the engine hands back the job already under the name while it is still ending, so a "
                        + "submission that did not wait for it would return this same dying job and run "
                        + "nothing at all -- with nothing thrown to say so")
                .isNotEqualTo(endingId);
        awaitStatus(started, JobStatus.RUNNING);
    }

    @Test
    void suspend_of_a_stopped_pipeline_is_a_coded_error_not_a_bare_crash() {
        Engine engine = new Engine(member);
        engine.submit("orders-pipe", foreverDag());
        Job job = member.getJet().getJob("orders-pipe");
        awaitStatus(job, JobStatus.RUNNING);
        engine.cancel("orders-pipe");
        awaitStatus(job, JobStatus.FAILED); // Jet retains the terminal job under its name

        assertThatThrownBy(() -> engine.suspend("orders-pipe"))
                .isInstanceOf(io.tapstate.core.common.TapstateException.class)
                .satisfies(e -> assertThat(((io.tapstate.core.common.TapstateException) e).code().code())
                        .isEqualTo("TS0440001"));
    }

    @Test
    void resume_of_a_stopped_pipeline_is_a_coded_error_not_a_bare_crash() {
        Engine engine = new Engine(member);
        engine.submit("orders-pipe", foreverDag());
        Job job = member.getJet().getJob("orders-pipe");
        awaitStatus(job, JobStatus.RUNNING);
        engine.cancel("orders-pipe");
        awaitStatus(job, JobStatus.FAILED);

        assertThatThrownBy(() -> engine.resume("orders-pipe"))
                .isInstanceOf(io.tapstate.core.common.TapstateException.class)
                .satisfies(e -> assertThat(((io.tapstate.core.common.TapstateException) e).code().code())
                        .isEqualTo("TS0440001"));
    }

    @Test
    void recordCount_counts_the_records_that_reached_the_serve_sink() {
        Engine engine = new Engine(member);
        engine.submit("orders-pipe", countingDag(3));
        awaitStatus(member.getJet().getJob("orders-pipe"), JobStatus.RUNNING);

        awaitRecordCount(engine, "orders-pipe", 3);
    }

    @Test
    void recordCount_counts_records_that_reached_a_view_materialization_too() {
        // A pipeline that only declares a view has no serve sink at all. Counting serve sinks alone
        // would report zero while the data is flowing correctly - a status face that lies.
        Engine engine = new Engine(member);
        engine.submit("orders-pipe", countingDag(3, "view.order_state"));
        awaitStatus(member.getJet().getJob("orders-pipe"), JobStatus.RUNNING);

        awaitRecordCount(engine, "orders-pipe", 3);
    }

    @Test
    void recordCount_is_empty_for_a_pipeline_with_no_live_job() {
        Engine engine = new Engine(member);
        // An unknown pipeline has no job at all.
        assertThat(engine.recordCount("ghost")).isEmpty();

        // A cancelled job is terminal, so it is retained under its name but is not live.
        engine.submit("orders-pipe", foreverDag());
        Job job = member.getJet().getJob("orders-pipe");
        awaitStatus(job, JobStatus.RUNNING);
        engine.cancel("orders-pipe");
        awaitStatus(job, JobStatus.FAILED);
        assertThat(engine.recordCount("orders-pipe")).isEmpty();
    }

    @Test
    void frontierGaps_reads_back_how_far_each_chain_trails_its_bound() {
        Engine engine = new Engine(member);
        engine.submit("orders-pipe", trailingDag(Map.of("orders", 9L, "lines", 0L)));
        awaitStatus(member.getJet().getJob("orders-pipe"), JobStatus.RUNNING);

        // Per chain rather than one number for the job: a chain keeping up alongside a chain that has
        // stalled is the case the reading exists for, and either one alone answers it wrongly.
        awaitFrontierGaps(engine, "orders-pipe", Map.of("orders", 9L, "lines", 0L));
    }

    @Test
    void frontierGaps_keeps_the_widest_reading_when_more_than_one_sink_reports_a_chain() {
        Engine engine = new Engine(member);
        engine.submit("orders-pipe", trailingDag(Map.of("orders", 4L), Map.of("orders", 11L)));
        awaitStatus(member.getJet().getJob("orders-pipe"), JobStatus.RUNNING);

        // Two sinks fed the same chain are two frontiers over it, and the pipeline has only got as far as
        // the one furthest behind. Averaging them, or taking whichever was read first, would report a
        // pipeline healthier than any sink in it actually is.
        awaitFrontierGaps(engine, "orders-pipe", Map.of("orders", 11L));
    }

    @Test
    void frontierGaps_is_empty_for_a_pipeline_with_no_live_job() {
        Engine engine = new Engine(member);
        assertThat(engine.frontierGaps("ghost")).isEmpty();

        engine.submit("orders-pipe", foreverDag());
        Job job = member.getJet().getJob("orders-pipe");
        awaitStatus(job, JobStatus.RUNNING);
        engine.cancel("orders-pipe");
        awaitStatus(job, JobStatus.FAILED);
        assertThat(engine.frontierGaps("orders-pipe")).isEmpty();
    }

    @Test
    void frontierGaps_is_empty_for_a_job_whose_sinks_report_no_such_distance() {
        Engine engine = new Engine(member);
        engine.submit("orders-pipe", countingDag(3));
        awaitStatus(member.getJet().getJob("orders-pipe"), JobStatus.RUNNING);
        awaitRecordCount(engine, "orders-pipe", 3);

        // The job is running and its statistics are being collected; it simply has no frontier of this
        // shape. Absence has to survive that, or "not measured" and "measured at zero" become one answer.
        assertThat(engine.frontierGaps("orders-pipe")).isEmpty();
    }

    @Test
    void an_empty_frontier_reading_clears_previously_published_gap_and_stall() {
        Engine engine = new Engine(member);
        DAG dag = new DAG();
        dag.newVertex("serve.out", ProcessorMetaSupplier.forceTotalParallelismOne(
                ProcessorSupplier.of((SupplierEx<Processor>) ClearingFrontierSource::new)));
        engine.submit("orders-pipe", dag);
        awaitFrontierGaps(engine, "orders-pipe", Map.of("orders", 7L));
        assertThat(engine.frontierStalls("orders-pipe")).containsEntry("orders", 7L);

        member.getUserContext().put(ClearingFrontierSource.CLEAR, true);
        awaitFrontierGaps(engine, "orders-pipe", Map.of("orders", 0L));
        assertThat(engine.frontierStalls("orders-pipe")).containsEntry("orders", 0L);
    }

    /** Lets the test replace a positive reading with an empty one on the actual job thread. */
    private static final class ClearingFrontierSource extends AbstractProcessor {
        private static final String CLEAR = "clear-frontier-readings";
        private final JetFrontierGauge gauge = new JetFrontierGauge();
        private HazelcastInstance instance;

        @Override
        protected void init(Processor.Context context) {
            instance = context.hazelcastInstance();
        }

        @Override
        public boolean isCooperative() {
            return false;
        }

        @Override
        public boolean complete() {
            Map<String, Long> reading = instance.getUserContext().containsKey(CLEAR)
                    ? Map.of() : Map.of("orders", 7L);
            gauge.trailing(reading);
            gauge.pinned(reading);
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return true;
            }
            return false;
        }
    }

    /**
     * A streaming DAG of one idling vertex per given set of readings, each publishing them as the sink
     * adapter does. It stands in for the sinks rather than assembling one: what is under test here is the
     * reading back, and a real frontier publishing a real distance is witnessed against a real nest.
     */
    @SafeVarargs
    private static DAG trailingDag(Map<String, Long>... readings) {
        DAG dag = new DAG();
        for (int i = 0; i < readings.length; i++) {
            Map<String, Long> reported = readings[i];
            dag.newVertex("serve.out" + i, ProcessorMetaSupplier.forceTotalParallelismOne(
                    ProcessorSupplier.of((SupplierEx<Processor>) () -> new TrailingSource(reported))));
        }
        return dag;
    }

    /** Publishes a fixed set of frontier readings on every call, then idles so the job stays RUNNING. */
    private static final class TrailingSource extends AbstractProcessor {
        private final Map<String, Long> reported;
        private final JetFrontierGauge gauge = new JetFrontierGauge();

        private TrailingSource(Map<String, Long> reported) {
            this.reported = reported;
        }

        @Override
        public boolean isCooperative() {
            return false;
        }

        @Override
        public boolean complete() {
            gauge.trailing(reported);
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return true;
            }
            return false;
        }
    }

    /** Polls the frontier readings until they match, failing if they do not within budget. */
    private static void awaitFrontierGaps(Engine engine, String pipelineId, Map<String, Long> expected) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        Map<String, Long> last = Map.of();
        while (System.nanoTime() < deadline) {
            last = engine.frontierGaps(pipelineId);
            if (last.equals(expected)) {
                return;
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        assertThat(last).isEqualTo(expected);
    }

    /**
     * A three-vertex streaming DAG: a source that emits {@code total} rows then idles forever (so the
     * job stays RUNNING and its metrics stay readable), through a passthrough transform, into a
     * draining serve sink. The transform vertex receives the same rows as the sink, so its presence
     * makes the serve-sink filter load-bearing: counting every vertex's received rows would double
     * the total, and only the {@code serve.} prefix the real builder stamps on serve sinks isolates
     * the records that actually reached a sink.
     */
    private static DAG countingDag(int total) {
        return countingDag(total, "serve.out");
    }

    private static DAG countingDag(int total, String sinkVertexName) {
        DAG dag = new DAG();
        Vertex source = dag.newVertex("src", ProcessorMetaSupplier.forceTotalParallelismOne(
                ProcessorSupplier.of((SupplierEx<Processor>) () -> new EmitThenIdleSource(total))));
        Vertex transform = dag.newVertex("xform", ProcessorMetaSupplier.forceTotalParallelismOne(
                ProcessorSupplier.of((SupplierEx<Processor>) Passthrough::new)));
        Vertex sink = dag.newVertex(sinkVertexName, ProcessorMetaSupplier.forceTotalParallelismOne(
                ProcessorSupplier.of((SupplierEx<Processor>) DrainingSink::new)));
        dag.edge(Edge.between(source, transform));
        dag.edge(Edge.between(transform, sink));
        return dag;
    }

    /** Re-emits every row it receives, so the transform vertex also carries a received count. */
    private static final class Passthrough extends AbstractProcessor {
        @Override
        public boolean isCooperative() {
            return false;
        }

        @Override
        protected boolean tryProcess(int ordinal, Object item) {
            return tryEmit(item);
        }
    }

    /** Emits a fixed number of rows once, then idles forever so the streaming job stays RUNNING. */
    private static final class EmitThenIdleSource extends AbstractProcessor {
        private final int total;
        private int emitted;

        private EmitThenIdleSource(int total) {
            this.total = total;
        }

        @Override
        public boolean isCooperative() {
            return false;
        }

        @Override
        public boolean complete() {
            while (emitted < total) {
                if (!tryEmit("row-" + emitted)) {
                    return false;
                }
                emitted++;
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return true;
            }
            return false;
        }
    }

    /** Consumes every row it receives, so the source's rows all reach it and are counted. */
    private static final class DrainingSink extends AbstractProcessor {
        @Override
        public boolean isCooperative() {
            return false;
        }

        @Override
        protected boolean tryProcess(int ordinal, Object item) {
            return true;
        }
    }

    /** Polls record count until it reaches the expected value, failing if it does not within budget. */
    private static void awaitRecordCount(Engine engine, String pipelineId, long expected) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        OptionalLong last = OptionalLong.empty();
        while (System.nanoTime() < deadline) {
            last = engine.recordCount(pipelineId);
            if (last.isPresent() && last.getAsLong() == expected) {
                return;
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        throw new AssertionError("record count did not reach " + expected + " within budget; last was " + last);
    }

    /** A one-vertex streaming DAG whose only processor never completes, so the job stays RUNNING. */
    private static DAG foreverDag() {
        DAG dag = new DAG();
        dag.newVertex("forever", ProcessorMetaSupplier.forceTotalParallelismOne(
                ProcessorSupplier.of((SupplierEx<Processor>) ForeverSource::new)));
        return dag;
    }

    /** A one-vertex DAG whose only processor throws, so the job fails on its own with that cause. */
    private static DAG failingDag() {
        DAG dag = new DAG();
        dag.newVertex("boom", ProcessorMetaSupplier.forceTotalParallelismOne(
                ProcessorSupplier.of((SupplierEx<Processor>) FailingSource::new)));
        return dag;
    }

    /** Throws on its first run, so the job it belongs to fails on its own rather than being cancelled. */
    private static final class FailingSource extends AbstractProcessor {
        @Override
        public boolean isCooperative() {
            return false;
        }

        @Override
        public boolean complete() {
            throw new RuntimeException("boom in the source");
        }
    }

    /**
     * A one-vertex DAG whose only processor is a real {@link SinkProcessor} over a writer that fails
     * every batch with a coded exception -- the shape a real connector failure takes in production,
     * unlike {@link #failingDag()}'s bare {@code RuntimeException} thrown straight from a source.
     */
    private static DAG failingSinkDag() {
        DAG dag = new DAG();
        Vertex source = dag.newVertex("src", ProcessorMetaSupplier.forceTotalParallelismOne(
                ProcessorSupplier.of((SupplierEx<Processor>) EmitOneRowSource::new)));
        Vertex sink = dag.newVertex("serve.out", SinkProcessor.metaSupplier("serve.out", RefusingWriter::new));
        dag.edge(Edge.between(source, sink));
        return dag;
    }

    /** Emits exactly one row then completes, so the sink vertex gets a batch to fail on. */
    private static final class EmitOneRowSource extends AbstractProcessor {
        private boolean emitted;

        @Override
        public boolean isCooperative() {
            return false;
        }

        @Override
        public boolean complete() {
            if (!emitted) {
                if (!tryEmit(Envelope.insert(0L, "orders", Map.of("id", 1), null))) {
                    return false;
                }
                emitted = true;
            }
            return true;
        }
    }

    /** A sink writer that refuses every batch with a coded exception, as a real connector write would. */
    private static final class RefusingWriter implements SinkWriter {
        @Override
        public CompletionStage<WriteResult> write(List<Envelope> records) {
            CompletableFuture<WriteResult> failed = new CompletableFuture<>();
            failed.completeExceptionally(new TapstateException(TestWriteFailed.CODE,
                    Map.of("detail", "the target refused the batch"), null));
            return failed;
        }

        @Override
        public void close() {
        }
    }

    /** A throwaway coded error, local to this test, standing in for a real connector's error domain. */
    private enum TestWriteFailed implements TapstateErrorCode {
        CODE;

        @Override
        public String code() {
            return "test.sink-write-failed";
        }

        @Override
        public Severity severity() {
            return Severity.ERROR;
        }

        @Override
        public Set<String> placeholders() {
            return Set.of("detail");
        }
    }

    /**
     * Sleeps comfortably past the measured ~5ms window in which Hazelcast tears down a failed job's
     * live context; well beyond it, {@code job.getFuture()} can no longer yield the real cause on its
     * own, so an assertion made after this sleep only passes if the cause was captured up front.
     */
    private static void sleepPastTheTeardownWindow() {
        try {
            Thread.sleep(500);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static final class CloseHeldProcessor extends AbstractProcessor {
        static volatile CountDownLatch entered,release;
        @Override public boolean complete(){return false;}
        @Override public void close() throws Exception {
            entered.countDown();boolean interrupted=false;
            try {
                for(;;)try {if(!release.await(15,TimeUnit.SECONDS))throw new AssertionError("close was not released");return;}
                    catch(InterruptedException stopping){interrupted=true;}
            } finally {if(interrupted)Thread.currentThread().interrupt();}
        }
    }

    /** Emits nothing and never signals completion; a stand-in for an unbounded source. */
    private static final class ForeverSource extends AbstractProcessor {
        @Override
        public boolean isCooperative() {
            return false;
        }

        @Override
        public boolean complete() {
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return true;
            }
            return false;
        }
    }

    /** A one-vertex streaming DAG whose only processor, once told to end, goes on until the case lets it go. */
    private static DAG slowToEndDag() {
        DAG dag = new DAG();
        dag.newVertex("slow-to-end", ProcessorMetaSupplier.forceTotalParallelismOne(
                ProcessorSupplier.of((SupplierEx<Processor>) SlowToEndSource::new)));
        return dag;
    }

    /**
     * Emits nothing and runs until it is told to end, then goes on until the case lets it go, as a connector stuck
     * in a read that an interrupt does not reach does. A member shutting down waits for every job on it to end, so
     * this holds the shutdown open for as long as the case needs it open.
     *
     * <p>It runs on the case's own member in this JVM, so what it shares with the case is static, set afresh by
     * {@link #ready()} before a job over it is submitted.
     */
    private static final class SlowToEndSource extends AbstractProcessor {

        /** How long it goes on once told to end if the case never lets it go, so a failed case cannot hang. */
        private static final Duration HELD_AT_MOST = Duration.ofSeconds(60);

        private static volatile CountDownLatch toldToEnd;
        private static volatile CountDownLatch letGo;

        static void ready() {
            toldToEnd = new CountDownLatch(1);
            letGo = new CountDownLatch(1);
        }

        /** Returns once the job has been told to end, failing if it is not within the budget. */
        static void awaitToldToEnd() throws InterruptedException {
            if (!toldToEnd.await(15, TimeUnit.SECONDS)) {
                throw new AssertionError("the job was not told to end within budget");
            }
        }

        static void letGo() {
            letGo.countDown();
        }

        @Override
        public boolean isCooperative() {
            return false;
        }

        @Override
        public boolean complete() {
            try {
                letGo.await();
                return true;
            } catch (InterruptedException told) {
                toldToEnd.countDown();
            }
            long deadline = System.nanoTime() + HELD_AT_MOST.toNanos();
            for (long left = HELD_AT_MOST.toNanos(); left > 0; left = deadline - System.nanoTime()) {
                try {
                    if (letGo.await(left, TimeUnit.NANOSECONDS)) {
                        break;
                    }
                } catch (InterruptedException toldAgain) {
                    // The member's executors are told to stop too, which tells this again. It goes on all the same.
                }
            }
            Thread.currentThread().interrupt();
            return true;
        }
    }

    /** Asserts the operation is refused with the coded out-of-memory reason, for the pipeline it was asked for. */
    private static void refusedForWantOfMemory(ThrowingCallable operation) {
        assertThatThrownBy(operation)
                .isInstanceOfSatisfying(TapstateException.class, coded -> {
                    assertThat(coded.code().code()).isEqualTo("TS0440009");
                    assertThat(coded.args()).containsEntry("pipeline", "orders-pipe");
                });
    }

    /** Polls the job until it reaches the expected status, failing if it does not within the budget. */
    private static void awaitStatus(Job job, JobStatus expected) {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        JobStatus last = null;
        while (System.nanoTime() < deadline) {
            last = job.getStatus();
            if (last == expected) {
                return;
            }
            try {
                Thread.sleep(25);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        throw new AssertionError("job did not reach " + expected + " within budget; last status was " + last);
    }
}
