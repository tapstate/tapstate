package io.tapstate.app;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.Job;
import com.hazelcast.map.IMap;
import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.Settings;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.ViewBlock;
import io.tapstate.core.model.WriteMode;
import io.tapstate.runtime.engine.nest.NestSettings;
import io.tapstate.runtime.probe.PipelinePreviewEvent;
import io.tapstate.runtime.probe.PipelinePreviewRequest;
import io.tapstate.spi.store.StorePort;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.clearInvocations;

class BoundedPipelinePreviewExecutorTest {

    @Test
    void expiredRequestEmitsOneDeadlineFailureWithoutSubmittingWorkOrAcquiringALease() throws Exception {
        Instant deadline = Instant.parse("2026-01-01T00:00:01Z");
        HazelcastInstance member = mock(HazelcastInstance.class);
        IMap<String, String> leases = mock(IMap.class);
        when(member.<String, String>getMap(BoundedPipelinePreviewExecutor.LEASE_MAP)).thenReturn(leases);
        ExecutorService workers = mock(ExecutorService.class);
        BoundedPipelinePreviewExecutor executor = new BoundedPipelinePreviewExecutor(
                unusedStore(), connectorId -> null, member, NestSettings.defaults(),
                Clock.fixed(deadline, ZoneOffset.UTC), workers);
        clearInvocations(member);
        try {
            var stream = executor.preview(new PipelinePreviewRequest(
                    "run-expired", "author", "pipeline", "output", 3, "sample", "candidate-hash",
                    List.of("not: a tapstate resource"), deadline));

            PipelinePreviewEvent failed = stream.next();
            assertThat(failed.kind()).isEqualTo("run.failed");
            assertThat(failed.payload()).containsEntry("code", ActuationError.PREVIEW_REFUSED.code())
                    .containsEntry("reason", "the preview exceeded its 45 second execution deadline");
            assertThat(stream.next()).isNull();
            stream.cancel();
            assertThat(stream.next()).isNull();
            verifyNoInteractions(workers, member, leases);
        } finally {
            executor.close();
        }
    }

    @Test
    void preservesACodedFailureUnderANonConcurrentCauseWrapper() {
        TapstateException coded = new TapstateException(
                ActuationError.PREVIEW_REFUSED, Map.of("reason", "expected"), null);

        TapstateException found = BoundedPipelinePreviewExecutor.codedCause(
                new IllegalStateException("wrapper", coded));

        assertThat(found).isSameAs(coded);
    }

    @Test
    void causeTraversalStopsAtAnIdentityCycle() {
        IllegalStateException first = new IllegalStateException("first");
        IllegalArgumentException second = new IllegalArgumentException("second");
        first.initCause(second);
        second.initCause(first);

        assertThat(BoundedPipelinePreviewExecutor.codedCause(first)).isNull();
    }

    @Test
    void failureIsNotPublishedWhileItsPipelineLeaseIsStillBeingReleased() throws Exception {
        HazelcastInstance member = member("preview-lease-release");
        HazelcastInstance observedMember = spy(member);
        IMap<String, String> leases = member.getMap(BoundedPipelinePreviewExecutor.LEASE_MAP);
        IMap<String, String> observedLeases = spy(leases);
        when(observedMember.<String, String>getMap(BoundedPipelinePreviewExecutor.LEASE_MAP))
                .thenReturn(observedLeases);
        CountDownLatch releasing = new CountDownLatch(1);
        CountDownLatch allowRelease = new CountDownLatch(1);
        doAnswer(invocation -> {
            releasing.countDown();
            if (!allowRelease.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("the test did not allow the preview lease to be released");
            }
            return leases.remove(invocation.getArgument(0), invocation.getArgument(1));
        }).when(observedLeases).remove(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
        BoundedPipelinePreviewExecutor executor = executor(observedMember);
        try {
            var stream = executor.preview(new PipelinePreviewRequest(
                    "run-release", "author", "pipeline", "output", 3, "sample", "candidate-hash",
                    List.of("not: a tapstate resource"), Instant.now().plusSeconds(30)));

            assertThat(releasing.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(leases.size()).isEqualTo(1);
            java.util.concurrent.BlockingQueue<PipelinePreviewEvent> events = getField(stream, "events");
            assertThat(events).isEmpty();

            allowRelease.countDown();
            assertThat(stream.next().kind()).isEqualTo("run.failed");
            assertThat(leases.size()).isZero();
        } finally {
            allowRelease.countDown();
            executor.close();
            member.shutdown();
        }
    }

    @Test
    void interruptedCleanupWaitPreservesTheWorkerInterruptAndDefersMapCleanup() throws Exception {
        HazelcastInstance member = member("preview-interrupted-cleanup");
        BoundedPipelinePreviewExecutor executor = executor(member);
        CompletableFuture<Void> completion = new CompletableFuture<>() {
            @Override
            public Void get(long timeout, TimeUnit unit)
                    throws InterruptedException, ExecutionException, TimeoutException {
                Thread.currentThread().interrupt();
                return super.get(timeout, unit);
            }
        };
        try {
            Object stream = stream(executor);
            Job active = mock(Job.class);
            when(active.getFuture()).thenReturn(completion);
            AtomicReference<Job> runningJob = getField(stream, "job");
            runningJob.set(active);
            String inputMap = getField(stream, "inputMapName");
            member.<String, String>getMap(inputMap).put("sentinel", "still-owned-by-the-job");

            try {
                invoke(stream, "execute", new Class<?>[0]);
            } catch (CancellationException interruptedEmission) {
                // Restoring interruption also prevents the event queue from blocking this worker.
            }

            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            verify(active).cancel();
            Thread.interrupted();
            Map<String, String> waitingRows = member.getMap(inputMap);
            assertThat(waitingRows).containsEntry("sentinel", "still-owned-by-the-job");
            completion.complete(null);
            Map<String, String> cleanedRows = member.getMap(inputMap);
            assertThat(cleanedRows).isEmpty();
        } finally {
            Thread.interrupted();
            completion.complete(null);
            executor.close();
            member.shutdown();
        }
    }

    @Test
    void invalidCandidateEmitsSafeFailureAndReleasesItsPipelineLease() throws Exception {
        HazelcastProperties properties = new HazelcastProperties();
        properties.setClusterName("preview-executor-test-" + UUID.randomUUID());
        properties.setMemberPort(0);
        Config config = HazelcastConfiguration.memberConfig(properties);
        config.getNetworkConfig().setPort(0).setPortAutoIncrement(false);
        HazelcastInstance member = Hazelcast.newHazelcastInstance(config);
        BoundedPipelinePreviewExecutor executor = new BoundedPipelinePreviewExecutor(
                unusedStore(), (ConnectorProvisioner) connectorId -> null, member, NestSettings.defaults(),
                java.time.Clock.systemUTC());
        try {
            var stream = executor.preview(new PipelinePreviewRequest(
                    "run-invalid", "author", "pipeline", "output", 3, "sample", "candidate-hash",
                    List.of("not: a tapstate resource"), Instant.now().plusSeconds(10)));
            PipelinePreviewEvent failed = stream.next();
            assertThat(failed.kind()).isEqualTo("run.failed");
            assertThat(failed.payload()).containsKeys("code", "reason");
            assertThat(failed.payload().get("code")).isEqualTo("TS0010001");
            // Stream exhaustion observes worker finalization; the queued failure event does not.
            assertThat(stream.next()).isNull();
            assertThat(member.<String, String>getMap(BoundedPipelinePreviewExecutor.LEASE_MAP).size()).isZero();
        } finally {
            executor.close();
            member.shutdown();
        }
    }

    @Test
    void completionAfterTheInitialCheckDoesNotInventAnotherDeadlineFailure() throws Exception {
        HazelcastInstance member = member("preview-finished-during-poll");
        CountDownLatch startWorker = new CountDownLatch(1);
        CountDownLatch workerFinished = new CountDownLatch(1);
        ThreadPoolExecutor workers = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(1), Thread.ofPlatform().name("preview-finish-control").factory()) {
            @Override
            protected void beforeExecute(Thread thread, Runnable task) {
                try {
                    if (!startWorker.await(5, TimeUnit.SECONDS)) {
                        throw new AssertionError("the consumer did not release the preview worker");
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError("the preview worker was interrupted before release", interrupted);
                }
            }

            @Override
            protected void afterExecute(Runnable task, Throwable failure) {
                workerFinished.countDown();
            }
        };
        Instant deadline = Instant.parse("2026-01-01T00:00:01Z");
        AtomicBoolean admitted = new AtomicBoolean();
        AtomicBoolean consumerRead = new AtomicBoolean();
        Clock clock = mock(Clock.class);
        when(clock.instant()).thenAnswer(ignored -> {
            if (admitted.compareAndSet(false, true)) {
                return deadline.minusSeconds(1);
            }
            if (consumerRead.compareAndSet(false, true)) {
                // next() has passed its initial finished check. Finish the worker before the empty poll.
                startWorker.countDown();
                assertThat(workerFinished.await(5, TimeUnit.SECONDS)).isTrue();
                return deadline.minusNanos(1);
            }
            // The worker reaches its deadline without publishing an event, then finalizes the stream.
            return deadline;
        });
        BoundedPipelinePreviewExecutor executor = new BoundedPipelinePreviewExecutor(
                unusedStore(), (ConnectorProvisioner) connectorId -> null, member, NestSettings.defaults(),
                clock, workers);
        try {
            var stream = executor.preview(new PipelinePreviewRequest(
                    "run-exhausted", "author", "pipeline", "output", 3, "sample", "candidate-hash",
                    List.of("not: a tapstate resource"), deadline));

            assertThat(stream.next()).isNull();
            assertThat(member.<String, String>getMap(BoundedPipelinePreviewExecutor.LEASE_MAP).size()).isZero();
            assertThat(stream.next()).isNull();
        } finally {
            startWorker.countDown();
            try {
                executor.close();
                assertThat(workers.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            } finally {
                member.shutdown();
            }
        }
    }

    @Test
    void validCandidateWithoutBoundedSourceFailsBeforeJetAndCleansTemporaryState() throws Exception {
        HazelcastInstance member = member("preview-executor-no-source");
        InMemoryStorePort store = new InMemoryStorePort();
        BoundedPipelinePreviewExecutor executor = new BoundedPipelinePreviewExecutor(
                store, (ConnectorProvisioner) connectorId -> null, member, NestSettings.defaults(),
                java.time.Clock.systemUTC());
        store.artifacts().save(new io.tapstate.core.model.SourceResource("missing_source", null, "test", Map.of(),
                io.tapstate.core.model.SourceMode.CDC, null, null, null));
        PipelineResource pipeline = new PipelineResource("pipeline", null,
                List.of(SourceRef.spec("missing_source", true)), List.of(),
                new ViewBlock.Inline("view", FromRef.literal("missing_source.orders"), "id", null),
                null, null, null);
        String canonical = new io.tapstate.core.model.canonical.CanonicalWriter().write(pipeline);
        try {
            var stream = executor.preview(new PipelinePreviewRequest("run-no-source", "author", "pipeline", "view",
                    1, "sample", "candidate-hash", List.of(canonical), Instant.now().plusSeconds(10)));

            PipelinePreviewEvent failed = stream.next();
            assertThat(failed.kind()).isEqualTo("run.failed");
            assertThat(failed.payload()).containsKeys("code", "reason");
            // Stream exhaustion observes worker finalization; the queued failure event does not.
            assertThat(stream.next()).isNull();
            assertThat(member.<String, String>getMap(BoundedPipelinePreviewExecutor.LEASE_MAP).size()).isZero();
        } finally {
            executor.close();
            member.shutdown();
        }
    }

    @Test
    void boundsAndPrunesTheChosenOutputAndBuildsTraceDiagnostics() throws Exception {
        HazelcastInstance member = member("preview-executor-helpers");
        BoundedPipelinePreviewExecutor executor = executor(member);
        try {
            Object stream = stream(executor);
            PipelineResource pipeline = pipeline();
            PipelineResource selected = invoke(stream, "selectOutput", new Class<?>[] {PipelineResource.class,
                    String.class}, pipeline, "sync_out");
            assertThat(selected.view()).isNull();
            assertThat(((ServeBlock.Inline) selected.serve()).sync()).hasSize(1);
            assertThatThrownBy(() -> invoke(stream, "selectOutput", new Class<?>[] {PipelineResource.class,
                    String.class}, pipeline, "unknown")).isInstanceOf(TapstateException.class);

            PipelineResource pruned = invoke(stream, "pruneToOutput", new Class<?>[] {PipelineResource.class},
                    pipeline);
            assertThat(pruned.transforms()).extracting(Step::id).containsExactly("needed");
            PipelineResource isolated = invoke(stream, "isolatedPipeline", new Class<?>[] {PipelineResource.class},
                    pipeline);
            assertThat(isolated.id()).startsWith(".preview_");
            Settings bounded = invoke(stream, "boundedSettings", new Class<?>[] {Settings.class},
                    new Settings(null, 2_000, 8, "daily", null, "latest"));
            assertThat(bounded.batchSize()).isEqualTo(256);
            assertThat(bounded.parallelism()).isEqualTo(1);
            assertThat(bounded.schedule()).isNull();
            assertThat(((Settings) invoke(stream, "boundedSettings", new Class<?>[] {Settings.class}, (Object) null))
                    .batchSize()).isEqualTo(256);

            String traceMap = getField(stream, "traceMapName");
            member.<String, String>getMap(traceMap).put("1", JsonWriter.write(Map.of(
                    "nodeId", "needed", "inputAlias", "root", "rowsSeen", 4, "pointerPatterns", List.of("/id"))));
            member.<String, String>getMap(traceMap).put("2", JsonWriter.write(Map.of(
                    "nodeId", "needed", "rowsSeen", 3, "sampleBytes", 18, "truncated", false,
                    "pointerPatterns", List.of("/total"), "pointerPatternsComplete", true)));
            member.<String, String>getMap(traceMap).put("3", JsonWriter.write(Map.of(
                    "nodeId", "needed", "sample", Map.of("id", "one"))));
            List<Map<String, Object>> trace = invoke(stream, "readTrace", new Class<?>[] {PipelineResource.class},
                    pruned);
            assertThat(trace).singleElement().satisfies(node -> {
                assertThat(node).containsEntry("inputRows", 4L).containsEntry("outputRows", 3L)
                        .containsEntry("droppedRows", 1L).containsEntry("sampleCount", 1)
                        .containsEntry("pointerPatterns", List.of("/total"));
            });
        } finally {
            executor.close();
            member.shutdown();
        }
    }

    @Test
    void stagesBoundedInputsReadsOrderedDocumentsAndBuildsSafeFailurePayloads() throws Exception {
        HazelcastInstance member = member("preview-executor-data-helpers");
        BoundedPipelinePreviewExecutor executor = executor(member);
        try {
            Object stream = stream(executor);
            String resultMapName = getField(stream, "resultMapName");
            member.<String, String>getMap(resultMapName).put("b", PreviewDocumentStorage.encode(Map.of("id", 2)));
            member.<String, String>getMap(resultMapName).put("a", PreviewDocumentStorage.encode(Map.of("id", 1)));
            assertThat((List<Map<String, Object>>) invoke(stream, "readDocuments", new Class<?>[0]))
                    .containsExactly(Map.of("id", 1L), Map.of("id", 2L));

            member.getMap(resultMapName).clear();
            member.<String, String>getMap(resultMapName).put("expanded:[1,0]",
                    PreviewDocumentStorage.encode(Map.of("_id", "parent", "position", 0L)));
            var target = new io.tapstate.spi.sink.TargetTable("rows", List.of());
            var plan = new io.tapstate.adapters.pdk.TargetIdentityPlan("automatic", "generated-target-identity",
                    target, "_id", "original_id", List.of("original_id", "position"));
            var resolved = new StoreBackedTargetIdentities.Resolved(null, "expanded", plan);
            assertThat((List<Map<String, Object>>) invoke(stream, "readDocuments", new Class<?>[0]))
                    .containsExactly(Map.of("_id", "parent", "position", 0L));
            assertThat((List<Map<String, Object>>) invoke(stream, "readDocuments", new Class<?>[] {List.class}, List.of(resolved)))
                    .containsExactly(Map.of("original_id", "parent", "position", 0L));

            member.getMap(resultMapName).clear();
            member.<String, String>getMap(resultMapName).put("expanded:[2,0]", PreviewDocumentStorage.encode(Map.of(
                    "_id", new io.tapstate.core.event.ConvertedValue("012345678901234567890123", "ObjectId"),
                    "created", new io.tapstate.core.event.ConvertedValue(new io.tapdata.entity.schema.value.DateTime(
                            java.time.Instant.parse("2026-10-02T00:00:00Z")), "timestamp"))));
            List<Map<String, Object>> logical = invoke(stream, "readLogicalDocuments", new Class<?>[0]);
            assertThat(logical.getFirst()).containsEntry("_id", "012345678901234567890123")
                    .containsEntry("created", "2026-10-02T00:00:00Z");
            assertThat(io.tapstate.core.event.EventJsonValues.encodedSize(logical, 4096)).isLessThan(4096);

            assertThatThrownBy(() -> invoke(stream, "stageSampleInputs", new Class<?>[] {Map.class}, Map.of()))
                    .isInstanceOf(TapstateException.class);
            Envelope row = Envelope.read(1L, "orders", Map.of("id", 1), Map.of());
            invoke(stream, "stageSampleInputs", new Class<?>[] {Map.class}, Map.of("orders", List.of(row)));
            String inputMapName = getField(stream, "inputMapName");
            assertThat(member.getMap(inputMapName).get("orders")).isInstanceOf(
                    io.tapstate.runtime.engine.FiniteEnvelopeSourceProcessor.Sample.class);

            Map<String, Object> coded = invoke(stream, "failurePayload", new Class<?>[] {Throwable.class},
                    new TapstateException(ActuationError.PREVIEW_REFUSED, Map.of("reason", "coded reason"), null));
            assertThat(coded).containsEntry("reason", "coded reason");
            Map<String, Object> revisionConflict = invoke(stream, "failurePayload", new Class<?>[] {Throwable.class},
                    new TapstateException(io.tapstate.control.core.PipelineDraftError.REVISION_CONFLICT, Map.of("id", "orders"), null));
            assertThat(revisionConflict)
                    .containsEntry("code", io.tapstate.control.core.PipelineDraftError.REVISION_CONFLICT.code())
                    .containsEntry("params", Map.of("id", "orders"))
                    .containsEntry("reason", io.tapstate.messages.MessageCatalog.bundled()
                            .render(io.tapstate.control.core.PipelineDraftError.REVISION_CONFLICT, Map.of("id", "orders")).message());
            Map<String, Object> generic = invoke(stream, "failurePayload", new Class<?>[] {Throwable.class},
                    new IllegalArgumentException("internal detail"));
            assertThat(generic).containsEntry("reason", "the preview could not be completed safely")
                    .doesNotContainValue("internal detail");
            assertThat((String) invoke(stream, "exceptionTypes", new Class<?>[] {Throwable.class},
                    new IllegalStateException("outer", new IllegalArgumentException("inner"))))
                    .contains("IllegalStateException", "IllegalArgumentException");
        } finally {
            executor.close();
            member.shutdown();
        }
    }

    @Test
    void failurePayloadRendersCodedDiagnosticsSolutionsAndRedactsCredentials() throws Exception {
        HazelcastInstance member = member("preview-executor-coded-diagnostics");
        BoundedPipelinePreviewExecutor executor = executor(member);
        try {
            Object stream = stream(executor);
            Map<String, Object> nestParams = Map.of(
                    "embedPath", "orders",
                    "fields", "case_no",
                    "parentKey", "hospital_code, case_no");
            Map<String, Object> nestFailure = invoke(stream, "failurePayload", new Class<?>[] {Throwable.class},
                    new TapstateException(io.tapstate.runtime.engine.nest.NestError.EMBED_TARGET_NOT_PARENT_KEY,
                            nestParams, null));
            var expectedNest = io.tapstate.messages.MessageCatalog.bundled()
                    .render(io.tapstate.runtime.engine.nest.NestError.EMBED_TARGET_NOT_PARENT_KEY, nestParams);
            assertThat(nestFailure)
                    .containsEntry("code", "TS0490002")
                    .containsEntry("reason", expectedNest.message())
                    .containsEntry("solution", expectedNest.solution())
                    .containsEntry("params", nestParams);

            Map<String, Object> numericParams = Map.of("vertices", 33, "limit", 32);
            Map<String, Object> numericFailure = invoke(stream, "failurePayload", new Class<?>[] {Throwable.class},
                    new TapstateException(io.tapstate.runtime.engine.nest.NestError.RESOLVER_VERTEX_LIMIT_EXCEEDED,
                            numericParams, null));
            var expectedNumeric = io.tapstate.messages.MessageCatalog.bundled()
                    .render(io.tapstate.runtime.engine.nest.NestError.RESOLVER_VERTEX_LIMIT_EXCEEDED,
                            Map.of("vertices", "33", "limit", "32"));
            assertThat(numericFailure)
                    .containsEntry("code", "TS0490010")
                    .containsEntry("reason", expectedNumeric.message())
                    .containsEntry("solution", expectedNumeric.solution())
                    .containsEntry("params", Map.of("vertices", "33", "limit", "32"));

            Map<String, Object> wrapped = invoke(stream, "failurePayload", new Class<?>[] {Throwable.class},
                    new IllegalStateException("wrapper",
                            new TapstateException(io.tapstate.core.dsl.aggregate.AggregateError.KEY_REQUIRED,
                                    Map.of("step", "totals", "from", "orders"), null)));
            var expectedAggregate = io.tapstate.messages.MessageCatalog.bundled()
                    .render(io.tapstate.core.dsl.aggregate.AggregateError.KEY_REQUIRED,
                            Map.of("step", "totals", "from", "orders"));
            assertThat(wrapped)
                    .containsEntry("code", "TS0500003")
                    .containsEntry("reason", expectedAggregate.message())
                    .containsEntry("solution", expectedAggregate.solution())
                    .containsEntry("params", Map.of("step", "totals", "from", "orders"));

            Map<String, Object> redacted = invoke(stream, "failurePayload", new Class<?>[] {Throwable.class},
                    new TapstateException(io.tapstate.adapters.pdk.ConnectorError.READ_FAILED,
                            Map.of("connector", "mongodb",
                                    "detail", "failed on mongodb://admin:supersecret@db.internal:27017/app\n\tat Driver.read(Driver.java:10)"),
                            null));
            assertThat(redacted).containsEntry("code", "TS0060028");
            assertThat(String.valueOf(redacted.get("reason")))
                    .doesNotContain("supersecret")
                    .doesNotContain("Driver.read")
                    .contains("<redacted>");
            assertThat(String.valueOf(redacted.get("params")))
                    .doesNotContain("supersecret")
                    .doesNotContain("Driver.read");
            assertThat(redacted).containsKey("solution");

            Map<String, Object> refusedWithSecret = invoke(stream, "failurePayload", new Class<?>[] {Throwable.class},
                    new TapstateException(ActuationError.PREVIEW_REFUSED,
                            Map.of("reason", "cannot reach mongodb://admin:topsecret@db.internal:27017/app\nstack"), null));
            assertThat(refusedWithSecret)
                    .containsEntry("code", ActuationError.PREVIEW_REFUSED.code())
                    .doesNotContainKey("params");
            assertThat(String.valueOf(refusedWithSecret.get("reason")))
                    .doesNotContain("topsecret")
                    .doesNotContain("stack")
                    .contains("<redacted>");

            Map<String, Object> refusedBlank = invoke(stream, "failurePayload", new Class<?>[] {Throwable.class},
                    new TapstateException(ActuationError.PREVIEW_REFUSED, Map.of("reason", "   "), null));
            assertThat(refusedBlank)
                    .containsEntry("code", ActuationError.PREVIEW_REFUSED.code())
                    .containsEntry("reason", "the preview could not be completed safely");

            Map<String, Object> zeroParams = invoke(stream, "failurePayload", new Class<?>[] {Throwable.class},
                    new TapstateException(io.tapstate.control.core.ControlError.PREVIEW_OVERLOADED, Map.of(), null));
            var expectedZero = io.tapstate.messages.MessageCatalog.bundled()
                    .render(io.tapstate.control.core.ControlError.PREVIEW_OVERLOADED, Map.of());
            assertThat(zeroParams)
                    .containsEntry("code", io.tapstate.control.core.ControlError.PREVIEW_OVERLOADED.code())
                    .containsEntry("reason", expectedZero.message())
                    .containsEntry("solution", expectedZero.solution())
                    .containsEntry("params", Map.of());

            Map<String, Object> incompletePlaceholders = invoke(stream, "failurePayload", new Class<?>[] {Throwable.class},
                    new TapstateException(io.tapstate.runtime.engine.nest.NestError.EMBED_TARGET_NOT_PARENT_KEY,
                            Map.of("embedPath", "orders"), null));
            assertThat(incompletePlaceholders)
                    .containsEntry("code", "TS0490002")
                    .containsEntry("reason", "the preview could not be completed safely")
                    .doesNotContainKey("params");

            String overlong = "jdbc:mysql://root:dbsecret@10.0.0.1:3306/his " + "a".repeat(600) + "\r\nsecond-line";
            Map<String, Object> sanitizedJdbc = invoke(stream, "failurePayload", new Class<?>[] {Throwable.class},
                    new TapstateException(ActuationError.PREVIEW_REFUSED, Map.of("reason", overlong), null));
            assertThat(String.valueOf(sanitizedJdbc.get("reason")))
                    .doesNotContain("dbsecret")
                    .doesNotContain("second-line")
                    .contains("jdbc:mysql://<redacted>@10.0.0.1:3306/his")
                    .endsWith(" ...");

            Map<String, Object> carriageReturnOnly = invoke(stream, "failurePayload", new Class<?>[] {Throwable.class},
                    new TapstateException(ActuationError.PREVIEW_REFUSED,
                            Map.of("reason", "first line\rsecond line"), null));
            assertThat(carriageReturnOnly)
                    .containsEntry("reason", "first line ...");

            Map<String, Object> singleLineOverlong = invoke(stream, "failurePayload", new Class<?>[] {Throwable.class},
                    new TapstateException(ActuationError.PREVIEW_REFUSED,
                            Map.of("reason", "x".repeat(600)), null));
            Map<String, Object> exactLimit = invoke(stream, "failurePayload", new Class<?>[] {Throwable.class},
                    new TapstateException(ActuationError.PREVIEW_REFUSED,
                            Map.of("reason", "x".repeat(512)), null));
            Map<String, Object> nearLimitMultiline = invoke(stream, "failurePayload", new Class<?>[] {Throwable.class},
                    new TapstateException(ActuationError.PREVIEW_REFUSED,
                            Map.of("reason", "a".repeat(510) + "\nsecond-line"), null));
            Map<String, Object> scriptCredentials = invoke(stream, "failurePayload", new Class<?>[] {Throwable.class},
                    new TapstateException(io.tapstate.adapters.transform.TransformError.SCRIPT_OUTPUT_INVALID,
                            Map.of("detail", "output op 'password=sentinel {\"password\":\"json-secret\","
                                    + " \"api_key\": \"key-123\", \"Authorization\": \"Bearer jwt-secret\"}' is invalid"),
                            null));
            long startedNanos = System.nanoTime();
            Map<String, Object> longLetters = invoke(stream, "failurePayload", new Class<?>[] {Throwable.class},
                    new TapstateException(io.tapstate.adapters.transform.TransformError.SCRIPT_OUTPUT_INVALID,
                            Map.of("detail", "A".repeat(50_000)), null));
            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos);
            @SuppressWarnings("unchecked")
            Map<String, Object> longParams = (Map<String, Object>) longLetters.get("params");

            org.assertj.core.api.SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(String.valueOf(singleLineOverlong.get("reason")))
                        .hasSize(512)
                        .endsWith(" ...");
                softly.assertThat(String.valueOf(exactLimit.get("reason")))
                        .hasSize(512)
                        .isEqualTo("x".repeat(512));
                softly.assertThat(String.valueOf(nearLimitMultiline.get("reason")))
                        .hasSize(512)
                        .doesNotContain("second-line")
                        .endsWith(" ...");
                softly.assertThat(String.valueOf(scriptCredentials.get("reason")))
                        .doesNotContain("sentinel", "json-secret", "key-123", "jwt-secret")
                        .contains("<redacted>");
                softly.assertThat(String.valueOf(scriptCredentials.get("params")))
                        .doesNotContain("sentinel", "json-secret", "key-123", "jwt-secret")
                        .contains("<redacted>");
                softly.assertThat(elapsedMillis).isLessThan(500L);
                softly.assertThat(String.valueOf(longParams.get("detail")))
                        .hasSize(512)
                        .endsWith(" ...");
            });
        } finally {
            executor.close();
            member.shutdown();
        }
    }

    @Test
    void invalidNestTopologyFailsBeforeSourceSamplingWithCodedReasonAndSolution() throws Exception {
        HazelcastInstance member = member("preview-executor-nest-preflight");
        InMemoryStorePort store = new InMemoryStorePort();
        store.artifacts().save(new io.tapstate.core.model.SourceResource("his_src", null, "mysql", Map.of("host", "h"),
                io.tapstate.core.model.SourceMode.CDC,
                List.of(io.tapstate.core.model.TableRef.literal("cases"),
                        io.tapstate.core.model.TableRef.literal("items")),
                null, null));
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("his_src", "mysql", 1L,
                new io.tapstate.spi.store.SourceModel(List.of(
                        new io.tapstate.spi.store.SourceTable("cases", List.of(
                                new io.tapstate.spi.store.SourceField("hospital_code", "varchar", io.tapstate.core.common.TapstateType.STRING),
                                new io.tapstate.spi.store.SourceField("case_no", "varchar", io.tapstate.core.common.TapstateType.STRING)),
                                List.of("hospital_code", "case_no"), List.of()),
                        new io.tapstate.spi.store.SourceTable("items", List.of(
                                new io.tapstate.spi.store.SourceField("id", "bigint", io.tapstate.core.common.TapstateType.INT64),
                                new io.tapstate.spi.store.SourceField("case_no", "varchar", io.tapstate.core.common.TapstateType.STRING)),
                                List.of("id"), List.of())))));
        io.tapstate.core.model.Embed childEmbed = new io.tapstate.core.model.Embed(
                "i", Map.of("case_no", "case_no"), io.tapstate.core.model.EmbedAs.ARRAY,
                "items", null, null, null, null, null);
        Step nestStep = Step.inline("case_tree",
                FromClause.aliases(Map.of("c", FromRef.literal("his_src.cases"), "i", FromRef.literal("his_src.items"))),
                new TransformBody.Nest(null, null, new io.tapstate.core.model.NestRoot(
                        "c", List.of("hospital_code", "case_no"), null, null, List.of(childEmbed))),
                null);
        PipelineResource pipeline = new PipelineResource("his_pipeline", null,
                List.of(SourceRef.spec("his_src", true)), List.of(nestStep),
                new ViewBlock.Inline("case_view", FromRef.literal("case_tree"), "case_no", null),
                null, null, null);
        String canonical = new io.tapstate.core.model.canonical.CanonicalWriter().write(pipeline);

        var connectorCalls = new java.util.concurrent.atomic.AtomicInteger();
        ConnectorProvisioner countingProvisioner = connectorId -> {
            connectorCalls.incrementAndGet();
            throw new AssertionError("source connector must not be opened before topology validation");
        };
        io.tapstate.spi.capture.BoundedSnapshotQueryPort snapshotQueries =
                mock(io.tapstate.spi.capture.BoundedSnapshotQueryPort.class);
        BoundedPipelinePreviewExecutor executor = new BoundedPipelinePreviewExecutor(
                store, countingProvisioner, member, NestSettings.defaults(), java.time.Clock.systemUTC(),
                snapshotQueries);
        try {
            var stream = executor.preview(new PipelinePreviewRequest(
                    "run-invalid-nest", "author", "his_pipeline", "case_view", 5, "sample-invalid-nest",
                    "candidate-hash", List.of(canonical), Instant.now().plusSeconds(10)));

            PipelinePreviewEvent failed = stream.next();
            assertThat(failed).isNotNull();
            assertThat(failed.kind()).isEqualTo("run.failed");
            Map<String, Object> expectedParams = Map.of(
                    "embedPath", "items",
                    "fields", "case_no",
                    "parentKey", "hospital_code, case_no");
            var expected = io.tapstate.messages.MessageCatalog.bundled()
                    .render(io.tapstate.runtime.engine.nest.NestError.EMBED_TARGET_NOT_PARENT_KEY, expectedParams);
            assertThat(failed.payload())
                    .containsEntry("code", "TS0490002")
                    .containsEntry("reason", expected.message())
                    .containsEntry("solution", expected.solution())
                    .containsEntry("params", expectedParams);
            assertThat(stream.next()).isNull();
            assertThat(connectorCalls).hasValue(0);
            verifyNoInteractions(snapshotQueries);
            Map<String, String> leases = member.getMap(BoundedPipelinePreviewExecutor.LEASE_MAP);
            assertThat(leases).isEmpty();
        } finally {
            executor.close();
            member.shutdown();
        }
    }

    @Test
    void validCompositeKeyNestPreviewCompletesAfterPreSampleTopologyValidation() throws Exception {
        HazelcastInstance member = member("preview-executor-nest-happy");
        InMemoryStorePort store = new InMemoryStorePort();
        store.artifacts().save(new io.tapstate.core.model.SourceResource("his_src", null, "mysql", Map.of("host", "h"),
                io.tapstate.core.model.SourceMode.CDC,
                List.of(io.tapstate.core.model.TableRef.literal("cases"),
                        io.tapstate.core.model.TableRef.literal("items")),
                null, null));
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("his_src", "mysql", 1L,
                new io.tapstate.spi.store.SourceModel(List.of(
                        new io.tapstate.spi.store.SourceTable("cases", List.of(
                                new io.tapstate.spi.store.SourceField("hospital_code", "varchar", io.tapstate.core.common.TapstateType.STRING),
                                new io.tapstate.spi.store.SourceField("case_no", "varchar", io.tapstate.core.common.TapstateType.STRING),
                                new io.tapstate.spi.store.SourceField("patient", "varchar", io.tapstate.core.common.TapstateType.STRING)),
                                List.of("hospital_code", "case_no"), List.of()),
                        new io.tapstate.spi.store.SourceTable("items", List.of(
                                new io.tapstate.spi.store.SourceField("id", "bigint", io.tapstate.core.common.TapstateType.INT64),
                                new io.tapstate.spi.store.SourceField("hospital_code", "varchar", io.tapstate.core.common.TapstateType.STRING),
                                new io.tapstate.spi.store.SourceField("case_no", "varchar", io.tapstate.core.common.TapstateType.STRING),
                                new io.tapstate.spi.store.SourceField("sku", "varchar", io.tapstate.core.common.TapstateType.STRING)),
                                List.of("id"), List.of())))));
        Map<String, String> fullJoin = new java.util.LinkedHashMap<>();
        fullJoin.put("hospital_code", "hospital_code");
        fullJoin.put("case_no", "case_no");
        io.tapstate.core.model.Embed childEmbed = new io.tapstate.core.model.Embed(
                "i", fullJoin, io.tapstate.core.model.EmbedAs.ARRAY,
                "items", null, null, null, null, null);
        Step nestStep = Step.inline("case_tree",
                FromClause.aliases(Map.of("c", FromRef.literal("his_src.cases"), "i", FromRef.literal("his_src.items"))),
                new TransformBody.Nest(null, null, new io.tapstate.core.model.NestRoot(
                        "c", List.of("hospital_code", "case_no"), null, null, List.of(childEmbed))),
                null);
        PipelineResource pipeline = new PipelineResource("his_pipeline", null,
                List.of(SourceRef.spec("his_src", true)), List.of(nestStep),
                new ViewBlock.Inline("case_view", FromRef.literal("case_tree"), "case_no", null),
                null, null, null);
        String canonical = new io.tapstate.core.model.canonical.CanonicalWriter().write(pipeline);

        io.tapstate.spi.capture.BoundedSnapshotQueryPort stubQueries = new io.tapstate.spi.capture.BoundedSnapshotQueryPort() {
            @Override
            public String cacheIdentity(io.tapstate.spi.capture.BoundedSnapshotQueryRequest request) {
                return "stub-mysql";
            }

            @Override
            public io.tapstate.spi.capture.BoundedSnapshotQueryResult query(
                    io.tapstate.spi.capture.BoundedSnapshotQueryRequest request) {
                if ("cases".equals(request.table().name())) {
                    return new io.tapstate.spi.capture.BoundedSnapshotQueryResult(
                            List.of(Envelope.read(1L, "cases",
                                    Map.of("hospital_code", "h1", "case_no", "c1", "patient", "Alice"), Map.of())),
                            true, false, true, 1, Instant.EPOCH);
                }
                return new io.tapstate.spi.capture.BoundedSnapshotQueryResult(
                        List.of(Envelope.read(2L, "items",
                                Map.of("id", 10L, "hospital_code", "h1", "case_no", "c1", "sku", "sku-a"), Map.of())),
                        true, false, true, 1, Instant.EPOCH);
            }
        };
        BoundedPipelinePreviewExecutor executor = new BoundedPipelinePreviewExecutor(
                store, connectorId -> null, member, NestSettings.defaults(), java.time.Clock.systemUTC(),
                stubQueries);
        try {
            var stream = executor.preview(new PipelinePreviewRequest(
                    "run-valid-nest", "author", "his_pipeline", "case_view", 5, null,
                    "candidate-hash", List.of(canonical), Instant.now().plusSeconds(30)));

            List<PipelinePreviewEvent> events = new java.util.ArrayList<>();
            PipelinePreviewEvent event;
            while ((event = stream.next()) != null) {
                events.add(event);
            }
            assertThat(events).extracting(PipelinePreviewEvent::kind)
                    .startsWith("sample.completed", "step.completed")
                    .endsWith("result.completed", "run.completed");
            PipelinePreviewEvent result = events.stream()
                    .filter(e -> "result.completed".equals(e.kind())).findFirst().orElseThrow();
            assertThat(result.payload()).containsEntry("rowCount", 1).containsEntry("rootRows", 1);
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> docs = (List<Map<String, Object>>) result.payload().get("documents");
            assertThat(docs).singleElement().satisfies(doc -> {
                assertThat(doc).containsEntry("hospital_code", "h1").containsEntry("case_no", "c1");
                assertThat((List<?>) doc.get("items")).hasSize(1);
            });
            Map<String, String> leases = member.getMap(BoundedPipelinePreviewExecutor.LEASE_MAP);
            assertThat(leases).isEmpty();
        } finally {
            executor.close();
            member.shutdown();
        }
    }

    @Test
    void decodesTraceForFilterUnwindAndJsAndIgnoresMalformedFields() throws Exception {
        HazelcastInstance member = member("preview-executor-trace-shapes");
        BoundedPipelinePreviewExecutor executor = executor(member);
        try {
            Object stream = stream(executor);
            String traceMap = getField(stream, "traceMapName");
            member.<String, String>getMap(traceMap).put("00", JsonWriter.write(Map.of("sample", Map.of())));
            member.<String, String>getMap(traceMap).put("10", JsonWriter.write(Map.of(
                    "nodeId", "filtered", "inputAlias", "root", "rowsSeen", "bad",
                    "pointerPatterns", List.of("/id", 1))));
            member.<String, String>getMap(traceMap).put("11", JsonWriter.write(Map.of(
                    "nodeId", "filtered", "rowsSeen", "bad", "sampleBytes", 12,
                    "truncated", true, "pointerPatterns", "bad", "pointerPatternsComplete", true)));
            member.<String, String>getMap(traceMap).put("12", JsonWriter.write(Map.of(
                    "nodeId", "filtered", "sample", Map.of("id", 1))));
            member.<String, String>getMap(traceMap).put("20", JsonWriter.write(Map.of(
                    "nodeId", "expanded", "inputAlias", "root", "rowsSeen", 2,
                    "pointerPatterns", "bad")));
            member.<String, String>getMap(traceMap).put("21", JsonWriter.write(Map.of(
                    "nodeId", "expanded", "rowsSeen", 4, "sampleBytes", "bad",
                    "pointerPatterns", List.of(), "pointerPatternsComplete", false)));
            member.<String, String>getMap(traceMap).put("30", JsonWriter.write(Map.of(
                    "nodeId", "scripted", "inputAlias", "root", "rowsSeen", 4,
                    "pointerPatterns", List.of("/id"))));
            member.<String, String>getMap(traceMap).put("31", JsonWriter.write(Map.of(
                    "nodeId", "scripted", "rowsSeen", 4, "sampleBytes", 24,
                    "pointerPatterns", List.of("/id"))));

            FromClause input = FromClause.list(FromRef.literal("orders"));
            PipelineResource pipeline = new PipelineResource("pipeline", null,
                    List.of(SourceRef.spec("source", true)), List.of(
                            Step.inline("filtered", input, new TransformBody.Filter("id > 0"), null),
                            Step.inline("expanded", input,
                                    new TransformBody.Unwind("items", null, false, null, null), null),
                            Step.inline("scripted", input, new TransformBody.Js("emit(record)"), null)),
                    new ViewBlock.Inline("view", FromRef.literal("filtered"), "id", null), null, null, null);

            List<Map<String, Object>> trace = invoke(stream, "readTrace", new Class<?>[] {PipelineResource.class},
                    pipeline);
            assertThat(trace).hasSize(3);
            assertThat(trace.get(0)).containsEntry("nodeId", "filtered")
                    .containsEntry("inputRows", 0L).containsEntry("outputRows", 0L)
                    .containsEntry("droppedRows", 0L).containsEntry("sampleBytes", 12L)
                    .containsEntry("truncated", true).containsEntry("pointerPatterns", List.of());
            assertThat(trace.get(1)).containsEntry("nodeId", "expanded")
                    .containsEntry("inputRows", 2L).containsEntry("fanOutRows", 2L)
                    .containsEntry("sampleBytes", 0L);
            assertThat(trace.get(2)).containsEntry("nodeId", "scripted")
                    .containsEntry("determinism", "unknown").containsEntry("inputRows", 4L);
        } finally {
            executor.close();
            member.shutdown();
        }
    }

    @Test
    void previewsGroupedAggregateInEphemeralMemoryIncludingNullGroupValues() throws Exception {
        HazelcastInstance member = member("preview-aggregate-grouped");
        InMemoryStorePort store = new InMemoryStorePort();
        store.artifacts().save(new io.tapstate.core.model.SourceResource("orders_src", null, "mysql", Map.of("host", "h"),
                io.tapstate.core.model.SourceMode.CDC, List.of(io.tapstate.core.model.TableRef.literal("orders")),
                null, null));
        store.artifacts().save(new io.tapstate.core.model.SourceResource("sales_dest", null, "mongodb", Map.of("uri", "m"),
                null, null, null, null));
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("orders_src", "mysql", 1L,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("orders", List.of(
                        new io.tapstate.spi.store.SourceField("id", "bigint", io.tapstate.core.common.TapstateType.INT64),
                        new io.tapstate.spi.store.SourceField("region", "varchar", io.tapstate.core.common.TapstateType.STRING),
                        new io.tapstate.spi.store.SourceField("status", "varchar", io.tapstate.core.common.TapstateType.STRING),
                        new io.tapstate.spi.store.SourceField("amount", "bigint", io.tapstate.core.common.TapstateType.INT64)),
                        List.of("id"), List.of())))));
        Map<String, io.tapstate.core.model.RollupField> fields = new java.util.LinkedHashMap<>();
        fields.put("order_count", io.tapstate.core.model.RollupField.of(
                io.tapstate.core.model.RollupFunction.COUNT, Boolean.TRUE, null, null, null));
        fields.put("revenue", io.tapstate.core.model.RollupField.of(
                io.tapstate.core.model.RollupFunction.SUM, "$amount", null, null, 0L));
        Step aggregate = Step.inline("by_region", FromClause.list(FromRef.literal("orders_src.orders")),
                new TransformBody.Aggregate(List.of("id"), "=after.status != 'cancelled'",
                        Map.of("region", "$region"), fields), null);
        ServeBlock.Inline serve = new ServeBlock.Inline("target", FromRef.literal("by_region"),
                List.of(new SyncElement("sales_summary", "sales_dest", WriteMode.UPSERT,
                        new io.tapstate.core.model.RenameSpec(Map.of("by_region", "sales_by_region"), null, null, null),
                        null, io.tapstate.core.model.OnFullLoad.CLEAR)), null, null);
        PipelineResource pipeline = new PipelineResource(".preview_agg", null,
                List.of(SourceRef.spec("orders_src", true)), List.of(aggregate), null, serve, null, null);

        String sampleMap = "preview.samples." + UUID.randomUUID();
        String resultMap = "preview.results." + UUID.randomUUID();
        try {
            Map<String, Object> nullRegionRow = new java.util.LinkedHashMap<>();
            nullRegionRow.put("id", 4L);
            nullRegionRow.put("region", null);
            nullRegionRow.put("status", "paid");
            nullRegionRow.put("amount", 15L);
            List<Envelope> sampleRows = List.of(
                    Envelope.read(1L, "orders", Map.of("id", 1L, "region", "EU", "status", "paid", "amount", 100L), Map.of())
                            .withOrder(new io.tapstate.core.event.SourceOrder(0, 0)),
                    Envelope.read(2L, "orders", Map.of("id", 2L, "region", "EU", "status", "paid", "amount", 50L), Map.of())
                            .withOrder(new io.tapstate.core.event.SourceOrder(0, 1)),
                    Envelope.read(3L, "orders", Map.of("id", 3L, "region", "EU", "status", "cancelled", "amount", 999L), Map.of())
                            .withOrder(new io.tapstate.core.event.SourceOrder(0, 2)),
                    Envelope.read(4L, "orders", nullRegionRow, Map.of())
                            .withOrder(new io.tapstate.core.event.SourceOrder(0, 3)));
            member.<String, io.tapstate.runtime.engine.FiniteEnvelopeSourceProcessor.Sample>getMap(sampleMap)
                    .put("orders_src", new io.tapstate.runtime.engine.FiniteEnvelopeSourceProcessor.Sample(sampleRows));

            StoreBackedDagSource dagSource = new StoreBackedDagSource(store, NestSettings.defaults(), store.artifacts());
            var dag = dagSource.previewDag(pipeline, sampleMap, resultMap, null, "preview-agg-exec");
            member.getJet().newJob(dag).join();

            Map<String, String> materialized = member.getMap(resultMap);
            assertThat(materialized).hasSize(2);
            assertThat(PreviewDocumentStorage.decode(materialized.get("by_region:[\"EU\"]")))
                    .containsEntry("region", "EU")
                    .containsEntry("order_count", 2L)
                    .containsEntry("revenue", 150L);
            assertThat(PreviewDocumentStorage.decode(materialized.get("by_region:[null]")))
                    .containsEntry("region", null)
                    .containsEntry("order_count", 1L)
                    .containsEntry("revenue", 15L);
            assertThat(dagSource.previewStateMapNames(pipeline)).isEmpty();
        } finally {
            member.getMap(sampleMap).destroy();
            member.getMap(resultMap).destroy();
            member.shutdown();
        }
    }

    @Test
    void previewsGlobalAggregateAsOneRowKeyedByStepId() throws Exception {
        HazelcastInstance member = member("preview-aggregate-global");
        InMemoryStorePort store = new InMemoryStorePort();
        store.artifacts().save(new io.tapstate.core.model.SourceResource("orders_src", null, "mysql", Map.of("host", "h"),
                io.tapstate.core.model.SourceMode.CDC, List.of(io.tapstate.core.model.TableRef.literal("orders")),
                null, null));
        store.artifacts().save(new io.tapstate.core.model.SourceResource("sales_dest", null, "mongodb", Map.of("uri", "m"),
                null, null, null, null));
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("orders_src", "mysql", 1L,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("orders", List.of(
                        new io.tapstate.spi.store.SourceField("id", "bigint", io.tapstate.core.common.TapstateType.INT64),
                        new io.tapstate.spi.store.SourceField("amount", "bigint", io.tapstate.core.common.TapstateType.INT64)),
                        List.of("id"), List.of())))));
        Map<String, io.tapstate.core.model.RollupField> fields = new java.util.LinkedHashMap<>();
        fields.put("order_count", io.tapstate.core.model.RollupField.of(
                io.tapstate.core.model.RollupFunction.COUNT, Boolean.TRUE, null, null, null));
        fields.put("revenue", io.tapstate.core.model.RollupField.of(
                io.tapstate.core.model.RollupFunction.SUM, "$amount", null, null, 0L));
        Step aggregate = Step.inline("totals", FromClause.list(FromRef.literal("orders_src.orders")),
                new TransformBody.Aggregate(List.of("id"), null, Map.of(), fields), null);
        ServeBlock.Inline serve = new ServeBlock.Inline("target", FromRef.literal("totals"),
                List.of(new SyncElement("sales_total", "sales_dest", WriteMode.UPSERT, null, null,
                        io.tapstate.core.model.OnFullLoad.CLEAR)), null, null);
        PipelineResource pipeline = new PipelineResource(".preview_global_agg", null,
                List.of(SourceRef.spec("orders_src", true)), List.of(aggregate), null, serve, null, null);

        String sampleMap = "preview.samples." + UUID.randomUUID();
        String resultMap = "preview.results." + UUID.randomUUID();
        try {
            List<Envelope> sampleRows = List.of(
                    Envelope.read(1L, "orders", Map.of("id", 1L, "amount", 40L), Map.of())
                            .withOrder(new io.tapstate.core.event.SourceOrder(0, 0)),
                    Envelope.read(2L, "orders", Map.of("id", 2L, "amount", 60L), Map.of())
                            .withOrder(new io.tapstate.core.event.SourceOrder(0, 1)));
            member.<String, io.tapstate.runtime.engine.FiniteEnvelopeSourceProcessor.Sample>getMap(sampleMap)
                    .put("orders_src", new io.tapstate.runtime.engine.FiniteEnvelopeSourceProcessor.Sample(sampleRows));

            StoreBackedDagSource dagSource = new StoreBackedDagSource(store, NestSettings.defaults(), store.artifacts());
            var dag = dagSource.previewDag(pipeline, sampleMap, resultMap, null, "preview-global-agg-exec");
            member.getJet().newJob(dag).join();

            Map<String, String> materialized = member.getMap(resultMap);
            assertThat(materialized).hasSize(1);
            assertThat(PreviewDocumentStorage.decode(materialized.get("totals:[\"totals\"]")))
                    .containsEntry("aggregate", "totals")
                    .containsEntry("order_count", 2L)
                    .containsEntry("revenue", 100L);
        } finally {
            member.getMap(sampleMap).destroy();
            member.getMap(resultMap).destroy();
            member.shutdown();
        }
    }

    @Test
    void previewsAggregateFollowedByMapAndUnwindAndRefusesDownstreamFilter() throws Exception {
        HazelcastInstance member = member("preview-aggregate-unwind");
        InMemoryStorePort store = new InMemoryStorePort();
        store.artifacts().save(new io.tapstate.core.model.SourceResource("orders_src", null, "mysql", Map.of("host", "h"),
                io.tapstate.core.model.SourceMode.CDC, List.of(io.tapstate.core.model.TableRef.literal("orders")),
                null, null));
        store.artifacts().save(new io.tapstate.core.model.SourceResource("sales_dest", null, "mongodb", Map.of("uri", "m"),
                null, null, null, null));
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("orders_src", "mysql", 1L,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("orders", List.of(
                        new io.tapstate.spi.store.SourceField("id", "bigint", io.tapstate.core.common.TapstateType.INT64),
                        new io.tapstate.spi.store.SourceField("region", "varchar", io.tapstate.core.common.TapstateType.STRING)),
                        List.of("id"), List.of())))));
        Step aggregate = Step.inline("by_region", FromClause.list(FromRef.literal("orders_src.orders")),
                new TransformBody.Aggregate(List.of("id"), null, Map.of("region", "$region"),
                        Map.of("order_count", io.tapstate.core.model.RollupField.of(
                                io.tapstate.core.model.RollupFunction.COUNT, Boolean.TRUE, null, null, null))), null);
        Step withTags = Step.inline("with_tags", FromClause.list(FromRef.literal("by_region")),
                new TransformBody.MapProjection(Map.of(
                        "tags", io.tapstate.core.model.FieldRule.computed("['tier1', 'tier2']"))), null);
        Step expanded = Step.inline("expanded", FromClause.list(FromRef.literal("with_tags")),
                new TransformBody.Unwind("tags", "tag_idx", Boolean.FALSE, null, null), null);
        ServeBlock.Inline serve = new ServeBlock.Inline("target", FromRef.literal("expanded"),
                List.of(new SyncElement("sales_tags", "sales_dest", WriteMode.UPSERT, null, null,
                        io.tapstate.core.model.OnFullLoad.CLEAR)), null, null);
        PipelineResource pipeline = new PipelineResource(".preview_agg_unwind", null,
                List.of(SourceRef.spec("orders_src", true)), List.of(aggregate, withTags, expanded),
                null, serve, null, null);

        Step having = Step.inline("having", FromClause.list(FromRef.literal("by_region")),
                new TransformBody.Filter("after.order_count > 1"), null);
        ServeBlock.Inline filteredServe = new ServeBlock.Inline("target", FromRef.literal("having"),
                List.of(new SyncElement("sales_filtered", "sales_dest", WriteMode.UPSERT, null, null,
                        io.tapstate.core.model.OnFullLoad.CLEAR)), null, null);
        PipelineResource filteredPipeline = new PipelineResource(".preview_agg_filter", null,
                List.of(SourceRef.spec("orders_src", true)), List.of(aggregate, having),
                null, filteredServe, null, null);

        String sampleMap = "preview.samples." + UUID.randomUUID();
        String resultMap = "preview.results." + UUID.randomUUID();
        try {
            List<Envelope> sampleRows = List.of(
                    Envelope.read(1L, "orders", Map.of("id", 1L, "region", "EU"), Map.of())
                            .withOrder(new io.tapstate.core.event.SourceOrder(0, 0)),
                    Envelope.read(2L, "orders", Map.of("id", 2L, "region", "EU"), Map.of())
                            .withOrder(new io.tapstate.core.event.SourceOrder(0, 1)));
            member.<String, io.tapstate.runtime.engine.FiniteEnvelopeSourceProcessor.Sample>getMap(sampleMap)
                    .put("orders_src", new io.tapstate.runtime.engine.FiniteEnvelopeSourceProcessor.Sample(sampleRows));

            StoreBackedDagSource dagSource = new StoreBackedDagSource(store, NestSettings.defaults(), store.artifacts());
            assertThatThrownBy(() -> dagSource.previewDag(
                    filteredPipeline, sampleMap, resultMap, null, "preview-agg-filter-exec"))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, error -> {
                        assertThat(error.code()).isEqualTo(ActuationError.PREVIEW_REFUSED);
                        assertThat(String.valueOf(error.args().get("reason"))).contains("having", "by_region");
                    });

            var dag = dagSource.previewDag(pipeline, sampleMap, resultMap, null, "preview-agg-unwind-exec");
            member.getJet().newJob(dag).join();

            Map<String, String> materialized = member.getMap(resultMap);
            assertThat(materialized).hasSize(2);
            assertThat(PreviewDocumentStorage.decode(materialized.get("by_region:[\"EU\",0]")))
                    .containsEntry("region", "EU")
                    .containsEntry("order_count", 2L)
                    .containsEntry("tags", "tier1")
                    .containsEntry("tag_idx", 0L);
            assertThat(PreviewDocumentStorage.decode(materialized.get("by_region:[\"EU\",1]")))
                    .containsEntry("region", "EU")
                    .containsEntry("order_count", 2L)
                    .containsEntry("tags", "tier2")
                    .containsEntry("tag_idx", 1L);
        } finally {
            member.getMap(sampleMap).destroy();
            member.getMap(resultMap).destroy();
            member.shutdown();
        }
    }

    private static BoundedPipelinePreviewExecutor executor(HazelcastInstance member) {
        return new BoundedPipelinePreviewExecutor(unusedStore(), (ConnectorProvisioner) connectorId -> null,
                member, NestSettings.defaults(), java.time.Clock.systemUTC());
    }

    private static HazelcastInstance member(String name) {
        HazelcastProperties properties = new HazelcastProperties();
        properties.setClusterName(name + "-" + UUID.randomUUID());
        properties.setMemberPort(0);
        Config config = HazelcastConfiguration.memberConfig(properties);
        config.getNetworkConfig().setPort(0).setPortAutoIncrement(false);
        return Hazelcast.newHazelcastInstance(config);
    }

    private static Object stream(BoundedPipelinePreviewExecutor executor) throws Exception {
        Class<?> streamType = java.util.Arrays.stream(BoundedPipelinePreviewExecutor.class.getDeclaredClasses())
                .filter(type -> type.getSimpleName().equals("PreviewStream")).findFirst().orElseThrow();
        Constructor<?> constructor = streamType.getDeclaredConstructor(
                BoundedPipelinePreviewExecutor.class, PipelinePreviewRequest.class);
        constructor.setAccessible(true);
        return constructor.newInstance(executor, new PipelinePreviewRequest("run-helper", "author", "pipeline",
                "view_out", 3, "sample", "hash", List.of("pipeline"), Instant.now().plusSeconds(30)));
    }

    @SuppressWarnings("unchecked")
    private static <T> T invoke(Object target, String name, Class<?>[] parameterTypes, Object... arguments)
            throws Exception {
        Method method = target.getClass().getDeclaredMethod(name, parameterTypes);
        method.setAccessible(true);
        try {
            return (T) method.invoke(target, arguments);
        } catch (java.lang.reflect.InvocationTargetException failure) {
            Throwable cause = failure.getCause();
            if (cause instanceof Exception exception) {
                throw exception;
            }
            throw failure;
        }
    }

    @SuppressWarnings("unchecked")
    private static <T> T getField(Object target, String name) throws Exception {
        var field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return (T) field.get(target);
    }

    private static PipelineResource pipeline() {
        Step dead = Step.inline("dead", FromClause.list(FromRef.literal("orders")),
                new TransformBody.Filter("true"), null);
        Step needed = Step.inline("needed", FromClause.list(FromRef.literal("orders")),
                new TransformBody.Filter("true"), null);
        ServeBlock.Inline serve = new ServeBlock.Inline("serve", FromRef.literal("needed"),
                List.of(new SyncElement("sync_out", "target", WriteMode.UPSERT, null, null)), null, null);
        return new PipelineResource("pipeline", null, List.of(SourceRef.spec("source", true)), List.of(dead, needed),
                new ViewBlock.Inline("view_out", FromRef.literal("needed"), "id", null), serve, null, null);
    }

    private static StorePort unusedStore() {
        return (StorePort) Proxy.newProxyInstance(StorePort.class.getClassLoader(), new Class<?>[] {StorePort.class},
                (proxy, method, args) -> {
                    throw new AssertionError("invalid candidate must fail before accessing store port");
                });
    }
}
