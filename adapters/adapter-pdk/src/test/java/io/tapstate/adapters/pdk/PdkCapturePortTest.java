package io.tapstate.adapters.pdk;

import io.tapstate.adapters.pdk.fixture.CdcStartBoundarySource;
import io.tapstate.adapters.pdk.fixture.StopAwaitingReadSource;
import io.tapstate.core.common.FailureFact;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.spi.capture.CaptureBatch;
import io.tapstate.spi.capture.CaptureConfig;
import io.tapstate.spi.capture.CaptureListener;
import io.tapstate.spi.capture.CaptureStart;
import io.tapstate.spi.capture.ConnectionReport;
import io.tapstate.spi.capture.DiscoveredSchema;
import io.tapstate.spi.capture.SourcePosition;
import io.tapstate.spi.capture.Subscription;
import io.tapstate.spi.capture.SnapshotSession;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The read-side PDK bridge: {@link PdkCapturePort} driving a connector's registered read functions
 * through the frozen PDK contract, with every diagnosable failure surfaced as a coded connector-domain
 * exception. The tests use synthetic connectors compiled at test time (a real connector needs the PDK
 * runtime the host does not yet provide), so the assembly and the coded-error paths are proven
 * deterministically without any real connector jar.
 */
class PdkCapturePortTest {
    @Test void shutdownDuringReaderRegistrationCannotMissTheFirstBatch() throws Exception {
        var host = org.mockito.Mockito.spy(new PdkCapturePort.HostShutdown());
        var first = new CountDownLatch(1);
        var registered = new AtomicBoolean();
        var prepared = new AtomicBoolean();
        org.mockito.Mockito.doAnswer(call -> {
            // Hold the opener after metadata preparation while the CDC worker can run independently.
            assertThat(prepared).isTrue();
            boolean deliveredBeforeRegistration = first.await(500, TimeUnit.MILLISECONDS);
            host.drain().get(2, TimeUnit.SECONDS);
            registered.set(!deliveredBeforeRegistration);
            return call.callRealMethod();
        }).when(host).register(org.mockito.Mockito.any(), org.mockito.Mockito.any());
        try (var port = startBoundaryPort().withStreamPreparation(tables -> prepared.set(true))) {
            host.bind(port);
            var subscription = port.cdc(config("t1"), CaptureStart.present(), (events, position) -> first.countDown());
            subscription.close();
            assertThat(registered).as("registered before delivery").isTrue();
            assertThat(first.getCount()).as("no delivery before registration or after shutdown").isOne();
        }
    }

    @Test void hostDrainRejectsCallbacksBeforeTheSweepReachesTheSecondReader() throws Exception {
        var host = new PdkCapturePort.HostShutdown();
        var first = org.mockito.Mockito.spy(new PdkCapturePort.CdcDelivery());
        var second = new PdkCapturePort.CdcDelivery();
        host.register(first, first::cancel);
        host.register(second, second::cancel);
        var writes = new AtomicInteger();
        var refused = new AtomicReference<CancellationException>();
        org.mockito.Mockito.doAnswer(call -> {
            // The host has closed admission, but has not visited the second reader yet.
            try {
                second.accept(writes::incrementAndGet);
            } catch (CancellationException failure) {
                refused.set(failure);
            }
            return call.callRealMethod();
        }).when(first).drain();

        host.drain().get(5, TimeUnit.SECONDS);
        assertThat(writes).hasValue(0);
        assertThat(refused.get()).isNotNull();
        assertThat(second.refusedByHost(refused.get())).isTrue();
        assertThat(first.refusedByHost(refused.get())).isFalse();
        assertThat(second.refusedByHost(new CancellationException(refused.get().getMessage()))).isFalse();
    }

    @Test void wrappedHostDrainRefusalDoesNotFailTheReader(@TempDir Path dir) throws Exception {
        var host = new PdkCapturePort.HostShutdown();
        var reader = new LinkedBlockingQueue<Thread>();
        var failures = new CopyOnWriteArrayList<FailureFact>();
        var batches = new AtomicInteger();
        var listener = new CaptureListener() {
            @Override public void onBatch(List<Envelope> events, Optional<SourcePosition> position) {
                batches.incrementAndGet();
            }

            @Override public void onFailure(FailureFact failure) { failures.add(failure); }
        };
        var jar = Synthetic.wrappingStreamSource(dir);
        try (var port = new PdkCapturePort(provisioner(jar, "synthetic.WrappingStream", null))) {
            host.bind(port);
            try (var subscription = port.cdc(config("t1"), CaptureStart.present(), listener, probe -> {
                host.drain();
                reader.add(Thread.currentThread());
            })) {
                var worker = reader.poll(5, TimeUnit.SECONDS);
                assertThat(worker).isNotNull();
                worker.join(3000);
                assertThat(worker.isAlive()).isFalse();
                assertThat(batches).hasValue(0);
                assertThat(failures).isEmpty();
            }
        }
    }

    @Test void onlyTheOriginalDeliveryRecognizesItsWrappedDrainRefusal() {
        var delivery = new PdkCapturePort.CdcDelivery();
        var other = new PdkCapturePort.CdcDelivery();
        delivery.drain();
        other.drain();
        var refused = org.junit.jupiter.api.Assertions.assertThrows(CancellationException.class,
                () -> delivery.accept(() -> {}));
        assertThat(delivery.refusedByHost(refused)).isTrue();
        var wrapped = new RuntimeException("the reader stopped", refused);
        assertThat(delivery.refusedByHost(wrapped)).isTrue();
        assertThat(other.refusedByHost(wrapped)).isFalse();
        wrapped.addSuppressed(new IllegalStateException("independent failure"));
        assertThat(delivery.refusedByHost(wrapped)).isFalse();
        assertThat(delivery.refusedByHost(new RuntimeException(new CancellationException(refused.getMessage())))).isFalse();
        assertThat(delivery.refusedByHost(new IllegalStateException("source failure", refused))).isFalse();
        assertThat(delivery.refusedByHost(new OutOfMemoryError().initCause(refused))).isFalse();
        refused.addSuppressed(new IllegalStateException("resource close failed"));
        assertThat(delivery.refusedByHost(refused)).isFalse();
        assertThat(delivery.refusedByHost(new RuntimeException(refused))).isFalse();
    }

    @Test void hostDrainRejectsLaterCallbacksBeforePositionAndPreservesTheActiveBatch() throws Exception {
        var host = new PdkCapturePort.HostShutdown();
        var delivery = new PdkCapturePort.CdcDelivery();
        var entered = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        var saved = new AtomicBoolean();
        var stopped = new AtomicBoolean();
        host.register(delivery, () -> {
            assertThat(saved).isTrue();
            stopped.set(delivery.cancel());
        });
        try (var executor = Executors.newSingleThreadExecutor()) {
            var batch = executor.submit(() -> delivery.accept(() -> {
                entered.countDown();
                try {
                    assertThat(resume.await(5, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException interrupted) {
                    throw new AssertionError(interrupted);
                }
            }));
            try {
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                var drain = host.drain();
                assertThat(drain.isDone()).isFalse();
                assertThatThrownBy(() -> delivery.accept(() -> { throw new AssertionError("late position"); }))
                        .isInstanceOf(CancellationException.class)
                        .satisfies(failure -> {
                            assertThat(delivery.refusedByHost(failure)).isTrue();
                            assertThat(delivery.refusedByHost(new CancellationException(failure.getMessage()))).isFalse();
                        });
                resume.countDown();
                batch.get(5, TimeUnit.SECONDS);
                drain.get(5, TimeUnit.SECONDS);
                assertThat(stopped).isFalse();
                saved.set(true);
                host.stop(System.nanoTime() + TimeUnit.SECONDS.toNanos(1));
                assertThat(stopped).isTrue();
            } finally {
                resume.countDown();
            }
        }
    }

    /** A provisioner that hands back one fixed connector ref, whatever id is asked for. */
    private static ConnectorProvisioner provisioner(Path jar, String className, String requiredLevel) {
        ConnectorRef ref = new ConnectorRef(List.of(jar), className, "2.0.8", requiredLevel);
        return connectorId -> ref;
    }

    private static CaptureConfig config(String... streams) {
        return new CaptureConfig("demo", Map.of(), List.of(streams));
    }

    @Test
    void aStandaloneSnapshotKeepsItsPhysicalObserverUntilCloseWithoutClosingTheStream(@TempDir Path dir)throws Exception{
        var closed=new java.util.concurrent.ConcurrentHashMap<String,java.util.concurrent.atomic.AtomicInteger>();
        var snapshotRead=new CountDownLatch(1);var streamRead=new CountDownLatch(1);var factoryClosed=new AtomicBoolean();
        var factory=new io.tapstate.spi.capture.SourceOperationObserver(){
            public void completed(Capability capability,Throwable failure){throw new AssertionError("a physical observer is required");}
            public io.tapstate.spi.capture.SourceOperationObserver fork(String phase){
                var count=new java.util.concurrent.atomic.AtomicInteger();closed.put(phase,count);
                return new io.tapstate.spi.capture.SourceOperationObserver(){
                    public void completed(Capability capability,Throwable failure){
                        assertThat(count.get()).isZero();
                        if(phase.equals("snapshot")&&capability==Capability.SNAPSHOT_READ)snapshotRead.countDown();
                        if(phase.equals("stream")&&capability==Capability.STREAM_READ)streamRead.countDown();
                    }
                    public void close(){count.incrementAndGet();}
                };
            }
            public void close(){factoryClosed.set(true);}
        };
        var jar=Synthetic.positionedSource(dir);
        try(var port=new PdkCapturePort(provisioner(jar,"synthetic.PositionedSource",null)).withOperationObserver(factory)){
            var snapshot=port.snapshot(config("t1"));
            try{
                while(snapshot.hasNext())snapshot.next();assertThat(snapshotRead.await(5,TimeUnit.SECONDS)).isTrue();
                try(var stream=port.cdc(config("t1"),CaptureStart.present(),(events,position)->{})){
                    assertThat(streamRead.await(5,TimeUnit.SECONDS)).isTrue();assertThat(closed.get("snapshot").get()).isZero();
                    snapshot.close();snapshot.close();assertThat(closed.get("snapshot").get()).isEqualTo(1);assertThat(closed.get("stream").get()).isZero();
                    assertThat(factoryClosed).isFalse();
                }
                assertThat(closed.get("stream").get()).isEqualTo(1);
            }finally{snapshot.close();}
        }
        assertThat(factoryClosed).isTrue();assertThat(closed.get("snapshot").get()).isEqualTo(1);
    }

    @Test
    void aDownstreamSocketFailureIsNotReportedAsASourceReadFailure(@TempDir Path dir) throws Exception {
        Path jar=Synthetic.positionedSource(dir);
        var observed=new CopyOnWriteArrayList<Throwable>();
        var port=new PdkCapturePort(provisioner(jar,"synthetic.PositionedSource",null))
                .withOperationObserver((capability,failure)->{if(capability==io.tapstate.spi.capture.SourceOperationObserver.Capability.STREAM_READ && failure!=null)observed.add(failure);});
        var settled=new CountDownLatch(1);var downstream=new IllegalStateException(new java.net.SocketTimeoutException("target timeout"));
        var reported=new AtomicReference<Throwable>();
        try(var subscription=port.cdc(config("t1"),CaptureStart.present(),new CaptureListener(){
            public void onBatch(List<Envelope> events,Optional<SourcePosition> position){throw downstream;}
            public void onError(Throwable error){reported.set(error);settled.countDown();}
        })) {
            assertThat(settled.await(5,TimeUnit.SECONDS)).isTrue();
        }
        assertThat(reported.get()).isNotNull();
        assertThat(observed).as("a successful Source callback failed only in its downstream consumer").isEmpty();
    }

    @Test
    void aSourceReadFailureStillReachesTheOperationObserver(@TempDir Path dir) throws Exception {
        Path jar=Synthetic.throwingStreamSource(dir);var observed=new CopyOnWriteArrayList<Throwable>();
        var port=new PdkCapturePort(provisioner(jar,"synthetic.ThrowingStream",null))
                .withOperationObserver((capability,failure)->{if(capability==io.tapstate.spi.capture.SourceOperationObserver.Capability.STREAM_READ && failure!=null)observed.add(failure);});
        var settled=new CountDownLatch(1);
        try(var subscription=port.cdc(config("t1"),CaptureStart.present(),new CaptureListener(){
            public void onBatch(List<Envelope> events,Optional<SourcePosition> position){}
            public void onError(Throwable error){settled.countDown();}
        })) {assertThat(settled.await(5,TimeUnit.SECONDS)).isTrue();}
        assertThat(observed).hasSize(1);
    }

    @Test
    void finishingASnapshotSessionDoesNotCloseTheSamePortsPhysicalStreamObserver(@TempDir Path dir) throws Exception {
        var closed=new java.util.concurrent.ConcurrentHashMap<String,AtomicBoolean>();var streamRead=new CountDownLatch(1);
        var factory=new io.tapstate.spi.capture.SourceOperationObserver() {
            public void completed(Capability capability,Throwable failure){throw new AssertionError("a physical observer is required");}
            public io.tapstate.spi.capture.SourceOperationObserver fork(String phase) {
                var ended=new AtomicBoolean();closed.put(phase,ended);
                return new io.tapstate.spi.capture.SourceOperationObserver() {
                    public void completed(Capability capability,Throwable failure){if(phase.equals("stream") && capability==Capability.STREAM_READ){assertThat(ended).isFalse();streamRead.countDown();}}
                    public void close(){ended.set(true);}
                };
            }
        };
        var jar=Synthetic.positionedSource(dir);var port=new PdkCapturePort(provisioner(jar,"synthetic.PositionedSource",null)).withOperationObserver(factory);
        try(var snapshot=port.snapshotSession(config("t1"))) {
            try(var rows=snapshot.read("t1")){while(rows.hasNext())rows.next();}
            try(var subscription=port.cdc(config("t1"),CaptureStart.present(),(events,position)->{})) {
                snapshot.close();assertThat(closed.get("snapshot")).isTrue();assertThat(closed.get("stream")).isFalse();
                assertThat(streamRead.await(5,TimeUnit.SECONDS)).isTrue();
            }
            assertThat(closed.get("stream")).isTrue();
        }finally{port.close();}
    }

    // ---- structural failures (resolved before any connector data flows) --------------------------

    @Test
    void refusesAnIncompatibleConnectorWithACodeThatNamesTheLevels(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.emittingSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.EmittingSource", "99"));
        assertThatThrownBy(() -> port.snapshot(config("t1")))
                .isInstanceOf(TapstateException.class)
                .satisfies(e -> {
                    TapstateException ce = (TapstateException) e;
                    assertThat(ce.code()).isEqualTo(ConnectorError.API_LEVEL_INCOMPATIBLE);
                    assertThat(ce.args()).containsEntry("connector", "demo")
                            .containsEntry("required", 99).containsEntry("provided", PdkApiLevels.ENGINE_LEVEL);
                });
    }

    @Test
    void aMissingEntryClassIsACodedClassNotFound(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.emittingSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.Missing", null));
        assertThatThrownBy(() -> port.snapshot(config("t1")))
                .isInstanceOf(TapstateException.class)
                .satisfies(e -> {
                    TapstateException ce = (TapstateException) e;
                    assertThat(ce.code()).isEqualTo(ConnectorError.CLASS_NOT_FOUND);
                    assertThat(ce.args()).containsEntry("connector", "demo")
                            .containsEntry("class", "synthetic.Missing");
                });
    }

    @Test
    void aConnectorThatCannotBeInstantiatedIsACodedLoadFailure(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.ctorThrowsSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.CtorThrows", null));
        assertThatThrownBy(() -> port.snapshot(config("t1")))
                .isInstanceOf(TapstateException.class)
                .satisfies(e -> assertThat(((TapstateException) e).code()).isEqualTo(ConnectorError.LOAD_FAILED));
    }

    @Test
    void aConnectorWhoseStaticInitializerThrowsIsACodedLoadFailure(@TempDir Path dir) throws Exception {
        // Construction fails with a link/init Error (ExceptionInInitializerError), not a RuntimeException;
        // it must still surface as a coded load failure, not crash bare.
        Path jar = Synthetic.staticThrowsSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.StaticThrows", null));
        assertThatThrownBy(() -> port.snapshot(config("t1")))
                .isInstanceOf(TapstateException.class)
                .satisfies(e -> assertThat(((TapstateException) e).code()).isEqualTo(ConnectorError.LOAD_FAILED));
    }

    @Test
    void snapshotOnAConnectorWithoutBatchReadCrashesBareNotCoded(@TempDir Path dir) throws Exception {
        // Asking a non-source connector to snapshot is a caller invariant violation (validated upstream),
        // so it must crash bare and NOT be laundered into a coded capture failure.
        Path jar = Synthetic.countingSink(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.CountingSink", null));
        assertThatThrownBy(() -> port.snapshot(config("t1")))
                .isInstanceOf(IllegalStateException.class)
                .isNotInstanceOf(TapstateException.class);
    }

    // ---- snapshot drive: batchRead -> decodeSnapshotRow ------------------------------------------

    @Test
    void snapshotDrivesBatchReadAndYieldsSnapshotReadEnvelopes(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.emittingSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.EmittingSource", null));
        List<Envelope> got = new ArrayList<>();
        try (CaptureBatch batch = port.snapshot(config("t1"))) {
            while (batch.hasNext()) {
                got.add(batch.next());
            }
        }
        assertThat(got).hasSize(2);
        assertThat(got).allSatisfy(e -> {
            assertThat(e.op()).isEqualTo(Op.READ);
            assertThat(e.src()).isEqualTo("t1");
        });
        // The synthetic source emits an int; the decode boundary carries it into the value model, so
        // what the port yields is the one integer width every reader downstream binds to.
        assertThat(ConvertedValue.unwrapRow(got.get(0).after())).containsEntry("id", 1L);
        assertThat(ConvertedValue.unwrapRow(got.get(1).after())).containsEntry("id", 2L);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void snapshotRetriesFromAnAcceptedOffsetOrAnExplicitlyReplayableTable(boolean withOffset, @TempDir Path dir)
            throws Exception {
        String key = "tapstate.snapshot.retry." + System.nanoTime();
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var preparations = new java.util.concurrent.atomic.AtomicInteger();
        System.getProperties().put(key, calls);
        System.getProperties().put(key + ".prepare", preparations);
        try {
            var jar = Synthetic.retryingSnapshotSource(dir, key, withOffset);
            var expected = withOffset ? List.of(1L, 2L) : List.of(1L, 1L, 2L);
            try (var port = new PdkCapturePort(provisioner(jar, "synthetic.RetryingSnapshotSource", null))
                    .withReadRetries(operation -> new io.tapstate.core.common.RetryPolicy(true,
                            Duration.ofMillis(1), Duration.ofSeconds(5)))
                    .withReplayableSnapshotTables("t1"::equals)) {
                var ids = new ArrayList<>();
                try (var batch = port.snapshotOnly(config("t1"))) {
                    while (batch.hasNext()) ids.add(ConvertedValue.unwrap(batch.next().after().get("id")));
                }
                assertThat(ids).containsExactlyElementsOf(expected);
                assertThat(calls).hasValue(2);
                assertThat(preparations).hasValue(1);
                ids.clear();
                try (var session = port.snapshotSession(config("t1")); var batch = session.read("t1")) {
                    while (batch.hasNext()) ids.add(ConvertedValue.unwrap(batch.next().after().get("id")));
                }
                assertThat(ids).containsExactlyElementsOf(expected);
                assertThat(calls).hasValue(4);
                assertThat(preparations).hasValue(2);
                if (!withOffset) {
                    port.withReplayableSnapshotTables(table -> false);
                    try (var batch = port.snapshotOnly(config("t1"))) {
                        assertThat(ConvertedValue.unwrapRow(batch.next().after())).containsEntry("id", 1L);
                        assertThatThrownBy(batch::hasNext).hasRootCauseInstanceOf(java.io.IOException.class);
                    }
                    assertThat(calls).hasValue(5);
                    assertThat(preparations).hasValue(2);
                }
            }
        } finally {
            System.getProperties().remove(key);
            System.getProperties().remove(key + ".prepare");
        }
    }

    @Test
    void snapshotRetriesFromTheAcceptedOffsetWhenThePdkPreparationHookThrows(@TempDir Path dir) throws Exception {
        String key = "tapstate.snapshot.retry.hook." + System.nanoTime();
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var preparations = new java.util.concurrent.atomic.AtomicInteger();
        System.getProperties().put(key, calls);
        System.getProperties().put(key + ".prepare", preparations);
        System.getProperties().put(key + ".prepareFailure", true);
        var ids = new ArrayList<>();
        try {
            var jar = Synthetic.retryingSnapshotSource(dir, key, true);
            try (var port = new PdkCapturePort(provisioner(jar, "synthetic.RetryingSnapshotSource", null))
                    .withReadRetries(ignored -> new io.tapstate.core.common.RetryPolicy(true,
                            Duration.ofMillis(1), Duration.ofSeconds(30)));
                    var batch = port.snapshotOnly(config("t1"))) {
                while (batch.hasNext()) ids.add(ConvertedValue.unwrap(batch.next().after().get("id")));
            }
            assertThat(ids).containsExactly(1L, 2L);
            assertThat(calls).hasValue(2);
            assertThat(preparations).hasValue(1);
        } finally {
            System.getProperties().remove(key);
            System.getProperties().remove(key + ".prepare");
            System.getProperties().remove(key + ".prepareFailure");
        }
    }

    /**
     * A snapshot is read as it is taken, not collected first: with one row taken, the connector has handed
     * over a few of its batches and is waiting, not the whole table.
     *
     * <p>The bound is what makes the heap a load needs independent of the table. A port that collects the
     * read before handing over its first row holds the table whole on the heap -- as the connector's events
     * and again decoded -- so a table larger than the heap cannot be read at all, and one merely large
     * crowds out everything else the server runs. The count is read after a pause, so a read with no bound
     * has had every chance to run on ahead before it is looked at; and the rows are then taken to the end,
     * so a bound that simply lost the tail of the table would not pass for one that paced it.
     */
    @Test
    void aSnapshotReadsOnlyAFewBatchesAheadOfTheRowsTaken(@TempDir Path dir) throws Exception {
        int rows = 50_000;
        String counter = "synthetic.large.handed." + System.nanoTime();
        AtomicLong handed = new AtomicLong();
        System.getProperties().put(counter, handed);
        try {
            Path jar = Synthetic.largeSource(dir, rows, counter);
            PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.LargeSource", null));
            try (CaptureBatch batch = port.snapshot(config("t1"))) {
                assertThat(batch.hasNext()).isTrue();
                assertThat(ConvertedValue.unwrapRow(batch.next().after())).containsEntry("id", 1L);
                Thread.sleep(300);

                assertThat(handed.get())
                        .as("rows the connector handed over with one of them taken: a few batches of a "
                                + "thousand, not the %d-row table", rows)
                        .isLessThanOrEqualTo(10_000L);

                long taken = 1;
                while (batch.hasNext()) {
                    batch.next();
                    taken++;
                }
                assertThat(taken).as("every row still arrives, however far ahead the read may run").isEqualTo(rows);
            }
        } finally {
            System.getProperties().remove(counter);
        }
    }

    @Test
    void snapshotHandsTheConnectorItsDiscoveredTableNotABareName(@TempDir Path dir) throws Exception {
        // A real connector builds its read from the table's own columns - a mysql SELECT names them - and
        // handed a bare name with no columns it reads nothing or fails outright. This connector emits one
        // row per column of the table it is given, and its discovery reports a single column; so a snapshot
        // that read through a bare name would yield zero, and one through the discovered table yields one.
        Path jar = Synthetic.tableAwareSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.TableAware", null));
        List<Envelope> got = new ArrayList<>();
        try (CaptureBatch batch = port.snapshot(config("t1"))) {
            while (batch.hasNext()) {
                got.add(batch.next());
            }
        }
        assertThat(got).hasSize(1);
    }

    @Test
    void testConnectionHandsTheConnectorItsDiscoveredTableNotABareName(@TempDir Path dir) throws Exception {
        // The same property as the snapshot case above, on the verb a stranger reaches first. The probe
        // reads a small sample as proof of life, and a connector builds that read from the table's own
        // columns; handed a bare name it reads nothing, or asks the descriptor for a column map that was
        // never created and dies inside the connector. Discovery has already run by this point and the
        // table is in hand, so there is nothing to look up - only a bare name to stop manufacturing.
        Path jar = Synthetic.tableAwareSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.TableAware", null));

        ConnectionReport report = port.testConnection(config("t1"));

        assertThat(report.sample()).hasSize(1);
    }

    /**
     * The probe fills the PDK field types before reading, as the snapshot read does.
     *
     * <p>Discovery reports each column's database type and leaves the PDK type unset; the connector's
     * own mapping is the only thing that can supply it, and the snapshot read calls it for exactly
     * that reason. Handing the probe a real discovered table without that step swaps one broken
     * descriptor for another: the columns are there but every type is null, and a connector that
     * decodes by type throws from inside itself - which surfaces as a connection that does not work,
     * naming nothing that would lead anyone back to the descriptor.
     */
    @Test
    void testConnectionFillsTheFieldTypesBeforeReadingItsSample(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.typeAwareSource(dir);
        // A spec declaring a type mapping: the fill reads the connector's own dataTypes and does
        // nothing at all without one, so a ref with no spec could not tell the fill from its absence.
        ConnectorRef ref = new ConnectorRef(List.of(jar), "synthetic.TypeAware", "2.0.8", null,
                "{\"dataTypes\": {\"int\": {\"to\": \"TapNumber\", \"bit\": 32}}}");
        PdkCapturePort port = new PdkCapturePort(connectorId -> ref);

        ConnectionReport report = port.testConnection(config("t1"));

        assertThat(report.sample()).hasSize(1);
    }

    @Test
    void snapshotInitializationKeepsTheOriginalVmErrorOutsideCodedFailures(@TempDir Path dir) throws Exception {
        String channel = "tapstate.test.fatal-init." + java.util.UUID.randomUUID();
        var fatal = new OutOfMemoryError("simulated initialization exhaustion");
        System.getProperties().put(channel, fatal);
        try {
            Path jar = Synthetic.fatalInitSource(dir, channel);
            try (var port = new PdkCapturePort(provisioner(jar, "synthetic.FatalInitSource", null))) {
                assertThatThrownBy(() -> port.snapshot(config("t1"))).isSameAs(fatal);
                try (var session = port.snapshotSession(config("t1"))) {
                    assertThatThrownBy(() -> session.read("t1")).isSameAs(fatal);
                    assertThat(session.failureFact(fatal).diagnostic()).isEmpty();
                }
            }
        } finally {
            System.getProperties().remove(channel);
        }
    }

    @Test
    void snapshotWithoutExplicitStreamsInitsTheConnectorExactlyOnce(@TempDir Path dir) throws Exception {
        // Empty streams means "every stream": the drive discovers the stream names and reads them. It
        // must init the connector once, not once for discovery and again for the read — the connector
        // here refuses a second init on the same instance.
        Path jar = Synthetic.singleInitSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.SingleInit", null));
        List<Envelope> got = new ArrayList<>();
        try (CaptureBatch batch = port.snapshot(config())) {
            while (batch.hasNext()) {
                got.add(batch.next());
            }
        }
        assertThat(got).hasSize(1);
        assertThat(got.get(0).op()).isEqualTo(Op.READ);
    }

    @Test
    void snapshotSessionKeepsOneInitializedConnectorAcrossTableReads(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.singleInitSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.SingleInit", null));
        PdkConnector connector;

        try (SnapshotSession session = port.snapshotSession(config("t1"))) {
            PdkCaptureBatch first = (PdkCaptureBatch) session.read("t1");
            assertThat(takeAll(first)).hasSize(1);
            connector = first.connector();
            assertThat(connector.isAlive()).as("closing one table leaves the session connector usable").isTrue();

            PdkCaptureBatch second = (PdkCaptureBatch) session.read("t1");
            assertThat(takeAll(second)).hasSize(1);
            assertThat(second.connector()).isSameAs(connector);
        }
        assertThat(connector.isAlive()).as("closing the session stops its connector").isFalse();
    }

    @Test
    void aReplicaCoveredPreparedTablePinsItsSeamWithoutReadingConnectorRows(@TempDir Path dir) {
        String key = "replica-covered-read-" + java.util.UUID.randomUUID();
        var reads = new java.util.concurrent.atomic.AtomicInteger();
        System.getProperties().put(key, reads);
        var observed = new AtomicReference<SourcePosition>();
        var request = new io.tapstate.spi.capture.SnapshotPreparation(7, null);
        var jar = Synthetic.retryingSnapshotSource(dir, key, true);
        try (var port = new PdkCapturePort(provisioner(jar, "synthetic.RetryingSnapshotSource", null))
                     .withReplicaCoveredSnapshotTables(java.util.Set.of("t1"))
                     .withSnapshotPreparation((preparation, seam, tables) -> {
                         assertThat(preparation).isEqualTo(request);
                         assertThat(tables).containsOnlyKeys("t1");
                         observed.set(seam);
                     });
             var session = port.snapshotSession(config("t1"), request);
             var batch = session.read("t1")) {
            assertThat(observed.get()).isNotNull();
            assertThat(batch.seam()).contains(observed.get());
            assertThat(batch.hasNext()).isFalse();
            assertThat(reads).hasValue(0);
        } finally {
            System.getProperties().remove(key);
        }
    }

    @Test
    void closingSessionWakesFullReadAheadBeforeStoppingConnector() throws Exception {
        String connectorId = "stop-awaiting-read-" + System.nanoTime();
        Path classes = Path.of(StopAwaitingReadSource.class.getProtectionDomain()
                .getCodeSource().getLocation().toURI());
        PdkCapturePort port = new PdkCapturePort(provisioner(
                classes, StopAwaitingReadSource.class.getName(), null));
        CountDownLatch fifthBatch = new CountDownLatch(1);
        CountDownLatch readExited = new CountDownLatch(1);
        AtomicBoolean stopSawExit = new AtomicBoolean();
        System.getProperties().put(StopAwaitingReadSource.FIFTH_BATCH, fifthBatch);
        System.getProperties().put(StopAwaitingReadSource.READ_EXITED, readExited);
        System.getProperties().put(StopAwaitingReadSource.STOP_SAW_EXIT, stopSawExit);
        try (SnapshotSession session = port.snapshotSession(
                new CaptureConfig(connectorId, Map.of(), List.of("t1")))) {
            session.read("t1");
            assertThat(fifthBatch.await(5, TimeUnit.SECONDS)).as("the four queued batches filled read-ahead")
                    .isTrue();
            Thread reader = readerWaitingForQueue("tapstate-snapshot-" + connectorId);
            assertThat(reader).as("the fifth batch is blocked on the full queue").isNotNull();
            AtomicReference<Throwable> uncaught = new AtomicReference<>();
            reader.setUncaughtExceptionHandler((thread, failure) -> uncaught.set(failure));

            session.close();

            assertThat(readExited.getCount()).as("the batch reader exited").isZero();
            assertThat(stopSawExit).as("connector stop observed the read exit").isTrue();
            assertThat(reader.isAlive()).as("the reader was joined before the session closed").isFalse();
            assertThat(uncaught.get()).as("reader cancellation did not escape its thread").isNull();
        } finally {
            System.getProperties().remove(StopAwaitingReadSource.FIFTH_BATCH);
            System.getProperties().remove(StopAwaitingReadSource.READ_EXITED);
            System.getProperties().remove(StopAwaitingReadSource.STOP_SAW_EXIT);
        }
    }

    private static Thread readerWaitingForQueue(String threadName) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            for (Map.Entry<Thread, StackTraceElement[]> entry : Thread.getAllStackTraces().entrySet()) {
                if (!entry.getKey().getName().equals(threadName)
                        || entry.getKey().getState() != Thread.State.TIMED_WAITING) {
                    continue;
                }
                for (StackTraceElement frame : entry.getValue()) {
                    if (frame.getClassName().equals(PdkCaptureBatch.class.getName())
                            && frame.getMethodName().equals("put")) {
                        return entry.getKey();
                    }
                }
            }
            Thread.sleep(10);
        }
        return null;
    }

    // A failure after the seam is sampled reaches whoever is taking the rows, as the rows would have: the read
    // is under way by the time the batch is handed back. What it is, and its code, are what they always were.

    @Test
    void aConnectorThatThrowsWhileReadingIsACodedCaptureFailure(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.throwingReadSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.ThrowingRead", null));
        assertThatThrownBy(() -> takeAll(port.snapshot(config("t1"))))
                .isInstanceOf(TapstateException.class)
                .satisfies(e -> assertThat(((TapstateException) e).code()).isEqualTo(ConnectorError.CAPTURE_FAILED));
    }

    @Test
    void anUnprojectableRowIsACodedProjectionFailure(@TempDir Path dir) throws Exception {
        // The connector emits a delete-shaped event from batchRead; snapshot rows must be insert-shaped,
        // so the codec refuses it. That is a projection failure, distinct from a connector read failure.
        Path jar = Synthetic.badRowSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.BadRow", null));
        assertThatThrownBy(() -> takeAll(port.snapshot(config("t1"))))
                .isInstanceOf(TapstateException.class)
                .satisfies(e -> assertThat(((TapstateException) e).code()).isEqualTo(ConnectorError.PROJECTION_FAILED));
    }

    /**
     * Still a projection failure when the connector wraps whatever its hand-over throws, as a JDBC one does
     * around the callback its query runs the result set through. A row refused while the hand-over is under
     * way reaches the taker inside the connector's exception, and so under the code for a read that failed:
     * a message sending whoever reads it to the source rather than to the row.
     */
    @Test
    void anUnprojectableRowIsAProjectionFailureWhenTheConnectorWrapsWhatItsHandOverThrows(@TempDir Path dir) {
        Path jar = Synthetic.wrappingBadRowSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.WrappingBadRow", null));
        assertThatThrownBy(() -> takeAll(port.snapshot(config("t1"))))
                .isInstanceOf(TapstateException.class)
                .satisfies(e -> assertThat(((TapstateException) e).code()).isEqualTo(ConnectorError.PROJECTION_FAILED));
    }

    /**
     * And not lost when the connector catches whatever its hand-over throws and reads on. A row refused while
     * the hand-over is under way goes with the batch the connector drops, and the read then ends as one read
     * through: the table short, and nothing said.
     */
    @Test
    void anUnprojectableRowIsNotLostWhenTheConnectorSwallowsWhatItsHandOverThrows(@TempDir Path dir) {
        Path jar = Synthetic.swallowingBadRowSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.SwallowingBadRow", null));
        assertThatThrownBy(() -> takeAll(port.snapshot(config("t1"))))
                .isInstanceOf(TapstateException.class)
                .satisfies(e -> assertThat(((TapstateException) e).code()).isEqualTo(ConnectorError.PROJECTION_FAILED));
    }

    /**
     * A read abandoned before it has sampled its seam leaves no connector running behind it. The abandonment
     * is reported as itself, and waiting on the seam hands such an end back unwrapped -- past the clean-up
     * that every other early failure of the read goes through.
     */
    @Test
    void aReadAbandonedBeforeItsSeamStopsItsConnector(@TempDir Path dir) {
        Path jar = Synthetic.emittingSource(dir);
        PdkConnector connector = PdkConnector.open(
                "demo", new ConnectorRef(List.of(jar), "synthetic.EmittingSource", "2.0.8", null), Map.of());
        CancellationException abandoned = new CancellationException("abandoned before its seam");

        assertThatThrownBy(() -> PdkCaptureBatch.start(connector, reading -> {
            throw abandoned;
        }, "abandoned-read")).isSameAs(abandoned);
        assertThat(connector.isAlive()).as("the connector was stopped").isFalse();
    }

    /** Takes every row of {@code batch} and closes it, the way a snapshot phase does. */
    private static List<Envelope> takeAll(CaptureBatch batch) {
        List<Envelope> rows = new ArrayList<>();
        try (batch) {
            while (batch.hasNext()) {
                rows.add(batch.next());
            }
        }
        return rows;
    }

    // ---- cdc drive: streamRead -> decodeChange ---------------------------------------------------

    // ---- where the tail is told to begin ----------------------------------------------------------

    @Test
    void anInstantStartSkipsEarlyBatchesThenDeliversTheRestInSourceOrder() throws Exception {
        List<List<Envelope>> batches = new CopyOnWriteArrayList<>();
        CountDownLatch delivered = new CountDownLatch(2);
        try (var port = startBoundaryPort();
                var subscription = port.cdc(config("t1"), CaptureStart.at(Instant.ofEpochMilli(20)), (events, offset) -> {
                    assertThat(offset).isPresent();
                    batches.add(events);
                    delivered.countDown();
                })) {
            assertThat(delivered.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(batches).satisfiesExactly(
                    batch -> assertThat(batch).extracting(row -> ConvertedValue.unwrap(row.after().get("id"))).containsExactly(3L, 4L),
                    batch -> assertThat(batch).extracting(row -> ConvertedValue.unwrap(row.after().get("id"))).containsExactly(5L));
        }
    }

    @Test
    void aMissingTimeWhileSeekingTheStartPreventsDeliveryAfterTheConnectorRetries() throws Exception {
        BlockingQueue<FailureFact> failures = new LinkedBlockingQueue<>();
        List<Envelope> delivered = new CopyOnWriteArrayList<>();
        CaptureListener listener = new CaptureListener() {
            @Override
            public void onBatch(List<Envelope> events, Optional<SourcePosition> offset) {
                delivered.addAll(events);
            }

            @Override
            public void onFailure(FailureFact fact) {
                failures.add(fact);
            }
        };
        var config = new CaptureConfig("demo", Map.of("retry_failed_delivery", true), List.of("t1"));
        try (var port = startBoundaryPort();
                var subscription = port.cdc(config, CaptureStart.at(Instant.ofEpochMilli(21)), listener)) {
            FailureFact failure = failures.poll(5, TimeUnit.SECONDS);
            assertThat(failure).isNotNull();
            assertThat(failure.publicFailure().code()).isEqualTo(ConnectorError.PROJECTION_FAILED.code());
            assertThat(failure.cause()).isInstanceOfSatisfying(TapstateException.class, error ->
                    assertThat(error.args()).containsEntry("connector", "demo")
                            .hasEntrySatisfying("detail", detail -> assertThat(detail.toString())
                                    .contains("neither referenceTime nor time", "1970-01-01T00:00:00.021Z")));
            assertThat(delivered).isEmpty();
        }
    }

    @Test
    void aNewSubscriptionResumesByPositionAfterAnInstantStartIsInterrupted() throws Exception {
        List<Envelope> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch resumed = new CountDownLatch(3);
        var initial = new SourcePosition(ConnectorOffsetCodec.toToken("demo", 21L));
        BlockingQueue<FailureFact> failures = new LinkedBlockingQueue<>();
        try (var port = startBoundaryPort()) {
            try (var subscription = port.cdc(config("t1"), CaptureStart.at(Instant.ofEpochMilli(21)),
                    new CaptureListener() {
                        @Override
                        public void onBatch(List<Envelope> events, Optional<SourcePosition> offset) {
                            delivered.addAll(events);
                        }

                        @Override
                        public void onFailure(FailureFact fact) {
                            failures.add(fact);
                        }
                    })) {
                assertThat(failures.poll(5, TimeUnit.SECONDS)).isNotNull();
                assertThat(delivered).isEmpty();
            }
            try (var subscription = port.cdc(config("t1"), CaptureStart.resume(initial), (events, offset) -> {
                delivered.addAll(events);
                resumed.countDown();
            })) {
                assertThat(resumed.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(delivered).extracting(row -> ConvertedValue.unwrap(row.after().get("id")))
                        .containsExactly(1L, 2L, 3L, 4L, 5L);
            }
        }
    }

    private static PdkCapturePort startBoundaryPort() throws Exception {
        Class<CdcStartBoundarySource> fixture = CdcStartBoundarySource.class;
        Path classes = Path.of(fixture.getProtectionDomain().getCodeSource().getLocation().toURI());
        return new PdkCapturePort(provisioner(classes, fixture.getName(), null));
    }

    /**
     * The mark the echoing source stamps on the first row it emits: what it was asked to resolve, and so
     * what actually reached the connector rather than what the caller believed it had said.
     */
    private static String startMarkFrom(Path jar, CaptureStart start) throws Exception {
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.TimestampEchoingSource", null));
        List<Envelope> got = new CopyOnWriteArrayList<>();
        CountDownLatch one = new CountDownLatch(1);
        try (Subscription sub = port.cdc(config("t1"), start, (events, pos) -> {
            got.addAll(events);
            one.countDown();
        })) {
            assertThat(one.await(5, TimeUnit.SECONDS)).as("the tail delivered its first batch").isTrue();
        }
        return String.valueOf(got.get(0).after().get("id"));
    }

    /**
     * A start named as an instant reaches the connector as that instant.
     *
     * <p>The failure this rules out is not a crash. A dropped instant leaves a tail that starts at the
     * present, runs, reports healthy and delivers rows — so every assertion about rows arriving is green
     * whether the instant was honoured or thrown away, and the span between the two is exactly the data
     * the caller asked for and did not get. Only what the connector was handed tells them apart.
     */
    @Test
    void cdcAtAnInstantHandsTheConnectorThatInstantRatherThanThePresent(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.timestampEchoingSource(dir);

        String mark = startMarkFrom(jar, CaptureStart.at(Instant.parse("2026-09-01T10:00:00Z")));

        assertThat(mark).isEqualTo("at:1788256800000");
    }

    /**
     * The same moment written in two zones is one start.
     *
     * <p>An offset is applied where the text is parsed, so nothing downstream of that ever holds a local
     * reading — which is what keeps one pipeline from beginning at two different points depending on
     * which machine's clock read it.
     */
    @Test
    void theSameMomentWrittenInTwoZonesReachesTheConnectorAsOneInstant(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.timestampEchoingSource(dir);

        String utc = startMarkFrom(jar, CaptureStart.at(Instant.parse("2026-09-01T10:00:00Z")));
        String shifted = startMarkFrom(jar, CaptureStart.at(Instant.parse("2026-09-01T18:00:00+08:00")));

        assertThat(shifted).isEqualTo(utc).isEqualTo("at:1788256800000");
    }

    @Test
    void aBoundProbeSeesTheActualReaderOffsetAndCannotMutateTheLiveReader(@TempDir Path dir) throws Exception {
        String channel = "tapstate.test.cdc-parity." + java.util.UUID.randomUUID();
        Path jar = Synthetic.cdcCapabilityParitySource(dir, channel);
        var provisioner = provisioner(jar, "synthetic.CapabilityParitySource", null);
        String resume;
        try (var connector = PdkConnector.open("demo", provisioner.resolve("demo"), Map.of())) {
            var type = connector.connector().getClass().getClassLoader()
                    .loadClass("synthetic.CapabilityParitySource$Offset");
            resume = ConnectorOffsetCodec.toToken("demo", type.getConstructor(String.class).newInstance("retained"));
        }
        var starts = List.of(CaptureStart.present(), CaptureStart.earliest(), CaptureStart.at(Instant.EPOCH),
                CaptureStart.resume(new SourcePosition(resume)),
                new CaptureStart.Resume(new SourcePosition(resume), Instant.ofEpochMilli(123)),
                new CaptureStart.Resume(new SourcePosition(resume), null, true));
        var expected = List.of("LATEST:null:present:null", "EARLIEST:null:at:0:null", "TIMESTAMP:0:at:0:0",
                "RESUME:null:retained:null", "RESUME:null:retained:123", "SNAPSHOT_BOUNDARY:null:retained:null");
        try (var port = new PdkCapturePort(provisioner)) {
            for (int i = 0; i < starts.size(); i++) {
                var delivered = new CountDownLatch(1);
                var failure = new AtomicReference<Throwable>();
                var evidence = new AtomicReference<Map<String, Map<Op, io.tapstate.core.event.CdcEventCapability>>>();
                var listener = new CaptureListener() {
                    @Override public void onBatch(List<Envelope> events, Optional<SourcePosition> position) { delivered.countDown(); }
                    @Override public void onError(Throwable error) { failure.set(error); delivered.countDown(); }
                };
                try (var source = port.cdc(config("t1", "t2"), starts.get(i), listener, probe -> evidence.set(probe.get()))) {
                    assertThat(delivered.await(5, TimeUnit.SECONDS)).isTrue();
                    assertThat(failure.get()).isNull();
                    assertThat(evidence.get()).containsOnlyKeys("t1", "t2");
                    assertThat(System.getProperty(channel + ".probe"))
                            .isEqualTo(expected.get(i) + ":1000:[t1, t2]");
                    String mark = i == 0 ? "present" : i < 3 ? "at:0" : "retained";
                    assertThat(System.getProperty(channel + ".read")).isEqualTo(mark + ":1000:[t1, t2]");
                }
            }
        } finally {
            System.clearProperty(channel + ".probe");
            System.clearProperty(channel + ".read");
            System.clearProperty(channel + ".resolved");
        }
    }

    @Test
    void readOnlyProbeDistinguishesEarliestTimestampAndResumeInputs(@TempDir Path dir) throws Exception {
        String channel = "tapstate.test.cdc-probe." + java.util.UUID.randomUUID();
        Path jar = Synthetic.cdcCapabilityProbeSource(dir, channel);
        CaptureConfig selected = config("t1", "t2", "t3");
        try (var port = new PdkCapturePort(provisioner(jar, "synthetic.CapabilityProbe", null))) {
            var evidence = port.cdcCapabilities(selected, CaptureStart.earliest());
            assertThat(System.getProperty(channel)).isEqualTo("EARLIEST:null:null:null:1000:[t1, t2, t3]");
            assertThat(evidence.get("t1")).containsOnlyKeys(Op.UPDATE, Op.DELETE);
            assertThat(evidence.get("t2")).containsOnlyKeys(Op.DELETE);
            assertThat(evidence).doesNotContainKey("t3");
            assertThat(evidence.get("t1").get(Op.UPDATE).before())
                    .isEqualTo(io.tapstate.core.event.CdcEventCapability.BeforeImage.FULL);

            port.cdcCapabilities(selected, CaptureStart.at(Instant.EPOCH));
            assertThat(System.getProperty(channel)).isEqualTo("TIMESTAMP:0:null:0:1000:[t1, t2, t3]");

            var token = ConnectorOffsetCodec.toToken("demo", "existing-offset");
            var resume = new SourcePosition(token);
            port.cdcCapabilities(selected, CaptureStart.resume(resume));
            assertThat(System.getProperty(channel)).isEqualTo("RESUME:null:existing-offset:null:1000:[t1, t2, t3]");
            port.cdcCapabilities(selected, new CaptureStart.Resume(resume, Instant.ofEpochMilli(123)));
            assertThat(System.getProperty(channel)).isEqualTo("RESUME:null:existing-offset:123:1000:[t1, t2, t3]");

            assertThat(port.cdcCapabilities(config("future-schema"), CaptureStart.present())).isEmpty();
            assertThatThrownBy(() -> port.cdcCapabilities(config("with-write"), CaptureStart.present()))
                    .isInstanceOf(UnsupportedOperationException.class);
            assertThat(port.cdcCapabilities(config(), CaptureStart.present())).isEmpty();
        } finally {
            System.clearProperty(channel);
        }
    }

    /** The oldest change a source still holds is asked for as an instant the source resolves, not guessed at. */
    @Test
    void cdcAtTheEarliestAsksTheSourceForTheOldestChangeItHolds(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.timestampEchoingSource(dir);

        String mark = startMarkFrom(jar, CaptureStart.earliest());

        assertThat(mark).isEqualTo("at:0");
    }

    /**
     * The control that makes the three above discriminate: asking for the present still hands the
     * connector no instant at all.
     *
     * <p>Without it an implementation that resolved every start as the beginning of the source would
     * satisfy the earliest case and quietly turn every ordinary tail into a full replay of the retained
     * log — green on each positive assertion, and wrong on the case nobody wrote down.
     */
    @Test
    void cdcAtThePresentStillHandsTheConnectorNoInstant(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.timestampEchoingSource(dir);

        String mark = startMarkFrom(jar, CaptureStart.present());

        assertThat(mark).isEqualTo("present");
    }

    /**
     * A source that cannot map an instant to one of its positions refuses the ask, with a code that names
     * the capability it lacks.
     *
     * <p>The alternatives are the reason this is a refusal: starting at the present or at the beginning
     * both produce a healthy tail reading a span the caller never asked for. The refusal is raised before
     * the stream thread starts, so it reaches whoever asked rather than arriving later as "the source
     * failed" on the error channel — a connector that cannot do this is not a source that broke.
     */
    @Test
    void anInstantStartOnASourceThatCannotResolveOneIsACodedRefusal(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.offsetlessStreamSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.OffsetlessStream", null));

        assertThatThrownBy(() -> port.cdc(config("t1"), CaptureStart.at(Instant.parse("2026-09-01T10:00:00Z")),
                (events, pos) -> { }))
                .isInstanceOf(TapstateException.class)
                .satisfies(e -> {
                    TapstateException ce = (TapstateException) e;
                    assertThat(ce.code()).isEqualTo(ConnectorError.CAPABILITY_MISSING);
                    assertThat(ce.args()).containsEntry("connector", "demo")
                            .containsEntry("capability", "timestamp-to-stream-offset");
                });

        // The same source started at the present is not refused: it never needed the missing function.
        assertThatCode(() -> port.cdc(config("t1"), CaptureStart.present(), (events, pos) -> { }).close())
                .doesNotThrowAnyException();
    }

    @Test
    void cdcDrivesStreamReadAndDeliversDecodedChangeEnvelopes(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.emittingSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.EmittingSource", null));
        List<Envelope> got = new CopyOnWriteArrayList<>();
        CountDownLatch three = new CountDownLatch(3);
        try (Subscription sub = port.cdc(config("t1"), CaptureStart.present(), (events, pos) -> {
            got.addAll(events);
            events.forEach(event -> three.countDown());
        })) {
            assertThat(three.await(5, TimeUnit.SECONDS)).as("three change events delivered").isTrue();
        }
        assertThat(got).extracting(Envelope::op).containsExactly(Op.INSERT, Op.UPDATE, Op.DELETE);
    }

    @Test
    void oracleLogMinerRejectsAnUnsupportedSchemaIdentifierBeforeCdcStarts(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.emittingSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.EmittingSource", null));
        String shortSchema = "S".repeat(30);
        String longSchema = "S".repeat(63);

        CountDownLatch shortNameDelivered = new CountDownLatch(1);
        CaptureConfig shortLogMiner = new CaptureConfig(
                "oracle", Map.of("schema", shortSchema, "autoLog", false), List.of("t1"));
        try (Subscription ignored = port.cdc(shortLogMiner, CaptureStart.present(),
                (events, position) -> shortNameDelivered.countDown())) {
            assertThat(shortNameDelivered.await(5, TimeUnit.SECONDS))
                    .as("the supported LogMiner identifier still delivers changes")
                    .isTrue();
        }

        CountDownLatch otherModeDelivered = new CountDownLatch(1);
        CaptureConfig longLogParser = new CaptureConfig("oracle",
                Map.of("schema", longSchema, "autoLog", false, "logPluginName", "oracle-log-parser"),
                List.of("t1"));
        try (Subscription ignored = port.cdc(longLogParser, CaptureStart.present(),
                (events, position) -> otherModeDelivered.countDown())) {
            assertThat(otherModeDelivered.await(5, TimeUnit.SECONDS))
                    .as("the LogMiner limit is not imposed on another Oracle capture mode")
                    .isTrue();
        }

        CaptureConfig unsupportedLogMiner = new CaptureConfig(
                "oracle", Map.of("schema", longSchema, "autoLog", false), List.of("t1"));
        assertThat(port.testConnection(unsupportedLogMiner).sample())
                .as("snapshot probing still succeeds for the unsupported LogMiner schema")
                .isNotEmpty();

        assertThatThrownBy(() -> {
            try (Subscription ignored = port.cdc(
                    unsupportedLogMiner, CaptureStart.present(), (events, position) -> { })) {
                // A successful return is the defect: the source can now look healthy while LogMiner drops changes.
            }
        }).isInstanceOf(TapstateException.class)
                .satisfies(error -> {
                    TapstateException refusal = (TapstateException) error;
                    assertThat(refusal.code().code()).isEqualTo("TS0060019");
                    assertThat(refusal.args())
                            .containsEntry("connector", "oracle")
                            .containsEntry("kind", "schema")
                            .containsEntry("identifier", longSchema)
                            .containsEntry("limit", 30);
                });
    }

    @Test
    void oracleLogMinerRejectsAnUnsupportedDiscoveredTableBeforeCdcStarts(@TempDir Path dir) {
        String longTable = "T".repeat(31);
        Path jar = Synthetic.namedStreamSource(dir, longTable, "id");
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.NamedStreamSource", null));
        CaptureConfig config = new CaptureConfig(
                "oracle", Map.of("schema", "SUPPORTED", "autoLog", false), List.of());

        assertThatThrownBy(() -> port.cdc(config, CaptureStart.present(), (events, position) -> { }))
                .isInstanceOf(TapstateException.class)
                .satisfies(error -> {
                    TapstateException refusal = (TapstateException) error;
                    assertThat(refusal.code()).isEqualTo(ConnectorError.LOGMINER_IDENTIFIER_TOO_LONG);
                    assertThat(refusal.args())
                            .containsEntry("kind", "table")
                            .containsEntry("identifier", longTable)
                            .containsEntry("limit", 30);
                });
    }

    @Test
    void oracleLogMinerRejectsAnUnsupportedDiscoveredColumnBeforeCdcStarts(@TempDir Path dir) {
        String longColumn = "C".repeat(31);
        Path jar = Synthetic.namedStreamSource(dir, "orders", longColumn);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.NamedStreamSource", null));
        CaptureConfig config = new CaptureConfig(
                "oracle", Map.of("schema", "SUPPORTED", "autoLog", false), List.of());

        assertThatThrownBy(() -> port.cdc(config, CaptureStart.present(), (events, position) -> { }))
                .isInstanceOf(TapstateException.class)
                .satisfies(error -> {
                    TapstateException refusal = (TapstateException) error;
                    assertThat(refusal.code()).isEqualTo(ConnectorError.LOGMINER_IDENTIFIER_TOO_LONG);
                    assertThat(refusal.args())
                            .containsEntry("kind", "column")
                            .containsEntry("identifier", longColumn)
                            .containsEntry("limit", 30);
                });
    }

    @Test
    void aBlockedLogMinerPreflightTimesOutAndDoesNotStarveTheNextPipeline(@TempDir Path dir) throws Exception {
        Path blocked = Synthetic.blockingDiscoverySource(dir.resolve("blocked"));
        Path healthy = Synthetic.emittingSource(dir.resolve("healthy"));
        ConnectorRef blockedRef = new ConnectorRef(
                List.of(blocked), "synthetic.BlockingDiscoverySource", "2.0.8", null);
        ConnectorRef healthyRef = new ConnectorRef(
                List.of(healthy), "synthetic.EmittingSource", "2.0.8", null);
        ConnectorProvisioner provisioner = connectorId -> "oracle".equals(connectorId) ? blockedRef : healthyRef;
        Duration timeout = Duration.ofMillis(100);
        PdkCapturePort port = new PdkCapturePort(provisioner, null, timeout);
        CaptureConfig blockedConfig = new CaptureConfig(
                "oracle", Map.of("schema", "SUPPORTED", "autoLog", false), List.of());

        long started = System.nanoTime();
        assertThatThrownBy(() -> port.cdc(blockedConfig, CaptureStart.present(), (events, position) -> { }))
                .isInstanceOf(TapstateException.class)
                .satisfies(error -> {
                    TapstateException timeoutFailure = (TapstateException) error;
                    assertThat(timeoutFailure.code()).isEqualTo(ConnectorError.LOGMINER_PREFLIGHT_TIMEOUT);
                    assertThat(timeoutFailure.args())
                            .containsEntry("connector", "oracle")
                            .containsEntry("timeout", "100ms");
                });
        assertThat(Duration.ofNanos(System.nanoTime() - started))
                .as("the blocked preflight releases the reconciliation caller")
                .isLessThan(Duration.ofSeconds(3));
        assertThat(Thread.getAllStackTraces().keySet())
                .as("the stopped connector's preflight worker was joined")
                .noneMatch(thread -> thread.isAlive() && "tapstate-cdc-oracle".equals(thread.getName()));

        CountDownLatch delivered = new CountDownLatch(1);
        try (Subscription ignored = port.cdc(
                new CaptureConfig("demo", Map.of(), List.of("t1")), CaptureStart.present(),
                (events, position) -> delivered.countDown())) {
            assertThat(delivered.await(5, TimeUnit.SECONDS))
                    .as("the next pipeline reconciles after the first preflight times out")
                    .isTrue();
        }
    }

    /**
     * The table map the cdc drive hands the connector answers walking, not only lookup by name.
     *
     * <p>A connector that has to expand what it was asked to watch reads the schemas off the context by
     * walking its table map, and it does so at the start of the stream, before any change is decoded.
     * Handing it a map that answers only lookup is not a partial map: the frozen contract's default for
     * walking throws, so the tail dies at startup having decoded nothing, while a snapshot over the very
     * same source keeps working because it never walks the map. That asymmetry is what makes the defect
     * read as "this connector cannot do change data capture at all" rather than as one missing method,
     * and it is why a witness that admits only snapshot reads cannot see it.
     */
    @Test
    void cdcHandsTheConnectorATableMapItCanWalk(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.tableMapIteratingStreamSource(dir);
        PdkCapturePort port =
                new PdkCapturePort(provisioner(jar, "synthetic.TableMapIteratingStream", null));
        List<Envelope> got = new CopyOnWriteArrayList<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch settled = new CountDownLatch(1);
        // Both outcomes release the latch, and the failure is asserted before the delivery: a stream that
        // dies on the first walk would otherwise be indistinguishable from one that is merely slow, and
        // the reading would be a timeout rather than the reason for it.
        CaptureListener listener = new CaptureListener() {
            @Override
            public void onBatch(List<Envelope> events, Optional<SourcePosition> position) {
                got.addAll(events);
                settled.countDown();
            }

            @Override
            public void onError(Throwable error) {
                failure.set(error);
                settled.countDown();
            }
        };
        try (Subscription sub = port.cdc(config("t1"), CaptureStart.present(), listener)) {
            assertThat(settled.await(5, TimeUnit.SECONDS)).as("the cdc drive settled").isTrue();
        }
        assertThat(failure.get()).as("walking the table map must not fail the stream").isNull();
        assertThat(got).hasSize(1);
        // The entry carries the discovered table rather than a bare name: its column count is the one
        // discovery reported, so a map walked before the schemas were filled in would read zero here.
        assertThat(ConvertedValue.unwrapRow(got.get(0).after())).containsEntry("name", "t1").containsEntry("columns", 1L);
    }

    @Test
    void cdcThatFailsWhileStreamingReportsItThroughOnError(@TempDir Path dir) throws Exception {
        // The cdc stream runs on a daemon thread, so a stream that dies cannot throw back to whoever
        // started it; the failure reaches the caller only through the listener's error channel. Without
        // that channel a dead tail is invisible above this port.
        Path jar = Synthetic.throwingStreamSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.ThrowingStream", null));
        AtomicReference<Throwable> reported = new AtomicReference<>();
        CountDownLatch failed = new CountDownLatch(1);
        CaptureListener listener = new CaptureListener() {
            @Override
            public void onBatch(List<Envelope> events, Optional<SourcePosition> position) {
            }

            @Override
            public void onError(Throwable error) {
                reported.set(error);
                failed.countDown();
            }
        };
        try (Subscription sub = port.cdc(config("t1"), CaptureStart.present(), listener)) {
            assertThat(failed.await(5, TimeUnit.SECONDS))
                    .as("the cdc stream failure was reported through onError")
                    .isTrue();
        }
        assertThat(reported.get()).isNotNull();
    }

    /**
     * What the error channel carries is a coded capture failure, not the connector's own throwable.
     *
     * <p>Reporting it is half the contract; the other half is what the reader can do with it. This
     * failure is the last one in the pipeline to keep its diagnosis: nothing above this port knows what a
     * Debezium exception is, and the reading a user is shown - the published failure code - is built by
     * walking the cause chain for something coded. An uncoded throwable makes that walk find nothing, so a
     * connector refusing to start for a reason it stated precisely ("the server is not configured to use a
     * FULL binlog_row_image") reaches the user as "the job died", with the sentence that says what to
     * change surviving only in a log line.
     *
     * <p>The snapshot side of this same port already wraps what it catches. The stream side was the one
     * that did not, which is why the codes that went missing were the ones a cdc failure would have
     * carried.
     */
    @Test
    void cdcThatFailsWhileStreamingReportsACodedCaptureFailure(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.throwingStreamSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.ThrowingStream", null));
        AtomicReference<Throwable> reported = new AtomicReference<>();
        CountDownLatch failed = new CountDownLatch(1);
        CaptureListener listener = new CaptureListener() {
            @Override
            public void onBatch(List<Envelope> events, Optional<SourcePosition> position) {
            }

            @Override
            public void onError(Throwable error) {
                reported.set(error);
                failed.countDown();
            }
        };
        try (Subscription sub = port.cdc(config("t1"), CaptureStart.present(), listener)) {
            assertThat(failed.await(5, TimeUnit.SECONDS)).isTrue();
        }

        assertThat(reported.get())
                .as("what the error channel carries, which is what the published code is derived from")
                .isInstanceOf(TapstateException.class);
        TapstateException coded = (TapstateException) reported.get();
        assertThat(coded.code().code()).isEqualTo(ConnectorError.CAPTURE_FAILED.code());
        assertThat(coded.args())
                .as("the connector that failed, and enough of its own words to act on")
                .containsKey("connector")
                .containsKey("detail");
        assertThat(coded.getCause())
                .as("the connector's own throwable is kept underneath rather than replaced by the code")
                .isNotNull();
    }

    @Test void aStillRunningOriginalCdcSubscriptionRefusesCloseAndCanBeRetried(@TempDir Path dir) throws Exception {
        Path jar=Synthetic.emittingSource(dir);var entered=new CountDownLatch(1);var release=new CountDownLatch(1);
        var port=new PdkCapturePort(provisioner(jar,"synthetic.EmittingSource",null));
        var sub=port.cdc(config("t1"),CaptureStart.present(),(events,position) -> {
            entered.countDown();
            while(release.getCount()!=0)try {release.await();}catch(InterruptedException stopping) { }
        });
        try {
            assertThat(entered.await(5,TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(sub::close).isInstanceOfSatisfying(TapstateException.class,error -> assertThat(error.code()).isEqualTo(ConnectorError.CAPTURE_FAILED));
        } finally {release.countDown();sub.close();}
        assertThatCode(sub::close).doesNotThrowAnyException();
    }

    @Test void hostExitWaitKeepsTheOriginalReaderThroughInterruptAndTimeout() throws Exception {
        var type = io.tapstate.adapters.pdk.fixture.StopFailureSource.class;
        var classes = Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI());
        var ref = new ConnectorRef(List.of(classes), type.getName(), "2.0.8", null);
        var opens = new AtomicInteger();
        var stops = new AtomicInteger();
        java.util.function.Supplier<Runnable> acquire = () -> {
            opens.incrementAndGet();
            return stops::incrementAndGet;
        };
        var source = new CaptureConfig("demo", Map.of("acquire", acquire), List.of("t1"));
        var entered = new CountDownLatch(1);
        var cancelled = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var host = new PdkCapturePort.HostShutdown();
        try (var port = new PdkCapturePort(id -> ref)) {
            host.bind(port);
            var original = port.cdc(source, CaptureStart.present(), (events, position) -> {
                entered.countDown();
                long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
                while (release.getCount() != 0) {
                    try {
                        if (!release.await(limit - System.nanoTime(), TimeUnit.NANOSECONDS))
                            throw new AssertionError("callback was never released");
                    } catch (InterruptedException stopping) {
                        cancelled.countDown();
                    }
                }
            });
            try {
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                var drain = host.drain();
                assertThat(drain).isNotDone();
                var waiter = new java.util.concurrent.FutureTask<Boolean>(() -> {
                    assertThatThrownBy(original::close).isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(ConnectorError.CAPTURE_FAILED);
                        assertThat(failure.getCause()).isInstanceOf(InterruptedException.class);
                        assertThat(failure.args()).containsOnlyKeys("connector", "detail")
                                .containsEntry("connector", "demo")
                                .containsEntry("detail", "waiting for the original capture to stop was interrupted");
                    });
                    return Thread.currentThread().isInterrupted();
                });
                var thread = new Thread(waiter);
                thread.start();
                try {
                    assertThat(cancelled.await(3, TimeUnit.SECONDS)).isTrue();
                    thread.interrupt();
                    assertThat(waiter.get(3, TimeUnit.SECONDS)).isTrue();
                } finally {
                    thread.interrupt();
                    thread.join(3000);
                }
                assertThat(thread.isAlive()).isFalse();
                host.stop(System.nanoTime());
                assertThatThrownBy(original::close).isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ConnectorError.CAPTURE_FAILED);
                    assertThat(failure.getCause()).isInstanceOf(java.util.concurrent.TimeoutException.class);
                    assertThat(failure.args()).containsOnlyKeys("connector", "detail")
                            .containsEntry("connector", "demo")
                            .containsEntry("detail", "the original capture is still ending; retry its stop");
                });
                assertThat(drain).isNotDone();
                assertThatThrownBy(() -> port.cdc(source, CaptureStart.present(), (events, position) -> {}))
                        .isInstanceOfSatisfying(TapstateException.class,
                                failure -> assertThat(failure.code()).isEqualTo(ConnectorError.CAPTURE_FAILED));
                assertThat(opens).hasValue(1);
            } finally {
                release.countDown();
                host.stop(System.nanoTime() + TimeUnit.SECONDS.toNanos(7));
                original.close();
            }
            original.close();
            assertThat(opens).hasValue(1);
            assertThat(stops).hasValue(1);
        }
    }

    @Test
    void cdcSubscriptionCloseIsIdempotent(@TempDir Path dir) throws Exception {
        // The Subscription contract promises idempotent close; a second close must be a no-op, not a
        // second interrupt / stop / loader close.
        Path jar = Synthetic.emittingSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.EmittingSource", null));
        Subscription sub = port.cdc(config("t1"), CaptureStart.present(), (e, pos) -> {
        });
        sub.close();
        assertThatCode(sub::close).doesNotThrowAnyException();
    }

    @Test
    void aStartedReaderReportsTheLaterInterruptionWithoutRepeatingRecovery(@TempDir Path dir) throws Exception {
        String channel = "stream-retry-" + java.util.UUID.randomUUID();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var delivered = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        var recovered = new java.util.concurrent.atomic.AtomicInteger();
        System.getProperties().put(channel + ".entered", entered);
        System.getProperties().put(channel + ".delivered", delivered);
        var jar = Synthetic.asyncFailingStreamSource(dir, channel, true);
        var port = new PdkCapturePort(provisioner(jar, "synthetic.AsyncFailingStreamSource", null))
                .withReadRetries(operation -> io.tapstate.spi.store.RetrySettingsStore.DEFAULT)
                .withStreamRecovery(failure -> interrupted.countDown(), recovered::incrementAndGet, () -> true);
        try (var sub = port.cdc(config("t1"), CaptureStart.present(), (events, position) -> {
            entered.countDown();
            try {
                if (!release.await(10, TimeUnit.SECONDS)) throw new AssertionError("delivery never released");
            } catch (InterruptedException cancelled) {
                Thread.currentThread().interrupt();
                throw new AssertionError(cancelled);
            }
        })) {
            try {
                assertThat(interrupted.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(delivered.getCount()).isOne();
            } finally {
                release.countDown();
            }
            assertThat(delivered.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(recovered).hasValue(1);
        } finally {
            System.getProperties().remove(channel + ".entered");
            System.getProperties().remove(channel + ".delivered");
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void streamRecoverySurvivesAPreparationWrapper(boolean snapshot, @TempDir Path dir) throws Exception {
        String channel = "stream-retry-preparation-" + java.util.UUID.randomUUID();
        var entered = new CountDownLatch(1);
        var delivered = new CountDownLatch(1);
        var reported = new CountDownLatch(1);
        var recovered = new java.util.concurrent.atomic.AtomicInteger();
        var interruption = new AtomicReference<io.tapstate.core.common.FailureFact>();
        var terminal = new AtomicReference<io.tapstate.core.common.FailureFact>();
        System.getProperties().put(channel + ".entered", entered);
        System.getProperties().put(channel + ".delivered", delivered);
        var jar = Synthetic.asyncFailingStreamSource(dir, channel, false);
        try (var original = new PdkCapturePort(provisioner(jar, "synthetic.AsyncFailingStreamSource", null))
                .withReadRetries(operation -> io.tapstate.spi.store.RetrySettingsStore.DEFAULT)
                .withStreamRecovery(failure -> {
                    interruption.set(failure);
                    reported.countDown();
                }, recovered::incrementAndGet, () -> true);
             var configured = snapshot ? original.withSnapshotPreparation((request, seam, actual) -> {})
                     : original.withStreamPreparation(actual -> {});
             var sub = configured.cdc(config("t1"), CaptureStart.present(), new CaptureListener() {
                 @Override public void onBatch(List<Envelope> events, Optional<SourcePosition> position) {
                     entered.countDown();
                 }
                 @Override public void onFailure(io.tapstate.core.common.FailureFact failure) {
                     terminal.set(failure);
                     reported.countDown();
                 }
             })) {
            assertThat(reported.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(delivered.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(terminal.get()).isNull();
            assertThat(interruption.get()).isNotNull();
            assertThat(recovered).hasValue(1);
        } finally {
            System.getProperties().remove(channel + ".entered");
            System.getProperties().remove(channel + ".delivered");
        }
    }

    @Test
    void aConnectorStartedSignalEndsQuietRecoveryWithoutAChangeOrPosition(@TempDir Path dir) throws Exception {
        try (var probe = RecoveryProbe.open(dir, "started-heartbeat");
             var sub = probe.start()) {
            assertThat(probe.entered.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(probe.started.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(probe.heartbeat.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(probe.recovered).hasValue(1);
            assertThat(probe.adapterStarts).hasValue(0);
            assertThat(probe.batches).hasValue(1);
            assertThat(probe.emptyBatches).hasValue(1);
            assertThat(probe.positionlessBatches).hasValue(1);
            assertThat(probe.terminalFailures).hasValue(0);

            probe.commands.add("return");
            assertThat(probe.ended.await(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void aQuietInvocationWithoutStartedConfirmsAtThirtyMinutes(@TempDir Path dir) throws Exception {
        try (var probe = RecoveryProbe.open(dir, "quiet");
             var sub = probe.start()) {
            assertThat(probe.entered.await(5, TimeUnit.SECONDS)).isTrue();
            probe.timer.advance(Duration.ofMinutes(30).minusNanos(1));
            assertThat(probe.recovered).hasValue(0);
            probe.timer.advance(Duration.ofNanos(1));
            probe.timer.fire();
            assertThat(probe.recovered).hasValue(1);
            assertThat(probe.started.getCount()).isOne();
            assertThat(probe.adapterStarts).hasValue(0);
            assertThat(probe.batches).hasValue(0);
            assertThat(probe.terminalFailures).hasValue(0);

            probe.commands.add("return");
            assertThat(probe.ended.await(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void recoveryObservationStartsAtTheStreamInvocationAfterPreflight(@TempDir Path dir) throws Exception {
        var prepareEntered = new CountDownLatch(1);
        var prepareRelease = new CountDownLatch(1);
        try (var probe = RecoveryProbe.open(dir, "quiet", actual -> {
            prepareEntered.countDown();
            try {
                if (!prepareRelease.await(5, TimeUnit.SECONDS)) throw new AssertionError("preflight never released");
            } catch (InterruptedException cancelled) {
                Thread.currentThread().interrupt();
                throw new AssertionError(cancelled);
            }
        }); var caller = Executors.newSingleThreadExecutor()) {
            var opening = caller.submit(probe::start);
            try {
                assertThat(prepareEntered.await(5, TimeUnit.SECONDS)).isTrue();
                probe.timer.advance(Duration.ofMinutes(30));
                assertThat(probe.timer.scheduled.get()).isNull();
                assertThat(probe.recovered).hasValue(0);
            } finally {
                prepareRelease.countDown();
            }
            try (var sub = opening.get(5, TimeUnit.SECONDS)) {
                assertThat(probe.entered.await(5, TimeUnit.SECONDS)).isTrue();
                probe.timer.advance(Duration.ofMinutes(30).minusNanos(1));
                assertThat(probe.recovered).hasValue(0);
                probe.timer.advance(Duration.ofNanos(1));
                assertThat(probe.recovered).hasValue(1);
                assertThat(probe.batches).hasValue(0);
                assertThat(probe.terminalFailures).hasValue(0);
                probe.commands.add("return");
                assertThat(probe.ended.await(5, TimeUnit.SECONDS)).isTrue();
            }
        } finally {
            prepareRelease.countDown();
        }
    }

    @Test
    void anEarlySourceFailureDisarmsTheQuietObservationTimer(@TempDir Path dir) throws Exception {
        try (var probe = RecoveryProbe.open(dir, "quiet");
             var sub = probe.start()) {
            assertThat(probe.entered.await(5, TimeUnit.SECONDS)).isTrue();
            probe.commands.add("fail");
            assertThat(probe.interrupted.await(5, TimeUnit.SECONDS)).isTrue();
            probe.assertDisarmed();
            assertThat(probe.terminalFailures).hasValue(0);
        }
    }

    @Test
    void aNormalReturnBeforeTheQuietWindowDisarmsItsTimer(@TempDir Path dir) throws Exception {
        try (var probe = RecoveryProbe.open(dir, "return");
             var sub = probe.start()) {
            assertThat(probe.entered.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(probe.ended.await(5, TimeUnit.SECONDS)).isTrue();
            probe.assertDisarmed();
            assertThat(probe.terminalFailures).hasValue(0);
        }
    }

    @Test
    void closingAQuietSubscriptionCancelsItsRecoveryTimer(@TempDir Path dir) throws Exception {
        var probe = RecoveryProbe.open(dir, "quiet");
        var sub = probe.start();
        try {
            assertThat(probe.entered.await(5, TimeUnit.SECONDS)).isTrue();
            sub.close();
            probe.assertDisarmed();
            assertThat(probe.terminalFailures).hasValue(0);
        } finally {
            sub.close();
            probe.close();
        }
    }

    private static final class ManualRecoveryScheduler implements PdkCapturePort.StreamRecoveryScheduler {
        private record Confirmation(long deadline, Runnable action) {}

        private final AtomicLong now = new AtomicLong();
        private final AtomicReference<Confirmation> scheduled = new AtomicReference<>();
        private final CountDownLatch cancelled = new CountDownLatch(1);

        @Override public long nanoTime() { return now.get(); }

        @Override public Runnable scheduleAt(long deadline, Runnable confirm) {
            assertThat(scheduled.compareAndSet(null, new Confirmation(deadline, confirm))).isTrue();
            return cancelled::countDown;
        }

        void advance(Duration elapsed) {
            long time = now.addAndGet(elapsed.toNanos());
            var confirmation = scheduled.get();
            if (confirmation != null && cancelled.getCount() != 0 && time >= confirmation.deadline()) {
                confirmation.action().run();
            }
        }

        // A timer may already be dispatching while the reader is being closed.
        void fire() {
            scheduled.get().action().run();
        }
    }

    private static final class RecoveryProbe implements AutoCloseable {
        private final String channel = "stream-recovery-window-" + java.util.UUID.randomUUID();
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch started = new CountDownLatch(1);
        private final CountDownLatch heartbeat = new CountDownLatch(1);
        private final CountDownLatch ended = new CountDownLatch(1);
        private final CountDownLatch interrupted = new CountDownLatch(1);
        private final ManualRecoveryScheduler timer = new ManualRecoveryScheduler();
        private final BlockingQueue<String> commands = new LinkedBlockingQueue<>();
        private final AtomicInteger recovered = new AtomicInteger();
        private final AtomicInteger adapterStarts = new AtomicInteger();
        private final AtomicInteger batches = new AtomicInteger();
        private final AtomicInteger emptyBatches = new AtomicInteger();
        private final AtomicInteger positionlessBatches = new AtomicInteger();
        private final AtomicInteger terminalFailures = new AtomicInteger();
        private final PdkCapturePort port;

        private RecoveryProbe(Path dir, String mode, PdkCapturePort.StreamPreparer streamPreparer) throws Exception {
            System.getProperties().put(channel + ".mode", mode);
            System.getProperties().put(channel + ".entered", entered);
            System.getProperties().put(channel + ".started", started);
            System.getProperties().put(channel + ".heartbeat", heartbeat);
            System.getProperties().put(channel + ".ended", ended);
            System.getProperties().put(channel + ".commands", commands);
            var jar = Synthetic.recoverySignalStreamSource(dir, channel);
            var configured = new PdkCapturePort(provisioner(jar, "synthetic.RecoverySignalStreamSource", null))
                    .withReadRetries(operation -> new io.tapstate.core.common.RetryPolicy(true,
                            Duration.ofSeconds(1), Duration.ofHours(8)))
                    .withStreamRecovery(failure -> interrupted.countDown(), recovered::incrementAndGet, () -> true)
                    .withStreamRecoveryScheduler(timer);
            if (streamPreparer != null) configured = configured.withStreamPreparation(streamPreparer);
            port = configured;
        }

        static RecoveryProbe open(Path dir, String mode) throws Exception {
            return open(dir, mode, null);
        }

        static RecoveryProbe open(Path dir, String mode, PdkCapturePort.StreamPreparer streamPreparer) throws Exception {
            return new RecoveryProbe(dir, mode, streamPreparer);
        }

        void assertDisarmed() throws InterruptedException {
            assertThat(timer.cancelled.await(5, TimeUnit.SECONDS)).isTrue();
            timer.advance(Duration.ofMinutes(30));
            timer.fire();
            assertThat(recovered).hasValue(0);
        }

        Subscription start() {
            return port.cdc(config("t1"), CaptureStart.present(), new io.tapstate.spi.capture.CaptureStartedListener() {
                @Override public void onStart(SourcePosition position) { adapterStarts.incrementAndGet(); }
                @Override public void onBatch(List<Envelope> events, Optional<SourcePosition> position) {
                    batches.incrementAndGet();
                    if (events.isEmpty()) emptyBatches.incrementAndGet();
                    if (position.isEmpty()) positionlessBatches.incrementAndGet();
                }
                @Override public void onFailure(io.tapstate.core.common.FailureFact failure) {
                    terminalFailures.incrementAndGet();
                }
            });
        }

        @Override public void close() {
            port.close();
            for (String suffix : List.of(".mode", ".entered", ".started", ".heartbeat", ".ended", ".commands"))
                System.getProperties().remove(channel + suffix);
        }
    }

    @Test void aRefusedPreflightRetainsItsGatedPluginStopAndCannotOpenAReplacement(@TempDir Path dir) throws Exception {
        String channel="preflight-stop-"+java.util.UUID.randomUUID();
        var entered=new CountDownLatch(1);var release=new CountDownLatch(1);var ended=new CountDownLatch(1);
        System.getProperties().put(channel+".entered",entered);System.getProperties().put(channel+".release",release);System.getProperties().put(channel+".ended",ended);
        var provisions=new java.util.concurrent.atomic.AtomicInteger();
        Path jar=Synthetic.gatedStopSource(dir,channel);
        var ref=new ConnectorRef(List.of(jar),"synthetic.GatedStopSource","2.0.8",null);
        var original=new TapstateException(io.tapstate.spi.store.IoError.SRS_MODEL_UNAVAILABLE,
                Map.of("chain","original","table","t1","version","0"),null);
        var port=new PdkCapturePort(id -> {provisions.incrementAndGet();return ref;}).withStreamPreparation(actual -> {throw original;});
        try {
            assertThatThrownBy(() -> port.cdc(config("t1"),CaptureStart.present(),(events,position) -> {}))
                    .isSameAs(original).satisfies(failure -> assertThat(failure.getSuppressed()).singleElement()
                            .isInstanceOfSatisfying(TapstateException.class,cleanup -> assertThat(cleanup.code()).isEqualTo(ConnectorError.CAPTURE_FAILED)));
            assertThat(entered.await(5,TimeUnit.SECONDS)).isTrue();assertThat(ended.getCount()).isOne();
            assertThatThrownBy(() -> port.cdc(config("t1"),CaptureStart.present(),(events,position) -> {}))
                    .isInstanceOfSatisfying(TapstateException.class,failure -> assertThat(failure.code()).isEqualTo(ConnectorError.CAPTURE_FAILED));
            assertThat(provisions).hasValue(1);
            var clone=port.withStreamPreparation(actual -> {});
            assertThatThrownBy(() -> clone.cdc(config("t1"),CaptureStart.present(),(events,position) -> {}))
                    .isInstanceOfSatisfying(TapstateException.class,failure -> assertThat(failure.code()).isEqualTo(ConnectorError.CAPTURE_FAILED));
            assertThat(provisions).hasValue(1);
            release.countDown();((AutoCloseable)(Object)port).close();
            assertThat(ended.await(5,TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> port.cdc(config("t1"),CaptureStart.present(),(events,position) -> {})).isSameAs(original);
            assertThat(provisions).hasValue(2);
        } finally {
            release.countDown();assertThat(ended.await(5,TimeUnit.SECONDS)).isTrue();
            if ((Object)port instanceof AutoCloseable close) close.close();
            for(String key:List.of(".entered",".release",".ended"))System.getProperties().remove(channel+key);
        }
    }

    @Test void aHostDeferredPreflightRetainsItsExactConnectorUntilTheHostClosesIt(@TempDir Path dir) throws Exception {
        String channel = "preflight-deferred-" + java.util.UUID.randomUUID();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var ended = new CountDownLatch(1);
        System.getProperties().put(channel + ".entered", entered);
        System.getProperties().put(channel + ".release", release);
        System.getProperties().put(channel + ".ended", ended);
        var provisions = new java.util.concurrent.atomic.AtomicInteger();
        var ref = new ConnectorRef(List.of(Synthetic.gatedStopSource(dir, channel)), "synthetic.GatedStopSource", "2.0.8", null);
        var original = new TapstateException(io.tapstate.spi.store.IoError.SRS_MODEL_UNAVAILABLE,
                Map.of("chain", "original", "table", "t1", "version", "0"), null);
        var port = new PdkCapturePort(id -> { provisions.incrementAndGet(); return ref; })
                .withDeferredPreflightClose(failure -> failure == original)
                .withStreamPreparation(actual -> { throw original; });
        try (var callers = java.util.concurrent.Executors.newSingleThreadExecutor()) {
            try {
                assertThatThrownBy(() -> port.cdc(config("t1"), CaptureStart.present(), (events, position) -> {})).isSameAs(original);
                assertThat(original.getSuppressed()).isEmpty();
                assertThat(entered.getCount()).isOne();
                var closing = callers.submit(port::close);
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(closing).isNotDone();
                release.countDown();
                closing.get(5, TimeUnit.SECONDS);
                assertThat(ended.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(provisions).hasValue(1);
            } finally {
                release.countDown();
                port.close();
                for (String key : List.of(".entered", ".release", ".ended")) System.getProperties().remove(channel + key);
            }
        }
    }

    @Test void aPendingPreflightAlsoFencesSnapshotOpeningsThroughAPreparedClone(@TempDir Path dir) throws Exception {
        String channel="preflight-snapshot-"+java.util.UUID.randomUUID();
        var entered=new CountDownLatch(1);var release=new CountDownLatch(1);var ended=new CountDownLatch(1);
        System.getProperties().put(channel+".entered",entered);System.getProperties().put(channel+".release",release);System.getProperties().put(channel+".ended",ended);
        var provisions=new java.util.concurrent.atomic.AtomicInteger();
        var ref=new ConnectorRef(List.of(Synthetic.gatedStopSource(dir,channel)),"synthetic.GatedStopSource","2.0.8",null);
        var port=new PdkCapturePort(id -> {provisions.incrementAndGet();return ref;}).withStreamPreparation(actual -> {
            throw new TapstateException(io.tapstate.spi.store.IoError.SRS_MODEL_UNAVAILABLE,Map.of("chain","original","table","t1","version","0"),null);
        });
        var unexpected=new AtomicReference<SnapshotSession>();
        try {
            assertThatThrownBy(() -> port.cdc(config("t1"),CaptureStart.present(),(events,position) -> {}))
                    .isInstanceOfSatisfying(TapstateException.class,failure -> {
                        assertThat(failure.code()).isEqualTo(io.tapstate.spi.store.IoError.SRS_MODEL_UNAVAILABLE);
                        assertThat(failure.getSuppressed()).singleElement().isInstanceOfSatisfying(TapstateException.class,
                                cleanup -> assertThat(cleanup.code()).isEqualTo(ConnectorError.CAPTURE_FAILED));
                    });
            var clone=port.withSnapshotPreparation((request,seam,actual) -> {});
            assertThatThrownBy(() -> unexpected.set(clone.snapshotSession(config("t1"),new io.tapstate.spi.capture.SnapshotPreparation(1,null))))
                    .isInstanceOfSatisfying(TapstateException.class,failure -> assertThat(failure.code()).isEqualTo(ConnectorError.CAPTURE_FAILED));
            assertThat(provisions).hasValue(1);
        } finally {
            release.countDown();if(unexpected.get()!=null)unexpected.get().close();((AutoCloseable)(Object)port).close();
            assertThat(ended.await(5,TimeUnit.SECONDS)).isTrue();
            for(String key:List.of(".entered",".release",".ended"))System.getProperties().remove(channel+key);
        }
    }

    @Test void aTransientPluginStopFailureRetriesTheOriginalInstanceWithoutOpeningAnother(@TempDir Path dir) throws Exception {
        String channel="preflight-stop-retry-"+java.util.UUID.randomUUID();
        var stops=new java.util.concurrent.atomic.AtomicInteger();var provisions=new java.util.concurrent.atomic.AtomicInteger();
        System.getProperties().put(channel,stops);
        var ref=VerifiedStopFixture.retryingPreflight(Synthetic.retryingStopSource(dir,channel));
        var port=new PdkCapturePort(id -> {provisions.incrementAndGet();return ref;}).withStreamPreparation(actual -> {
            throw new TapstateException(io.tapstate.spi.store.IoError.SRS_MODEL_UNAVAILABLE,Map.of("chain","original","table","t1","version","0"),null);
        });
        try {
            assertThatThrownBy(() -> port.cdc(config("t1"),CaptureStart.present(),(events,position) -> {}))
                    .isInstanceOfSatisfying(TapstateException.class,failure -> {
                        assertThat(failure.code()).isEqualTo(io.tapstate.spi.store.IoError.SRS_MODEL_UNAVAILABLE);
                        assertThat(failure.getSuppressed()).singleElement().isInstanceOfSatisfying(TapstateException.class,
                                cleanup -> assertThat(cleanup.code()).isEqualTo(ConnectorError.CAPTURE_FAILED));
                    });
            assertThat(stops).hasValue(1);assertThat(provisions).hasValue(1);
            assertThatCode(() -> ((AutoCloseable)(Object)port).close()).doesNotThrowAnyException();
            assertThat(stops).hasValue(2);assertThat(provisions).hasValue(1);
            ((AutoCloseable)(Object)port).close();assertThat(stops).hasValue(2);
        } finally {
            try {((AutoCloseable)(Object)port).close();}catch(TapstateException expectedOnDefectiveVersion) { }
            System.getProperties().remove(channel);
        }
    }

    @ExtendWith(VerifiedStopFixture.RetainedModels.class)
    @Test void unverifiedPreflightStopRetainsTheOpeningFailureAndBlocksReplacement(@TempDir Path dir) throws Exception {
        String channel = "unverified-preflight-" + java.util.UUID.randomUUID();
        var stops = new AtomicInteger();
        var provisions = new AtomicInteger();
        var ref = new ConnectorRef(List.of(Synthetic.retryingStopSource(dir, channel)),
                "synthetic.RetryingStopSource", "2.0.8", null);
        var original = new TapstateException(io.tapstate.spi.store.IoError.SRS_MODEL_UNAVAILABLE,
                Map.of("chain", "original", "table", "t1", "version", "0"), null);
        var port = new PdkCapturePort(id -> {
            provisions.incrementAndGet();
            return ref;
        }).withStreamPreparation(actual -> { throw original; });
        System.getProperties().put(channel, stops);
        try {
            Runnable open = () -> port.cdc(config("t1"), CaptureStart.present(), (events, position) -> {});
            assertThatThrownBy(open::run).isSameAs(original);
            assertThat(original.getSuppressed()).singleElement().isInstanceOfSatisfying(TapstateException.class,
                    cleanup -> assertThat(cleanup.code()).isEqualTo(ConnectorError.CAPTURE_FAILED));
            var cause = original.getSuppressed()[0].getCause();
            assertThat(cause).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(open::run).isInstanceOfSatisfying(TapstateException.class, blocked -> {
                assertThat(blocked.getCause()).isSameAs(cause);
                assertThat(blocked.code()).isEqualTo(ConnectorError.CAPTURE_FAILED);
                assertThat(blocked.getMessage()).doesNotContain("synthetic transient stop failure");
            });
            assertThatThrownBy(port::close).isInstanceOfSatisfying(TapstateException.class,
                    cleanup -> assertThat(cleanup.code()).isEqualTo(ConnectorError.CAPTURE_FAILED));
            assertThat(stops).hasValue(1);
            assertThat(provisions).hasValue(1);
        } finally {
            System.getProperties().remove(channel, stops);
        }
    }

    @Test void refusedOpeningCleanupWaitsForAnAdmittedConnectorOwnedDeliveryAfterTheWorkerEnds(@TempDir Path dir) throws Exception {
        var ref=new ConnectorRef(List.of(Synthetic.emittingSource(dir)),"synthetic.EmittingSource","2.0.8",null);
        var provisions=new java.util.concurrent.atomic.AtomicInteger();
        var port=new PdkCapturePort(id -> {provisions.incrementAndGet();return ref;});
        var connector=PdkConnector.open("demo",ref,Map.of(),null,null,null);
        var workerFailure=new AtomicReference<Throwable>();
        var worker=new Thread(() -> {try {connector.underLoader(() -> {connector.connector().init(connector.context());return null;});}
            catch(Throwable failure){workerFailure.set(failure);}},"fixture-ended-preflight-worker");
        worker.start();worker.join(5000);assertThat(worker.isAlive()).isFalse();assertThat(workerFailure.get()).isNull();
        var delivery=new PdkCapturePort.CdcDelivery();var entered=new CountDownLatch(1);var release=new CountDownLatch(1);var exited=new CountDownLatch(1);
        var unexpected=new AtomicReference<Throwable>();
        var callback=new Thread(() -> {try {delivery.accept(() -> {
            entered.countDown();boolean interrupted=false;
            try {for(;;)try {release.await();break;}catch(InterruptedException ignored){interrupted=true;}}
            finally {exited.countDown();if(interrupted)Thread.currentThread().interrupt();}
        });}catch(CancellationException expected){/* Cancellation is the completed boundary's normal result. */}
            catch(Throwable failure){unexpected.set(failure);}},"fixture-admitted-delivery");
        callback.start();
        try {
            assertThat(entered.await(5,TimeUnit.SECONDS)).isTrue();
            // Arrange the exact race state after a timed-out caller cancels a just-admitted callback.
            delivery.cancel();
            assertThatThrownBy(() -> port.abortPreflight(config("t1"),connector,worker,delivery))
                    .isInstanceOfSatisfying(TapstateException.class,failure -> assertThat(failure.code()).isEqualTo(ConnectorError.CAPTURE_FAILED));
            assertThat(exited.getCount()).isOne();
            assertThatThrownBy(() -> port.snapshotSession(config("t1")))
                    .isInstanceOfSatisfying(TapstateException.class,failure -> assertThat(failure.code()).isEqualTo(ConnectorError.CAPTURE_FAILED));
            assertThat(provisions).hasValue(0);
        } finally {
            release.countDown();callback.join(5000);port.close();assertThat(callback.isAlive()).isFalse();
            assertThat(exited.getCount()).isZero();assertThat(unexpected.get()).isNull();
        }
    }

    @Test
    void closingACdcSubscriptionDoesNotReportItsInterruptedBatchAsAFailure(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.emittingSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.EmittingSource", null));
        CountDownLatch batchEntered = new CountDownLatch(1);
        CountDownLatch keepBatchParked = new CountDownLatch(1);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CaptureListener listener = new CaptureListener() {
            @Override
            public void onBatch(List<Envelope> events, Optional<SourcePosition> position) {
                batchEntered.countDown();
                try {
                    keepBatchParked.await();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new CancellationException("the cdc batch was interrupted while it waited for room");
                }
            }

            @Override
            public void onError(Throwable error) {
                failure.set(error);
            }
        };
        try (Subscription sub = port.cdc(config("t1"), CaptureStart.present(), listener)) {
            assertThat(batchEntered.await(5, TimeUnit.SECONDS)).as("the stream reached its parked batch").isTrue();

            long closing = System.nanoTime();
            sub.close();

            assertThat(Duration.ofNanos(System.nanoTime() - closing))
                    .as("close interrupts and joins the parked stream without waiting out its backpressure")
                    .isLessThan(Duration.ofSeconds(1));
        }
        assertThat(failure.get())
                .as("an interruption caused by subscription close is normal teardown")
                .isNull();
    }

    /**
     * The interrupt a close sends wakes whatever the batch is waiting in, and that need not answer with a
     * {@link CancellationException}: a store write breaks off with its driver's own exception, as the
     * capture's checkpoint write does. The close is still what stopped the stream.
     */
    @Test
    void closingACdcSubscriptionDoesNotReportAWriteItsInterruptBrokeOffAsAFailure(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.emittingSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.EmittingSource", null));
        ParkedBatch parked = new ParkedBatch(
                interrupted -> new IllegalStateException("the checkpoint write was interrupted", interrupted));

        closeWhileParked(port.cdc(config("t1"), CaptureStart.present(), parked), parked);

        assertThat(parked.failure.get())
                .as("an interruption caused by subscription close is normal teardown, whatever it surfaces as")
                .isNull();
    }

    /**
     * A connector may wrap whatever its hand-over throws in an exception of its own on the way out, as a
     * binlog reader does, so even the {@link CancellationException} a parked batch answers with arrives
     * wrapped. The close is still what stopped the stream.
     */
    @Test
    void closingACdcSubscriptionDoesNotReportItsInterruptedBatchThroughAConnectorThatWrapsIt(@TempDir Path dir)
            throws Exception {
        Path jar = Synthetic.wrappingStreamSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.WrappingStream", null));
        ParkedBatch parked = new ParkedBatch(
                interrupted -> new CancellationException("the cdc batch was interrupted while it waited for room"));

        closeWhileParked(port.cdc(config("t1"), CaptureStart.present(), parked), parked);

        assertThat(parked.failure.get())
                .as("an interruption caused by subscription close is normal teardown, however the connector wraps it")
                .isNull();
    }

    /**
     * A JVM error is not how a close stops a stream. Thrown on the way down from one, it is still reported,
     * as it would have been had nobody closed the stream.
     */
    @Test
    void aJvmErrorOnTheWayDownFromACloseIsStillReported(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.emittingSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.EmittingSource", null));
        ParkedBatch parked = new ParkedBatch(interrupted -> {
            throw new OutOfMemoryError("simulated while the batch waited");
        });

        closeWhileParked(port.cdc(config("t1"), CaptureStart.present(), parked), parked);

        assertThat(parked.failure.get())
                .as("a JVM error on a closed stream is reported, not taken for the close")
                .isNotNull()
                .hasRootCauseInstanceOf(OutOfMemoryError.class);
    }

    /**
     * Closes {@code sub} once its stream is parked in a batch, and returns once the close has reached that
     * batch. The close joins the stream, so a failure it was going to report has been reported by then.
     */
    private static void closeWhileParked(Subscription sub, ParkedBatch parked) throws InterruptedException {
        try (sub) {
            assertThat(parked.entered.await(5, TimeUnit.SECONDS)).as("the stream reached its parked batch").isTrue();
        }
        assertThat(parked.interrupted.await(5, TimeUnit.SECONDS))
                .as("the close reached the parked batch, so the stream had a failure to report")
                .isTrue();
    }

    @Test
    void closingBeforeStreamReadInterruptsTheObserverWithoutReportingAFailure(@TempDir Path dir) throws Exception {
        verifyBeforeReadCancellation(dir, false);
    }

    @Test
    void cancellingTheObserverWhileDeliveryIsOpenReportsTheOriginalFailure(@TempDir Path dir) throws Exception {
        verifyBeforeReadCancellation(dir, true);
    }

    private static void verifyBeforeReadCancellation(Path dir, boolean cancelWhileOpen) throws Exception {
        String streamEntry = "tapstate.test.pdk-stream-entry." + java.util.UUID.randomUUID();
        try {
            verifyBeforeReadCancellation(dir, cancelWhileOpen, streamEntry);
            assertThat(System.getProperty(streamEntry)).as("physical stream entry").isNull();
        } finally {
            System.clearProperty(streamEntry);
        }
    }

    private static void verifyBeforeReadCancellation(Path dir, boolean cancelWhileOpen, String streamEntry) throws Exception {
        Path jar = Synthetic.emittingSource(dir, streamEntry);
        var parked = new CountDownLatch(1);
        var wait = new CompletableFuture<Void>();
        var closeInterrupted = new AtomicReference<InterruptedException>();
        var originalCancellation = new AtomicReference<CancellationException>();
        var reported = new CompletableFuture<Throwable>();
        var read = new AtomicBoolean();
        var listener = new CaptureListener() {
            @Override public void onBatch(List<Envelope> events, Optional<SourcePosition> position) {
                read.set(true);
            }
            @Override public void onError(Throwable failure) { reported.complete(failure); }
        };
        try (var port = new PdkCapturePort(provisioner(jar, "synthetic.EmittingSource", null));
                var subscription = port.cdc(config("t1"), CaptureStart.present(), listener, probe -> {
                    parked.countDown();
                    try {
                        wait.get();
                    } catch (CancellationException cancelled) {
                        originalCancellation.set(cancelled);
                        throw cancelled;
                    } catch (InterruptedException interrupted) {
                        closeInterrupted.set(interrupted);
                        Thread.currentThread().interrupt();
                        var stopping = new CancellationException("fixture reader interrupted");
                        stopping.initCause(interrupted);
                        throw stopping;
                    } catch (ExecutionException failed) {
                        throw new AssertionError(failed);
                    }
                })) {
            assertThat(parked.await(5, TimeUnit.SECONDS)).isTrue();
            if (cancelWhileOpen) {
                wait.cancel(false);
                assertThat(reported.get(5, TimeUnit.SECONDS)).isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ConnectorError.CAPTURE_FAILED);
                    assertThat(originalCancellation.get()).isNotNull();
                    assertThat(failure.getCause()).isSameAs(originalCancellation.get());
                });
            }
        }
        assertThat(read).isFalse();
        if (!cancelWhileOpen) {
            assertThat(closeInterrupted.get()).isNotNull();
            assertThat(reported).isNotCompleted();
        }
    }

    /** Parks the first batch until a close interrupts it, then fails the way it was told to. */
    private static final class ParkedBatch implements CaptureListener {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch interrupted = new CountDownLatch(1);
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final CountDownLatch released = new CountDownLatch(1);
        private final Function<InterruptedException, RuntimeException> onInterrupt;

        ParkedBatch(Function<InterruptedException, RuntimeException> onInterrupt) {
            this.onInterrupt = onInterrupt;
        }

        @Override
        public void onBatch(List<Envelope> events, Optional<SourcePosition> position) {
            entered.countDown();
            try {
                released.await();
            } catch (InterruptedException interruption) {
                Thread.currentThread().interrupt();
                interrupted.countDown();
                throw onInterrupt.apply(interruption);
            }
        }

        @Override
        public void onError(Throwable error) {
            failure.set(error);
        }
    }

    @Test
    void handsARecordedPositionBackToTheConnectorAsTheObjectItIssued(@TempDir Path dir) throws Exception {
        // The whole of a resume, end to end: the connector states a position as an object of its own
        // class, that object becomes a token, and the token becomes the object again -- resolved through
        // the connector's own loader, which is the only place its class exists. The connector reports the
        // position it was started from as the row it emits, so this observes the object arriving rather
        // than merely that the call did not throw.
        Path jar = Synthetic.positionedSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.PositionedSource", null));

        String token;
        try (CaptureBatch batch = port.snapshot(config("t1"))) {
            token = batch.seam().orElseThrow().token();
        }

        List<Envelope> seen = new CopyOnWriteArrayList<>();
        CountDownLatch two = new CountDownLatch(2);
        try (Subscription sub = port.cdc(config("t1"),
                CaptureStart.resume(new SourcePosition(token)), (events, position) -> {
                    seen.addAll(events);
                    events.forEach(event -> two.countDown());
                })) {
            assertThat(two.await(5, TimeUnit.SECONDS)).as("two change events delivered").isTrue();
        }

        assertThat(seen.get(0).after())
                .as("the connector reports the position it was started from as the row it emits")
                .containsEntry("id", "seam-1");
    }

    @Test
    void refusesARecordedPositionThisConnectorCannotReadInsteadOfBeginningAtThePresent(@TempDir Path dir)
            throws Exception {
        // Starting at the present instead is the silent form of the same failure: the tail runs, the job
        // is healthy, and every change between the recorded position and where it actually began is gone.
        Path jar = Synthetic.positionedSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.PositionedSource", null));

        assertThatThrownBy(() -> port.cdc(
                config("t1"), CaptureStart.resume(new SourcePosition("not-a-position")),
                (event, position) -> { }))
                .isInstanceOf(TapstateException.class)
                .extracting(e -> ((TapstateException) e).code())
                .isEqualTo(ConnectorError.POSITION_UNREADABLE);
    }

    @Test
    void reportsTheSeamAfterDiscoveryAndBeforeTheSnapshotRead(@TempDir Path dir) throws Exception {
        // Sampled before the first row, so a change made while the snapshot runs falls after the seam and
        // is re-delivered by the tail. Sampled after, it would fall before and never be delivered at all.
        Path jar = Synthetic.positionedSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.PositionedSource", null));

        String token;
        try (CaptureBatch batch = port.snapshot(config("t1"))) {
            assertThat(batch.seam()).isPresent();
            token = batch.seam().orElseThrow().token();
        }

        // The token really is the connector's own offset object and not a rendering of whatever it
        // prints as: read back against the host's loader it is refused, because the class it names
        // exists only inside the connector jar. The port reads it back through the connector's loader,
        // which the resume test drives end to end.
        assertThatThrownBy(() -> ConnectorOffsetCodec.fromToken(
                "demo", token, getClass().getClassLoader()))
                .isInstanceOf(TapstateException.class)
                .hasMessageContaining("PositionedSource");
    }

    @Test
    void aSnapshotOnlyReadSkipsTheStreamPositionAndStillYieldsTheRows(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.positionedSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.PositionedSource", null));
        List<Envelope> rows = new ArrayList<>();

        try (CaptureBatch batch = port.snapshotOnly(config("t1"))) {
            assertThat(batch.seam()).isEmpty();
            while (batch.hasNext()) {
                rows.add(batch.next());
            }
        }

        assertThat(rows).singleElement().satisfies(row -> {
            assertThat(row.op()).isEqualTo(Op.READ);
            assertThat(row.src()).isEqualTo("t1");
            assertThat(ConvertedValue.unwrapRow(row.after())).containsEntry("id", 1L);
        });
    }

    @Test
    void aSnapshotBatchReportsNoSeamWhenTheConnectorNamesNoPosition(@TempDir Path dir) throws Exception {
        // Reporting none is the honest answer, and it is what makes a caller that needs a seam refuse.
        // The failure it replaces is a caller inventing one, which puts the tail somewhere the source
        // never was. This connector registers no offset function at all, so there is nothing to report.
        Path jar = Synthetic.emittingSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.EmittingSource", null));

        try (CaptureBatch batch = port.snapshot(config("t1"))) {
            assertThat(batch.seam()).isEmpty();
        }
    }

    @Test
    void handsOverTheSourceBatchWholeWithTheOnePositionItNamedForIt(@TempDir Path dir)
            throws Exception {
        // The source reads a batch and names one position for it, meaning "everything up to here has
        // been handed over" -- true of the batch and of no prefix of it. Taking the batch apart here
        // would force that one position onto one of the changes and leave the others carrying none,
        // which says of each of those that nothing had been read at it; and it would destroy the only
        // grouping anything downstream could have used to pay a per-act cost once instead of N times.
        Path jar = Synthetic.positionedSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.PositionedSource", null));

        List<List<Envelope>> runs = new CopyOnWriteArrayList<>();
        List<Optional<SourcePosition>> positions = new CopyOnWriteArrayList<>();
        CountDownLatch delivered = new CountDownLatch(1);
        try (Subscription sub = port.cdc(config("t1"), CaptureStart.present(),
                (events, position) -> {
                    runs.add(events);
                    positions.add(position);
                    delivered.countDown();
                })) {
            assertThat(delivered.await(5, TimeUnit.SECONDS)).as("the run was delivered").isTrue();
        }

        assertThat(runs.get(0))
                .as("the two changes the source read together arrive together, in one call")
                .hasSize(2);
        assertThat(positions.get(0))
                .as("the position the source named for that batch, carried once for the batch")
                .isPresent();
    }

    @Test
    void boundedCdcDeliversTheRequestedMaximumAsOneBatchWithTheOriginalPosition(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.positionedSource(dir, 1, PdkCapturePort.deliveryBatchSize());
        var port = new PdkCapturePort(provisioner(jar, "synthetic.PositionedSource", null)).withBoundedDeliveries(true);
        var positions = new CopyOnWriteArrayList<SourcePosition>();
        var received = new CountDownLatch(1);
        try (var sub = port.cdc(config("t1"), CaptureStart.present(), (rows, position) -> {
            assertThat(rows).hasSize(1_000);
            positions.add(position.orElseThrow());
            received.countDown();
        })) {
            assertThat(received.await(5, TimeUnit.SECONDS)).isTrue();
        }
        assertThat(positions).hasSize(1);
        var resumed = new java.util.concurrent.LinkedBlockingQueue<Object>();
        try (var sub = port.cdc(config("t1"), CaptureStart.resume(positions.getFirst()),
                (rows, position) -> resumed.add(rows.getFirst().after().get("id")))) {
            assertThat(resumed.poll(5, TimeUnit.SECONDS)).isEqualTo("batch-9");
        }
    }

    @Test
    void boundedReadsRejectAnOversizedBatchBeforeAnyRowsOrPositionReachTheListener(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.positionedSource(dir, 1_001, 1_001);
        var port = new PdkCapturePort(provisioner(jar, "synthetic.PositionedSource", null)).withBoundedDeliveries(true);
        var batches = new java.util.concurrent.atomic.AtomicInteger();
        var failures = new java.util.concurrent.LinkedBlockingQueue<Throwable>();
        try (var sub = port.cdc(config("t1"), CaptureStart.present(), new CaptureListener() {
            @Override public void onBatch(List<Envelope> rows, Optional<SourcePosition> position) { batches.incrementAndGet(); }
            @Override public void onError(Throwable failure) { failures.add(failure); }
        })) {
            assertThat(failures.poll(5, TimeUnit.SECONDS)).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(ConnectorError.PROJECTION_FAILED));
            assertThat(batches.get()).isZero();
        }
        try (var rows = port.snapshot(config("t1"))) {
            assertThatThrownBy(rows::hasNext).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(ConnectorError.PROJECTION_FAILED));
        }
    }

    @Test
    void aSecondConnectorCallbackWaitsBeforeStagingAndCancellationReleasesBothCallbacks() throws Exception {
        var delivery = new PdkCapturePort.CdcDelivery(true);
        var staged = new CountDownLatch(1);
        var secondStaged = new AtomicBoolean();
        var firstStopped = new CountDownLatch(1);
        var secondStopped = new CountDownLatch(1);
        var hold = new CountDownLatch(1);
        Thread first = new Thread(() -> {
            try {
                delivery.accept(() -> {
                    staged.countDown();
                    try { hold.await(); }
                    catch (InterruptedException cancelled) { Thread.currentThread().interrupt(); }
                });
            } catch (CancellationException expected) { firstStopped.countDown(); }
        });
        Thread second = new Thread(() -> {
            try { delivery.accept(() -> secondStaged.set(true)); }
            catch (CancellationException expected) { secondStopped.countDown(); }
        });
        first.start();
        try {
            assertThat(staged.await(5, TimeUnit.SECONDS)).isTrue();
            second.start();
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (second.getState() != Thread.State.WAITING && second.isAlive() && System.nanoTime() < until) Thread.yield();
            assertThat(second.getState()).isEqualTo(Thread.State.WAITING);
            assertThat(secondStaged).isFalse();
            delivery.cancel();
            assertThat(secondStopped.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(firstStopped.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(secondStaged).isFalse();
        } finally {
            delivery.cancel();
            hold.countDown();
            first.join(5_000);
            second.join(5_000);
        }
    }

    // ---- testConnection / discoverSchema drive ---------------------------------------------------

    @Test
    void discoverSchemaDrivesTheConnectorAndMapsTablesAndFields(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.emittingSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.EmittingSource", null));
        DiscoveredSchema schema = port.discoverSchema(config());
        assertThat(schema.tables()).hasSize(1);
        assertThat(schema.tables().get(0).name()).isEqualTo("t1");
        assertThat(schema.tables().get(0).fields()).extracting("name").contains("id");
    }

    @Test
    void testConnectionReportsTheDiscoveredSchemaAndASample(@TempDir Path dir) throws Exception {
        Path jar = Synthetic.emittingSource(dir);
        PdkCapturePort port = new PdkCapturePort(provisioner(jar, "synthetic.EmittingSource", null));
        ConnectionReport report = port.testConnection(config("t1"));
        assertThat(report.schema().tables()).extracting("name").contains("t1");
        assertThat(report.sample()).isNotEmpty();
    }
}
