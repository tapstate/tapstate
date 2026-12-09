package io.tapstate.adapters.pdk;

import io.tapstate.core.common.FailureFact;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.spi.capture.CaptureBatch;
import io.tapstate.spi.capture.SourcePosition;

import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * A snapshot batch read from the connector while it is being taken. Every event is a snapshot read
 * (op {@code r}). A standalone batch stops and closes its connector; a session batch leaves that
 * connector to its enclosing session. Closing either batch is idempotent and may precede draining.
 *
 * <p><b>The connector reads on a thread of its own, at most a few of its batches ahead of whoever takes the
 * rows.</b> A connector hands its rows over a batch at a time from inside its own read loop, and that loop
 * is paused, by the hand-over waiting, whenever {@link #READ_AHEAD} of its batches are already waiting
 * here -- which pauses the fetch from the source with it. Collecting the whole read first was the shape this
 * replaced: a table held twice over on the heap, as the connector's events and again decoded, before a
 * single row of it could go anywhere, so the heap a snapshot needed was the size of its largest table.
 *
 * <p><b>A batch is decoded by whoever takes it, not where it is handed over.</b> The hand-over runs inside the
 * connector's read loop, so whatever is thrown there is the connector's to handle before anybody else sees it:
 * one wraps it in an exception of its own, another catches it and reads on. Decoded out here, a row the codec
 * refuses is refused where no connector can touch it, and reaches the taker as a projection failure.
 *
 * <p>The seam is sampled before the first row is read and is in hand by the time the batch is. A failure
 * before that is the opening's own and is thrown by it; one afterwards reaches whoever is taking the rows,
 * from {@link #hasNext}, as what it would have been had the whole read been collected first.
 */
final class PdkCaptureBatch implements CaptureBatch {

    /**
     * How many of the connector's batches may wait for the reader of this one. Enough that taking a row never
     * waits on the source while the source has one ready; each batch is at most the size the connector reads
     * in, so this bounds the rows the read holds at once to a few thousand.
     */
    static final int READ_AHEAD = 4;

    /** How long a taker waits between checks that the batch is still open. */
    private static final long POLL_MILLIS = 100;

    private static final long JOIN_MILLIS = 2000;

    /** What the reading thread puts behind the last batch of an ordinary end. */
    private static final Object END = new Object();

    /** What the reading thread puts behind the last batch when the read failed. */
    private record Failure(Throwable cause) {
    }

    /** What a read does: tells {@code reading} the seam once it has one, then hands it the rows. */
    @FunctionalInterface
    interface Read {
        void run(PdkCaptureBatch reading) throws Throwable;
    }

    private final PdkConnector connector;
    private final boolean ownsConnector;
    private final BlockingQueue<Object> ahead = new ArrayBlockingQueue<>(READ_AHEAD);
    private final CompletableFuture<Optional<SourcePosition>> seam = new CompletableFuture<>();
    private final Thread reader;
    private Iterator<Envelope> current = Collections.emptyIterator();
    private boolean over;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicBoolean cleanupStarted = new AtomicBoolean();
    private final CompletableFuture<Void> cleanup = new CompletableFuture<>();

    private PdkCaptureBatch(PdkConnector connector, Read read, String threadName, boolean ownsConnector) {
        this.connector = connector;
        this.ownsConnector = ownsConnector;
        this.reader = new Thread(() -> readAll(read), threadName);
        this.reader.setDaemon(true);
    }

    /**
     * Starts {@code read} on a thread of its own and returns once it has sampled the seam. A standalone
     * read that fails before then is thrown here after its connector has been stopped and closed.
     */
    static PdkCaptureBatch start(PdkConnector connector, Read read, String threadName) {
        return start(connector, read, threadName, true);
    }

    /** A batch whose enclosing snapshot session keeps the connector for the next table. */
    static PdkCaptureBatch start(
            PdkConnector connector, Read read, String threadName, boolean ownsConnector) {
        PdkCaptureBatch batch = unstarted(connector, read, threadName, ownsConnector);
        batch.startReader();
        return batch.awaitSeam();
    }

    /** Registers a session-owned worker before it starts, so closing can interrupt preparation too. */
    static PdkCaptureBatch unstarted(PdkConnector connector, Read read, String threadName, boolean ownsConnector) {
        return new PdkCaptureBatch(connector, read, threadName, ownsConnector);
    }
    void startReader() { reader.start(); }
    boolean isClosed() { return closed.get(); }
    boolean isReading() { return reader.isAlive(); }

    private final AtomicReference<PdkConnector.CapturedReadFailure> readerFailure = new AtomicReference<>();
    private final AtomicReference<FailureFact> decodeFailure = new AtomicReference<>();

    @Override public FailureFact failureFact(Throwable failure) {
        var decoded = decodeFailure.get();
        if (decoded != null && decoded.cause() == failure) return decoded;
        var read = readerFailure.get();
        if (!matchesReaderFailure(read, failure)) return new FailureFact(failure);
        var fact = connector.finishReadFailure(read);
        return fact.cause() == failure ? fact : new FailureFact(failure, fact.diagnostic(), fact.publicFailure());
    }

    void rememberReaderFailure(Throwable failure) {
        rememberReaderFailure(failure, () -> failure);
    }

    void rememberRetryFailure(Throwable failure) {
        rememberReaderFailure(failure, () -> PdkCapturePort.captureFailure(connector, failure));
    }

    private void rememberReaderFailure(Throwable failure, Supplier<Throwable> reported) {
        if (closed.get() || failure instanceof CancellationException
                || failure instanceof InterruptedException || failure instanceof VirtualMachineError) return;
        try {
            readerFailure.set(connector.captureReadFailure(failure, reported.get()));
        } catch (RuntimeException | LinkageError unavailable) {
            readerFailure.set(connector.captureReadFailure(failure, failure));
        }
    }

    private static boolean matchesReaderFailure(PdkConnector.CapturedReadFailure read, Throwable failure) {
        if (read == null) return false;
        Throwable captured = read.fact().cause();
        if (captured == failure) return true;
        // The port emits its own operation wrapper after the retry window rethrows the source failure.
        return captured instanceof TapstateException early && early.code() == ConnectorError.CAPTURE_FAILED
                && failure instanceof TapstateException current && current.code() == early.code()
                && early.getCause() == read.original() && current.getCause() == read.original();
    }

    PdkCaptureBatch awaitSeam() {
        try {
            seam.get();
        } catch (InterruptedException interrupted) {
            if (ownsConnector) close(); else requestClose();
            Thread.currentThread().interrupt();
            throw new CancellationException("the snapshot read was interrupted before its seam was taken");
        } catch (ExecutionException failed) {
            if (ownsConnector) close(); else requestClose();
            throw unchecked(failed.getCause());
        } catch (CancellationException abandoned) {
            // A read abandoned before its seam ends the wait with that as itself, not wrapped as a failure is.
            if (ownsConnector) close(); else requestClose();
            throw abandoned;
        }
        return this;
    }

    /** The connector this batch was read from, and the state scope it was opened under. */
    PdkConnector connector() {
        return connector;
    }

    /** Called by the read once it has sampled the seam, before it reads a row. */
    void seamSampled(Optional<SourcePosition> position) {
        seam.complete(position);
    }

    /** Refuses further rows and wakes the reader; {@link #close()} still joins it. */
    boolean requestClose() {
        boolean first = closed.compareAndSet(false, true);
        if (first) seam.completeExceptionally(new CancellationException("the snapshot read closed before preparation completed"));
        reader.interrupt();
        return first;
    }

    /**
     * Called by the read with each of the connector's batches, as {@code decode} turns it into rows when it is
     * taken. Waits while {@link #READ_AHEAD} are already waiting, and gives up if the batch is closed meanwhile.
     */
    void rowsRead(Supplier<List<Envelope>> decode) {
        put(decode);
    }

    @Override
    public boolean hasNext() {
        while (!current.hasNext()) {
            if (over) {
                return false;
            }
            Object next = take();
            if (next == END) {
                over = true;
                return false;
            }
            if (next instanceof Failure failure) {
                over = true;
                throw unchecked(failure.cause());
            }
            @SuppressWarnings("unchecked")
            Supplier<List<Envelope>> decode = (Supplier<List<Envelope>>) next;
            try {
                current = decode.get().iterator();
            } catch (RuntimeException | Error refused) {
                // A batch that cannot be taken ends the read as a failure of the read does: what would come
                // after it is not the rest of the table.
                over = true;
                if (!(refused instanceof VirtualMachineError)) decodeFailure.set(connector.failureFact(refused));
                throw refused;
            }
        }
        return true;
    }

    @Override
    public Envelope next() {
        if (!hasNext()) {
            throw new NoSuchElementException("the snapshot read has no further row");
        }
        return current.next();
    }

    @Override
    public Optional<SourcePosition> seam() {
        return seam.getNow(Optional.empty());
    }

    @Override
    public void close() {
        requestClose();
        if (ownsConnector) {
            if (cleanupStarted.compareAndSet(false,true)) {
                var owner = new Thread(() -> {
                    try {connector.stopQuietly(); awaitReader(); ahead.clear(); connector.close(); cleanup.complete(null);}
                    catch(RuntimeException|Error failure){cleanup.completeExceptionally(failure);}
                }, "tapstate-snapshot-ending-" + connector.connectorId());
                owner.setDaemon(true); owner.start();
            }
            try { cleanup.get(JOIN_MILLIS,TimeUnit.MILLISECONDS); }
            catch (InterruptedException stopping) {Thread.currentThread().interrupt();throw stillEnding(stopping);}
            catch (ExecutionException failed) {throw unchecked(failed.getCause());}
            catch (java.util.concurrent.TimeoutException stopping) {throw stillEnding(stopping);}
            return;
        }
        try { reader.join(JOIN_MILLIS); }
        catch (InterruptedException stopping) {Thread.currentThread().interrupt();}
        if (reader.isAlive()) throw stillEnding(null);
        ahead.clear();
    }

    /** Only the original cleanup owner waits without a caller budget, retaining its own reader reference. */
    // The cleanup owner waits for termination, then restores every deferred interrupt.
    @SuppressWarnings("java:S2142")
    void awaitReader() {
        boolean interrupted=false;
        while(reader.isAlive())try {reader.join();}catch(InterruptedException stopping){interrupted=true;}
        if(interrupted)Thread.currentThread().interrupt();
    }
    private io.tapstate.core.common.TapstateException stillEnding(Throwable cause) {
        return new io.tapstate.core.common.TapstateException(ConnectorError.CAPTURE_FAILED,
                java.util.Map.of("connector",connector.connectorId(),"detail","the original snapshot reader is still ending; retry its close"),cause);
    }

    private void readAll(Read read) {
        try {
            read.run(this);
            // A read that never took a seam takes none: the batch reports none rather than making one up.
            seam.complete(Optional.empty());
            put(END);
        } catch (CancellationException abandoned) {
            seam.completeExceptionally(abandoned);
        } catch (Throwable failure) {
            var captured = readerFailure.get();
            if (!matchesReaderFailure(captured, failure)) rememberReaderFailure(failure);
            if (!seam.completeExceptionally(failure) && !closed.get()) {
                put(new Failure(failure));
            }
        }
    }

    /** Waits for room to put {@code element}, or gives up once the batch is closed. */
    private void put(Object element) {
        try {
            while (!ahead.offer(element, POLL_MILLIS, TimeUnit.MILLISECONDS)) {
                if (closed.get()) {
                    throw new CancellationException("the snapshot read was closed before it was taken");
                }
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new CancellationException("the snapshot read was interrupted while it waited for room");
        }
    }

    /**
     * The next thing the reading thread put, waiting for one. A batch closed under a taker is refused rather
     * than ended: what came out of it before the close is a prefix of the read, and a taker told it had
     * reached the end would take that prefix for the whole of it.
     */
    private Object take() {
        try {
            while (true) {
                if (closed.get()) {
                    throw new CancellationException("the snapshot read was closed before it was read through");
                }
                Object next = ahead.poll(POLL_MILLIS, TimeUnit.MILLISECONDS);
                if (next != null) {
                    return next;
                }
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new CancellationException("the snapshot read was interrupted while it waited for rows");
        }
    }

    private static RuntimeException unchecked(Throwable failure) {
        if (failure instanceof RuntimeException runtime) {
            return runtime;
        }
        if (failure instanceof Error error) {
            throw error;
        }
        return new IllegalStateException(failure);
    }
}
