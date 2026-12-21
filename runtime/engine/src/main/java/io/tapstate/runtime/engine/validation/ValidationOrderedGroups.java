package io.tapstate.runtime.engine.validation;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationFailureLatch;
import io.tapstate.core.validation.ValidationKey;
import io.tapstate.core.validation.ValidationPhysicalIdentity;
import io.tapstate.core.validation.ValidationValues;
import io.tapstate.core.validation.ValidationCheckEvent;
import io.tapstate.spi.store.ValidationRowCursor;
import java.time.Clock;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

/**
 * Consumes a natively ordered read into complete equal-key groups. It retains one bounded sample,
 * counts every occurrence and never sorts or treats an empty batch as EOF. The owner must reserve
 * two sample rows plus their key/identity metadata before construction: the returned group and one
 * lookahead can coexist after their delivery-row leases have closed. Those retained values remain
 * charged to that reservation, not to the upstream delivery slots.
 *
 * <p>Use next and group access from one admitted blocking-I/O consumer. close may cancel that read
 * from another I/O thread. A group must close before the consumer advances.
 */
public final class ValidationOrderedGroups implements AutoCloseable {
    public record Key(ValidationKey comparison, ValidationPhysicalIdentity physical, ValidationValues.Row original, boolean declarationOnly) {
        public Key(ValidationKey comparison, ValidationPhysicalIdentity physical, ValidationValues.Row original) {
            this(comparison,physical,original,false);
        }
        public static Key declared(ValidationKey key) {return new Key(key,null,null,true);}
        public Key(ValidationKey comparison, ValidationPhysicalIdentity physical) { this(comparison, physical, null); }
        public Key {
            Objects.requireNonNull(comparison, "comparison");
            if (!declarationOnly) Objects.requireNonNull(physical, "physical");
            else if (physical!=null || original!=null) throw new IllegalArgumentException("declared key has no source row");
        }
    }

    private record Sample(Key key, ValidationValues.Row values) {}

    private final String readId;
    private final ValidationRowCursor input;
    private final Function<ValidationValues.Row, Key> project;
    private final long maxSampleBytes;
    private final Clock clock;
    private Instant startedAt;
    private Instant observedThrough;
    private final AtomicBoolean closed = new AtomicBoolean();
    // One consumer owns progression; immutable keys/samples and the group atomic guard support close.
    @SuppressWarnings("java:S3077")
    private volatile Sample lookahead;
    // One consumer owns progression; immutable keys/samples and the group atomic guard support close.
    @SuppressWarnings("java:S3077")
    private volatile Group outstanding;
    // One consumer owns progression; immutable keys/samples and the group atomic guard support close.
    @SuppressWarnings("java:S3077")
    private volatile ValidationKey previous;
    private long expectedOrdinal;
    private boolean eof;
    private final ValidationFailureLatch failure = new ValidationFailureLatch();

    public ValidationOrderedGroups(String readId, ValidationRowCursor input,
            Function<ValidationValues.Row, Key> project, long maxSampleBytes) {
        this(readId,input,project,maxSampleBytes,Clock.systemUTC());
    }
    public ValidationOrderedGroups(String readId, ValidationRowCursor input,
            Function<ValidationValues.Row, Key> project, long maxSampleBytes,Clock clock) {
        this.readId = Objects.requireNonNull(readId, "readId");
        this.input = Objects.requireNonNull(input, "input");
        this.project = Objects.requireNonNull(project, "project");
        if (readId.isBlank() || maxSampleBytes < 1 || maxSampleBytes > 32L * 1024 * 1024) {
            throw new IllegalArgumentException("invalid ordered-group admission");
        }
        this.maxSampleBytes = maxSampleBytes;
        this.clock=Objects.requireNonNull(clock,"clock");
    }

    /** The consumed ordered prefix, not a new equality query or the still-running stream's final EOF. */
    ValidationCheckEvent.ReadBoundary prefixRead(){
        checkActive();
        if(startedAt==null||observedThrough==null)throw new IllegalStateException("ordered input has not been observed");
        return new ValidationCheckEvent.ReadBoundary(readId,"independent-ordered-prefix-v1",startedAt,observedThrough);
    }

    public Optional<Group> next() {
        try {
            checkActive();
            if (outstanding != null && !outstanding.isClosed()) {
                throw new IllegalStateException("close the current validation group before advancing");
            }
            outstanding = null;
            Sample first = lookahead;
            lookahead = null;
            if (first == null) first = readOne();
            if (first == null) return Optional.empty();
            long occurrences = 1;
            while (true) {
                Sample following = readOne();
                if (following == null) break;
                if (first.key().comparison().compareTo(following.key().comparison()) != 0) {
                    lookahead = following;
                    break;
                }
                if (occurrences == Long.MAX_VALUE) throw limit("groupOccurrences");
                occurrences++;
            }
            checkActive();
            Group group = new Group(first, occurrences);
            outstanding = group;
            if (closed.get()) {
                group.close();
                checkActive();
            }
            return Optional.of(group);
        } catch (RuntimeException | Error stopped) {
            failure.record(stopped);
            // close may have won while projection was in flight; discard ownership published late.
            lookahead = null;
            previous = null;
            Group leased = outstanding;
            if (leased != null) leased.closeIfOwned();
            try { close(); }
            catch (RuntimeException | Error cleanup) {
                failure.record(cleanup);
                ValidationFailureLatch.addContext(failure.get(), cleanup);
            }
            throwFailure();
            throw stopped;
        }
    }

    /** The merge takes a returned group before publishing it in its own pending slot. */
    void handOff(Group group){
        synchronized(group.ownershipLock){
            checkActive();
            if(outstanding!=group||group.isClosed()||group.handedOff)throw new IllegalStateException("validation group handoff is not original");
            group.handedOff=true;
        }
    }

    private Sample readOne() {
        checkActive();
        if (eof) return null;
        if(startedAt==null)startedAt=clock.instant();
        Optional<ValidationRowCursor.Row> delivered = Objects.requireNonNull(input.next(), "row result");
        if (delivered.isEmpty()) {
            eof = true;
            observedThrough=clock.instant();
            return null;
        }
        var row = delivered.orElseThrow();
        try {
            checkActive();
            if (expectedOrdinal == Long.MAX_VALUE || row.ordinal() != expectedOrdinal++) throw protocol();
            ValidationValues.Row values = Objects.requireNonNull(row.values(), "row values");
            if (values.accountedBytes() > maxSampleBytes) throw limit("groupSampleBytes");
            Key key = Objects.requireNonNull(project.apply(values), "projected key");
            ValidationKey prior = previous;
            if (prior != null && prior.compareTo(key.comparison()) > 0) throw protocol();
            previous = key.comparison();
            observedThrough=clock.instant();
            return new Sample(key, values);
        } catch (RuntimeException | Error reported) {
            failure.record(reported);
            throw reported;
        } finally {
            // Automatic resource cleanup would suppress a cleanup Error beneath an ordinary body
            // failure. Keep the shared failure precedence at this external row-lease boundary too.
            try { row.close(); }
            catch (RuntimeException | Error cleanup) {
                failure.record(cleanup);
                ValidationFailureLatch.addContext(failure.get(), cleanup);
                throwFailure();
            }
        }
    }

    private void checkActive() {
        throwFailure();
        if (closed.get()) throw new TapstateException(ValidationError.READ_CANCELLED, Map.of("table", readId), null);
    }

    private void throwFailure() {
        Throwable first = failure.get();
        if (first instanceof RuntimeException runtime) throw runtime;
        if (first instanceof Error error) throw error;
    }

    private TapstateException protocol() {
        return new TapstateException(ValidationError.READ_PROTOCOL_VIOLATION, Map.of("table", readId), null);
    }

    private static TapstateException limit(String dimension) {
        return new TapstateException(ValidationError.VALUE_LIMIT_EXCEEDED, Map.of("limit", dimension), null);
    }

    @Override public void close() {
        if (!closed.compareAndSet(false, true)) return;
        Group group = outstanding;
        if (group != null) group.closeIfOwned();
        lookahead = null;
        previous = null;
        try { input.close(); }
        catch (RuntimeException | Error cleanup) {
            failure.record(cleanup);
            ValidationFailureLatch.addContext(failure.get(), cleanup);
            throwFailure();
        }
    }

    /** Only the first sample is retained; multiplicity covers the entire group, including all batches. */
    public static final class Group implements AutoCloseable {
        private final Object ownershipLock = new Object();
        private final AtomicReference<Sample> sample;
        private final long occurrences;
        private boolean handedOff;

        private Group(Sample sample, long occurrences) {
            this.sample = new AtomicReference<>(sample);
            this.occurrences = occurrences;
        }

        public Key key() { return sample().key(); }
        public ValidationValues.Row sampleValues() { return sample().values(); }
        public long occurrences() { sample(); return occurrences; }
        public boolean isClosed() { return sample.get() == null; }

        private Sample sample() {
            Sample retained = sample.get();
            if (retained == null) throw new IllegalStateException("validation group has been released");
            return retained;
        }

        private void closeIfOwned(){synchronized(ownershipLock){if(!handedOff)sample.set(null);}}
        @Override public void close() { synchronized(ownershipLock){sample.set(null);} }
    }
}
