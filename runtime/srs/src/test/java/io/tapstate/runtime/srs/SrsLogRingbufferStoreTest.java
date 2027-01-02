package io.tapstate.runtime.srs;

import com.hazelcast.config.Config;
import com.hazelcast.config.InMemoryFormat;
import com.hazelcast.config.RingbufferConfig;
import com.hazelcast.config.RingbufferStoreConfig;
import com.hazelcast.config.SerializerConfig;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.Job;
import com.hazelcast.jet.core.DAG;
import com.hazelcast.jet.core.JobStatus;
import com.hazelcast.jet.core.Vertex;
import com.hazelcast.jet.core.processor.Processors;
import com.hazelcast.jet.core.processor.SinkProcessors;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.spi.capture.SourcePosition;
import io.tapstate.spi.store.SrsLogBatch;
import io.tapstate.spi.store.SrsLogBounds;
import io.tapstate.spi.store.SrsLogRecord;
import io.tapstate.spi.store.SrsLogStore;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static com.hazelcast.jet.core.Edge.between;

@DisplayName("the change ring backed by the durable change log")
class SrsLogRingbufferStoreTest {

    private static final String RING = "srs.mc-1.orders";

    /** The ring the harness builds. Named rather than repeated: one case writes past it on purpose. */
    private static final int CAPACITY = 16;
    private static final String PROGRESS_KEY = "test.durable-source-progress";

    @Test
    @DisplayName("writes a change down before it is in the ring, so the ring never holds an unwritten one")
    void writesThroughBeforeAdmitting() {
        RecordingLog log = new RecordingLog();
        withMember(log, member -> {
            member.getRingbuffer(RING).add(item("a", 1L));

            assertThat(log.load(RING, 0L).orElseThrow().srcToken())
                    .as("the ring calls the store before it admits the change, so a change that is in the "
                            + "ring is already written down -- that ordering is what removes the need for a "
                            + "reconciliation pass of our own")
                    .isEqualTo("a");
        });
    }

    @Test
    @DisplayName("keeps the changes when the member holding the ring goes away")
    void changesOutliveTheMember() {
        RecordingLog log = new RecordingLog();
        withMember(log, member -> {
            member.getRingbuffer(RING).add(item("a", 1L));
            member.getRingbuffer(RING).add(item("b", 2L));
        });

        // The member is gone. Nothing of the ring is left in this process -- only the log.
        assertThat(log.largestSequence(RING)).isEqualTo(1L);

        withMember(log, member -> {
            // A rebuilt ring resumes above the largest sequence the log has seen rather than from zero, so
            // the sequence a change was written at keeps naming that change.
            long seq = member.getRingbuffer(RING).add(item("c", 3L));

            assertThat(seq)
                    .as("numbering from zero again would give two different changes the same sequence, and "
                            + "a consumer cursor recorded before the restart would then point at the wrong "
                            + "one -- silently, since both are ordinary changes")
                    .isEqualTo(2L);
            assertThat(log.load(RING, 0L).orElseThrow().srcToken()).isEqualTo("a");
            assertThat(log.load(RING, 1L).orElseThrow().srcToken()).isEqualTo("b");
        });
    }

    @Test
    @DisplayName("writes a run of changes in one act rather than one call per change")
    void writesARunInOneAct() {
        RecordingLog log = new RecordingLog();
        withMember(log, member -> {
            member.getRingbuffer(RING).addAllAsync(
                    List.of(item("a", 1L), item("b", 2L), item("c", 3L)),
                    com.hazelcast.ringbuffer.OverflowPolicy.OVERWRITE).toCompletableFuture().join();

            assertThat(log.storeAllCalls)
                    .as("the cost of a durable write is per call and not per byte, so a run written one "
                            + "call at a time costs N times what the same run costs in one")
                    .isEqualTo(1);
            assertThat(log.storeCalls).isZero();
            assertThat(log.load(RING, 2L).orElseThrow().srcToken()).isEqualTo("c");
        });
    }

    @Test
    @DisplayName("carries a change with no position through unchanged")
    void carriesAnAbsentPosition() {
        RecordingLog log = new RecordingLog();
        withMember(log, member -> {
            member.getRingbuffer(RING).add(new SrsItem(null, Op.INSERT, 5L, null, Map.of("id", 1), 0L));

            assertThat(log.load(RING, 0L).orElseThrow().srcToken()).isNull();
        });
    }

    @Test
    @DisplayName("carries the capture owner generation through the ring store and its serializer")
    void carriesTheCaptureFenceThroughTheDurableRecord() {
        RecordingLog log = new RecordingLog();
        WorkloadClaimFence fence = new WorkloadClaimFence(
                new WorkloadClaimKey("cluster-a", WorkloadClaimType.CAPTURE, "capture-orders"),
                new WorkloadOwner("node-a", "boot-a"), 3, 0, 2);
        withMember(log, member -> {
            member.getRingbuffer(RING).add(new SrsItem(
                    new SourcePosition("a"), Op.INSERT, 1L, null, Map.of("id", 1), 0L, fence));

            assertThat(log.load(RING, 0L).orElseThrow().captureFence()).isEqualTo(fence);
            assertThat(new SrsRingbuffer(member.getRingbuffer(RING)).readOne(0).captureFence()).isEqualTo(fence);
        });
    }

    /**
     * The read-back half, and it is the one the log exists for. Every other case here says a change was
     * written down; none of them says anybody can get it back once the ring no longer holds it, which is
     * the whole of what a durable log behind a bounded buffer buys.
     *
     * <p>A consumer that is not reading -- paused, or between runs -- is not counted by the write-side
     * headroom gate, so writes carry on past it and the ring overwrites what it had not reached. When it
     * comes back its cursor names a sequence the ring dropped. Without the log that change is gone from
     * here and, if the source has since aged its own retention out, gone everywhere.
     */
    @Test
    @DisplayName("serves a change the ring has overwritten from the record, which is the ring's contract")
    void readsBackAChangeTheRingNoLongerHolds() {
        RecordingLog log = new RecordingLog();
        withMember(log, member -> {
            for (int i = 0; i < CAPACITY * 2; i++) {
                member.getRingbuffer(RING).add(item("change-" + i, i));
            }
            SrsRingbuffer ring = new SrsRingbuffer(member.getRingbuffer(RING));

            // The precondition, asserted rather than assumed: a ring that had somehow kept everything would
            // answer the read below out of memory, and the case would pass having witnessed nothing.
            assertThat(ring.headSequence())
                    .as("the oldest sequence still in memory after writing twice the ring's capacity -- "
                            + "sequence 0 has to be behind it for the read below to mean anything")
                    .isGreaterThan(0L);

            SrsItem readBack = ring.readOne(0L);
            assertThat(readBack)
                    .as("a change from before the ring's head: the ring asks the log behind it, so a "
                            + "consumer that fell behind by more than the ring holds still gets what it "
                            + "missed, and gets it without the source being asked again")
                    .isNotNull();
            assertThat(readBack.srcPos().token())
                    .as("and it is the change that was written at that sequence, not some other one the "
                            + "ring happened to still hold there")
                    .isEqualTo("change-0");
        });
    }


    /**
     * A reader on a rebuilt ring gets back what was written before the process went away.
     *
     * <p>The case above it says the log keeps the changes and that a rebuilt ring numbers on from where
     * the log left off rather than from zero. Neither says anybody can read them. That is the half that
     * matters: after a restart the ring holds nothing, and a consumer carries a cursor pointing at
     * sequences written before it -- so every one of those reads lands below the head of an empty ring,
     * and what answers is the record or nothing.
     *
     * <p>What this does not say is that anything in the product asks for such a read, and as of this
     * writing nothing does. A reader placed at the earliest point starts at the ring's head, not below it;
     * a consumer that is merely behind cannot be overwritten, because the write-side headroom bound is the
     * minimum over the consumers in the record and holds the ring open for it; and a restart re-mines the
     * ring from the durable source read offset rather than replaying what was written down. So the read
     * below the head is a capacity of the ring that no caller currently reaches.
     *
     * <p>Which leaves the record earning its keep on the case above rather than on this one: a rebuilt ring
     * numbers on from the largest sequence the record has seen, so a sequence recorded before a restart
     * still names the same change afterwards. This case pins the other half of that composition -- that a
     * rebuilt ring routes a below-head read to the record rather than failing it -- so the capacity is
     * witnessed and stays witnessed if a caller is ever pointed at it.
     */
    @Test
    @DisplayName("a rebuilt ring serves a sequence below its head from the record rather than failing it")
    void readsBackWhatWasWrittenBeforeTheMemberWentAway() {
        RecordingLog log = new RecordingLog();
        withMember(log, member -> {
            member.getRingbuffer(RING).add(item("before-the-restart", 1L));
            member.getRingbuffer(RING).add(item("also-before", 2L));
        });

        // The member is gone and with it the ring. Only the log is left.
        withMember(log, member -> {
            SrsRingbuffer rebuilt = new SrsRingbuffer(member.getRingbuffer(RING));

            // The precondition, asserted rather than assumed: the rebuilt ring numbers on from the log, so
            // sequence 0 is behind its head and cannot be answered out of memory.
            assertThat(rebuilt.headSequence())
                    .as("where the rebuilt ring begins: it carries on from the log's largest sequence, so "
                            + "a cursor left pointing at 0 is asking for something the ring never held")
                    .isGreaterThan(0L);

            SrsItem readBack = rebuilt.readOne(0L);
            assertThat(readBack)
                    .as("a change written before the process went away, asked for after it came back: the "
                            + "ring is empty, so the record is the only place left it can come from")
                    .isNotNull();
            assertThat(readBack.srcPos().token())
                    .as("and it is the change that was written at that sequence")
                    .isEqualTo("before-the-restart");
        });
    }

    @Test
    void aRestartReplaysTheUnconfirmedHighEvenWhenMailConfirmedAndTheReadCursorRanAhead() {
        RecordingLog log = new RecordingLog();
        String rootRing = "srs.shared.support_case";
        String mailRing = "srs.shared.emailmessage";
        Progress progress = new Progress();
        withMember(log, member -> {
            SrsRingbuffer root = new SrsRingbuffer(member.getRingbuffer(rootRing));
            SrsRingbuffer mail = new SrsRingbuffer(member.getRingbuffer(mailRing));
            root.append(change("low", "Low", 7L));
            root.append(change("high", "High", 7L));
            for (int i = 0; i < CAPACITY; i++) {
                root.append(change("later-" + i, "High", 7L));
            }
            mail.appendAll(List.of(change("mail-0", "sent", 7L), change("mail-1", "sent", 7L),
                    change("mail-2", "sent", 7L), change("mail-3", "sent", 7L)));
            progress.confirmed.put(rootRing, new ChainPosition(new SourceOrder(7L, 0L), "low"));
            progress.confirmed.put(mailRing, new ChainPosition(new SourceOrder(7L, 3L), "mail-3"));
            SrsRingReader.from(root, StartFrom.earliest(),
                    seq -> progress.read.put(rootRing, seq), null, rootRing, log).fill((item, seq) -> { }, 64);
            assertThat(progress.read.get(rootRing)).isEqualTo(CAPACITY + 1L);
            assertThat(progress.confirmed.get(rootRing).order().seq()).isZero();
        });

        log.readBatchCalls = 0;
        withMember(log, member -> {
            member.getUserContext().put(PROGRESS_KEY, progress);
            SrsRingbuffer root = new SrsRingbuffer(member.getRingbuffer(rootRing));
            assertThat(root.headSequence()).isEqualTo(CAPACITY + 2L);
            List<String> out = runSource(member, rootRing, 0L, 11L, new TableProgress(rootRing),
                    "recovered-root", CAPACITY + 1);
            assertThat(out.getFirst()).isEqualTo("high|High|7:1");
            assertThat(out).hasSize(CAPACITY + 1).noneMatch(value -> value.startsWith("low|"));
            assertThat(progress.confirmed.get(rootRing).order()).isEqualTo(new SourceOrder(7L, 0L));
            assertThat(progress.confirmed.get(mailRing).order()).isEqualTo(new SourceOrder(7L, 3L));
            assertThat(progress.read.get(rootRing)).isEqualTo(CAPACITY + 1L);

            SrsRingReader resumedMail = SrsRingReader.resumingAfter(
                    new SrsRingbuffer(member.getRingbuffer(mailRing)), 3L, progress.confirmed.get(mailRing),
                    seq -> progress.read.put(mailRing, seq), mailRing, log);
            assertThat(resumedMail.fill((item, seq) -> { }, 64)).isZero();
        });
        assertThat(log.readBatchCalls)
                .as("one confirmation lookup and one backlog query for root, one confirmation lookup for mail")
                .isEqualTo(3);
    }

    @Test
    void aDurableReaderRefusesAHoleInsteadOfAdvancingOverIt() {
        RecordingLog log = new RecordingLog();
        withMember(log, member -> {
            new SrsRingbuffer(member.getRingbuffer(RING)).appendAll(
                    List.of(change("low", "Low", 5L), change("high", "High", 5L),
                            change("later", "Medium", 5L)));
        });
        log.rings.get(RING).remove(1L);

        withMember(log, member -> {
            List<Long> published = new ArrayList<>();
            List<String> delivered = new ArrayList<>();
            SrsRingReader reader = SrsRingReader.resumingAfter(
                    new SrsRingbuffer(member.getRingbuffer(RING)), 0L,
                    new ChainPosition(new SourceOrder(5L, 0L), "low"), published::add, RING, log);
            assertGap(() -> reader.fill((item, seq) -> delivered.add(item.srcPos().token()), 32),
                    1L, "no record");
            assertThat(delivered).isEmpty();
            assertThat(published).isEmpty();
        });
    }

    @Test
    void trimmingExactlyThroughConfirmationAllowsRecoveryAndTrimmingPastItRefusesRecovery() {
        RecordingLog log = new RecordingLog();
        withMember(log, member -> new SrsRingbuffer(member.getRingbuffer(RING)).appendAll(
                List.of(change("low", "Low", 4L), change("high", "High", 4L),
                        change("last", "Medium", 4L))));
        log.trim(RING, 0L);

        withMember(log, member -> {
            SrsRingbuffer ring = new SrsRingbuffer(member.getRingbuffer(RING));
            List<String> out = new ArrayList<>();
            SrsRingReader reader = SrsRingReader.resumingAfter(ring, 0L,
                    new ChainPosition(new SourceOrder(4L, 0L), "low"), seq -> { }, RING, log);
            reader.fill((item, seq) -> out.add(item.after().get("priority").toString()), 32);
            assertThat(out).containsExactly("High", "Medium");

            log.trim(RING, 1L);
            assertExpired(() -> SrsRingReader.resumingAfter(ring, 0L,
                            new ChainPosition(new SourceOrder(4L, 0L), "low"), seq -> { }, RING, log),
                    1L);
        });
    }

    @Test
    void queriesTheDurableBoundaryOncePerNonemptyHotBatch() {
        RecordingLog log = new RecordingLog();
        withMember(log, member -> {
            SrsRingbuffer ring = new SrsRingbuffer(member.getRingbuffer(RING));
            ring.appendAll(List.of(change("first", "Low", 4L), change("second", "High", 4L),
                    change("third", "Medium", 4L), change("fourth", "High", 4L)));
            SrsRingReader reader = SrsRingReader.from(ring, StartFrom.earliest(), ignored -> { }, null, RING, log);
            List<Long> delivered = new ArrayList<>();

            assertThat(reader.fill((item, sequence) -> delivered.add(sequence), 0)).isZero();
            assertThat(log.trimmedThroughCalls).isZero();
            assertThat(reader.fill((item, sequence) -> delivered.add(sequence), 1)).isOne();
            assertThat(log.trimmedThroughCalls).isOne();
            assertThat(reader.fill((item, sequence) -> delivered.add(sequence), 3)).isEqualTo(3);
            assertThat(log.trimmedThroughCalls).isEqualTo(2);
            assertThat(reader.fill((item, sequence) -> delivered.add(sequence), 3)).isZero();
            assertThat(log.trimmedThroughCalls).isEqualTo(2);
            assertThat(log.readBatchCalls).isZero();
            assertThat(delivered).containsExactly(0L, 1L, 2L, 3L);
        });
    }

    @Test
    void aRunOverwrittenAfterItsHeadCheckIsDeliveredWithoutLossOrReordering() {
        RecordingLog log = new RecordingLog();
        withMember(log, member -> {
            SrsRingbuffer ring = new SrsRingbuffer(member.getRingbuffer(RING));
            List<SrsItem> written = new ArrayList<>();
            for (int i = 0; i < 4 + CAPACITY; i++) written.add(change("change-" + i, "High", 4L));
            ring.appendAll(written.subList(0, 4));
            SrsRingReader reader = SrsRingReader.from(ring, StartFrom.earliest(), ignored -> { }, null, RING, log);
            List<Long> headsAfterOverwrite = new ArrayList<>();
            reader.beforeRunRead = start -> {
                if (!headsAfterOverwrite.isEmpty()) return;
                // A full ring of appends moves the head past the run the reader has just checked.
                ring.appendAll(written.subList(4, written.size()));
                headsAfterOverwrite.add(ring.headSequence() - start);
            };
            List<Long> sequences = new ArrayList<>();
            List<String> tokens = new ArrayList<>();
            int filled = 0;
            while (sequences.size() < written.size() && filled++ < written.size()) {
                reader.fill((item, sequence) -> {
                    sequences.add(sequence);
                    tokens.add(item.srcPos().token());
                }, written.size());
            }

            assertThat(headsAfterOverwrite).as("how far the head moved past the checked run's start").containsExactly(4L);
            assertThat(sequences).containsExactlyElementsOf(LongStream.range(0, written.size()).boxed().toList());
            assertThat(tokens).containsExactlyElementsOf(written.stream().map(item -> item.srcPos().token()).toList());
            System.out.printf("overwritten hot ring run: load calls=%d, readBatch calls=%d%n", log.loadCalls, log.readBatchCalls);
        });
    }

    @Test
    void runningHotReaderStopsBeforeDeliveringARecordTrimmedFromTheDurableLog() {
        RecordingLog log = new RecordingLog();
        withMember(log, member -> {
            SrsRingbuffer ring = new SrsRingbuffer(member.getRingbuffer(RING));
            ring.appendAll(List.of(change("first", "Low", 4L), change("second", "High", 4L),
                    change("third", "Medium", 4L)));
            List<Long> delivered = new ArrayList<>();
            List<Long> published = new ArrayList<>();
            SrsRingReader reader = SrsRingReader.from(ring, StartFrom.earliest(), published::add, null, RING, log);

            assertThat(reader.fill((change, sequence) -> delivered.add(sequence), 1)).isEqualTo(1);
            log.trim(RING, 1L);
            assertThat(log.load(RING, 1L)).isEmpty();
            assertThat(ring.readOne(1L).srcPos().token()).isEqualTo("second");

            assertExpired(() -> reader.fill((change, sequence) -> delivered.add(sequence), 2), 1L);
            assertThat(reader.nextReadSequence()).isEqualTo(1L);
            assertThat(delivered).containsExactly(0L);
            assertThat(published).containsExactly(0L);

            SrsRingReader unaffected = SrsRingReader.from(ring, StartFrom.earliest(), ignored -> { }, null, RING, log);
            List<Long> retained = new ArrayList<>();
            assertThat(unaffected.fill((change, sequence) -> retained.add(sequence), 2)).isEqualTo(1);
            assertThat(retained).containsExactly(2L);
        });
    }

    @Test
    void aConfirmationTrimmedBetweenBoundsAndVerificationStillResumesTheUnreadSuffix() {
        RecordingLog log = new RecordingLog();
        withMember(log, member -> {
            SrsRingbuffer ring = new SrsRingbuffer(member.getRingbuffer(RING));
            ring.appendAll(List.of(change("low", "Low", 4L), change("high", "High", 4L),
                    change("last", "Medium", 4L)));
            log.trimOnNextBatch = 0L;
            List<Long> published = new ArrayList<>();
            SrsRingReader reader = SrsRingReader.resumingAfter(ring, 0L,
                    new ChainPosition(new SourceOrder(4L, 0L), "low"), published::add, RING, log);
            assertThat(reader.nextReadSequence()).isEqualTo(1L);
            List<String> out = new ArrayList<>();
            reader.fill((item, seq) -> out.add(item.after().get("priority").toString()), 32);
            assertThat(out).containsExactly("High", "Medium");
            assertThat(published).containsExactly(2L);
        });
    }

    @Test
    void trimmingTheUnreadSuffixDuringConfirmationVerificationStillRefusesRecovery() {
        RecordingLog log = new RecordingLog();
        withMember(log, member -> {
            SrsRingbuffer ring = new SrsRingbuffer(member.getRingbuffer(RING));
            ring.appendAll(List.of(change("low", "Low", 4L), change("high", "High", 4L)));
            log.trimOnNextBatch = 1L;
            List<Long> published = new ArrayList<>();
            assertExpired(() -> SrsRingReader.resumingAfter(ring, 0L,
                    new ChainPosition(new SourceOrder(4L, 0L), "low"), published::add, RING, log), 1L);
            assertThat(published).isEmpty();
        });
    }

    @Test
    void timeStartUsesRetiredEvidenceEvenWhenTheLogIsEmpty() {
        RecordingLog log = new RecordingLog();
        withMember(log, member -> {
            SrsRingbuffer ring = new SrsRingbuffer(member.getRingbuffer(RING));
            ring.appendAll(List.of(change("first", "Low", 4L), change("second", "High", 4L)));
            log.trim(RING, 1L);
            log.reportedBounds = new SrsLogBounds(1, 1, 200L, true);
            assertThatThrownBy(() -> SrsRingReader.from(ring, StartFrom.at(java.time.Instant.ofEpochMilli(200)),
                    ignored -> { }, null, RING, log)).isInstanceOfSatisfying(TapstateException.class,
                    fault -> assertThat(fault.code()).isEqualTo(CaptureError.SRS_TIME_START_TRIMMED));
            assertThat(SrsRingReader.from(ring, StartFrom.at(java.time.Instant.ofEpochMilli(201)),
                    ignored -> { }, null, RING, log).nextReadSequence()).isEqualTo(2L);
            log.reportedBounds = new SrsLogBounds(1, 1);
            assertThatThrownBy(() -> SrsRingReader.from(ring, StartFrom.at(java.time.Instant.ofEpochMilli(201)),
                    ignored -> { }, null, RING, log)).isInstanceOfSatisfying(TapstateException.class,
                    fault -> assertThat(fault.code()).isEqualTo(CaptureError.SRS_TIME_START_UNPROVEN));
        });
    }

    @Test
    void aMissingRetainedConfirmationIsNeverTreatedAsAnAlreadyTrimmedPrefix() {
        RecordingLog log = new RecordingLog();
        withMember(log, member -> {
            SrsRingbuffer ring = new SrsRingbuffer(member.getRingbuffer(RING));
            ring.appendAll(List.of(change("low", "Low", 4L), change("high", "High", 4L)));
            log.rings.get(RING).remove(0L);
            List<Long> published = new ArrayList<>();
            assertGap(() -> SrsRingReader.resumingAfter(ring, 0L,
                    new ChainPosition(new SourceOrder(4L, 0L), "low"), published::add, RING, log), 0L, "no record");
            assertThat(published).isEmpty();
        });
    }

    @Test
    void aRecordWithNoOriginalGenerationCannotBeReplayedAfterRestart() {
        RecordingLog log = new RecordingLog();
        withMember(log, member -> member.getRingbuffer(RING).add(item("legacy", 1L)));

        withMember(log, member -> {
            SrsRingReader reader = SrsRingReader.resumingAfter(
                    new SrsRingbuffer(member.getRingbuffer(RING)), -1L, null, seq -> { }, RING, log);
            assertGap(() -> reader.fill((item, seq) -> { }, 32), 0L, "original capture generation");
        });
    }

    @Test
    void aFullyTrimmedLogRetainsItsSequenceAndRecoveryTailsTheNextGeneration() {
        RecordingLog log = new RecordingLog();
        withMember(log, member -> new SrsRingbuffer(member.getRingbuffer(RING)).appendAll(
                List.of(change("low", "Low", 4L), change("high", "High", 4L))));
        log.trim(RING, 1L);

        withMember(log, member -> {
            SrsRingbuffer ring = new SrsRingbuffer(member.getRingbuffer(RING));
            assertThat(ring.headSequence()).isEqualTo(2L);
            SrsRingReader reader = SrsRingReader.resumingAfter(ring, 1L,
                    new ChainPosition(new SourceOrder(4L, 1L), "high"), seq -> { }, RING, log);
            assertThat(reader.fill((item, seq) -> { }, 32)).isZero();
            assertThat(ring.append(change("next", "Medium", 5L))).isEqualTo(2L);
            List<SourceOrder> out = new ArrayList<>();
            reader.fill((item, seq) -> out.add(new SourceOrder(item.epoch(), seq)), 32);
            assertThat(out).containsExactly(new SourceOrder(5L, 2L));
        });
    }

    @Test
    void anInstantStartSearchesTheRetainedLogBelowTheRebuiltHotHead() {
        RecordingLog log = new RecordingLog();
        withMember(log, member -> new SrsRingbuffer(member.getRingbuffer(RING)).appendAll(List.of(
                new SrsItem(new SourcePosition("a"), Op.UPDATE, 10L, null,
                        Map.of("priority", "Low"), 0L, null, 4L),
                new SrsItem(new SourcePosition("b"), Op.UPDATE, 20L, null,
                        Map.of("priority", "High"), 0L, null, 4L),
                new SrsItem(new SourcePosition("c"), Op.UPDATE, 30L, null,
                        Map.of("priority", "Medium"), 0L, null, 4L))));

        withMember(log, member -> {
            SrsRingbuffer ring = new SrsRingbuffer(member.getRingbuffer(RING));
            assertThat(ring.headSequence()).isEqualTo(3L);
            SrsRingReader reader = SrsRingReader.from(ring,
                    StartFrom.at(java.time.Instant.ofEpochMilli(15L)), seq -> { }, "1h", RING, log);
            List<String> out = new ArrayList<>();
            assertThat(reader.fill((item, seq) -> out.add(item.srcPos().token()), 1)).isEqualTo(1);
            assertThat(reader.fill((item, seq) -> out.add(item.srcPos().token()), 1)).isEqualTo(1);
            assertThat(out).containsExactly("b", "c");
        });
    }

    @Test
    void aRetainedConfirmationMustNameTheOriginalGenerationAndToken() {
        RecordingLog log = new RecordingLog();
        withMember(log, member -> {
            SrsRingbuffer ring = new SrsRingbuffer(member.getRingbuffer(RING));
            ring.append(change("low", "Low", 4L));
            assertGap(() -> SrsRingReader.resumingAfter(ring, 0L,
                            new ChainPosition(new SourceOrder(9L, 0L), "low"), seq -> { }, RING, log),
                    0L, "generation or token");
            assertGap(() -> SrsRingReader.resumingAfter(ring, 0L,
                            new ChainPosition(new SourceOrder(4L, 0L), "different"), seq -> { }, RING, log),
                    0L, "generation or token");
        });
    }

    @Test
    void aFirstArrivalMarkerIsNotRelabelledAsAConfirmation() {
        RecordingLog log = new RecordingLog();
        withMember(log, member -> {
            SrsRingbuffer ring = new SrsRingbuffer(member.getRingbuffer(RING));
            ring.append(change("before-joining", "Low", 4L));
            SrsRingReader reader = SrsRingReader.resumingAfter(ring, 0L, null, seq -> { }, RING, log);
            ring.append(change("after-joining", "High", 4L));
            List<String> out = new ArrayList<>();
            reader.fill((item, seq) -> out.add(item.srcPos().token()), 32);
            assertThat(out).containsExactly("after-joining");
        });
    }

    @Test
    void replayAfterANewSnapshotKeepsTheOldValueOlderThanTheSnapshot() {
        RecordingLog log = new RecordingLog();
        withMember(log, member -> member.getRingbuffer(RING).add(change("old-low", "Low", 4L)));

        withMember(log, member -> {
            SnapshotBuffer snapshots = new SnapshotBuffer();
            snapshots.append("pipeline", RING, new Envelope(Op.READ, 1L, "support_case", null,
                    Map.of("priority", "High"), null,
                    Map.of("support_case", new ChainPosition(SourceOrder.snapshotRow(8L), null))));
            member.getUserContext().put(SnapshotBuffer.USER_CONTEXT_KEY, snapshots);
            List<String> out = runSource(member, RING, -1L, 8L, SrsReadCursorPublisherFactory.NONE,
                    "reload-values", 2);
            assertThat(out).containsExactly("null|High|8:" + SourceOrder.SNAPSHOT_SEQ, "old-low|Low|4:0");
            assertThat(new SourceOrder(4L, 0L)).isLessThan(SourceOrder.snapshotRow(8L));
        });
    }

    private static void assertExpired(Runnable operation, long sequence) {
        assertThatThrownBy(operation::run).isInstanceOfSatisfying(TapstateException.class, fault -> {
            assertThat(fault.code()).isEqualTo(CaptureError.SRS_RESUME_WINDOW_EXPIRED);
            assertThat(fault.args()).containsEntry("ring", RING).containsEntry("sequence", sequence)
                    .containsEntry("trimmedThrough", sequence);
        });
    }

    private static void assertGap(Runnable operation, long sequence, String reason) {
        assertThatThrownBy(operation::run).isInstanceOfSatisfying(TapstateException.class, fault -> {
            assertThat(fault.code()).isEqualTo(CaptureError.RECOVERY_LOG_GAP);
            assertThat(fault.args()).containsEntry("ring", RING).containsEntry("sequence", sequence);
            assertThat(fault.args().get("reason").toString()).contains(reason);
        });
    }

    private static List<String> runSource(HazelcastInstance member, String ring, long confirmedSeq,
            long contextEpoch, SrsReadCursorPublisherFactory publisher, String output, int count) {
        DAG dag = new DAG();
        Vertex source = dag.newVertex("source", SrsSourceProcessor.metaSupplier(
                "pipeline", ring, "support_case", StartFrom.earliest(), confirmedSeq, contextEpoch,
                publisher, null, SourcePlacement.anyMember()));
        Vertex projection = dag.newVertex("describe", Processors.mapP(SrsLogRingbufferStoreTest::describe))
                .localParallelism(1);
        Vertex sink = dag.newVertex("sink", SinkProcessors.writeListP(output)).localParallelism(1);
        dag.edge(between(source, projection)).edge(between(projection, sink));
        Job job = member.getJet().newJob(dag);
        List<String> values = member.getList(output);
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        try {
            while (values.size() < count && System.nanoTime() < deadline) {
                if (job.getStatus() == JobStatus.FAILED) {
                    job.join();
                }
                try {
                    Thread.sleep(10L);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError("interrupted waiting for durable replay", interrupted);
                }
            }
            assertThat(values).as("the live source delivers the expected recoverable backlog").hasSize(count);
            return List.copyOf(values);
        } finally {
            job.cancel();
        }
    }

    private static String describe(Envelope envelope) {
        ChainPosition at = envelope.position();
        return at.token() + "|" + envelope.after().get("priority") + "|"
                + at.order().epoch() + ":" + at.order().seq();
    }

    private static SrsItem change(String token, String priority, long epoch) {
        return new SrsItem(new SourcePosition(token), Op.UPDATE, 1L,
                Map.of("priority", "Low"), Map.of("priority", priority), 0L, null, epoch);
    }

    private record TableProgress(String ring) implements SrsReadCursorPublisherFactory {
        @Override
        public java.util.function.LongConsumer resolve(HazelcastInstance member) {
            Progress progress = (Progress) member.getUserContext().get(PROGRESS_KEY);
            return seq -> progress.read.put(ring, seq);
        }

        @Override
        public Optional<ChainPosition> confirmedPosition(HazelcastInstance member) {
            return Optional.ofNullable(((Progress) member.getUserContext().get(PROGRESS_KEY)).confirmed.get(ring));
        }
    }

    private static final class Progress {
        private final Map<String, Long> read = new ConcurrentHashMap<>();
        private final Map<String, ChainPosition> confirmed = new ConcurrentHashMap<>();
    }

    private static SrsItem item(String token, long ts) {
        return new SrsItem(new SourcePosition(token), Op.INSERT, ts, null, Map.of("id", ts), 0L);
    }

    /** Runs {@code body} against a member whose srs rings are backed by {@code log}. */
    private static void withMember(SrsLogStore log, java.util.function.Consumer<HazelcastInstance> body) {
        Config config = new Config();
        config.setClusterName("srs-log-" + System.nanoTime());
        config.setProperty("hazelcast.phone.home.enabled", "false");
        config.setProperty("hazelcast.shutdownhook.enabled", "false");
        config.setProperty("hazelcast.operation.thread.count", "2");
        config.setProperty("hazelcast.operation.generic.thread.count", "2");
        config.setProperty("hazelcast.io.input.thread.count", "1");
        config.setProperty("hazelcast.io.output.thread.count", "1");
        config.getJetConfig().setEnabled(true).setCooperativeThreadCount(2);
        config.getNetworkConfig().getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        config.getNetworkConfig().getJoin().getAutoDetectionConfig().setEnabled(false);
        config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false);
        config.getSerializationConfig().addSerializerConfig(new SerializerConfig()
                .setTypeClass(SrsItem.class)
                .setImplementation(new SrsItemSerializer()));
        config.addRingBufferConfig(new RingbufferConfig("srs.*")
                .setCapacity(CAPACITY)
                .setInMemoryFormat(InMemoryFormat.OBJECT)
                .setTimeToLiveSeconds(0)
                .setBackupCount(0)
                .setRingbufferStoreConfig(new RingbufferStoreConfig()
                        .setEnabled(true)
                        .setFactoryImplementation(new SrsLogRingbufferStoreFactory(log))));
        HazelcastInstance member = Hazelcast.newHazelcastInstance(config);
        try {
            member.getUserContext().put(CaptureRunUnit.SRS_LOG_USER_CONTEXT_KEY, log);
            body.accept(member);
        } finally {
            member.getLifecycleService().terminate();
        }
    }

    /** A change log in memory that also counts which of its two write paths the ring took. */
    private static final class RecordingLog implements SrsLogStore {

        private final Map<String, NavigableMap<Long, SrsLogRecord>> rings = new ConcurrentHashMap<>();
        private final Map<String, Long> largest = new ConcurrentHashMap<>();
        private final Map<String, Long> trimmed = new ConcurrentHashMap<>();
        private int storeCalls;
        private int storeAllCalls;
        private volatile int readBatchCalls;
        private volatile int loadCalls;
        private int trimmedThroughCalls;
        private Long trimOnNextBatch;
        private SrsLogBounds reportedBounds;

        @Override
        public void store(String ring, long seq, SrsLogRecord record) {
            storeCalls++;
            rings.computeIfAbsent(ring, name -> new ConcurrentSkipListMap<>()).put(seq, record);
            largest.merge(ring, seq, Math::max);
        }

        @Override
        public void storeAll(String ring, long firstSeq, List<SrsLogRecord> records) {
            storeAllCalls++;
            long seq = firstSeq;
            for (SrsLogRecord record : records) {
                rings.computeIfAbsent(ring, name -> new ConcurrentSkipListMap<>()).put(seq++, record);
            }
            if (!records.isEmpty()) {
                largest.merge(ring, seq - 1L, Math::max);
            }
        }

        @Override
        public Optional<SrsLogRecord> load(String ring, long seq) {
            loadCalls++;
            NavigableMap<Long, SrsLogRecord> entries = rings.get(ring);
            return entries == null ? Optional.empty() : Optional.ofNullable(entries.get(seq));
        }

        @Override
        public long largestSequence(String ring) {
            return largest.getOrDefault(ring, -1L);
        }

        @Override
        public SrsLogBounds bounds(String ring) {
            if (reportedBounds != null) return reportedBounds;
            return new SrsLogBounds(largestSequence(ring), trimmed.getOrDefault(ring, -1L));
        }

        @Override
        public long trimmedThrough(String ring) {
            trimmedThroughCalls++;
            return bounds(ring).trimmedThrough();
        }

        @Override
        public SrsLogBatch readBatch(String ring, long firstSeq, int maxSize) {
            readBatchCalls++;
            Long cut = trimOnNextBatch;
            trimOnNextBatch = null;
            if (cut != null) trim(ring, cut);
            NavigableMap<Long, SrsLogRecord> records = rings.get(ring);
            return new SrsLogBatch(bounds(ring), records == null ? Map.of()
                    : records.subMap(firstSeq, true, firstSeq + maxSize, false));
        }

        @Override
        public void trim(String ring, long throughSeq) {
            trimmed.merge(ring, Math.min(throughSeq, largestSequence(ring)), Math::max);
            NavigableMap<Long, SrsLogRecord> entries = rings.get(ring);
            if (entries != null) {
                entries.headMap(throughSeq, true).clear();
            }
        }
    }
}
