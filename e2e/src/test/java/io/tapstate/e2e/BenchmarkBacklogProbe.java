package io.tapstate.e2e;

import io.tapstate.e2e.BenchmarkLatencyProbe.Confirmation;
import io.tapstate.e2e.BenchmarkLatencyProbe.Event;
import io.tapstate.e2e.benchmark.MongoWorkloadGenerator.PhaseReport;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import org.bson.BsonDocument;

/** Verifies the bounded source history and successful writer callbacks of supported backlog cases. */
final class BenchmarkBacklogProbe implements AutoCloseable {
    static final String NEST_EXPECTED_ROOTS_FILE = "nest-expected-roots.jsonl";

    enum Mode {
        DIRECT("mongo-backlog-pdk-ack-v1"),
        JOIN("mongo-join-backlog-pdk-upsert-ack-v1"),
        JOIN_REKEY("mongo-join-backlog-pdk-rekey-ack-v1"),
        UNWIND("mongo-unwind-backlog-pdk-member-ack-v1"),
        AGGREGATE("mongo-aggregate-backlog-pdk-group-ack-v1"),
        NEST("mongo-nest-backlog-pdk-root-ack-v1");

        final String protocol;

        Mode(String protocol) {
            this.protocol = protocol;
        }
    }

    private final Path source;
    private final Mode mode;
    private final int outputWidth;
    private final UnaryOperator<Event> outputIdentity;
    private boolean started;

    BenchmarkBacklogProbe(Path source, Mode mode, int outputWidth) {
        this.source = source;
        this.mode = mode;
        this.outputWidth = outputWidth;
        outputIdentity = mode == Mode.JOIN ? BenchmarkBacklogProbe::joinOutputIdentity : event -> event;
    }

    static Event joinOutputIdentity(Event source) {
        return source.operation() == 1 ? new Event(0, source.key(), source.epochMillis()) : source;
    }

    void start() {
        try {
            Files.createFile(sibling(".active"));
            started = true;
        } catch (IOException unavailable) {
            started = false;
        }
    }

    @Override
    public void close() {
        try {
            Files.deleteIfExists(sibling(".active"));
        } catch (IOException unavailable) {
            // The isolated fixture directory and OP process are cleaned up by the caller.
        }
    }

    Reading finish(PhaseReport batch, long startEpochMillis, long startNanos, Predicate<Event> expectsWrite,
            Map<String, BsonDocument> initialTarget, Map<String, BsonDocument> expectedTarget) throws IOException {
        close();
        long observedEpochMillis = System.currentTimeMillis();
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        // Both JVMs use this host's wall clock. The fixture also checks it against its monotonic clock.
        if (!started || Math.abs(observedEpochMillis - startEpochMillis - elapsedMillis) > 10) {
            throw new IllegalArgumentException("The witness did not start or the fixture clock changed during catch-up");
        }
        var records = new ArrayList<SourceRecord>();
        for (String line : Files.readAllLines(source)) {
            String[] fields = line.split("\t", -1);
            if (fields.length != 6) {
                throw new IllegalArgumentException("Unrecognized source backlog evidence");
            }
            records.add(new SourceRecord(fields[3], BenchmarkLatencyProbe.event(fields),
                    BsonDocument.parse(fields[4]), Long.parseLong(fields[5])));
        }
        if (mode == Mode.AGGREGATE) {
            return verifyAggregate(batch, records, Files.readAllLines(sibling(".ack")),
                    startEpochMillis, observedEpochMillis, outputWidth, expectedTarget);
        }
        if (mode == Mode.NEST) {
            var reading = verifyNest(batch, records, Files.readAllLines(sibling(".ack")),
                    startEpochMillis, observedEpochMillis, initialTarget, expectedTarget);
            try (var writer = Files.newBufferedWriter(source.resolveSibling(NEST_EXPECTED_ROOTS_FILE))) {
                for (BsonDocument root : expectedTarget.values()) {
                    writer.write(root.toJson());
                    writer.newLine();
                }
            }
            return reading;
        }
        if (mode == Mode.JOIN_REKEY) {
            var confirmations = rekeyConfirmations(BenchmarkLatencyProbe.read(sibling(".ack"), true));
            return verifyOutputs(batch, records, confirmations, startEpochMillis, observedEpochMillis,
                    expectsWrite, BenchmarkBacklogProbe::joinOutputIdentity, 2);
        }
        if (mode != Mode.UNWIND) {
            return verify(batch, records, BenchmarkLatencyProbe.read(sibling(".ack"), true),
                    startEpochMillis, observedEpochMillis, expectsWrite, outputIdentity);
        }
        var confirmations = BenchmarkLatencyProbe.readMembers(sibling(".ack")).stream()
                .map(ack -> new OutputConfirmation(new OutputIdentity(ack.event(), ack.element()), ack.ackMillis()))
                .toList();
        return verifyOutputs(batch, records, confirmations, startEpochMillis, observedEpochMillis,
                expectsWrite, outputIdentity, outputWidth);
    }

    record OutputIdentity(Event event, int element) {}
    record OutputConfirmation(OutputIdentity identity, long ackMillis) {}

    static List<OutputConfirmation> rekeyConfirmations(List<Confirmation> acknowledgements) {
        // The fact primary key is unchanged. Projection refreshes both the old-bucket withdrawal
        // and the new-bucket publication to the current row, so each source update confirms two upserts.
        var occurrence = new HashMap<Event, Integer>();
        var confirmations = new ArrayList<OutputConfirmation>();
        for (var acknowledgement : acknowledgements) {
            Event event = acknowledgement.event();
            int delivery = occurrence.merge(event, 1, Integer::sum) - 1;
            confirmations.add(new OutputConfirmation(new OutputIdentity(event, delivery), acknowledgement.ackMillis()));
        }
        return confirmations;
    }

    record SourceRecord(String stream, Event event, BsonDocument token, long readEpochMillis) {}
    record SourceTail(int events, BsonDocument token, long readEpochMillis) {}
    record Reading(long durationMillis, long startEpochMillis, long targetAckEpochMillis,
                   Map<String, SourceTail> sourceTails, int sourceEvents, int confirmedWrites) {}

    static Reading verify(PhaseReport batch, List<SourceRecord> sourceRecords, List<Confirmation> confirmations,
            long startEpochMillis, long observedEpochMillis, Predicate<Event> expectsWrite) {
        return verify(batch, sourceRecords, confirmations, startEpochMillis, observedEpochMillis, expectsWrite, event -> event);
    }

    static Reading verify(PhaseReport batch, List<SourceRecord> sourceRecords, List<Confirmation> confirmations,
            long startEpochMillis, long observedEpochMillis, Predicate<Event> expectsWrite, UnaryOperator<Event> outputIdentity) {
        var outputs = confirmations.stream().map(ack -> new OutputConfirmation(new OutputIdentity(ack.event(), 0),
                ack.ackMillis())).toList();
        return verifyOutputs(batch, sourceRecords, outputs, startEpochMillis, observedEpochMillis,
                expectsWrite, outputIdentity, 1);
    }

    static Reading verifyOutputs(PhaseReport batch, List<SourceRecord> sourceRecords, List<OutputConfirmation> confirmations,
            long startEpochMillis, long observedEpochMillis, Predicate<Event> expectsWrite,
            UnaryOperator<Event> outputIdentity, int outputElements) {
        var source = verifySource(batch, sourceRecords, startEpochMillis, observedEpochMillis);
        var required = new HashMap<OutputIdentity, List<Long>>();
        source.readTimes().forEach((input, time) -> {
            if (expectsWrite.test(input)) {
                Event output = outputIdentity.apply(input);
                for (int element = 0; element < outputElements; element++) {
                    required.computeIfAbsent(new OutputIdentity(output, element), ignored -> new ArrayList<>()).add(time);
                }
            }
        });
        var confirmed = new HashMap<OutputIdentity, List<Long>>();
        long lastAck = startEpochMillis;
        for (var confirmation : confirmations) {
            if (!required.containsKey(confirmation.identity()) || confirmation.ackMillis() > observedEpochMillis) {
                throw new IllegalArgumentException("A target confirmation was out of window or outside the batch");
            }
            confirmed.computeIfAbsent(confirmation.identity(), ignored -> new ArrayList<>()).add(confirmation.ackMillis());
            lastAck = Math.max(lastAck, confirmation.ackMillis());
        }
        if (!confirmed.keySet().equals(required.keySet()) || lastAck <= startEpochMillis) {
            throw new IllegalArgumentException("The target did not confirm the entire batch");
        }
        required.forEach((event, sourceTimes) -> {
            var targetTimes = confirmed.get(event);
            if (sourceTimes.size() != targetTimes.size()) {
                throw new IllegalArgumentException("The target confirmation count differs from the expected writes");
            }
            sourceTimes.sort(Long::compareTo);
            targetTimes.sort(Long::compareTo);
            for (int index = 0; index < sourceTimes.size(); index++) {
                if (targetTimes.get(index) < sourceTimes.get(index)) {
                    throw new IllegalArgumentException("A target confirmation preceded its source read");
                }
            }
        });
        return reading(source, startEpochMillis, lastAck, confirmations.size());
    }

    static Reading verifyAggregate(PhaseReport batch, List<SourceRecord> sourceRecords, List<String> acknowledgements,
            long startEpochMillis, long observedEpochMillis, int groups, Map<String, BsonDocument> expectedTarget) {
        var source = verifySource(batch, sourceRecords, startEpochMillis, observedEpochMillis);
        var groupTails = new HashMap<String, Long>();
        source.readTimes().forEach((event, time) ->
                groupTails.merge(Long.toString(Math.floorMod(event.key(), groups)), time, Math::max));
        var latest = new HashMap<String, GroupConfirmation>();
        long lastAck = startEpochMillis;
        for (String line : acknowledgements) {
            String[] fields = line.split("\t", -1);
            String[] version = fields[0].split("/", -1);
            if (fields.length != 2 || version.length != 3) {
                throw new IllegalArgumentException("Unrecognized aggregate backlog acknowledgement");
            }
            String group = version[0];
            long time = Long.parseLong(fields[1]);
            if (!groupTails.containsKey(group) || time < startEpochMillis || time > observedEpochMillis) {
                throw new IllegalArgumentException("An aggregate confirmation was out of window or outside the fixed batch");
            }
            latest.merge(group, new GroupConfirmation(version[1], version[2], time),
                    (previous, current) -> current.ackMillis() >= previous.ackMillis() ? current : previous);
            lastAck = Math.max(lastAck, time);
        }
        if (!latest.keySet().equals(groupTails.keySet()) || lastAck <= startEpochMillis) {
            throw new IllegalArgumentException("An affected aggregate group lacked a target acknowledgement");
        }
        latest.forEach((key, last) -> {
            BsonDocument group = expectedTarget.get(key);
            String count = group == null ? "-" : Long.toString(group.getNumber("row_count").longValue());
            String total = group == null ? "-" : Long.toString(group.getNumber("total_value").longValue());
            if (last.ackMillis() < groupTails.get(key) || !last.count().equals(count) || !last.total().equals(total)) {
                throw new IllegalArgumentException("The final acknowledged aggregate group did not match the drained source");
            }
        });
        return reading(source, startEpochMillis, lastAck, acknowledgements.size());
    }

    static Reading verifyNest(PhaseReport batch, List<SourceRecord> sourceRecords, List<String> acknowledgements,
            long startEpochMillis, long observedEpochMillis, Map<String, BsonDocument> initialTarget,
            Map<String, BsonDocument> expectedTarget) {
        var source = verifySource(batch, sourceRecords, startEpochMillis, observedEpochMillis);
        var rootByChild = new HashMap<Long, String>();
        for (Map<String, BsonDocument> roots : List.of(initialTarget, expectedTarget)) {
            roots.forEach((key, root) -> root.getArray("children").forEach(child -> {
                long id = child.asDocument().getNumber("_id").longValue();
                String previous = rootByChild.putIfAbsent(id, key);
                if (previous != null && !previous.equals(key)) {
                    throw new IllegalArgumentException("A Nest child changed its root during the fixed batch");
                }
            }));
        }
        var rootTails = new HashMap<String, Long>();
        source.readTimes().forEach((event, time) -> {
            String root = rootByChild.get(event.key());
            if (root == null || !expectedTarget.containsKey(root)) {
                throw new IllegalArgumentException("A Nest source event did not identify an expected root");
            }
            rootTails.merge(root, time, Math::max);
        });
        var latest = new HashMap<String, RootConfirmation>();
        long lastAck = startEpochMillis;
        for (String line : acknowledgements) {
            String[] fields = line.split("\t", -1);
            if (fields.length != 2) {
                throw new IllegalArgumentException("Unrecognized Nest backlog acknowledgement");
            }
            var value = BsonDocument.parse(fields[0]);
            String key = Long.toString(value.getNumber("_id").longValue());
            long time = Long.parseLong(fields[1]);
            if (!rootTails.containsKey(key) || time < startEpochMillis || time > observedEpochMillis) {
                throw new IllegalArgumentException("A Nest confirmation was out of window or outside the fixed batch");
            }
            latest.merge(key, new RootConfirmation(value, time),
                    (previous, current) -> current.ackMillis() >= previous.ackMillis() ? current : previous);
            lastAck = Math.max(lastAck, time);
        }
        if (!latest.keySet().equals(rootTails.keySet()) || lastAck <= startEpochMillis) {
            throw new IllegalArgumentException("An affected Nest root lacked a target acknowledgement");
        }
        latest.forEach((key, last) -> {
            if (last.ackMillis() < rootTails.get(key)
                    || !BenchmarkOperatorOracle.equivalent(expectedTarget.get(key), last.document())) {
                throw new IllegalArgumentException("The final acknowledged Nest root did not match the drained source");
            }
        });
        return reading(source, startEpochMillis, lastAck, acknowledgements.size());
    }

    private record RootConfirmation(BsonDocument document, long ackMillis) {}

    private record GroupConfirmation(String count, String total, long ackMillis) {}

    private record VerifiedSource(Map<Event, Long> readTimes, Map<String, SourceTail> tails) {}

    private static Reading reading(VerifiedSource source, long start, long lastAck, int confirmed) {
        long lastRead = source.tails().values().stream().mapToLong(SourceTail::readEpochMillis).max().orElseThrow();
        return new Reading(Math.max(lastRead, lastAck) - start, start, lastAck, source.tails(),
                source.readTimes().size(), confirmed);
    }

    private static VerifiedSource verifySource(PhaseReport batch, List<SourceRecord> sourceRecords,
            long startEpochMillis, long observedEpochMillis) {
        if (!batch.complete() || batch.streams().isEmpty()) {
            throw new IllegalArgumentException("The fixed source batch is incomplete");
        }
        var recordsByStream = new HashMap<String, List<SourceRecord>>();
        var readTimes = new HashMap<Event, Long>();
        var tokens = new HashSet<BsonDocument>();
        for (var record : sourceRecords) {
            if (record.readEpochMillis() < startEpochMillis || record.readEpochMillis() > observedEpochMillis
                    || readTimes.putIfAbsent(record.event(), record.readEpochMillis()) != null
                    || !tokens.add(record.token())) {
                throw new IllegalArgumentException("A source observation was out of window, ambiguous or replayed");
            }
            recordsByStream.computeIfAbsent(record.stream(), ignored -> new ArrayList<>()).add(record);
        }
        if (!recordsByStream.keySet().equals(batch.streams().keySet())) {
            throw new IllegalArgumentException("The connector did not observe exactly the declared source streams");
        }
        var sourceTails = new LinkedHashMap<String, SourceTail>();
        for (var input : batch.streams().entrySet()) {
            var report = input.getValue();
            var records = recordsByStream.get(input.getKey());
            var events = records.stream().map(record -> new Confirmation(record.event(), 0)).toList();
            var first = records.getFirst();
            var last = records.getLast();
            if (report.first() == null || report.last() == null || records.size() != report.observed().total()
                    || !report.first().resumeToken().equals(first.token())
                    || !report.last().resumeToken().equals(last.token())
                    || !BenchmarkLatencyProbe.digest(events).equals(report.sourceClockSequenceSha256())) {
                throw new IllegalArgumentException("Connector history did not match the independently observed batch for "
                        + input.getKey());
            }
            sourceTails.put(input.getKey(), new SourceTail(records.size(), last.token(), last.readEpochMillis()));
        }

        return new VerifiedSource(readTimes, Map.copyOf(sourceTails));
    }

    private Path sibling(String suffix) {
        return source.resolveSibling(source.getFileName() + suffix);
    }
}
