package io.tapstate.app;

import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.event.Op;
import io.tapstate.core.model.canonical.CanonicalHash;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;

/** Canonical, private JSON Lines for the exact, contiguous physical replay prefix. */
record KeyMoveRecoveryManifest(Header header, List<Entry> entries) {
    private static final long VERSION = 1;
    private static final int MAX_ENTRIES = 10_000;
    private static final int MAX_BYTES = 16 * 1024 * 1024;
    private static final Pattern SHA256 = Pattern.compile("[0-9a-f]{64}");

    record Header(UUID operation, UUID windowRevision, String definitionDigest, String originalBindingDigest,
                  String candidateBindingDigest, String originalStartDigest, String writerProofDigest,
                  String ring, long acknowledgedThrough, List<ProducerRange> producers) {
        Header {
            Objects.requireNonNull(operation);
            Objects.requireNonNull(windowRevision);
            checkDigest(definitionDigest);
            checkDigest(originalBindingDigest);
            checkDigest(candidateBindingDigest);
            checkDigest(originalStartDigest);
            checkDigest(writerProofDigest);
            checkText(ring);
            producers = List.copyOf(producers);
            if (acknowledgedThrough < -1 || producers.isEmpty() || producers.size() > 2) invalid();
            long priorEpoch = -1;
            long priorEnd = acknowledgedThrough;
            for (var range : producers) {
                if (range.epoch() <= priorEpoch || range.last() <= priorEnd) invalid();
                priorEpoch = range.epoch();
                priorEnd = range.last();
            }
        }
    }

    /** One physically observed producer session and its source-reported complete callback tail. */
    record ProducerRange(long epoch, long last, String sessionDigest, String modelDigest, String callbackTailDigest) {
        ProducerRange {
            if (epoch < 0 || last < 0) invalid();
            checkDigest(sessionDigest);
            checkDigest(modelDigest);
            checkDigest(callbackTailDigest);
        }
    }

    record Effect(String targetKeyDigest, String setDigest, String unsetDigest, String preserveDigest) {
        Effect {
            checkDigest(targetKeyDigest);
            checkDigest(setDigest);
            checkDigest(unsetDigest);
            checkDigest(preserveDigest);
        }
    }

    /** A null effect denotes one positively verified zero-output input. */
    record Entry(long physicalSequence, long epoch, Op operation, String sourceKeyForReport,
                 String targetKeyForReport, List<String> missingOldFields, Effect effect) {
        Entry {
            if (physicalSequence < 0 || epoch < 0 || operation != Op.INSERT && operation != Op.UPDATE) invalid();
            checkText(sourceKeyForReport);
            if (targetKeyForReport != null) checkText(targetKeyForReport);
            if ((effect == null) != (targetKeyForReport == null)) invalid();
            missingOldFields = List.copyOf(missingOldFields);
            String previous = null;
            for (String field : missingOldFields) {
                checkText(field);
                if (previous != null && previous.compareTo(field) >= 0) invalid();
                previous = field;
            }
        }
    }

    KeyMoveRecoveryManifest {
        Objects.requireNonNull(header);
        entries = List.copyOf(entries);
        if (entries.isEmpty() || entries.size() > MAX_ENTRIES) invalid();
        long last = header.producers().getLast().last();
        if (last - entries.size() != header.acknowledgedThrough()) invalid();
        long sequence = header.acknowledgedThrough();
        int producer = 0;
        for (Entry entry : entries) {
            var range = header.producers().get(producer);
            if (range.last() == sequence) range = header.producers().get(++producer);
            if (entry.physicalSequence() != ++sequence || entry.epoch() != range.epoch()) invalid();
        }
    }

    byte[] encode() throws IOException {
        var body = new StringBuilder();
        for (Entry e : entries) {
            List<String> effect = e.effect() == null ? null : List.of(e.effect().targetKeyDigest(),
                    e.effect().setDigest(), e.effect().unsetDigest(), e.effect().preserveDigest());
            body.append(JsonWriter.write(Arrays.asList(e.physicalSequence(), e.epoch(), e.operation().name(),
                    e.sourceKeyForReport(), e.targetKeyForReport(), e.missingOldFields(), effect))).append('\n');
            // The decoded character count is a lower bound on the UTF-8 content size.
            if (body.length() > MAX_BYTES) throw new IOException("Recovery manifest exceeds its byte limit");
        }
        var ranges = header.producers().stream().map(r -> List.of(r.epoch(), r.last(), r.sessionDigest(),
                r.modelDigest(), r.callbackTailDigest())).toList();
        String first = JsonWriter.write(List.of(VERSION, header.operation().toString(), header.windowRevision().toString(),
                header.definitionDigest(), header.originalBindingDigest(), header.candidateBindingDigest(),
                header.originalStartDigest(), header.writerProofDigest(), header.ring(),
                header.acknowledgedThrough(), ranges, entries.size(), CanonicalHash.ofText(body.toString())));
        byte[] encoded = (first + "\n" + body).getBytes(StandardCharsets.UTF_8);
        if (encoded.length > MAX_BYTES) throw new IOException("Recovery manifest exceeds its byte limit");
        return encoded;
    }

    static KeyMoveRecoveryManifest decode(byte[] encoded) throws IOException {
        if (encoded.length == 0 || encoded.length > MAX_BYTES) throw new IOException("Recovery manifest size is invalid");
        try {
            String text = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(encoded)).toString();
            int lineEnd = text.indexOf('\n');
            if (lineEnd < 0) invalid();
            var first = tuple(JsonReader.parseUnique(text.substring(0, lineEnd)), 13);
            long count = number(first, 11);
            if (number(first, 0) != VERSION || count < 1 || count > MAX_ENTRIES) invalid();
            if (!CanonicalHash.ofText(text.substring(lineEnd + 1)).equals(string(first, 12))) invalid();
            var producers = new ArrayList<ProducerRange>();
            for (Object value : list(first.get(10))) {
                var range = tuple(value, 5);
                producers.add(new ProducerRange(number(range, 0), number(range, 1), string(range, 2),
                        string(range, 3), string(range, 4)));
            }
            var header = new Header(UUID.fromString(string(first, 1)), UUID.fromString(string(first, 2)),
                    string(first, 3), string(first, 4), string(first, 5), string(first, 6), string(first, 7),
                    string(first, 8), number(first, 9), producers);
            var rows = new ArrayList<Entry>((int) count);
            for (int start = lineEnd + 1; start < text.length(); start = lineEnd + 1) {
                lineEnd = text.indexOf('\n', start);
                if (lineEnd < 0 || rows.size() >= count) invalid();
                var row = tuple(JsonReader.parseUnique(text.substring(start, lineEnd)), 7);
                var missing = new ArrayList<String>();
                for (Object value : list(row.get(5))) missing.add((String) value);
                var effect = row.get(6) == null ? null : tuple(row.get(6), 4);
                rows.add(new Entry(number(row, 0), number(row, 1), Op.valueOf(string(row, 2)),
                        string(row, 3), (String) row.get(4), missing,
                        effect == null ? null : new Effect(string(effect, 0), string(effect, 1),
                                string(effect, 2), string(effect, 3))));
            }
            if (rows.size() != count) invalid();
            var manifest = new KeyMoveRecoveryManifest(header, rows);
            if (!Arrays.equals(encoded, manifest.encode())) invalid();
            return manifest;
        } catch (CharacterCodingException | IllegalArgumentException | ClassCastException | NullPointerException malformed) {
            throw new IOException("Invalid recovery manifest", malformed);
        }
    }

    private static List<?> list(Object value) {
        if (value instanceof List<?> list) return list;
        throw new IllegalArgumentException("Recovery manifest field must be an array");
    }

    private static List<?> tuple(Object value, int size) {
        var list = list(value);
        if (list.size() != size) invalid();
        return list;
    }

    private static long number(List<?> values, int index) {
        if (values.get(index) instanceof Long number) return number;
        throw new IllegalArgumentException("Recovery manifest field must be an integer");
    }

    private static String string(List<?> values, int index) {
        if (values.get(index) instanceof String text) return text;
        throw new IllegalArgumentException("Recovery manifest field must be a string");
    }

    private static void checkDigest(String value) {
        if (value == null || !SHA256.matcher(value).matches()) invalid();
    }

    private static void checkText(String value) {
        if (value == null || value.isBlank() || value.length() > 1024
                || !StandardCharsets.UTF_8.newEncoder().canEncode(value)) invalid();
    }

    private static void invalid() {
        throw new IllegalArgumentException("Invalid replay evidence");
    }
}
