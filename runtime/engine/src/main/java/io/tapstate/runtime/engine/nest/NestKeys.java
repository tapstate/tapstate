package io.tapstate.runtime.engine.nest;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.NestJoinSplit;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceOrder;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Reading the few things a nest vertex needs off an event, the same way at every vertex. */
final class NestKeys {

    private NestKeys() {
    }

    /**
     * The values {@code fields} name on {@code row}, in that order. A key is always a list even when one
     * field long, so a composite key and a single one are the same kind of value everywhere downstream.
     * Nulls are kept rather than rejected: a key column that is null is a data problem to be seen in the
     * document, not an invariant for this to decide.
     */
    static List<Object> valuesOf(Map<String, Object> row, List<String> fields) {
        return valuesOf(row, fields, null);
    }

    /** Normalize a tuple used for matching or stored inside a state value. */
    static List<Object> valuesOf(Map<String, Object> row, List<String> fields, String namespace) {
        return valuesOf(row, fields, namespace, null, null);
    }

    /** Build a map or routing key that must have a durable name outside request-private preview maps. */
    static List<Object> stateKeyOf(Map<String, Object> row, List<String> fields, String namespace,
            String source, String purpose) {
        return valuesOf(row, fields, namespace, source, purpose);
    }

    /** An incomplete alternative still has a routing tuple, but will not address durable state. */
    static List<Object> stateKeyOf(Map<String, Object> row, List<String> fields, String namespace,
            String source, String purpose, boolean skipIncomplete) {
        if (!skipIncomplete) return stateKeyOf(row, fields, namespace, source, purpose);
        List<Object> key = valuesOf(row, fields, namespace);
        if (!key.contains(null)) requireStateKey(key, fields, namespace, source, purpose);
        return key;
    }

    private static List<Object> valuesOf(Map<String, Object> row, List<String> fields, String namespace,
            String source, String purpose) {
        boolean preview = isPreview(namespace);
        boolean durable = purpose != null && namespace != null && !preview;
        List<Object> values = new ArrayList<>(fields.size());
        for (String field : fields) {
            // Unwrapped: a value a connector converted travels in a carrier, and the other side of the
            // join need not have met a conversion at all - a carrier never equals the plain value inside
            // it, so a key built from one matches nothing and nothing reports it: the join runs, the rows
            // arrive, and the document simply never fills in. Two carriers do compare by their parts, so
            // it is the mixed pairing this is here for, not the matched one.
            Object value = normalized(ConvertedValue.unwrap(row.get(field)), preview);
            if (durable) requireStateKeyValue(value, source, field, purpose);
            values.add(value);
        }
        return Collections.unmodifiableList(values);
    }

    /** Validate an already matched tuple just before it is used to address state. */
    static void requireStateKey(List<Object> key, List<String> fields, String namespace,
            String source, String purpose) {
        if (namespace == null || isPreview(namespace)) return;
        for (int i = 0; i < key.size(); i++) requireStateKeyValue(key.get(i), source, fields.get(i), purpose);
    }

    private static boolean isPreview(String namespace) {
        return namespace != null && namespace.startsWith(NestMaps.NAMESPACE_PREFIX + ".preview_");
    }

    private static void requireStateKeyValue(Object value, String source, String field, String purpose) {
        if (!NestStateKeys.supportsValue(value)) {
            throw new TapstateException(NestError.UNSUPPORTED_KEY_TYPE,
                    Map.of("source", source, "field", field, "purpose", purpose,
                            "actual", value.getClass().getName(),
                            "supported", "string, boolean, byte, short, int, long, float, double, BigInteger, BigDecimal, "
                                    + "LocalDate, LocalTime, LocalDateTime, Instant, null"), null);
        }
    }

    /**
     * An exact decimal reduced to the number it is; every other value as it came.
     *
     * <p>A key is a number, never one spelling of it. {@code BigDecimal} equality compares the scale
     * beside the value, so {@code 10.50} and {@code 10.5} are two keys where they are one number -
     * one parent's elements split across two, and its state filed under two names, with nothing to
     * report: the job runs, the rows arrive, and half of them assemble somewhere nobody looks. A
     * fixed-scale column never produces both spellings, which is why this went unseen; a document
     * store's exact decimal keeps whatever scale each value was written with, and one column there
     * hands over both. A join key drops the trailing zeros for this reason, so the two key boundaries
     * now answer alike.
     *
     * <p>Live keys keep their released numeric type and cold-state name. Only transient preview state
     * equates integral decimals within INT64 with whole-number keys. Its edge routing, lookup and
     * assembly use the same policy; the row values themselves are never changed.
     */
    private static Object normalized(Object value, boolean preview) {
        if (!(value instanceof BigDecimal decimal)) {
            return value;
        }
        BigDecimal stripped = decimal.stripTrailingZeros();
        // A stripped whole number carries a negative scale (100 becomes 1E+2), which renders in the
        // state layer as the exponent form. The value is the same either way; this keeps the name the
        // one an operator reading it would expect.
        if (preview && stripped.scale() <= 0) {
            try {
                return stripped.longValueExact();
            } catch (ArithmeticException outOfRange) {
                return stripped.scale() < 0 ? stripped.setScale(0) : stripped;
            }
        }
        return stripped.scale() < 0 ? stripped.setScale(0) : stripped;
    }

    /**
     * Evaluates render-time extra equality predicates between a child row and its parent row under
     * strict SQL null semantics ({@code null != null}) with {@link ConvertedValue} unwrapping and
     * canonical decimal equality across numeric types (converting finite {@code double}/{@code float}
     * via {@link BigDecimal#valueOf(double)} and {@link Float#toString(float)} rather than raw binary
     * expansion so cross-database {@code 0.1d == NUMERIC 0.1} matches, while never coercing strings
     * to numbers or equating {@code NaN}).
     */
    static boolean matchesPredicates(
            Map<String, Object> childRow,
            Map<String, Object> parentRow,
            List<NestJoinSplit.MatchPredicate> predicates) {
        if (predicates == null || predicates.isEmpty()) {
            return true;
        }
        if (childRow == null || parentRow == null) {
            return false;
        }
        for (NestJoinSplit.MatchPredicate predicate : predicates) {
            Object childVal = ConvertedValue.unwrap(childRow.get(predicate.childField()));
            Object parentVal = ConvertedValue.unwrap(parentRow.get(predicate.parentField()));
            if (childVal == null || parentVal == null || !predicateValuesEqual(childVal, parentVal)) {
                return false;
            }
        }
        return true;
    }

    private static boolean predicateValuesEqual(Object left, Object right) {
        if (isNaN(left) || isNaN(right)) {
            return false;
        }
        if (left instanceof Number && right instanceof Number) {
            return numbersEqual(left, right);
        }
        if (left instanceof byte[] leftBytes && right instanceof byte[] rightBytes) {
            return Arrays.equals(leftBytes, rightBytes);
        }
        return left.equals(right);
    }

    private static boolean numbersEqual(Object left, Object right) {
        if (isInfinite(left) || isInfinite(right)) {
            return isInfinite(left) && isInfinite(right)
                    && Double.compare(((Number) left).doubleValue(), ((Number) right).doubleValue()) == 0;
        }
        BigDecimal leftDec = toFiniteDecimal(left);
        BigDecimal rightDec = toFiniteDecimal(right);
        if (leftDec != null && rightDec != null) {
            return leftDec.compareTo(rightDec) == 0;
        }
        return left.equals(right);
    }

    private static boolean isNaN(Object value) {
        return (value instanceof Double d && Double.isNaN(d))
                || (value instanceof Float f && Float.isNaN(f));
    }

    private static boolean isInfinite(Object value) {
        return (value instanceof Double d && Double.isInfinite(d))
                || (value instanceof Float f && Float.isInfinite(f));
    }

    private static BigDecimal toFiniteDecimal(Object value) {
        if (value instanceof BigDecimal decimal) {
            return decimal;
        }
        if (value instanceof BigInteger integer) {
            return new BigDecimal(integer);
        }
        if (value instanceof Byte || value instanceof Short
                || value instanceof Integer || value instanceof Long) {
            return BigDecimal.valueOf(((Number) value).longValue());
        }
        if (value instanceof Double d) {
            return BigDecimal.valueOf(d);
        }
        if (value instanceof Float f) {
            return new BigDecimal(Float.toString(f));
        }
        return null;
    }

    /** The row an event carries: what it became, or what it was when that is all a deletion leaves. */
    static Map<String, Object> rowOf(Envelope event) {
        Map<String, Object> row = event.after() != null ? event.after() : event.before();
        if (row == null) {
            throw new IllegalStateException("event " + event.op() + " on " + event.src() + " carries no row");
        }
        return row;
    }

    /**
     * The order to compare this event on. Absent is an engine invariant violation rather than a
     * diagnosable error: an event reaching a stateful node without one cannot be placed against what is
     * already there, and guessing would silently reorder data.
     */
    static SourceOrder orderOf(Envelope event) {
        ChainPosition at = event.position();
        return Objects.requireNonNull(at == null ? null : at.order(),
                "event on " + event.src() + " reached a stateful node with no order");
    }

    /** Whether this event removes what it names rather than putting a row there. */
    static boolean isDeletion(Envelope event) {
        return event.op() == Op.DELETE;
    }

    /**
     * Stops the job on an update whose earlier row cannot say where the row was, where the author asked
     * for structural key changes to be followed on this stream. {@code compared} names the columns this
     * vertex reads off that row for the edge it arrived on.
     *
     * <p>The after image alone cannot answer the only question that matters here. A row that moved to
     * another parent and a row that had an unrelated column edited arrive looking the same - a row sitting
     * where it now sits - and following the first as though it were the second writes the element into its
     * new place while leaving it in the old one, so the document keeps a copy the source no longer has.
     * Nothing downstream can notice that, which is why it fails here instead of being worked around.
     *
     * <p><b>An earlier row is not a boolean, and testing for one is what let the worst case through.</b> A
     * minimal row image sends the columns identifying the row and nothing else, so the row is there and the
     * compared column is not - which reads as a row that used to hang under nothing. What then goes out is
     * a detach addressed to a parent that never existed and an attach to the real new one, so the element
     * arrives under its new parent while the old one is never told, with the switch on and nothing
     * reported. So the question asked here is which columns arrived, never whether the row did.
     *
     * <p>A column whose value is genuinely null still passes, which is why this asks for the key and not
     * for the value: the column is there, so the key built from it is the key the element was filed under.
     *
     * <p>Only updates are refused. An insert has no earlier row at all and a deletion carries one as the
     * only row it has, so refusing either would be refusing the shape of the event rather than a source
     * that sends too little.
     *
     * <p><b>Ahead of every read of the event, and that placement is load-bearing.</b> Nothing about this
     * change is applied before the refusal, so a run that hits it has produced no divergent document to
     * put right: every earlier event either carried these columns and was followed correctly, or would
     * have been refused here in its turn.
     */
    static void requireBeforeImageWhereKeysAreTracked(NestInbound edge, Envelope event,
            List<String> compared) {
        if (!edge.tracksKeyChanges() || event.op() != Op.UPDATE) {
            return;
        }
        requireEarlierColumns(edge, event, compared);
    }

    static void requireEarlierColumns(NestInbound edge, Envelope event, List<String> compared) {
        List<String> missing = absentFrom(event.before(), compared);
        if (missing.isEmpty()) {
            return;
        }
        throw new TapstateException(NestError.KEY_CHANGE_TRACKING_REQUIRES_BEFORE_IMAGE,
                Map.of("alias", edge.alias(), "table", edge.table(),
                        "columns", String.join(", ", missing)), null);
    }

    /** Which of {@code compared} the earlier row does not carry - all of them where it never came. */
    private static List<String> absentFrom(Map<String, Object> was, List<String> compared) {
        if (was == null) {
            return compared;
        }
        List<String> absent = new ArrayList<>();
        for (String column : compared) {
            if (!was.containsKey(column)) {
                absent.add(column);
            }
        }
        return absent;
    }

    /**
     * Stops the job on an update of a stream whose rows are recorded against what they point at, where
     * that update arrives without the row it replaces.
     *
     * <p>Where a row points is read off the row itself, so recording it needs nothing more. Taking that
     * record back out is the other half, and only the earlier row can say which entry to take it out of -
     * an update naming a different row and an update that only edited a column arrive looking the same.
     *
     * <p><b>Refused rather than passed over, because passing over it is invisible.</b> Every document
     * still renders correctly and every count downstream is right; what grows is the record of who points
     * where, and nothing reads that out loud. Left alone it surfaces as one of two things much later - a
     * row nothing points at any more kept for the life of the job, or an edit refused on a fanout that was
     * never real.
     *
     * <p>Only updates are refused, for the same reason as the tracking above: an insert points somewhere
     * for the first time and leaves nothing behind, and a deletion is taken out on the other edge, where it
     * happens whether this one carried an earlier row or not.
     */
    static void requireBeforeImageWhereReferencesAreRecorded(NestLookup lookup, Envelope event) {
        if (event.op() != Op.UPDATE || saysWhereItPointed(event.before(), lookup)) {
            return;
        }
        throw new TapstateException(NestError.REFERENCE_TRACKING_REQUIRES_BEFORE_IMAGE,
                Map.of("alias", lookup.referrerAlias(), "refPath", NestTopology.render(lookup.pathId())),
                null);
    }

    /**
     * Whether an earlier row says enough to find the entry to take out - the columns holding the
     * reference, and the ones identifying the row making it.
     *
     * <p><b>Which columns are there, not whether the row is.</b> A change stream with no pre-image
     * configured sends an earlier row that is present and holds nothing, which is the shape most sources
     * actually produce and is a different value from none at all. Read as a row it says this one used to
     * point at null, so the entry taken out is one nobody ever wrote while the real one stays - the same
     * leak, reached through the branch that looks like it is handling it.
     *
     * <p>A column that is genuinely null is left alone, which is why this asks for the key and never for
     * the value: the column is present, so the key built from it is the key the entry was written under.
     *
     * <p><b>A whole earlier row may leave a column out.</b> A document store keeps no field for a value it
     * never had, so its earlier row of a document that never named anything there has no such field at all,
     * and the entry written for that document was written under the null the absent field reads as. What
     * tells that row from one sent with no pre-image is the rest of it: a change stream with none sends
     * nothing, or the identity of the row and nothing else, while a whole row carries its other columns too.
     * So an earlier row holding the identity and at least one column beyond it answers for the reference
     * columns it leaves out, as null.
     */
    private static boolean saysWhereItPointed(Map<String, Object> was, NestLookup lookup) {
        if (was == null || !was.keySet().containsAll(lookup.referrerIdentity())) {
            return false;
        }
        return was.keySet().containsAll(lookup.referenceFields())
                || !lookup.referrerIdentity().containsAll(was.keySet());
    }

    /**
     * The row this event replaces, where there is one to compare against and the author asked for it to be
     * compared. Absent everywhere else, which is what keeps a tree that tracks nothing on exactly the path
     * it was on before: no comparison is made, so no source has to send anything more.
     *
     * <p>An update is the only event with two rows to compare. An insert puts an element somewhere for the
     * first time and a deletion takes one away, and neither can be a row addressed one way arriving as the
     * same row addressed another.
     */
    static Map<String, Object> replacedRow(NestInbound edge, Envelope event) {
        return edge.tracksKeyChanges() && event.op() == Op.UPDATE ? event.before() : null;
    }
}
