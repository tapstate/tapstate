package io.tapstate.runtime.engine;

import java.io.Serializable;
import java.util.List;
import java.util.Objects;

/**
 * The target table one stream reaching a sink writes into, and the columns that key a row there - none for a
 * table with no key.
 *
 * <p>It is what a sink running on several processors routes that stream's rows by. Rows go by the table they
 * land in and their key there, not by the stream they came in on: two source tables written into one target
 * table share its keys, and a row of each with the same key is one row of the target, whose changes have to
 * be applied on one writer in the order they were read. A table with no key has nothing to tell its rows
 * apart by, so all of them go to one writer and that table is written serially - while the other tables of
 * the same sink are not held to it.
 *
 * <p>An explicitly selected match key requires every update to carry the complete previous key.
 * A selected tuple also requires evidence of a compatible physical unique index.
 * This execution property is rebuilt from the effective selection for each physical target table.
 */
public record SinkTarget(String table, List<String> keyColumns, MatchMode matchMode)
        implements Serializable {

    /** How a sink target routes changes when its vertex runs across several writers. */
    public enum MatchMode {
        /** Inferred key: row-partitioned changes, rejecting key moves on uncoordinated parallel writers. */
        INFERRED,
        /** Proven-unique explicit match fields with lane coordination and target constraint verification. */
        COORDINATED_UNIQUE,
        /** Proven-unique explicit match fields without lane coordination: changes are ordered per target table. */
        UNCOORDINATED_UNIQUE,
        /** Non-unique explicit match fields: upserts strictly by after image without deleting prior keys. */
        NON_UNIQUE
    }

    /** Inferred-key targets retain their existing partial-image routing behavior. */
    public SinkTarget(String table, List<String> keyColumns) {
        this(table, keyColumns, MatchMode.INFERRED);
    }

    /** Coordinated unique match-key targets or inferred-key targets. */
    public SinkTarget(String table, List<String> keyColumns, boolean explicitMatchFields) {
        this(table, keyColumns, explicitMatchFields ? MatchMode.COORDINATED_UNIQUE : MatchMode.INFERRED);
    }

    public SinkTarget {
        Objects.requireNonNull(table, "table");
        if (table.isBlank()) {
            throw new IllegalArgumentException("a sink target names the table it writes");
        }
        keyColumns = List.copyOf(Objects.requireNonNull(keyColumns, "keyColumns"));
        matchMode = Objects.requireNonNull(matchMode, "matchMode");
    }

    /** Whether this target uses coordinated unique explicit match fields. */
    public boolean explicitMatchFields() {
        return matchMode == MatchMode.COORDINATED_UNIQUE;
    }

    /** Whether this target uses non-unique explicit match fields. */
    public boolean nonUniqueMatchFields() {
        return matchMode == MatchMode.NON_UNIQUE;
    }

    /** Whether this target uses uncoordinated proven-unique explicit match fields. */
    public boolean uncoordinatedUniqueMatchFields() {
        return matchMode == MatchMode.UNCOORDINATED_UNIQUE;
    }

    /** Whether this target uses proven-unique explicit match fields (coordinated or uncoordinated). */
    public boolean uniqueMatchFields() {
        return matchMode == MatchMode.COORDINATED_UNIQUE || matchMode == MatchMode.UNCOORDINATED_UNIQUE;
    }

    /** Apply the same physical uniqueness and equality rules during a stopped key change as at startup. */
    public void requireSelectedKey(String node, String stream, io.tapstate.spi.sink.TargetKeyConstraints constraints) {
        SinkLaneClaims.requireSelectedKey(node, stream, this, constraints);
    }

    /** Whether rows of this table can be told apart by a key, and so spread over the sink's writers. */
    public boolean keyed() {
        return !keyColumns.isEmpty();
    }
}
