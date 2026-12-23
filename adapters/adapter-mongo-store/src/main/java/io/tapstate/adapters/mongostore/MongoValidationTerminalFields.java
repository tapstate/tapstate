package io.tapstate.adapters.mongostore;

/** BSON fields used to bind release evidence to its task, report and original run. */
final class MongoValidationTerminalFields {
    static final String CLOSED = "closed";
    static final String STATE = "state";
    static final String RETIRED = "retired";
    static final String DRAINED_AT = "drainedAt";
    static final String REPORTLESS_DRAINED_AT = "reportlessDrainedAt";

    private MongoValidationTerminalFields() {}
}
