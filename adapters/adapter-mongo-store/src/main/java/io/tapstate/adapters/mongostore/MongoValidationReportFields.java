package io.tapstate.adapters.mongostore;

/** Stored keys shared by root publication, mapping outcomes and report projection. */
final class MongoValidationReportFields {
    static final String FORMAT_VERSION = "formatVersion";
    static final String OPEN_VERSION = "openVersion";
    static final String ADMISSION_FIELD = "admission";
    static final String SPEC_SNAPSHOT = "specSnapshot";
    static final String PUBLICATION_REVISION = "publicationRevision";
    static final String OBSERVATION_METADATA = "observationMetadata";
    static final String TERMINAL_METADATA = "terminalMetadata";
    static final String FAILURE = "failure";
    static final String ROOT_COUNT = "rootCount";
    static final String RESULT_BYTES = "resultBytes";
    static final String REVISION_FIELD = "revision";
    static final String PAYLOAD_FIELD = "payload";
    static final String BYTES_FIELD = "bytes";
    static final String ORDINAL = "ordinal";
    static final String TABLE_FAILURES = "tableFailures";
    static final String TABLE_FAILURE_BYTES = "tableFailureBytes";
    static final String COUNT_SUMMARIES = "countSummaries";
    static final String MAPPING_ID = "mappingId";
    static final String OUTPUT_ID = "outputId";
    static final String SOURCE_COUNT = "sourceCount";
    static final String TARGET_COUNT = "targetCount";
    static final String SOURCE_READ = "sourceRead";
    static final String TARGET_READ = "targetRead";

    // Field identifiers used when reporting unreadable persisted results.
    static final String ROOT_OBSERVATION_ERROR = "root-observation";
    static final String ERROR_FIELD = "field";
    static final String TABLE_FAILURE_ACCOUNTING_ERROR = "table-failure-accounting";
    static final String COUNT_SUMMARY_ACCOUNTING_ERROR = "count-summary-accounting";
    static final String COUNT_SUMMARY_SCOPE_ERROR = "count-summary-scope";
    static final String COUNT_SUMMARY_ERROR = "count-summary";

    private MongoValidationReportFields() {}
}
