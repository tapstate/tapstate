package io.tapstate.adapters.pdk;

import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import java.util.List;

/** A single plain insert becomes one MongoDB write model in the verified replica sink artifact. */
final class MongoNoWriteEvidence {
    private static final String WRAPPED = "io.tapdata.mongodb.writer.error.TapMongoBulkWriteException";
    private static final String BULK_FAILURE = "com.mongodb.MongoBulkWriteException";
    private static final String BULK_RESULT = "com.mongodb.bulk.BulkWriteResult";
    private static final int DOCUMENT_VALIDATION_FAILURE = 121;

    private MongoNoWriteEvidence() { }

    static boolean isSettledRejection(TapRecordEvent record, Throwable failure) {
        if (!(record instanceof TapInsertRecordEvent insert)
                || insert.getRemovedFields() != null && !insert.getRemovedFields().isEmpty()) {
            return false;
        }
        Throwable bulk = WRAPPED.equals(failure.getClass().getName()) ? failure.getCause() : failure;
        if (bulk == null || !BULK_FAILURE.equals(bulk.getClass().getName())) return false;
        try {
            var type = bulk.getClass();
            if (read(type, bulk, "getWriteConcernError") != null
                    || !(read(type, bulk, "getErrorLabels") instanceof java.util.Set<?> labels) || !labels.isEmpty()
                    || !(read(type, bulk, "getWriteErrors") instanceof List<?> errors) || errors.size() != 1) {
                return false;
            }
            Object error = errors.getFirst();
            if (!Integer.valueOf(0).equals(read(error.getClass(), error, "getIndex"))
                    || !Integer.valueOf(DOCUMENT_VALIDATION_FAILURE).equals(read(error.getClass(), error, "getCode"))) {
                return false;
            }
            var result = read(type, bulk, "getWriteResult");
            var resultType = Class.forName(BULK_RESULT, false, type.getClassLoader());
            return Boolean.TRUE.equals(read(resultType, result, "wasAcknowledged"))
                    && Integer.valueOf(0).equals(read(resultType, result, "getInsertedCount"))
                    && Integer.valueOf(0).equals(read(resultType, result, "getMatchedCount"))
                    && Integer.valueOf(0).equals(read(resultType, result, "getModifiedCount"))
                    && Integer.valueOf(0).equals(read(resultType, result, "getDeletedCount"))
                    && List.of().equals(read(resultType, result, "getUpserts"))
                    && List.of().equals(read(resultType, result, "getInserts"));
        } catch (ReflectiveOperationException | RuntimeException unproved) {
            return false;
        }
    }

    // The connector owns its MongoDB driver classes in its isolated loader.
    private static Object read(Class<?> type, Object target, String method) throws ReflectiveOperationException {
        return type.getMethod(method).invoke(target);
    }
}
