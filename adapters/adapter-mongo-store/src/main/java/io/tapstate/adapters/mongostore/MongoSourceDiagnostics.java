package io.tapstate.adapters.mongostore;

import com.mongodb.MongoCommandException;

/** Reads source diagnostics shared by the host driver and the original connector driver. */
public final class MongoSourceDiagnostics {
    private MongoSourceDiagnostics() {}

    public static boolean changeStreamHistoryLost(Throwable failure) {
        if (failure instanceof MongoCommandException mongo)
            return "ChangeStreamHistoryLost".equals(mongo.getErrorCodeName());
        // The original connector loads its Mongo driver separately from the host.
        try {
            var failureType = failure.getClass();
            var commandType = Class.forName(MongoCommandException.class.getName(), false, failureType.getClassLoader());
            return failureType == commandType
                    && "ChangeStreamHistoryLost".equals(commandType.getMethod("getErrorCodeName").invoke(failure));
        } catch (ReflectiveOperationException | LinkageError unverified) {
            return false;
        }
    }
}
