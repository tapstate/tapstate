package io.tapstate.adapters.mongostore;

import com.mongodb.MongoCommandException;

/** Reads source diagnostics shared by the host driver and the original connector driver. */
public final class MongoSourceDiagnostics {
    private MongoSourceDiagnostics() {}

    public static boolean changeStreamHistoryLost(Throwable failure) {
        if (failure instanceof MongoCommandException mongo)
            return "ChangeStreamHistoryLost".equals(mongo.getErrorCodeName());
        // The original connector loads its Mongo driver separately from the host.
        if (!failure.getClass().getName().equals(MongoCommandException.class.getName())) return false;
        try {
            return "ChangeStreamHistoryLost".equals(failure.getClass().getMethod("getErrorCodeName").invoke(failure));
        } catch (ReflectiveOperationException unverified) {
            return false;
        }
    }
}
