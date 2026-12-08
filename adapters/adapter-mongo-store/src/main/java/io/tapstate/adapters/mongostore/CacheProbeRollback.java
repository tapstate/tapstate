package io.tapstate.adapters.mongostore;

import com.mongodb.MongoCommandException;
import com.mongodb.event.CommandFailedEvent;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import com.mongodb.event.CommandSucceededEvent;
import io.tapstate.spi.store.StorageConnectionProbe.UnconfirmedRollback;
import java.nio.ByteBuffer;
import java.util.UUID;

/** Tracks the only transaction issued on the dedicated, short-lived candidate client. */
final class CacheProbeRollback implements CommandListener {
    private static final int NO_SUCH_TRANSACTION = 251;
    private UUID probeId;
    private String sessionId;
    private Long transactionNumber;
    private int attempts;
    private boolean confirmed;

    void begin(UUID id) {
        probeId = id;
    }

    @Override
    public void commandStarted(CommandStartedEvent event) {
        if (probeId == null) return;
        var command = event.getCommand();
        if (!command.containsKey("autocommit") || command.getBoolean("autocommit").getValue()) return;
        if (transactionNumber == null) {
            transactionNumber = command.getNumber("txnNumber").longValue();
            var bytes = ByteBuffer.wrap(command.getDocument("lsid").getBinary("id").getData());
            sessionId = new UUID(bytes.getLong(), bytes.getLong()).toString();
        }
        if (event.getCommandName().equals("abortTransaction")) attempts++;
    }

    @Override
    public void commandSucceeded(CommandSucceededEvent event) {
        if (event.getCommandName().equals("abortTransaction") && !event.getResponse().containsKey("writeConcernError")) {
            confirmed = true;
        }
    }

    @Override
    public void commandFailed(CommandFailedEvent event) {
        if (event.getCommandName().equals("abortTransaction")
                && event.getThrowable() instanceof MongoCommandException failure
                && failure.getErrorCode() == NO_SUCH_TRANSACTION) {
            confirmed = true;
        }
    }

    UnconfirmedRollback unconfirmed(String database) {
        return transactionNumber == null || confirmed ? null
                : new UnconfirmedRollback(database, probeId.toString(), attempts, sessionId, transactionNumber);
    }
}
