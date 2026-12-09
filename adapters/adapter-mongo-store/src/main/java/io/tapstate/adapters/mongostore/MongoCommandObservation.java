package io.tapstate.adapters.mongostore;

import com.mongodb.event.*;
import java.util.function.Consumer;

/** Optional same-thread diagnostics. No command body or credentials are retained. */
final class MongoCommandObservation {
    static final ThreadLocal<Consumer<String>> CURRENT=new ThreadLocal<>();
    static final ThreadLocal<java.util.function.BiConsumer<String,String>> COLLECTIONS=new ThreadLocal<>();
    static final ThreadLocal<java.util.function.BiConsumer<String,Integer>> CURSOR_BATCHES = new ThreadLocal<>();
    static final ThreadLocal<java.util.function.LongConsumer> BYTES=new ThreadLocal<>();
    private static void size(org.bson.BsonDocument value){var observer=BYTES.get();if(observer!=null)observer.accept(new org.bson.RawBsonDocument(value,new org.bson.codecs.BsonDocumentCodec()).getByteBuffer().remaining());}
    static final CommandListener LISTENER=new CommandListener(){
        @Override public void commandStarted(CommandStartedEvent event) {
            MongoHttpDiagnosticsScope.started(event);
            var observer = CURRENT.get();
            if (observer != null) {
                observer.accept(event.getCommandName());
            }
            size(event.getCommand());
            var collections = COLLECTIONS.get();
            if (collections != null) {
                String command = event.getCommandName();
                var target = event.getCommand().get("getMore".equals(command) ? "collection" : command);
                collections.accept(command, target != null && target.isString() ? target.asString().getValue() : "");
            }
        }
        @Override public void commandSucceeded(CommandSucceededEvent event){
            MongoHttpDiagnosticsScope.finished(event.getRequestId(),event.getElapsedTime(java.util.concurrent.TimeUnit.NANOSECONDS),false);
            size(event.getResponse());
            var batches = CURSOR_BATCHES.get();
            if (batches != null && event.getResponse().get("cursor") instanceof org.bson.BsonDocument cursor) {
                var batch = cursor.get("getMore".equals(event.getCommandName()) ? "nextBatch" : "firstBatch");
                if (batch != null && batch.isArray()) batches.accept(cursor.getString("ns").getValue(), batch.asArray().size());
            }
        }
        @Override public void commandFailed(CommandFailedEvent event){MongoHttpDiagnosticsScope.finished(event.getRequestId(),event.getElapsedTime(java.util.concurrent.TimeUnit.NANOSECONDS),true);}
    };
    private MongoCommandObservation() { }
}
