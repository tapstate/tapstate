package io.tapstate.spi.sink.internal;

import io.tapstate.core.event.Envelope;
import io.tapstate.spi.sink.WriteResult;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletionStage;

/** Internal engine-to-native-writer capability for one ordinary Nest root deletion. */
public interface NestDeleteWriter {
    interface Receipt {
        Optional<byte[]> load(String node);
        void save(String node, byte[] bytes);
    }

    CompletionStage<WriteResult> deleteNestRoot(Envelope row, boolean replay, List<String> ownerFields, Receipt receipt);
}
