package io.tapstate.app;

import io.tapstate.core.model.SourceResource;
import io.tapstate.spi.store.StorageBinding;
import java.util.Map;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;

/** The initial Cloud recovery target must use the connector recorded for the stored default source. */
class StorageRootRecoveryMasterTest {
    @Test void aPlainMongodbDefaultSourceRecoversAsTheMongodbConnectorKind() {
        var source = new SourceResource("atlas-store", null, "mongodb",
                Map.of("uri", "mongodb://target/master", "tlsCaPem", "saved-master-ca"), null, null, null, null);

        assertThat(StorageRoot.master(source)).satisfies(connection -> {
            assertThat(connection.kind()).isEqualTo(StorageBinding.Connection.Kind.MONGODB);
            assertThat(connection.database()).isEqualTo("master");
            assertThat(connection.caPem()).isEqualTo("saved-master-ca");
        });
    }

    @Test void anAtlasDefaultSourceRecoversAsTheAtlasConnectorKind() {
        var source = new SourceResource("atlas-store", null, "mongodb-atlas",
                Map.of("uri", "mongodb+srv://cluster.example/master"), null, null, null, null);

        assertThat(StorageRoot.master(source).kind()).isEqualTo(StorageBinding.Connection.Kind.ATLAS);
    }
}
