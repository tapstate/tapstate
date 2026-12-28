package io.tapstate.e2e;

import io.tapdata.pdk.apis.annotations.TapConnectorClass;
import io.tapstate.core.logging.PipelineAttribution;
import io.tapstate.e2e.connector.CsvConnector;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;
import org.slf4j.MDC;

/** Only the cold takeover fixture needs the host's shared logging facade. */
@TapConnectorClass("e2e-file-spec.json")
public final class ColdRecoveryCsvConnector extends CsvConnector {
    // A process can host both a Pipeline reader and an independent Source log. Preserve both
    // observations, and never let an unattributed callback disappear from the test.
    @Override
    protected String witnessPrefix(Path directory) {
        var pipeline = directory.resolve("witness-pipeline");
        if (!Files.exists(pipeline)) return "";
        try {
            var reader = Objects.requireNonNull(MDC.get(PipelineAttribution.MDC_KEY), "missing reader attribution");
            return Files.readString(pipeline).equals(reader) ? "" : "other-";
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }
}
