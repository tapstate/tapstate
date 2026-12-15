package io.tapstate.control.core;

import java.util.Optional;

/** Reads the active Cloud environment's optional public browser analytics configuration. */
public interface CloudAnalyticsConfigProvider {
    CloudAnalyticsConfigProvider NONE = Optional::empty;

    Optional<String> amplitudeApiKey();
}
