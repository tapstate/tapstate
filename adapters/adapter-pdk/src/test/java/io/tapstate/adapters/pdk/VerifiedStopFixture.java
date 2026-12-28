package io.tapstate.adapters.pdk;

import io.tapstate.adapters.pdk.fixture.StopFailureSource;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/** Bind a known repeatable release action to one fixture configuration, never to the class alone. */
public final class VerifiedStopFixture {
    private VerifiedStopFixture() {}

    public static ConnectorRef reference(Supplier<Runnable> acquire) throws Exception {
        return reference(acquire, ConnectorClassLoader::acquire);
    }

    static ConnectorRef reference(Supplier<Runnable> acquire, ConnectorRef.LoaderAccess loader) throws Exception {
        return bind(StopFailureSource.class, "acquire", acquire, loader);
    }

    public static ConnectorRef withStopAction(Class<?> type, Runnable action) throws Exception {
        return bind(type, "stopping", action, ConnectorClassLoader::acquire);
    }

    static ConnectorRef retryingPreflight(Path jar) throws Exception {
        var location = jar.toUri().toURL();
        return new ConnectorRef(List.of(jar), "synthetic.RetryingStopSource", "2.0.8", null, null, null, false,
                new ConnectorRef.LoaderAccess() {
                    @Override public ConnectorClassLoader.SharedUse acquire(List<Path> paths) {
                        return ConnectorClassLoader.acquire(paths);
                    }

                    @Override public boolean verifiedStopRetry(Class<?> entry, Map<String, Object> settings) {
                        return "synthetic.RetryingStopSource".equals(entry.getName())
                                && location.toExternalForm().equals(entry.getProtectionDomain().getCodeSource().getLocation().toExternalForm());
                    }
                });
    }

    private static ConnectorRef bind(Class<?> type, String key, Object action, ConnectorRef.LoaderAccess loader)
            throws Exception {
        var classes = Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI());
        return new ConnectorRef(List.of(classes), type.getName(), "2.0.8", null, null, null, false,
                new ConnectorRef.LoaderAccess() {
                    @Override public ConnectorClassLoader.SharedUse acquire(List<Path> paths) {
                        return loader.acquire(paths);
                    }

                    @Override public boolean verifiedStopRetry(Class<?> entry, Map<String, Object> settings) {
                        return type.getName().equals(entry.getName()) && settings.get(key) == action;
                    }
                });
    }
}
