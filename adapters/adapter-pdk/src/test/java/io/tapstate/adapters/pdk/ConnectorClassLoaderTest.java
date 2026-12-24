package io.tapstate.adapters.pdk;

import io.tapdata.pdk.apis.TapConnector;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.InputStream;
import java.net.URLConnection;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class ConnectorClassLoaderTest {

    /** A connector-shaped class whose {@code tag()} returns the given marker, so two builds differ. */
    private static Path widgetJar(Path dir, String marker) {
        return SyntheticJar.compileToJar(dir, "synthetic.Widget",
                "package synthetic; public class Widget { public String tag() { return \"" + marker + "\"; } }");
    }

    @Test
    void loadsAClassFromTheConnectorJar(@TempDir Path dir) throws Exception {
        Path jar = widgetJar(dir, "A");
        try (ConnectorClassLoader loader = ConnectorClassLoader.open(List.of(jar))) {
            Class<?> widget = loader.load("synthetic.Widget");
            assertThat(widget.getName()).isEqualTo("synthetic.Widget");
            // The class comes from the connector loader, not leaked in from the host.
            assertThat(widget.getClassLoader()).isNotSameAs(getClass().getClassLoader());
        }
    }

    @Test
    void privateClassesLoadWithoutExpectedParentMissesWhileMissingClassesStillFail(@TempDir Path dir) throws Exception {
        Path jar = widgetJar(dir, "local");
        Path events = dir.resolve("class-loading.jfr");
        long threadId = Thread.currentThread().threadId();
        try (var recording = new jdk.jfr.Recording();
             ConnectorClassLoader loader = ConnectorClassLoader.open(List.of(jar))) {
            recording.enable("jdk.JavaExceptionThrow");
            recording.start();
            assertThat(loader.load("synthetic.Widget").getName()).isEqualTo("synthetic.Widget");
            assertThat(loader.load("java.lang.String")).isSameAs(String.class);
            assertThat(loader.load("javax.xml.namespace.QName")).isSameAs(javax.xml.namespace.QName.class);
            assertThatThrownBy(() -> loader.load("synthetic.Missing")).isInstanceOf(ClassNotFoundException.class);
            recording.stop();
            recording.dump(events);
        }
        var misses = jdk.jfr.consumer.RecordingFile.readAllEvents(events).stream()
                .filter(event -> event.getThread().getJavaThreadId() == threadId)
                .filter(event -> ClassNotFoundException.class.getName().equals(event.getClass("thrownClass").getName()))
                .map(event -> event.getString("message")).toList();
        assertThat(misses).as("a genuine missing class exercises exception recording").contains("synthetic.Missing");
        assertThat(misses).as("a private class already present in the artifact needs no rejected parent lookup")
                .doesNotContain("synthetic.Widget");
    }

    @Test
    void twoConnectorsWithTheSameClassNameStayIsolated(@TempDir Path dir) throws Exception {
        Path jarA = widgetJar(dir.resolve("a"), "A");
        Path jarB = widgetJar(dir.resolve("b"), "B");
        try (ConnectorClassLoader a = ConnectorClassLoader.open(List.of(jarA));
             ConnectorClassLoader b = ConnectorClassLoader.open(List.of(jarB))) {
            Class<?> wa = a.load("synthetic.Widget");
            Class<?> wb = b.load("synthetic.Widget");
            // Same name, different Class objects: neither loader pollutes the other.
            assertThat(wa).isNotSameAs(wb);
            String ta = (String) wa.getMethod("tag").invoke(wa.getDeclaredConstructor().newInstance());
            String tb = (String) wb.getMethod("tag").invoke(wb.getDeclaredConstructor().newInstance());
            assertThat(ta).isEqualTo("A");
            assertThat(tb).isEqualTo("B");
        }
    }

    @Test
    void connectorsCannotSeeHostApplicationClasses(@TempDir Path dir) throws Exception {
        Path jar = widgetJar(dir, "A");
        try (ConnectorClassLoader loader = ConnectorClassLoader.open(List.of(jar))) {
            // A tapstate class that IS on the host classpath must stay invisible to the connector.
            assertThatThrownBy(() -> loader.load("io.tapstate.adapters.pdk.ConnectorClassLoader"))
                    .isInstanceOf(ClassNotFoundException.class);
        }
    }

    @Test
    void theSharedPdkContractResolvesToTheHostClass(@TempDir Path dir) throws Exception {
        Path jar = widgetJar(dir, "A");
        try (ConnectorClassLoader loader = ConnectorClassLoader.open(List.of(jar))) {
            // The PDK contract is shared from the host: one TapConnector type, not a per-connector copy.
            Class<?> shared = loader.load("io.tapdata.pdk.apis.TapConnector");
            assertThat(shared).isSameAs(TapConnector.class);
        }
    }

    @Test
    void sharesTheRuntimeCodegenLibraryFromTheHost(@TempDir Path dir) throws Exception {
        // The PDK runtime maps connection config through cglib: it generates a BeanMap subclass and
        // defines it into the connector's own loader (the config bean lives there). That generated class
        // extends net.sf.cglib.beans.BeanMap, so the connector loader must resolve cglib from the host,
        // or a real connector's first config load dies linking the generated class. cglib rides the PDK
        // runtime, present only in the real-connector lane, so this reads through to the host class there
        // and stays out of the runtime-free default build.
        Class<?> hostBeanMap;
        try {
            hostBeanMap = Class.forName("net.sf.cglib.beans.BeanMap");
        } catch (ClassNotFoundException noRuntimeOnDefaultBuild) {
            assumeTrue(false, "cglib is not on the default host classpath; the real-connector lane covers this");
            return;
        }
        Path jar = widgetJar(dir, "A");
        try (ConnectorClassLoader loader = ConnectorClassLoader.open(List.of(jar))) {
            Class<?> shared = loader.load("net.sf.cglib.beans.BeanMap");
            assertThat(shared).isSameAs(hostBeanMap);
        }
    }

    @Test
    void thinConnectorsShareTheHostProviderAndPemParser(@TempDir Path dir) throws Exception {
        try (var loader = ConnectorClassLoader.open(List.of(widgetJar(dir, "thin")))) {
            for (String type : List.of("org.bouncycastle.jce.provider.BouncyCastleProvider",
                    "org.bouncycastle.openssl.PEMParser", "org.bouncycastle.asn1.cms.ContentInfo")) {
                assertThat(loader.load(type)).isSameAs(Class.forName(type));
            }
        }
    }

    @Test
    void aTrimmedJarWithoutDirectoryEntriesKeepsItsOwnLibrary(@TempDir Path dir) throws Exception {
        String type = "org.bouncycastle.util.Strings";
        Path jar = SyntheticJar.compileToJar(dir, type,
                "package org.bouncycastle.util; public class Strings { public static int marker() { return 42; } }");
        try (var loader = ConnectorClassLoader.open(List.of(jar))) {
            assertThat(loader.load(type).getMethod("marker").invoke(null)).isEqualTo(42);
            assertThatThrownBy(() -> loader.load("org.bouncycastle.jce.provider.BouncyCastleProvider"))
                    .isInstanceOf(ClassNotFoundException.class);
        }
    }

    @Test
    void aPrivateProviderCannotMixWithHostPkix() throws Exception {
        String name = "org.bouncycastle.jce.provider.BouncyCastleProvider";
        Class<?> host = Class.forName(name);
        Path jar = Path.of(host.getProtectionDomain().getCodeSource().getLocation().toURI());
        try (var loader = ConnectorClassLoader.open(List.of(jar))) {
            assertThat(loader.load(name)).isNotSameAs(host);
            assertThatThrownBy(() -> loader.load("org.bouncycastle.openssl.PEMParser"))
                    .isInstanceOf(ClassNotFoundException.class);
        }
    }

    @Test
    void sharesTheLog4jApiFromTheHost(@TempDir Path dir) throws Exception {
        // A connector built for the Tapdata engine logs through the log4j API and leaves it out of its jar,
        // because that engine provides it - the Db2 for i journal reader does. Unshared, its first change
        // read dies on NoClassDefFoundError for LogManager.
        Path jar = SyntheticJar.compileToJar(dir, "synthetic.JournalReader",
                "package synthetic; public class JournalReader { public String logger() {"
                        + " return org.apache.logging.log4j.LogManager.getLogger(\"synthetic.journal\").getName(); } }");
        try (ConnectorClassLoader loader = ConnectorClassLoader.open(List.of(jar))) {
            assertThat(loader.load("org.apache.logging.log4j.LogManager"))
                    .isSameAs(org.apache.logging.log4j.LogManager.class);
            Class<?> reader = loader.load("synthetic.JournalReader");
            Object logger = reader.getMethod("logger").invoke(reader.getDeclaredConstructor().newInstance());
            assertThat(logger).isEqualTo("synthetic.journal");
        }
    }

    @Test
    void aBundledLog4jApiAndItsCallersStayInOneLoader(@TempDir Path dir) throws Exception {
        // The nested caller needs package-private API access. Mixing its bundled API with the host
        // facade fails at invocation, even when both classes could be looked up independently.
        Path jar = SyntheticJar.compileToJar(dir, "org.apache.logging.log4j.LogManager", """
                package org.apache.logging.log4j;
                public class LogManager {
                    static String contextName() { return "bundled-context"; }
                    public static class BundledReader {
                        public String read() { return LogManager.contextName(); }
                    }
                }
                """);
        try (ConnectorClassLoader loader = ConnectorClassLoader.open(List.of(jar))) {
            Class<?> reader = loader.load("org.apache.logging.log4j.LogManager$BundledReader");
            assertThat(reader.getMethod("read").invoke(reader.getDeclaredConstructor().newInstance()))
                    .isEqualTo("bundled-context");
            assertThat(loader.load("org.apache.logging.log4j.LogManager").getClassLoader())
                    .isSameAs(reader.getClassLoader()).isNotSameAs(getClass().getClassLoader());
        }
    }

    /**
     * Every caller over one artifact gets the one loader, and so the one copy of each class: a connector that
     * binds a JNI library to the loader it was loaded through finds that loader again on its next open.
     * {@code open} still gives each caller a loader of its own.
     */
    @Test
    void everyCallerOverOneArtifactSharesOneLoader(@TempDir Path dir) throws Exception {
        Path jar = widgetJar(dir, "A");
        ConnectorClassLoader first = ConnectorClassLoader.shared(List.of(jar));
        ConnectorClassLoader second = ConnectorClassLoader.shared(List.of(jar));
        assertThat(second).isSameAs(first);
        assertThat(second.load("synthetic.Widget")).isSameAs(first.load("synthetic.Widget"));
        try (ConnectorClassLoader own = ConnectorClassLoader.open(List.of(jar))) {
            assertThat(own.load("synthetic.Widget")).isNotSameAs(first.load("synthetic.Widget"));
        }
    }

    @Test
    void sharedLoadersOverDifferentArtifactsStayIsolated(@TempDir Path dir) throws Exception {
        Path jarA = widgetJar(dir.resolve("a"), "A");
        Path jarB = widgetJar(dir.resolve("b"), "B");
        Class<?> wa = ConnectorClassLoader.shared(List.of(jarA)).load("synthetic.Widget");
        Class<?> wb = ConnectorClassLoader.shared(List.of(jarB)).load("synthetic.Widget");
        assertThat(wa).isNotSameAs(wb);
        assertThat(wa.getMethod("tag").invoke(wa.getDeclaredConstructor().newInstance())).isEqualTo("A");
        assertThat(wb.getMethod("tag").invoke(wb.getDeclaredConstructor().newInstance())).isEqualTo("B");
    }

    /** One caller finishing with a shared loader must not take it from the others: its close does nothing. */
    @Test
    void closingASharedLoaderLeavesItToTheOtherCallers(@TempDir Path dir) throws Exception {
        Path jar = messagesJar(dir);
        ConnectorClassLoader shared = ConnectorClassLoader.shared(List.of(jar));
        shared.close();
        Class<?> widget = ConnectorClassLoader.shared(List.of(jar)).load("synthetic.Widget");
        assertThat(widget.getClassLoader()).isSameAs(shared.load("synthetic.Widget").getClassLoader());
        try (InputStream messages = widget.getClassLoader().getResourceAsStream(MESSAGES_ENTRY)) {
            assertThat(messages.readAllBytes()).isEqualTo(MESSAGES);
        }
    }

    /** A jar replaced in place is a different artifact, and gets its own classes rather than the old ones. */
    @Test
    void aJarReplacedInPlaceGetsALoaderOfItsOwn(@TempDir Path dir) throws Exception {
        Path jar = dir.resolve("connector.jar");
        Files.copy(widgetJar(dir.resolve("a"), "A"), jar);
        Class<?> before = ConnectorClassLoader.shared(List.of(jar)).load("synthetic.Widget");

        Files.copy(widgetJar(dir.resolve("b"), "a longer marker"), jar, StandardCopyOption.REPLACE_EXISTING);
        Class<?> after = ConnectorClassLoader.shared(List.of(jar)).load("synthetic.Widget");

        assertThat(after).isNotSameAs(before);
        assertThat(after.getMethod("tag").invoke(after.getDeclaredConstructor().newInstance()))
                .isEqualTo("a longer marker");
    }

    @Test
    void retiresOnlyAfterEveryUseFinishesAndReopensTheSameJar(@TempDir Path dir) throws Exception {
        Path jar = messagesJar(dir);
        ConnectorClassLoader original;
        try (var first = ConnectorClassLoader.acquire(List.of(jar));
                var second = ConnectorClassLoader.acquire(List.of(jar))) {
            original = first.loader();
            assertThat(second.loader()).isSameAs(original);
            first.close();
            first.close();
            assertThat(ConnectorClassLoader.retireUnused(jar)).isFalse();
            var entry = second.loader().load("synthetic.Widget");
            try (var read = entry.getClassLoader().getResourceAsStream(MESSAGES_ENTRY)) {
                assertThat(read.readAllBytes()).isEqualTo(MESSAGES);
            }
        }

        assertThat(ConnectorClassLoader.retireUnused(jar)).isTrue();
        try (var replacement = ConnectorClassLoader.acquire(List.of(jar))) {
            assertThat(replacement.loader()).isNotSameAs(original);
            assertThat(replacement.loader().load("synthetic.Widget").getClassLoader())
                    .isNotSameAs(original.load("synthetic.Widget").getClassLoader());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void retirementWaitsForAConnectorThreadThatStillNeedsItsClasses(boolean childContext, @TempDir Path dir) throws Exception {
        Path jar = messagesJar(dir);
        var entered = new CountDownLatch(1);
        var finish = new CountDownLatch(1);
        var failure = new AtomicReference<Throwable>();
        ConnectorClassLoader original;
        Thread worker;
        try (var use = ConnectorClassLoader.acquire(List.of(jar))) {
            original = use.loader();
            ClassLoader isolated = original.load("synthetic.Widget").getClassLoader();
            worker = new Thread(() -> {
                entered.countDown();
                try {
                    if (!finish.await(5, TimeUnit.SECONDS)) throw new AssertionError("worker was not released");
                    try (var stream = isolated.getResourceAsStream(MESSAGES_ENTRY)) {
                        assertThat(stream.readAllBytes()).isEqualTo(MESSAGES);
                    }
                } catch (Throwable caught) {
                    failure.set(caught);
                }
            }, "connector-cleanup-witness");
            worker.setContextClassLoader(childContext ? new ClassLoader(isolated) {} : isolated);
            worker.start();
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
        }
        try {
            assertThat(ConnectorClassLoader.retireUnused(jar)).isFalse();
        } finally {
            finish.countDown();
            worker.join(5000);
        }
        assertThat(worker.isAlive()).isFalse();
        assertThat(failure.get()).isNull();
        assertThat(ConnectorClassLoader.retireUnused(jar)).isTrue();
    }

    @Test
    void retirementWaitsWhenAConnectorWorkerStartsAChildDuringInspection(@TempDir Path dir) throws Exception {
        Path jar = messagesJar(dir);
        var handoff = new CountDownLatch(1);
        var finish = new CountDownLatch(1);
        var child = new AtomicReference<Thread>();
        var failure = new AtomicReference<Throwable>();
        Thread parent;
        try (var use = ConnectorClassLoader.acquire(List.of(jar))) {
            var isolated = use.loader().load("synthetic.Widget").getClassLoader();
            parent = new Thread(() -> {
                try {
                    assertThat(handoff.await(5, TimeUnit.SECONDS)).isTrue();
                    var worker = new Thread(() -> {
                        try {
                            assertThat(finish.await(5, TimeUnit.SECONDS)).isTrue();
                            var inherited = Thread.currentThread().getContextClassLoader();
                            try (var stream = inherited.getResourceAsStream(MESSAGES_ENTRY)) {
                                assertThat(stream).isNotNull();
                                assertThat(stream.readAllBytes()).isEqualTo(MESSAGES);
                            }
                        } catch (Throwable caught) {
                            failure.set(caught);
                        }
                    }, "connector-handoff-child");
                    child.set(worker);
                    worker.start();
                } catch (Throwable caught) {
                    failure.set(caught);
                }
            }, "connector-handoff-parent");
            parent.setContextClassLoader(isolated);
            parent.start();
        }

        try {
            assertThat(ConnectorClassLoader.retireUnused(jar, () -> {
                var snapshot = Thread.getAllStackTraces().keySet();
                assertThat(snapshot).contains(parent);
                handoff.countDown();
                try {
                    assertThat(parent.join(Duration.ofSeconds(5))).isTrue();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(interrupted);
                }
                assertThat(child.get()).isNotNull();
                assertThat(child.get().isAlive()).isTrue();
                assertThat(snapshot).doesNotContain(child.get());
                return snapshot;
            })).isFalse();
        } finally {
            handoff.countDown();
            finish.countDown();
            assertThat(parent.join(Duration.ofSeconds(5))).isTrue();
            if (child.get() != null) assertThat(child.get().join(Duration.ofSeconds(5))).isTrue();
        }
        assertThat(failure.get()).isNull();
        assertThat(ConnectorClassLoader.retireUnused(jar)).isTrue();
    }

    @Test
    void retainsAUseThatCouldNotProveItsStop(@TempDir Path dir) throws Exception {
        Path jar = messagesJar(dir);
        try (var use = ConnectorClassLoader.acquire(List.of(jar))) {
            use.keep();
        }
        assertThat(ConnectorClassLoader.retireUnused(jar)).isFalse();
    }

    @Test
    void closeReleasesTheLoader(@TempDir Path dir) throws Exception {
        Path jar = widgetJar(dir, "A");
        ConnectorClassLoader loader = ConnectorClassLoader.open(List.of(jar));
        loader.close();
        // After close the jar is released; a not-yet-loaded class can no longer be resolved.
        assertThatThrownBy(() -> loader.load("synthetic.Widget"))
                .isInstanceOf(ClassNotFoundException.class);
    }

    /** A resource long enough that reading it spans several reads of the jar. */
    private static final byte[] MESSAGES = "message.key=a message text long enough to span several reads\n"
            .repeat(1024).getBytes(StandardCharsets.ISO_8859_1);

    private static final String MESSAGES_ENTRY = "synthetic/messages.properties";

    /** A jar holding a class, to open a loader through, and {@link #MESSAGES}. */
    private static Path messagesJar(Path dir) {
        return SyntheticJar.jarWithEntries(dir, Map.of(
                "synthetic/Widget.class", SyntheticJar.classBytes(dir, "synthetic.Widget",
                        "package synthetic; public class Widget { }"),
                MESSAGES_ENTRY, MESSAGES), Map.of());
    }

    /**
     * Two connectors over one jar - the two sources of one pipeline, say: closing one while the other is part
     * way through a resource leaves that read whole. Both reading through one file the first had recorded as
     * its own, the close ended the other read with "Stream closed", and a driver that loads its messages in a
     * static initializer failed it for good.
     */
    @Test
    void closingOneConnectorLeavesAResourceAnotherIsReadingWhole(@TempDir Path dir) throws Exception {
        Path jar = messagesJar(dir);
        ConnectorClassLoader first = ConnectorClassLoader.open(List.of(jar));
        try (ConnectorClassLoader second = ConnectorClassLoader.open(List.of(jar))) {
            ClassLoader firstLoader = first.load("synthetic.Widget").getClassLoader();
            ClassLoader secondLoader = second.load("synthetic.Widget").getClassLoader();
            try (InputStream earlier = firstLoader.getResourceAsStream(MESSAGES_ENTRY)) {
                assertThat(earlier.readAllBytes()).hasSize(MESSAGES.length);
            }
            try (InputStream reading = secondLoader.getResourceAsStream(MESSAGES_ENTRY)) {
                first.close();
                assertThat(reading.readAllBytes()).isEqualTo(MESSAGES);
            }
        }
    }

    /**
     * The same meeting, with the second read made the way a resource bundle makes it: through the resource's
     * URL, over the jar file the whole process shares - the MySQL driver's messages load this way. Closing a
     * connector that had read a resource of the jar itself closed that shared file under the read.
     */
    @Test
    void closingOneConnectorLeavesAReadThroughTheSharedJarFileWhole(@TempDir Path dir) throws Exception {
        Path jar = messagesJar(dir);
        ConnectorClassLoader first = ConnectorClassLoader.open(List.of(jar));
        try (ConnectorClassLoader second = ConnectorClassLoader.open(List.of(jar))) {
            ClassLoader firstLoader = first.load("synthetic.Widget").getClassLoader();
            ClassLoader secondLoader = second.load("synthetic.Widget").getClassLoader();
            try (InputStream earlier = firstLoader.getResourceAsStream(MESSAGES_ENTRY)) {
                assertThat(earlier.readAllBytes()).hasSize(MESSAGES.length);
            }
            URLConnection shared = secondLoader.getResource(MESSAGES_ENTRY).openConnection();
            assertThat(shared.getUseCaches()).as("the read goes through the shared file").isTrue();
            try (InputStream reading = shared.getInputStream()) {
                first.close();
                assertThat(reading.readAllBytes()).isEqualTo(MESSAGES);
            }
        }
    }

    /**
     * A resource that cannot be read answers as absent, the way {@link java.net.URLClassLoader} answers: one
     * the jar does not hold, and one it holds but that can no longer be opened - here a jar whose file went
     * away after the loader opened it, so the entry is still found and the jar cannot be opened again to read
     * it. A caller asking for a resource is not the one to be told about a jar that stopped being readable.
     */
    @Test
    void aResourceThatCannotBeReadIsAbsent(@TempDir Path dir) throws Exception {
        Path jar = messagesJar(dir);
        try (ConnectorClassLoader connector = ConnectorClassLoader.open(List.of(jar))) {
            ClassLoader loader = connector.load("synthetic.Widget").getClassLoader();
            assertThat(loader.getResourceAsStream("synthetic/absent.properties")).isNull();

            Files.delete(jar);
            assertThat(loader.getResource(MESSAGES_ENTRY))
                    .as("the entry, found through the jar the loader already has open")
                    .isNotNull();
            assertThat(loader.getResourceAsStream(MESSAGES_ENTRY)).isNull();
        }
    }

    @Test
    void loadConnectorClassRejectsANonConnectorClass(@TempDir Path dir) throws Exception {
        Path jar = widgetJar(dir, "A");
        try (ConnectorClassLoader loader = ConnectorClassLoader.open(List.of(jar))) {
            // synthetic.Widget does not implement TapConnector: loading it as a connector is refused.
            assertThatThrownBy(() -> loader.loadConnectorClass("synthetic.Widget"))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("synthetic.Widget");
        }
    }
}
