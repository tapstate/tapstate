package io.tapstate.e2e;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.regex.Pattern;

/** Supplies compatible JVM settings for process members of a test cluster. */
record ClusterMemberJvm(long maximumHeapBytes, int processors) {
    static final ClusterMemberJvm DEFAULT = new ClusterMemberJvm(768L * 1024 * 1024, 2);
    static final String COOPERATIVE_THREADS = "--tapstate.hz.jet.cooperative-thread-count=2";
    private static final Pattern STARTUP_FAILURE = Pattern.compile("Retained storage startup failed \\[([A-Z0-9]+)\\]");

    static ClusterMemberJvm current() {
        Runtime runtime = Runtime.getRuntime();
        return new ClusterMemberJvm(runtime.maxMemory(), runtime.availableProcessors());
    }

    List<String> arguments() {
        return List.of("-Xmx" + maximumHeapBytes, "-XX:ActiveProcessorCount=" + processors);
    }

    String startupDiagnostic(String node, Path output) {
        String code = "unavailable";
        if (Files.isRegularFile(output)) {
            try (var lines = Files.lines(output)) {
                code = lines.map(STARTUP_FAILURE::matcher).filter(java.util.regex.Matcher::find)
                        .map(match -> match.group(1)).findFirst().orElse(code);
            } catch (IOException | UncheckedIOException unreadable) {
                code = "unreadable";
            }
        }
        return "Cluster member " + node + " expected maximum heap " + maximumHeapBytes
                + " bytes and " + processors + " processors; startup code " + code;
    }
}
