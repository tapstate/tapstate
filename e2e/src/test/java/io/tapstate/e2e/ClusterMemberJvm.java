package io.tapstate.e2e;

import com.sun.management.HotSpotDiagnosticMXBean;
import io.tapstate.testsupport.JvmTestEnvironment;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** Supplies compatible JVM settings for process members of a test cluster. */
record ClusterMemberJvm(long requestedHeapBytes, long maximumHeapBytes, int processors, List<String> heapOptions) {
    private static final long DEFAULT_HEAP = 768L * 1024 * 1024;
    static final ClusterMemberJvm DEFAULT = new ClusterMemberJvm(DEFAULT_HEAP, DEFAULT_HEAP, 2, List.of("-XX:+UseG1GC"));
    private static final List<String> COLLECTORS = List.of("UseSerialGC", "UseParallelGC", "UseG1GC",
            "UseZGC", "UseShenandoahGC", "UseEpsilonGC");
    private static final Pattern HEAP_OPTION = Pattern.compile(
            "-Xmn.+|-XX:(NewSize|MaxNewSize|NewRatio|SurvivorRatio|InitialSurvivorRatio|MinSurvivorRatio"
                    + "|ObjectAlignmentInBytes|G1HeapRegionSize|ShenandoahRegionSize)=.+"
                    + "|-XX:[+-](UseAdaptiveSizePolicy|ZGenerational|UnlockExperimentalVMOptions)");
    static final String COOPERATIVE_THREADS = "--tapstate.hz.jet.cooperative-thread-count=2";
    private static final Pattern STARTUP_FAILURE = Pattern.compile("Retained storage startup failed \\[([A-Z0-9]+)\\]");

    static ClusterMemberJvm current() {
        Runtime runtime = Runtime.getRuntime();
        var vm = ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class);
        var options = new ArrayList<>(ManagementFactory.getRuntimeMXBean().getInputArguments().stream()
                .filter(option -> HEAP_OPTION.matcher(option).matches()).toList());
        String collector = COLLECTORS.stream().filter(flag -> enabled(vm, flag)).findFirst()
                .orElseThrow(() -> new IllegalStateException("Cannot identify the test JVM's active garbage collector"));
        options.add("-XX:+" + collector);
        // Parallel GC's effective heap can depend on the initial heap and generation layout.
        options.add("-Xms" + vm.getVMOption("InitialHeapSize").getValue());
        // Serial GC excludes part of the reserved heap from Runtime.maxMemory().
        long requestedHeap = Long.parseLong(vm.getVMOption("MaxHeapSize").getValue());
        return new ClusterMemberJvm(requestedHeap, runtime.maxMemory(), runtime.availableProcessors(), List.copyOf(options));
    }

    private static boolean enabled(HotSpotDiagnosticMXBean vm, String flag) {
        try {
            return Boolean.parseBoolean(vm.getVMOption(flag).getValue());
        } catch (IllegalArgumentException unsupportedCollector) {
            return false;
        }
    }

    List<String> arguments() {
        var arguments = new ArrayList<>(heapOptions);
        arguments.add("-Xmx" + requestedHeapBytes);
        arguments.add("-XX:ActiveProcessorCount=" + processors);
        return List.copyOf(arguments);
    }

    static void isolateLaunchOptions(ProcessBuilder builder, List<String> options) {
        if (COLLECTORS.stream().map(flag -> "-XX:+" + flag).anyMatch(options::contains)) {
            JvmTestEnvironment.configure(builder, Map.of());
        }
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
