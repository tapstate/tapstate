package io.tapstate.cli;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class AReplStreamCanBeCancelledDuringUpgradeIT {
    @Test
    void cancellingAStalledLogFollowReturnsControlWithoutAnotherAttach(@TempDir Path workspace) throws Exception {
        var requested = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var attaches = new AtomicInteger();
        var peer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        peer.createContext("/api/pipelines/pl1/logs/follow", exchange -> {
            try (exchange) {
                if ("websocket".equalsIgnoreCase(exchange.getRequestHeaders().getFirst("Upgrade"))) {
                    attaches.incrementAndGet();
                    requested.countDown();
                    release.await(5, TimeUnit.SECONDS);
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        });
        peer.start();

        try (var caller = Executors.newVirtualThreadPerTaskExecutor();
                var client = new HttpControlPlaneClient()) {
            var commandLine = Cli.newCommandLine();
            var error = new StringWriter();
            commandLine.setOut(new PrintWriter(new StringWriter()));
            commandLine.setErr(new PrintWriter(error));
            var repl = new Repl(commandLine, workspace, client);
            URI member = URI.create("http://127.0.0.1:" + peer.getAddress().getPort());
            repl.session().connect(List.of(member), member);
            repl.session().authenticate("loopback-token", "operator", null, List.of(member),
                    "urn:tapstate:cluster:loopback");

            var dispatch = caller.submit(() -> repl.dispatch("logs pl1 --follow"));
            try {
                assertThat(requested.await(5, TimeUnit.SECONDS)).as("peer received the upgrade").isTrue();
                repl.cancelStream();
                assertThat(dispatch.get(1, TimeUnit.SECONDS)).isTrue();
                assertThat(repl.lastExitCode()).isEqualTo(Cli.EXIT_OK);
                assertThat(attaches).hasValue(1);
                assertThat(error.toString()).isEmpty();
                assertThat(repl.dispatch("help")).isTrue();
            } finally {
                release.countDown();
            }
        } finally {
            peer.stop(0);
        }
    }
}
