package io.tapstate.app;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import org.springframework.boot.web.server.context.WebServerInitializedEvent;
import org.springframework.context.ApplicationListener;

/** Publish only the OP service's primary HTTP listener, including when the OS selects its port. */
record ImageHealthPort(Path directory, Path processStat) implements ApplicationListener<WebServerInitializedEvent> {
    @Override
    public void onApplicationEvent(WebServerInitializedEvent event) {
        var context = event.getApplicationContext();
        if (context.getParent() != null || context.getServerNamespace() != null) return;

        try {
            // Linux stat field 22 distinguishes successive owners of the same container PID.
            // The parenthesized command in field 2 may itself contain spaces and parentheses.
            String stat = Files.readString(processStat);
            String start = stat.substring(stat.lastIndexOf(')') + 2).split(" ")[19];
            Path staged = directory.resolve("health.new");
            Files.writeString(staged, ProcessHandle.current().pid() + " " + start + " " + event.getWebServer().getPort() + "\n");
            Files.move(staged, directory.resolve("health"), StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException unavailable) {
            // Leave the probe failing without a current record. HTTP service can still proceed.
        }
    }
}
