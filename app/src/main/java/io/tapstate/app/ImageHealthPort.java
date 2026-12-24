package io.tapstate.app;

import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.web.server.context.WebServerInitializedEvent;
import org.springframework.context.ApplicationListener;

/** Publish only the OP service's primary HTTP listener, including when the OS selects its port. */
record ImageHealthPort(Path directory, Path processStat) implements ApplicationListener<WebServerInitializedEvent> {
    private static final Logger log = LoggerFactory.getLogger(ImageHealthPort.class);

    @Override
    public void onApplicationEvent(WebServerInitializedEvent event) {
        var context = event.getApplicationContext();
        if (context.getParent() != null || context.getServerNamespace() != null) return;

        try {
            // Linux stat field 22 distinguishes successive owners of the same container PID.
            // The parenthesized command in field 2 may itself contain spaces and parentheses.
            String stat = Files.readString(processStat);
            int close = stat.lastIndexOf(')');
            if (close < 0 || close + 2 > stat.length()) {
                log.warn("Could not parse {} for image health publication", processStat);
                return;
            }
            String[] fields = stat.substring(close + 2).split(" ");
            if (fields.length <= 19) {
                log.warn("Could not parse {} for image health publication", processStat);
                return;
            }
            String start = fields[19];
            Path staged = directory.resolve("health.new");
            Path target = directory.resolve("health");
            Files.writeString(staged, ProcessHandle.current().pid() + " " + start + " " + event.getWebServer().getPort() + "\n");
            replaceRecord(staged, target);
        } catch (IOException unavailable) {
            log.warn("Image health port record was not published in " + directory, unavailable);
            // Leave the probe failing without a current record. HTTP service can still proceed.
        }
    }

    private static void replaceRecord(Path staged, Path target) throws IOException {
        try {
            Files.move(staged, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException unsupported) {
            Files.move(staged, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }
}
