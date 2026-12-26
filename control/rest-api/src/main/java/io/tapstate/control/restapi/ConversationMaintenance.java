package io.tapstate.control.restapi;

import io.tapstate.control.core.PipelineDraftService;
import io.tapstate.core.common.IoErrorDefinitions;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.canonical.CanonicalHash;

import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.InitializingBean;
import tools.jackson.databind.ObjectMapper;

import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;


/** A lost lease can produce only an empty interruption. It never resumes a provider or a business action. */
final class ConversationMaintenance implements InitializingBean, DisposableBean {
    private static final Set<String> DIAGNOSTIC_FIELDS = Set.of("_id", "data", "secret", "scope", "conversation", "turn", "attempt", "leaseUntil",
                "version", "activity", "deleted", "cleaned", "seq", "retired", "formatVersion", "workspace", "account", "epoch", "createKey", "ownerProof", "active", "bytes");
    private final ObjectProvider<PipelineDraftService> drafts;
    private final ObjectMapper json;
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(
            Thread.ofVirtual().name("builder-history-maintenance").factory());

    ConversationMaintenance(ObjectProvider<PipelineDraftService> drafts, ObjectMapper json) {
        this.drafts = drafts;
        this.json = json;
    }

    @Override public void afterPropertiesSet() {
        timer.scheduleWithFixedDelay(this::sweep, 10, 10, TimeUnit.SECONDS);
    }

    void sweep() {
        try {
            var service = drafts.getIfAvailable();
            if (service == null) return;
            io.tapstate.control.core.ConversationRecovery.sweep(service, new ConversationJson(json), timer::isShutdown);
        } catch (RuntimeException failure) {
            System.getLogger(getClass().getName()).log(System.Logger.Level.WARNING,
                    "Builder history maintenance deferred: {0}",
                    diagnostic(failure));
        }
    }

    private static String diagnostic(RuntimeException failure) {
        if (!(failure instanceof TapstateException error)) return failure.getClass().getSimpleName();
        String code = error.code().code();
        if (!code.equals(IoErrorDefinitions.DOCUMENT_UNREADABLE.code())) return code;
        Object field = error.args().get("field");
        String safeField = field instanceof String name && DIAGNOSTIC_FIELDS.contains(name) ? name : "unknown";
        Object id = error.args().get("id");
        // Identifiers may be caller supplied. Retain correlation without logging their values.
        String recordHash = id instanceof String name && !name.isBlank() && name.length() <= 128
                ? CanonicalHash.ofText(name) : "unknown";
        return code + " field=" + safeField + " record=" + recordHash;
    }

    @Override public void destroy() { timer.shutdownNow(); }
}
