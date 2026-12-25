package io.tapstate.control.restapi;

import io.tapstate.control.core.PipelineDraftService;
import io.tapstate.core.common.TapstateException;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.InitializingBean;
import tools.jackson.databind.ObjectMapper;

import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static io.tapstate.control.core.ConversationState.*;
import static io.tapstate.spi.store.AiConversationStore.*;

/** A lost lease can produce only an empty interruption. It never resumes a provider or a business action. */
final class ConversationMaintenance implements InitializingBean, DisposableBean {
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

    private void sweep() {
        try {
            var service = drafts.getIfAvailable();
            if (service == null) return;
            service.conversations().ifPresent(store -> {
                long now = System.currentTimeMillis();
                for (int i = 0; i < 16 && !timer.isShutdown(); i++) {
                    if (!store.maintain(now, expired -> interrupt(json, expired, now))) break;
                }
            });
        } catch (RuntimeException failure) {
            System.getLogger(getClass().getName()).log(System.Logger.Level.WARNING,
                    "Builder history maintenance deferred: {0}",
                    failure instanceof TapstateException ex ? ex.code().code() : failure.getClass().getSimpleName());
        }
    }

    static Interruption interrupt(ObjectMapper json, Expired expired, long now) {
        Header h = expired.header();
        Head head = json.readValue(h.data(), Head.class);
        Attempt old = expired.attempt();
        Run run = json.readValue(old.data(), Run.class);
        var active = head.generation();
        if (!active.active() || !old.turn().equals(active.turnId()) || !old.id().equals(active.attemptId())
                || !run.state().equals(active.state()) || old.leaseUntil() <= 0 || old.leaseUntil() > now) throw changed();
        long end = run.through() + 1;
        var next = head.progress(head.lastSeq(), head.path(), new Generation(old.turn(), old.id(), "interrupted"),
                run.dependencies(), head.bytes() + run.bytes());
        var result = new Run(run.basis(), "interrupted", end, run.dependencies(), null, null, run.bytes());
        return new Interruption(new Header(h.id(), h.createKey(), h.version() + 1, now, json.writeValueAsString(next)),
                new Attempt(old.turn(), old.id(), 0, json.writeValueAsString(result)),
                new Part(old.turn(), old.id(), end, json.writeValueAsString(Map.of("type", "finish", "state", "interrupted"))),
                ConversationTurns.ALLOWANCE - run.bytes());
    }

    @Override public void destroy() { timer.shutdownNow(); }
}
