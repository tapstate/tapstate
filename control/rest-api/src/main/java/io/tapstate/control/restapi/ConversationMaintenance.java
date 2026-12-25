package io.tapstate.control.restapi;

import io.tapstate.control.core.PipelineDraftService;
import io.tapstate.core.common.TapstateException;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.InitializingBean;
import tools.jackson.databind.ObjectMapper;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;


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
            io.tapstate.control.core.ConversationRecovery.sweep(service, new ConversationJson(json), timer::isShutdown);
        } catch (RuntimeException failure) {
            System.getLogger(getClass().getName()).log(System.Logger.Level.WARNING,
                    "Builder history maintenance deferred: {0}",
                    failure instanceof TapstateException ex ? ex.code().code() : failure.getClass().getSimpleName());
        }
    }

    @Override public void destroy() { timer.shutdownNow(); }
}
