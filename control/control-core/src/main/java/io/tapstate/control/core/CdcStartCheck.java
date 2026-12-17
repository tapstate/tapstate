package io.tapstate.control.core;

import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.ReadMode;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.WriteMode;
import java.util.List;

/** CDC old-value findings for the actual readers of the captured start plan. */
public final class CdcStartCheck implements StartCheck {
    public static final String ID = "cdc-before-start";

    @Override public String id() { return ID; }

    @Override public boolean mayApply(PipelineResource definition) {
        if (definition.settings() != null && definition.settings().readMode() == ReadMode.SNAPSHOT_ONLY) return false;
        return definition.view() != null || definition.transforms() != null && !definition.transforms().isEmpty()
                || definition.serve() instanceof ServeBlock.Use
                || definition.serve() instanceof ServeBlock.Inline serve && serve.sync() != null
                        && serve.sync().stream().anyMatch(sink -> sink.writeMode() == null || sink.writeMode() == WriteMode.UPSERT);
    }

    @Override public List<StartFinding> evaluate(StartCheckContext context) {
        return context.plan().cdcAssessment().apply(context);
    }
}
