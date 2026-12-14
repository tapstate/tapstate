package io.tapstate.control.restapi;

import io.tapstate.control.core.SourceDraft;
import com.fasterxml.jackson.annotation.JsonInclude;
import io.tapstate.messages.MessageCatalog;
import io.tapstate.messages.MessageCatalog.ArtifactHint;
import io.tapstate.control.core.SourceDraftService;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

/** Projects the non-persistent Source draft view onto the authenticated HTTP face. */
@RestController
class SourceDraftController {

    private final SourceDraftService drafts;
    private final MessageCatalog catalog;

    SourceDraftController(SourceDraftService drafts, MessageCatalog catalog) {
        this.drafts = drafts;
        this.catalog = catalog;
    }

    @Verb("source.draft")
    @PostMapping("/sources:draft")
    Response draft(@RequestBody SourceDraft request) {
        String yaml = drafts.draft(request).yaml();
        String hint = request.mode() == null
                ? catalog.artifactHint(ArtifactHint.SOURCE_READ_MODE, ApiExceptionHandler.requestLocale()) : null;
        return new Response(yaml, hint);
    }

    record Response(String yaml, @JsonInclude(JsonInclude.Include.NON_EMPTY) String pipelineInputHint) {
        @Override
        public String toString() {
            return "Response[yaml=<redacted>]";
        }
    }
}
