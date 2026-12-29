package io.tapstate.control.restapi;

import io.tapstate.control.core.ArtifactQueryService;
import io.tapstate.control.core.PipelineCatalogService;
import io.tapstate.control.core.PipelineObservationQueryService;
import io.tapstate.messages.MessageCatalog;
import io.tapstate.spi.store.ObservationStore;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.mockito.Mockito.mock;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

public final class JoinStatusProbe {
    private JoinStatusProbe() { }

    public static String read(ObservationStore observations, String pipeline) throws Exception {
        var query = new PipelineObservationQueryService(mock(ArtifactQueryService.class), observations);
        var controller = new PipelineObservationController(query, mock(PipelineCatalogService.class), MessageCatalog.bundled());
        return MockMvcBuilders.standaloneSetup(controller).build().perform(get("/api/pipelines/{id}/status", pipeline).contextPath("/api"))
                .andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
    }
}
