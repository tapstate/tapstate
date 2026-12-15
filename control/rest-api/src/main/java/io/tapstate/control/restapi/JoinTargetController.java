package io.tapstate.control.restapi;

import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.JoinTargetApplications;
import io.tapstate.core.common.TapstateException;
import java.util.Map;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.CacheControl;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
final class JoinTargetController {
    private final ObjectProvider<JoinTargetApplications> applications;

    JoinTargetController(ObjectProvider<JoinTargetApplications> applications) {
        this.applications = applications;
    }

    @Verb("pipeline.request-join-target")
    @PostMapping("/pipelines/{id}:request-join-target")
    ResponseEntity<Map<String, String>> request(@PathVariable("id") String id,
            @RequestBody JoinTargetApplications.Request body) {
        String statement = service().request(AuthenticatedCaller.subject(), id, body);
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(Map.of("statement", statement));
    }

    @Verb("pipeline.submit-join-receipt")
    @PostMapping("/pipelines/{id}:submit-join-receipt")
    ResponseEntity<Void> submit(@PathVariable("id") String id, @RequestBody JoinTargetApplications.Submission body) {
        service().submit(AuthenticatedCaller.subject(), id, body);
        return ResponseEntity.noContent().build();
    }

    private JoinTargetApplications service() {
        var service = applications.getIfAvailable();
        if (service == null) throw new TapstateException(ControlError.STORAGE_UNAVAILABLE, Map.of(), null);
        return service;
    }
}
