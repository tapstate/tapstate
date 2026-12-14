package io.tapstate.app;

import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.core.env.Environment;
import org.springframework.core.type.AnnotatedTypeMetadata;

/** Matches only when no managed Cloud runtime settings are present in the environment. */
final class OnPremDeploymentCondition implements Condition {

    @Override
    public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
        Environment environment = context.getEnvironment();
        CloudProperties cloud = Binder.get(environment)
                .bind("tapstate.cloud", CloudProperties.class)
                .orElseGet(CloudProperties::new);
        String sdkClusterId = environment.getProperty("CLUSTER_ID");
        boolean anyCloudSetting = cloud.getBaseUrl() != null
                || cloud.getToken() != null
                || cloud.getAtlasUri() != null
                || cloud.getClusterId() != null
                || sdkClusterId != null;
        return !anyCloudSetting;
    }
}
