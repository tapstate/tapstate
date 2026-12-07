package io.tapstate.e2e;

import io.tapstate.testsupport.DockerGate;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.startupcheck.OneShotStartupCheckStrategy;

import static org.assertj.core.api.Assertions.assertThat;

/** Uses the server packaged in the released image to leave an actual stopped installation for takeover. */
class ColdClusterUpgradeIT {
    private static final String RELEASE = "ghcr.io/tapstate/tapstate:0.9.0";
    private static final String RELEASE_REVISION = "87c545cf0211e1d60764cde7d3fde2da9728cd66";

    @Test void thePublishedInstallationHasTheSameTakeoverAsAWholeClusterRestart(@TempDir Path directory) throws Exception {
        UpgradeLaneGate.require();
        DockerGate.require();
        Path jar = directory.resolve("tapstate-0.9.0.jar");
        try (var image = new GenericContainer<>(RELEASE)
                .withCreateContainerCmdModifier(command -> command.withEntrypoint("java", "-version").withCmd())
                .withStartupCheckStrategy(new OneShotStartupCheckStrategy())) {
            image.start();
            var origin = image.getDockerClient().inspectImageCmd(image.getContainerInfo().getImageId()).exec();
            assertThat(origin.getConfig().getLabels()).containsEntry("org.opencontainers.image.revision", RELEASE_REVISION);
            assertThat(origin.getRepoDigests()).anyMatch(digest -> digest.startsWith("ghcr.io/tapstate/tapstate@sha256:"));
            System.out.println("Released upgrade origin " + RELEASE + " " + origin.getRepoDigests());
            image.copyFileFromContainer("/opt/tapstate/tapstate.jar", jar.toString());
        }
        ColdClusterRecoveryIT.assertTakeover(directory, jar);
    }
}
