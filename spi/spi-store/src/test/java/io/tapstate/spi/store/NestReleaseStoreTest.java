package io.tapstate.spi.store;

import io.tapstate.spi.store.NestReleaseStore.ReleaseWrite;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class NestReleaseStoreTest {
    @Test
    void aReplacementOwnsItsOpaqueBytes() {
        byte[] state = {12};
        byte[] route = {34};
        var write = new ReleaseWrite(state, route);

        state[0] = 0;
        route[0] = 0;
        write.state()[0] = 0;
        write.routingKey()[0] = 0;

        assertThat(write.state()).containsExactly(new byte[]{12});
        assertThat(write.routingKey()).containsExactly(new byte[]{34});
        assertThat(write).hasToString("ReleaseWrite[state=1 bytes, routingKey=1 bytes]");
    }

    @Test
    void equalReplacementContentHasEqualValueSemantics() {
        var write = new ReleaseWrite(new byte[]{12}, new byte[]{34});
        var equal = new ReleaseWrite(new byte[]{12}, new byte[]{34});
        var withoutRelease = new ReleaseWrite(new byte[]{12}, null);

        assertThat(write).isEqualTo(equal).hasSameHashCodeAs(equal)
                .isNotEqualTo(new ReleaseWrite(new byte[]{13}, new byte[]{34}))
                .isNotEqualTo(new ReleaseWrite(new byte[]{12}, new byte[]{35}))
                .isNotEqualTo(withoutRelease).isNotEqualTo("a write");
        assertThat(withoutRelease).isEqualTo(new ReleaseWrite(new byte[]{12}, null))
                .hasToString("ReleaseWrite[state=1 bytes, routingKey=none]");
        assertThat(withoutRelease.routingKey()).isNull();
    }
}
