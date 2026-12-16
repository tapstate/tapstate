package io.tapstate.adapters.mongostore;

import io.tapstate.core.common.JsonWriter;
import io.tapstate.spi.store.PipelineIntentScope;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.PublicKey;
import java.security.Signature;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * A one-shot receipt from the trusted destination allocator. The signer must independently
 * verify the canonical destination, restricted principal and exclusive allocation, drain and
 * disable the former writer, and verify an empty prepared destination on first use.
 * The verification key belongs to installation trust, never to the submitted receipt.
 */
public final class JoinTargetAllocation {
    private final PublicKey authority;
    private final String principal;

    public JoinTargetAllocation(PublicKey authority, String principal) {
        this.authority = Objects.requireNonNull(authority);
        this.principal = Objects.requireNonNull(principal);
    }

    String principal() { return principal; }

    public record Receipt(String allocation, long expiresAt, byte[] signature) {
        @Override public boolean equals(Object other) {
            return other instanceof Receipt peer && expiresAt == peer.expiresAt
                    && java.util.Objects.equals(allocation, peer.allocation)
                    && java.util.Arrays.equals(signature, peer.signature);
        }

        @Override public int hashCode() {
            return java.util.Objects.hash(allocation, expiresAt, java.util.Arrays.hashCode(signature));
        }

        @Override public String toString() {
            return "Receipt[expiresAt=" + expiresAt
                    + ", signatureBytes=" + (signature == null ? 0 : signature.length) + "]";
        }
    }

    byte[] statement(PipelineIntentScope scope, String step, MongoJoinResultStore.Challenge challenge,
            String contract, String allocation, long expiresAt) {
        String purpose = contract.startsWith("retire/") ? "join-retire-drained-v1" : "join-exclusive-drained-v1";
        return JsonWriter.write(List.of(purpose, scope.clusterId(), scope.bindingVersion(),
                scope.cacheIncarnation(), scope.pipelineId(), scope.stateGeneration(), step, challenge.destination(),
                principal, allocation, contract, challenge.writer(), Objects.toString(challenge.previous(), ""),
                challenge.revision(), Objects.toString(challenge.pending(), ""), expiresAt))
                .getBytes(StandardCharsets.UTF_8);
    }

    boolean verifies(PipelineIntentScope scope, String step, MongoJoinResultStore.Challenge challenge,
            String contract, Receipt receipt) {
        return verifiesAt(scope, step, challenge, contract, receipt, Instant.now().getEpochSecond());
    }

    boolean verifiesAt(PipelineIntentScope scope, String step, MongoJoinResultStore.Challenge challenge,
            String contract, Receipt receipt, long acceptedAt) {
        if (principal.isBlank() || receipt == null || receipt.signature() == null || receipt.allocation() == null
                || receipt.allocation().isBlank() || acceptedAt <= 0 || receipt.expiresAt() <= acceptedAt) return false;
        try {
            var verifier = Signature.getInstance("Ed25519");
            verifier.initVerify(authority);
            verifier.update(statement(scope, step, challenge, contract, receipt.allocation(), receipt.expiresAt()));
            return verifier.verify(receipt.signature());
        } catch (GeneralSecurityException invalid) {
            return false;
        }
    }
}
