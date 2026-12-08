package io.tapstate.spi.store;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.Map;

/** CONFIG receipts bind external evidence; they never authorize CACHE reads or target writes. */
public interface PipelineKeyMoveRecovery {
    enum Phase { PREPARING, PREPARED, COMMITTED, BOUND, SETTLED }

    record ConfigurationIdentity(StorageSetupScope installation, Map<String, UUID> collections) {
        public ConfigurationIdentity {
            Objects.requireNonNull(installation);
            collections = Map.copyOf(collections);
            if (collections.size() != 5) throw new IllegalArgumentException("Incomplete configuration physical identity");
        }
    }

    record Preparation(PipelineIntentScope scope, long intentRevision, PipelineKeyMoveWindows.Window window,
            UUID operation, String rootIdentity, long rootRevision, Instant preparedAt, Instant expiresAt,
            ConfigurationIdentity configuration) {
        public Preparation {
            Objects.requireNonNull(scope); Objects.requireNonNull(window); Objects.requireNonNull(operation);
            Objects.requireNonNull(preparedAt); Objects.requireNonNull(expiresAt);
            Objects.requireNonNull(configuration);
            preparedAt = Instant.ofEpochMilli(preparedAt.toEpochMilli());
            expiresAt = Instant.ofEpochMilli(expiresAt.toEpochMilli());
            if (!scope.equals(window.scope()) || intentRevision < 1 || rootRevision < 0 || rootIdentity == null
                    || rootIdentity.isBlank() || rootIdentity.length() > 512 || !expiresAt.isAfter(preparedAt)
                    || expiresAt.isAfter(preparedAt.plusSeconds(86_400))) throw new IllegalArgumentException("Invalid recovery preparation");
        }
    }

    record Evidence(UUID seal, UUID volume, UUID file, String digest, long bytes, int entries) {
        public Evidence {
            Objects.requireNonNull(seal); Objects.requireNonNull(volume); Objects.requireNonNull(file);
            if (digest == null || !digest.matches("[0-9a-f]{64}") || bytes < 1 || bytes > 16L * 1024 * 1024
                    || entries < 1 || entries > 10_000) throw new IllegalArgumentException("Invalid recovery evidence");
        }
    }

    record Candidate(UUID nonce, long executionId, String activation) {
        public Candidate {
            Objects.requireNonNull(nonce);
            if (activation == null || activation.isBlank() || activation.length() > 256)
                throw new IllegalArgumentException("Invalid recovery candidate");
        }
    }

    record Receipt(Preparation preparation, long revision, Phase phase, Evidence evidence,
            String approvalDigest, String approvedBy, Candidate candidate, Instant settledAt) {}

    Optional<Receipt> read(String pipelineId, UUID operation);
    ConfigurationIdentity configurationIdentity(PipelineIntentScope scope);
    Receipt begin(Preparation preparation);
    Receipt prepared(Receipt expected, Evidence evidence);
    Receipt confirm(Receipt expected, String approvalDigest, String approvedBy, Instant verifiedAt);
    Receipt bind(Receipt expected, Candidate candidate);
    Receipt settled(Receipt expected, Candidate candidate, Instant verifiedAt);
}
