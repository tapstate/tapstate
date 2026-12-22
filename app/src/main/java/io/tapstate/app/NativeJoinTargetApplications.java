package io.tapstate.app;

import io.tapstate.adapters.mongostore.JoinTargetAllocation;
import io.tapstate.adapters.mongostore.MongoJoinResultStore;
import io.tapstate.control.core.AuditContext;
import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.ControlOperations;
import io.tapstate.control.core.JoinTargetApplications;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.IoError;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.PublicKey;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import java.util.function.BiFunction;
import java.util.Map;

/** Control requests pin the stopped generation. Only an executing Pipeline can consume the signature. */
record NativeJoinTargetApplications(AuditGate audit, StoreBackedDerivedSchemas.Commands commands,
        ArtifactStore artifacts, String publicKey) implements JoinTargetApplications {
    private enum Exchange { EXPORT, SUBMIT, RETIRE }

    @Override public String request(String caller, String pipeline, Request request) {
        return audit.dispatch(ControlOperations.PIPELINE_REQUEST_JOIN_TARGET, new AuditContext(caller, pipeline), () -> {
            requireText(pipeline, request.allocation());
            return exchange(pipeline, request.step(), request.node(), request.destination(), request.principal(),
                    Boolean.TRUE.equals(request.retire()) ? Exchange.RETIRE : Exchange.EXPORT,
                    (store, contract) -> new String(store.prepare(contract, request.allocation(), request.expiresAt()),
                            StandardCharsets.UTF_8));
        });
    }

    @Override public void submit(String caller, String pipeline, Submission submission) {
        audit.dispatch(ControlOperations.PIPELINE_SUBMIT_JOIN_RECEIPT, new AuditContext(caller, pipeline), () -> {
            requireText(pipeline, submission.signature());
            byte[] signature;
            try {
                signature = Base64.getDecoder().decode(submission.signature());
            } catch (IllegalArgumentException malformed) {
                throw refused(pipeline);
            }
            return exchange(pipeline, submission.step(), submission.node(), submission.destination(),
                    submission.principal(), Boolean.TRUE.equals(submission.retire()) ? Exchange.RETIRE : Exchange.SUBMIT, (store, contract) -> {
                        store.submit(contract, signature);
                        return null;
                    });
        });
    }

    private <T> T exchange(String pipeline, String step, String node, String destination, String principal, Exchange kind,
            BiFunction<MongoJoinResultStore, String, T> operation) {
        requireText(pipeline, step, node, destination, principal);
        var authority = new JoinTargetAllocation(verificationKey(publicKey, pipeline), principal);
        try (var command = commands.bind(pipeline)) {
            var port = (ThreeLayerStorePort) command.ports();
            // Retirement must remain possible after a target rename or a source disappears.
            if (kind == Exchange.RETIRE) return operation.apply(port.requestJoinTarget(step, destination, authority),
                    MongoJoinResultStore.retirementContract(node));
            var revision = port.observationRevision();
            var snapshot = snapshot(pipeline);
            var contract = StoreBackedDagSource.joinApplicationTarget(port, snapshot, pipeline, step, node).contract();
            long current = port.observationRevision();
            if (current != revision) {
                // Preparing a saved Source log can advance CONFIG before the first START.
                // Recheck the inputs once under the original command, before any application write.
                if (kind != Exchange.EXPORT) throw ThreeLayerStorePort.refused();
                port.requireInitialJoinExport(pipeline);
                var fresh = snapshot(pipeline);
                if (!snapshot.sameInventory(fresh)
                        || !contract.equals(StoreBackedDagSource.joinApplicationTarget(port, fresh, pipeline, step, node).contract())
                        || port.observationRevision() != current) throw ThreeLayerStorePort.refused();
            }
            return operation.apply(port.requestJoinTarget(step, destination, authority), contract);
        }
    }

    private ReadOnlyArtifactSnapshot snapshot(String pipeline) {
        var inventory = artifacts.runtimeStartInventory(pipeline).orElseThrow(() -> refused(pipeline));
        return new ReadOnlyArtifactSnapshot(inventory.resources(), inventory.managedDefaultSourceId());
    }

    static PublicKey verificationKey(String encoded, String pipeline) {
        if (encoded == null) throw refused(pipeline);
        try {
            return KeyFactory.getInstance("Ed25519").generatePublic(
                    new X509EncodedKeySpec(Base64.getDecoder().decode(encoded)));
        } catch (IllegalArgumentException | GeneralSecurityException invalid) {
            throw refused(pipeline);
        }
    }

    private static void requireText(String pipeline, String... fields) {
        for (String field : fields) {
            if (field == null || field.isBlank() || field.length() > 1024 || !field.equals(field.strip())
                    || field.chars().anyMatch(Character::isISOControl)) throw refused(pipeline);
        }
    }

    static TapstateException refused(String pipeline) {
        return new TapstateException(IoError.JOIN_TARGET_UNPROVEN, Map.of("pipeline", pipeline), null);
    }
}
