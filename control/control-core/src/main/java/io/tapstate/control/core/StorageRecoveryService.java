package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.CacheAuthScope;
import io.tapstate.spi.store.StorageRecoveryCommands;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Authenticated range confirmation; runtime actuation separately observes the original CONFIG intent. */
public final class StorageRecoveryService {
    public record TargetPolicy(String node,String source,String policy) {
        public TargetPolicy {Objects.requireNonNull(node);Objects.requireNonNull(source);if(!java.util.Set.of("APPEND","CLEAR","FAIL").contains(policy))throw new IllegalArgumentException("unknown full-load policy");}
    }
    /** Read-time display data only; it never changes the original durable confirmation. */
    public record Presentation(boolean current,java.util.List<TargetPolicy> targets,String executionErrorCode) {
        public Presentation {targets=java.util.List.copyOf(targets);}
    }
    /** Reads actual store relationships and registered source/target capabilities, without starting jobs. */
    public interface Inspector {
        StorageRecoveryCommands.Manifest inspect(CacheAuthScope scope, StorageRecoveryCommands.Selection selection);
        /** Rechecks the original influence/capability closure before every CONFIG transaction attempt. */
        void requireCurrent(CacheAuthScope scope, StorageRecoveryCommands.Manifest original);
        /** Planning may establish its durable attempt before local exclusion exists. */
        default void requirePlanningCurrent(CacheAuthScope scope,StorageRecoveryCommands.Manifest original) {requireCurrent(scope,original);}
        /** Finalizes only the same unconfirmed attempt after its runtime preflight, without starting recovery. */
        default StorageRecoveryCommands.Plan prepared(StorageRecoveryCommands.Plan original,Runnable active) {return original;}
        /** Resolves an optional audited continuation through the original store-issued cancellation authority. */
        default Optional<java.util.function.Supplier<StorageRecoveryCommands.Plan>> replanning(StorageRecoveryCommands.Plan original,Runnable active) {return Optional.empty();}
        /** Optional live source probes run before CONFIG transactions; their retry guards remain store-only. */
        default void verifyExternal(CacheAuthScope scope,StorageRecoveryCommands.Manifest original) {}
        default Presentation present(StorageRecoveryCommands.Plan original) {return new Presentation(true,java.util.List.of(),null);}
    }
    private final StorageRecoveryCommands commands;
    private final Inspector inspector;
    private final AuditGate audit;
    private final java.util.function.Function<StorageRecoveryCommands.Plan,StorageRecoveryCommands.Plan> published;
    public StorageRecoveryService(StorageRecoveryCommands commands, Inspector inspector, AuditGate audit) {
        this(commands, inspector, audit, ignored -> {});
    }
    public StorageRecoveryService(StorageRecoveryCommands commands, Inspector inspector, AuditGate audit,
            java.util.function.Consumer<StorageRecoveryCommands.Plan> published) {
        this(commands, inspector, audit, (java.util.function.Function<StorageRecoveryCommands.Plan,StorageRecoveryCommands.Plan>) plan -> { published.accept(plan); return plan; });
    }
    public static StorageRecoveryService ownedPublication(StorageRecoveryCommands commands, Inspector inspector, AuditGate audit,
            java.util.function.Function<StorageRecoveryCommands.Plan,StorageRecoveryCommands.Plan> published) {
        return new StorageRecoveryService(commands, inspector, audit, published);
    }
    private StorageRecoveryService(StorageRecoveryCommands commands, Inspector inspector, AuditGate audit,
            java.util.function.Function<StorageRecoveryCommands.Plan,StorageRecoveryCommands.Plan> published) {
        this.commands = Objects.requireNonNull(commands, "commands"); this.inspector = Objects.requireNonNull(inspector, "inspector");
        this.audit = Objects.requireNonNull(audit, "audit");
        this.published = Objects.requireNonNull(published, "published");
    }
    public StorageRecoveryCommands.Plan plan(String subject, CacheAuthScope scope, Runnable active,
            StorageRecoveryCommands.Selection selection, String operationId, String previousOperationId) {
        active.run();
        if (operationId != null) {
            var original = commands.guardedBy(active).find(scope, operationId).orElseThrow(StorageRecoveryService::conflict);
            if(original.manifest().selection().extent()==StorageRecoveryCommands.Extent.SHARED_SRS && original.manifest().selection().equals(selection)) {
                var continuation=inspector.replanning(original,active);
                active.run();
                if(continuation.isPresent())return audit.dispatch(ControlOperations.STORAGE_RECOVERY_PLAN,new AuditContext(subject,scope.clusterId()),() -> {
                    active.run();var result=Objects.requireNonNull(continuation.orElseThrow().get());active.run();
                    boolean unchanged=result.equals(original);
                    boolean replanned=result.phase()==StorageRecoveryCommands.Phase.PLANNED && result.controlRevision()>original.controlRevision();
                    boolean applied=result.phase()==StorageRecoveryCommands.Phase.COMPLETE && result.controlRevision()==original.controlRevision()
                            && result.manifest().equals(original.manifest()) && result.planHash().equals(original.planHash());
                    if(!sameOperation(original,result) || !original.manifest().selection().equals(result.manifest().selection())
                            || !(unchanged || replanned || applied))
                        throw new IllegalStateException("replanning changed its original recovery authority");
                    return result.phase()==StorageRecoveryCommands.Phase.COMPLETE?result:prepare(result,active);
                });
            }
            if (original.phase() == StorageRecoveryCommands.Phase.RUNNING || original.phase() == StorageRecoveryCommands.Phase.COMPLETE) {
                if (!original.manifest().selection().equals(selection)) throw conflict();
                return original;
            }
        }
        var manifest = inspector.inspect(scope, selection);
        Runnable current = () -> { active.run(); inspector.requirePlanningCurrent(scope, manifest); };
        return audit.dispatch(ControlOperations.STORAGE_RECOVERY_PLAN, new AuditContext(subject, scope.clusterId()),
                () -> prepare(commands.guardedBy(current).plan(scope, manifest, operationId, previousOperationId),active));
    }
    public StorageRecoveryCommands.Plan confirm(String subject, CacheAuthScope scope, Runnable active,
            String operationId, String planHash, long controlRevision, boolean explicitlyConfirmed) {
        return confirm(subject, scope, active, operationId, planHash, controlRevision, explicitlyConfirmed, false);
    }
    public StorageRecoveryCommands.Plan confirm(String subject, CacheAuthScope scope, Runnable active,
            String operationId, String planHash, long controlRevision, boolean explicitlyConfirmed, boolean oldWritersIsolated) {
        active.run();
        var original = commands.guardedBy(active).find(scope, operationId).orElseThrow(StorageRecoveryService::conflict);
        if (!explicitlyConfirmed || !original.originalScope().equals(scope) || !original.planHash().equals(planHash)
                || original.controlRevision() != controlRevision
                || original.manifest().historyReset() != null && !oldWritersIsolated) throw conflict();
        if (original.phase() != StorageRecoveryCommands.Phase.PLANNED) {
            return publish(original);
        }
        inspector.verifyExternal(scope,original.manifest());active.run();
        Runnable current = () -> { active.run(); inspector.requireCurrent(scope, original.manifest()); };
        var result = audit.dispatch(ControlOperations.STORAGE_RECOVERY_CONFIRM, new AuditContext(subject, operationId),
                () -> commands.guardedBy(current).confirm(original));
        return publish(result);
    }
    private StorageRecoveryCommands.Plan publish(StorageRecoveryCommands.Plan original) {
        var result = Objects.requireNonNull(published.apply(original), "published recovery result");
        if (!result.operationId().equals(original.operationId()) || !result.originalScope().equals(original.originalScope())
                || !Objects.equals(result.previousOperationId(), original.previousOperationId())
                || !result.manifest().equals(original.manifest()) || !result.planHash().equals(original.planHash())
                || result.controlRevision() != original.controlRevision() || result.phase().ordinal() < original.phase().ordinal())
            throw new IllegalStateException("recovery publication changed its original confirmation");
        return result;
    }
    public Presentation presentation(StorageRecoveryCommands.Plan original) {return inspector.present(original);}
    private StorageRecoveryCommands.Plan prepare(StorageRecoveryCommands.Plan original,Runnable active) {
        active.run();var result=Objects.requireNonNull(inspector.prepared(original,active));active.run();
        if(!sameOperation(original,result) || !original.manifest().selection().equals(result.manifest().selection())
                || !result.equals(original) && (result.phase()!=StorageRecoveryCommands.Phase.PLANNED || result.controlRevision()<=original.controlRevision()))
            throw new IllegalStateException("runtime preflight changed its original recovery authority");
        return result;
    }
    private static boolean sameOperation(StorageRecoveryCommands.Plan left,StorageRecoveryCommands.Plan right) {
        return left.operationId().equals(right.operationId()) && Objects.equals(left.previousOperationId(),right.previousOperationId())
                && left.originalScope().equals(right.originalScope());
    }
    public Optional<StorageRecoveryCommands.Plan> status(CacheAuthScope scope, Runnable active, String originalId) {
        active.run();
        return commands.guardedBy(active).find(scope, originalId);
    }
    private static TapstateException conflict() { return new TapstateException(ControlError.STORAGE_SCOPE_CONFLICT, Map.of(), null); }
}
