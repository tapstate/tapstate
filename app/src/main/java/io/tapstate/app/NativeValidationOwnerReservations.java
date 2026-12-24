package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.*;
import io.tapstate.runtime.engine.validation.ValidationLocalBudget;
import io.tapstate.spi.store.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import java.util.function.LongSupplier;
import static io.tapstate.app.ValidationOwnerRouter.*;

/**
 * Native owner/envelope reservation, before CONFIG launch-ticket creation and Job activation. It
 * never adopts an owner lease without its original live local context. Unknown claims retain their
 * original operation for cleanup; a new execution uses a new tenure. No business reader or hint
 * subscription is created by reservation. Resource capacity is held locally before owner acquire.
 */
final class NativeValidationOwnerReservations implements ValidationOwnerRouter.Local, AutoCloseable {
    private static final System.Logger LOG = System.getLogger(NativeValidationOwnerReservations.class.getName());
    private static final String CONTEXT = "tapstate.validation-owner-reservations";
    private static final String PIPELINE = "pipeline";
    private static final int MAX_PIPELINES = 64, MAX_OPERATIONS = 128;
    private static final long HANDOFF_NANOS = Duration.ofSeconds(30).toNanos();
    private static final ValidationLocalBudget.Amount CONTROL_ENVELOPE=new ValidationLocalBudget.Amount(64L*1024,1,0,0);
    record StartupCheck(Request original, Runnable active) {}
    @FunctionalInterface interface Startup {
        StartupGate inspect(ValidationSavedDeclarations saved,ValidationRunSpec spec);
        default StartupGate inspect(ValidationSavedDeclarations saved, ValidationRunSpec spec,
                                    ValidationMemberResources.Metadata retained, StartupCheck check){
            return inspect(saved,spec);
        }
    }
    record StartupGate(boolean controlOnly,Supplier<ValidationRunLifecycle.Readiness> current){
        StartupGate{Objects.requireNonNull(current);}
        static StartupGate ready(){return new StartupGate(false,()->ValidationRunLifecycle.Readiness.READY);}
    }
    private record Operation(String task, UUID generation, String mode, UUID command) {}
    private record TerminalReceipt(Request request,ValidationReportAdmission.Start start,Pending status) {}
    private record Handoff(Operation key,Reservation displaced,TerminalReceipt receipt,Set<UUID> blocked) {}
    private static boolean sameBlock(Request left,Request right){
        return left.pipeline().equals(right.pipeline())&&left.task().equals(right.task())&&left.taskGeneration().equals(right.taskGeneration())
                &&left.mode().equals(right.mode())&&left.configurationRevision()==right.configurationRevision()&&left.startSequence()==right.startSequence();
    }
    private final HazelcastInstance member;
    private final MongoConfigurationDomain configuration;
    private final MongoCacheDomain cache;
    private final CacheBusinessScope scope;
    private final Supplier<WorkloadClaimFence> node;
    private final ClusterMembershipGate membership;
    private final ValidationMemberResources.Member resources;
    private final ValidationMemberResources process;
    private final ValidationOwnerTimers timers;
    private final Runnable active;
    private final Duration ttl, renewal;
    private final int maxPipelines, maxOperations;
    private final LongSupplier handoffClock;
    private final Startup startup;
    private final NativeValidationAlertFacts alertFacts;
    private final Map<String, Pipeline> pipelines = new ConcurrentHashMap<>();
    private final ScheduledFuture<?> expiry;
    private volatile boolean closed;

    NativeValidationOwnerReservations(HazelcastInstance member, MongoConfigurationDomain configuration, MongoCacheDomain cache,
            CacheBusinessScope scope, Supplier<WorkloadClaimFence> node, ClusterMembershipGate membership,
            ValidationMemberResources.Member resources, ValidationMemberResources process, ValidationOwnerTimers timers,
            Runnable active, Duration ttl, Duration renewal) {
        this(member, configuration, cache, scope, node, membership, resources, process, timers, active, ttl, renewal, MAX_PIPELINES, MAX_OPERATIONS);
    }
    NativeValidationOwnerReservations(HazelcastInstance member, MongoConfigurationDomain configuration, MongoCacheDomain cache,
            CacheBusinessScope scope, Supplier<WorkloadClaimFence> node, ClusterMembershipGate membership,
            ValidationMemberResources.Member resources, ValidationMemberResources process, ValidationOwnerTimers timers,
            Runnable active, Duration ttl, Duration renewal, int maxPipelines, int maxOperations) {
        this(member, configuration, cache, scope, node, membership, resources, process, timers, active, ttl, renewal, maxPipelines, maxOperations, System::nanoTime);
    }
    NativeValidationOwnerReservations(HazelcastInstance member, MongoConfigurationDomain configuration, MongoCacheDomain cache,
            CacheBusinessScope scope, Supplier<WorkloadClaimFence> node, ClusterMembershipGate membership,
            ValidationMemberResources.Member resources, ValidationMemberResources process, ValidationOwnerTimers timers,
            Runnable active, Duration ttl, Duration renewal,Startup startup,NativeValidationAlertFacts alertFacts){
        this(member,configuration,cache,scope,node,membership,resources,process,timers,active,ttl,renewal,MAX_PIPELINES,MAX_OPERATIONS,System::nanoTime,startup,alertFacts);
    }
    NativeValidationOwnerReservations(HazelcastInstance member, MongoConfigurationDomain configuration, MongoCacheDomain cache,
            CacheBusinessScope scope, Supplier<WorkloadClaimFence> node, ClusterMembershipGate membership,
            ValidationMemberResources.Member resources, ValidationMemberResources process, ValidationOwnerTimers timers,
            Runnable active, Duration ttl, Duration renewal, int maxPipelines, int maxOperations, LongSupplier handoffClock) {
        this(member,configuration,cache,scope,node,membership,resources,process,timers,active,ttl,renewal,maxPipelines,maxOperations,handoffClock,(saved,spec)->StartupGate.ready());
    }
    NativeValidationOwnerReservations(HazelcastInstance member, MongoConfigurationDomain configuration, MongoCacheDomain cache,
            CacheBusinessScope scope, Supplier<WorkloadClaimFence> node, ClusterMembershipGate membership,
            ValidationMemberResources.Member resources, ValidationMemberResources process, ValidationOwnerTimers timers,
            Runnable active, Duration ttl, Duration renewal, int maxPipelines, int maxOperations, LongSupplier handoffClock,Startup startup) {
        this(member,configuration,cache,scope,node,membership,resources,process,timers,active,ttl,renewal,maxPipelines,maxOperations,handoffClock,startup,null);
    }
    NativeValidationOwnerReservations(HazelcastInstance member, MongoConfigurationDomain configuration, MongoCacheDomain cache,
            CacheBusinessScope scope, Supplier<WorkloadClaimFence> node, ClusterMembershipGate membership,
            ValidationMemberResources.Member resources, ValidationMemberResources process, ValidationOwnerTimers timers,
            Runnable active, Duration ttl, Duration renewal, int maxPipelines, int maxOperations, LongSupplier handoffClock,Startup startup,
            NativeValidationAlertFacts alertFacts) {
        this.alertFacts=alertFacts;
        this.member = Objects.requireNonNull(member); this.configuration = Objects.requireNonNull(configuration); this.cache = Objects.requireNonNull(cache);
        this.scope = Objects.requireNonNull(scope); this.node = Objects.requireNonNull(node); this.membership = Objects.requireNonNull(membership);
        this.resources = Objects.requireNonNull(resources); this.process = Objects.requireNonNull(process); this.timers = Objects.requireNonNull(timers);
        this.active = Objects.requireNonNull(active); this.ttl = Objects.requireNonNull(ttl); this.renewal = Objects.requireNonNull(renewal);
        if (maxPipelines < 1 || maxPipelines > MAX_PIPELINES || maxOperations < 1 || maxOperations > MAX_OPERATIONS) throw invalid("owner.reservationLimits");
        this.maxPipelines = maxPipelines; this.maxOperations = maxOperations;
        this.handoffClock = Objects.requireNonNull(handoffClock);
        this.startup=Objects.requireNonNull(startup);
        if (ttl.isNegative() || ttl.isZero() || renewal.isNegative() || renewal.isZero() || renewal.compareTo(ttl) >= 0) throw invalid("owner.leaseIntervals");
        if (member.getUserContext().putIfAbsent(CONTEXT, this) != null) throw invalid("owner.alreadyBound");
        expiry = timers.deadlines.scheduleWithFixedDelay(this::expire, 1, 1, TimeUnit.SECONDS);
    }

    NativeValidationAlertFacts alertFacts() { return alertFacts; }

    Optional<WorkloadClaimReading> readOwner(String pipeline) {
        requireActive();
        // Routing observes the claim; the selected member prepares and proves its own authority.
        var reading = configuration.routeValidationClaim(pipeline, scope, cache, node.get(), this::requireActive);
        requireActive(); return reading;
    }
    @Override public boolean reportlessDrained(ValidationReportAdmission.Start start) {
        requireActive();
        var access = configuration.loadValidationAccess(start.task().pipelineId(), scope, cache, this::requireActive);
        return access.history().reportlessDrained(node.get(), start);
    }
    Optional<WorkloadClaimReading> readPreparedOwner(String pipeline) {
        requireActive();var existing=configuration.loadValidationAccess(pipeline,scope,cache,this::requireActive);
        var reading=existing.claims().read(ValidationClaims.key(scope.clusterId(),pipeline));requireActive();return reading;
    }

    io.tapstate.runtime.probe.ValidationOperation.OwnerLease observeOwner(ValidationOwner original) {
        requireActive();
        Pipeline pipeline;
        synchronized (pipelines) { pipeline = pipelines.get(original.pipelineId()); }
        var current = pipeline == null ? null : pipeline.owner;
        if (current != null && original.equals(current.lease.owner()) && !current.retired.get()
                && current.lease.observesLive() && pipeline.owner == current) {
            // The owner can retire while its lease is being observed.
            if (!current.retired.get()) return io.tapstate.runtime.probe.ValidationOperation.OwnerLease.LIVE;
        }
        var reading = configuration.observeValidationClaim(original.pipelineId(), scope, cache, this::requireActive);
        requireActive();
        return ValidationOwnerRouter.projectOwnerLease(original, reading);
    }

    @Override public Result reserve(Request request) { return reserve(request, false); }

    @Override public Result reserve(Request request, boolean manualCountHint) {
        return reserve(request, manualCountHint ? ManualStart.COUNT : ManualStart.NONE);
    }

    @Override public Result reserveManualRows(Request request) {
        return reserve(request, ManualStart.DIRECT_FULL);
    }

    @Override public Result reserveManualOperators(Request request) {
        return reserve(request, ManualStart.OPERATOR_FULL);
    }

    private Result reserve(Request request, ManualStart start) {
        requireActive();var attempt=new ReserveAttempt(request, start);var failures=new ValidationFailureLatch();
        var local=pipeline(request.pipeline());attempt.local=local;
        if(!local.lock.tryLock()){unpin(local);return new Result(Outcome.BUSY,null,null);}
        Result result=null;Throwable bodyFailure=null,cleanupFailure=null;
        try{result=MongoConfigurationDomain.duringValidationStartup(attempt::prepare);}
        catch(RuntimeException|Error failed){bodyFailure=failed;}
        try{attempt.cleanup();}catch(RuntimeException|Error failed){cleanupFailure=failed;}
        if(bodyFailure!=null)failures.record(bodyFailure);
        if(cleanupFailure!=null){
            failures.record(cleanupFailure);ValidationFailureLatch.addContext(failures.get(),bodyFailure);
            ValidationFailureLatch.addContext(failures.get(),cleanupFailure);
        }
        throwFailure(failures);return Objects.requireNonNull(result,"reservation result");
    }
    /** One caller owns preparation and cleanup; failures escape only after lock and pin release. */
    private final class ReserveAttempt {
        private final Request request;
        private final ManualStart start;
        private final boolean manualRows;
        private final boolean manualCount;
        private Owner borrowed;
        private long borrowedGeneration;
        private Pipeline local;private Reservation operation;private Handoff handoff;
        private ReserveAttempt(Request request, ManualStart start){
            this.request=request;this.start=start;
            manualCount = start == ManualStart.COUNT && request.mode().equals("FULL");
            manualRows = start == ManualStart.DIRECT_FULL;
        }
        private Result prepare(){
            boolean prepared = false;
            try {
                var result = prepareLocked();
                prepared = true;
                return result;
            } catch (TapstateException refusal) {
                if (operation == null) throw refusal;
                if (refusal.code() == ValidationError.VALUE_LIMIT_EXCEEDED) logRefusal(refusal);
                operation.reason = refusal.code().code();
                if (operation.claimUncertain) { operation.unknown = true; return new Result(Outcome.UNKNOWN, null, operation.reason); }
                return new Result(refusal.code() == ValidationError.VALUE_LIMIT_EXCEEDED ? Outcome.CAPACITY : Outcome.REJECTED, null, operation.reason);
            } finally {
                if (!prepared && operation != null) operation.cancelled.set(true);
            }
        }

        private void logRefusal(TapstateException refusal) {
            var state = resources.snapshot();
            var raw = refusal.args().get("limit");
            var limit=raw instanceof String text&&text.matches("[A-Za-z0-9.-]{1,128}")?text:"unspecified";
            LOG.log(System.Logger.Level.WARNING,io.tapstate.core.common.JsonWriter.write(Map.ofEntries(
                    Map.entry("event","validation-owner-admission-refused"),Map.entry("code",refusal.code().code()),Map.entry("limit",limit),
                    Map.entry(PIPELINE,request.pipeline()),Map.entry("task",request.task()),Map.entry("command",request.command().toString()),
                    Map.entry("metadataFrames",state.metadataFrames()),Map.entry("reservedBytes",state.processReserved().bytes()),
                    Map.entry("reservedWorkers",state.processReserved().workers()),Map.entry("reservedConnections",state.processReserved().connections()),
                    Map.entry("reservedReads",state.processReserved().reads()),Map.entry("processors",state.processors()),Map.entry("processorCapacity",state.processorCapacity()))));
        }

        private Result prepareLocked() {
            var replacementGeneration = discardStaleLifetime(local, manualCount);
            reap(local);
            for (var previous : local.operations.values()) {
                if (sameBlock(previous.request, request) && previous.blocked.contains(request.command()))
                    return new Result(Outcome.REJECTED, null, ValidationError.EXECUTION_CANCELLED.code());
            }
            var key = new Operation(request.task(), request.taskGeneration(), request.mode(), request.command());
            operation = local.operations.get(key);
            if (operation != null) {
                if (!operation.request.equals(request)) return new Result(Outcome.REJECTED, null, ValidationError.INVALID_CONTRACT.code());
                return operation.reply();
            }
            if (local.operations.size() == maxOperations) reapSupersededHandoffs(local);
            if (local.operations.size() == maxOperations) {
                handoff = compactPredecessor(local, request);
                if (handoff == null) return Result.capacity();
            }
            register(key);
            return admit(replacementGeneration);
        }

        private Result admit(UUID replacementGeneration) {
            admitMetadata();
            var task = task(request);
            Runnable checkActive = NativeValidationOwnerReservations.this::requireActive;
            // Manual counts defer opening the task store until the final revision check.
            var definitions = manualCount ? null : configuration.validationTasks(checkActive);
            boolean loaded = manualCount || manualRows
                    ? loadBoundDeclarations(task, checkActive) : loadDeclarations(task, definitions);
            if (!loaded) return operation.reject();
            var saved = operation.declarations.original().task();
            if (!eligible(saved)) return operation.reject();
            reserveEnvelope(saved);
            var selectedOwner = claimOwner(saved, replacementGeneration);
            if (selectedOwner == null) return operation.redirect();
            if (!attachOwner(selectedOwner)) return operation.reject();
            reconcileHistory(saved, selectedOwner.owner());
            return bind(task, manualCount ? configuration.validationTasks(checkActive) : definitions, selectedOwner.owner());
        }

        private void register(Operation key) {
            operation = new Reservation(local, request);
            if (handoff != null) {
                operation.previous = handoff.receipt();
                operation.blocked = handoff.blocked();
            }
            synchronized (local.operations) {
                if (handoff != null) local.operations.remove(handoff.key(), handoff.displaced());
                local.operations.put(key, operation);
            }
            operation.preparing = true;
        }

        private void admitMetadata() {
            // The coordinator read the exact task revision. The retained input read below still verifies the method.
            int frames;
            if (manualCount) frames = 1;
            else if (manualRows) frames = 2;
            else frames = retainedFrames(request);
            if (frames == 2 && local.owner != null && !local.owner.retired.get() && local.owner.lease.authorized()) {
                var current = local.owner;
                if (current.quotaMetadata != null && current.quotaGeneration == current.countingGeneration) {
                    operation.quotaMetadata = current.quotaMetadata.retainIfAlive();
                    if (operation.quotaMetadata != null) {
                        borrowed = current;
                        borrowedGeneration = current.countingGeneration;
                        frames = 1;
                    }
                }
            }
            var metadata = resources.admitRetainedMetadataAfterControls(frames,
                    Math.max(1, HANDOFF_NANOS - (handoffClock.getAsLong() - operation.created)),
                    NativeValidationOwnerReservations.this::requireActive, operation.cancelled::get, !manualRows);
            operation.metadata = metadata.getFirst();
            if (metadata.size() == 2) operation.quotaMetadata = metadata.getLast();
        }

        private boolean loadBoundDeclarations(ValidationReportAdmission.Task task, Runnable checkActive) {
            var inputs = configuration.boundValidationInputs(task, request.configurationRevision(), checkActive);
            if (inputs.isEmpty()) return false;
            var boundInputs = inputs.orElseThrow();
            operation.declarations = ValidationSavedDeclarations.inspect(boundInputs.inputs(), boundInputs.defaultSourceId());
            return true;
        }

        private boolean loadDeclarations(ValidationReportAdmission.Task task, ValidationTaskStore definitions) {
            var inputs = definitions.inputs(task, request.configurationRevision());
            if (inputs.isEmpty()) return false;
            operation.declarations = ValidationSavedDeclarations.inspect(inputs.orElseThrow(),
                    configuration.bindings().load().orElseThrow(() -> unauthorized(request.pipeline())).defaultSourceId());
            return true;
        }

        private boolean eligible(ValidationTaskStore.Snapshot saved) {
            if(request.mode().equals("FULL")&&saved.comparison().hasOperatorBindings()&&!configuration.operatorValidationWritesEnabled())
                throw new TapstateException(ValidationError.FULL_WRITE_DISABLED,Map.of(PIPELINE,request.pipeline()),null);
            operation.spec = new ValidationRunSpec(saved.comparison(), ValidationMode.valueOf(request.mode()),
                    request.mode().equals("FULL") ? saved.settings().full().method() : ValidationMethod.FULL_COLUMN);
            if (needsQuota(operation.spec) != (operation.quotaMetadata != null)) return false;
            if (manualRows && (operation.spec.mode() != ValidationMode.FULL
                    || operation.spec.method() != ValidationMethod.FULL_COLUMN || operation.spec.task().hasOperatorBindings()))
                return false;
            var selected = saved.mode(operation.spec.mode());
            if (selected.permission() != null && selected.permission().start().sequence() == request.startSequence()) return false;
            return selected.nextStartSequence() == request.startSequence();
        }

        private void reserveEnvelope(ValidationTaskStore.Snapshot saved) {
            operation.startup = startup.inspect(operation.declarations, operation.spec, operation.metadata, new StartupCheck(request, () -> {
                requireActive();
                if (operation.cancelled.get()) throw new NativeValidationCancellation(node.get().owner().nodeId());
            }));
            operation.dataEnvelope = envelope(saved, operation.spec);
            boolean controlOnly = operation.startup.controlOnly();
            operation.unbound = resources.reserve(controlOnly ? CONTROL_ENVELOPE : operation.dataEnvelope, controlOnly ? 0 : 1);
        }

        private SelectedOwner claimOwner(ValidationTaskStore.Snapshot saved, UUID replacementGeneration) {
            operation.claimUncertain = true;
            if (replacementGeneration != null && !access(local).generation().equals(replacementGeneration))
                throw unauthorized(local.pipeline);
            boolean operatorFull = start == ManualStart.OPERATOR_FULL && operation.spec.mode() == ValidationMode.FULL
                    && operation.spec.method() == ValidationMethod.FULL_COLUMN && saved.comparison().hasOperatorBindings();
            // A shared owner claim does not grant direct-row startup, control or report semantics.
            operation.directFull = manualRows;
            operation.manualOperator = operatorFull;
            var selectedOwner = ensureOwner(local, manualCount, manualRows || operatorFull ? start : ManualStart.NONE);
            operation.claimUncertain = false;
            return selectedOwner;
        }

        private boolean attachOwner(SelectedOwner selectedOwner) {
            var owner = selectedOwner.owner();
            operation.owner = owner; owner.lease.require();
            if (manualCount && owner.countAccess == null) owner.countAccess = local.access.forManualCount(owner.lease.owner());
            operation.access = manualCount ? owner.countAccess : local.access;
            if (borrowed != null && (borrowed != owner || borrowedGeneration != owner.countingGeneration)) return false;
            if (operation.quotaMetadata != null) {
                owner.quotaMetadata = operation.quotaMetadata;
                owner.quotaGeneration = owner.countingGeneration;
            }
            if (!selectedOwner.obsoleteChecked() && !closeObsolete(local, owner, manualCount))
                throw invalid("owner.obsoletePermissions");
            return true;
        }

        private void reconcileHistory(ValidationTaskStore.Snapshot saved, Owner owner) {
            if ((!manualCount || needsQuota(operation.spec))
                    && !(manualRows && local.access.settledManualHistory(node.get(), saved, operation.spec))
                    && !(operation.manualOperator && local.access.settledFullHistory(node.get(), saved, operation.spec))) {
                NativeValidationReportHistory.reconcile(local.access,node.get(),saved,java.time.Clock.systemUTC(),
                        known->local.access.control().expire(new ValidationControlStore.Expiration(owner.lease.owner(),known)));
            }
        }

        private Result bind(ValidationReportAdmission.Task task, ValidationTaskStore definitions, Owner owner) {
            var current = definitions.read(request.pipeline(), request.task()).orElse(null);
            if (current == null || !current.task().equals(task) || current.revision() != request.configurationRevision() || current.closed()
                    || current.mode(operation.spec.mode()).nextStartSequence() != request.startSequence()) return operation.reject();
            if (current.mode(operation.spec.mode()).permission() != null && current.mode(operation.spec.mode()).permission().phase() != ValidationTaskStore.Phase.CLOSED)
                return operation.busy();
            if (operation.cancelled.get()) return operation.reject();
            var identity = new ValidationRunIdentity(owner.lease.owner(), request.task(), request.run(), operation.spec.mode(), operation.spec.fingerprint(),
                    operation.spec.task().mappingRevision(), operation.spec.task().comparisonRulesVersion());
            operation.bound = operation.unbound.bind(identity, owner.lease::require);
            operation.requireReserved(); return operation.reply();
        }

        private void cleanup(){
            try {
                if (operation != null) {
                    operation.preparing = false;
                    try { if (operation.bound == null || operation.cancelled.get()) operation.disposeUnused(); }
                    catch(RuntimeException|Error uncertainCleanup){operation.unknown=true;throw uncertainCleanup;}
                }
            } finally {
                try {
                    if(handoff!=null&&(operation==null||!operation.accepted&&!operation.unknown&&!operation.claimUncertain)){
                        synchronized (local.operations) {
                            if(operation!=null)local.operations.remove(new Operation(request.task(),request.taskGeneration(),request.mode(),request.command()),operation);
                            local.operations.put(handoff.key(),handoff.displaced());
                        }
                    }
                } finally {local.lock.unlock();unpin(local);}
            }
        }
    }

    /** A coherent original-local receipt; no missing registry or authority is constructed by reading. */
    @Override public ValidationOwnerRouter.LocalReceipt receipt(Request request){
        requireActive();final Pipeline local;
        synchronized(pipelines){local=pipelines.get(request.pipeline());if(local==null)return ValidationOwnerRouter.LocalReceipt.unknown();local.references++;}
        if(!local.lock.tryLock()){unpin(local);return ValidationOwnerRouter.LocalReceipt.unknown();}
        try{
            var original=local.operations.get(new Operation(request.task(),request.taskGeneration(),request.mode(),request.command()));
            if(original==null||!original.request.equals(request))return ValidationOwnerRouter.LocalReceipt.unknown();
            synchronized(original){
                if(original.preparing||original.unknown||original.claimUncertain)return ValidationOwnerRouter.LocalReceipt.unknown();
                if(!original.activated&&original.cancelled.get()&&original.metadata==null&&(original.bound==null||original.bound.fullyReleased()))
                    return new ValidationOwnerRouter.LocalReceipt(new Result(Outcome.REJECTED,null,original.reason),true);
                if(original.accepted&&!original.activated&&!original.cancelled.get()&&original.bound!=null&&original.owner!=null){
                    original.requireReserved();return new ValidationOwnerRouter.LocalReceipt(new Result(Outcome.ACCEPTED,original.owner.lease.owner(),null),false);
                }
                return ValidationOwnerRouter.LocalReceipt.unknown();
            }
        }finally{local.lock.unlock();unpin(local);}
    }
    ValidationReportAdmission.Start original(Request request,ValidationOwner expected){
        requireActive();var local=pipeline(request.pipeline());
        if(!local.lock.tryLock()){unpin(local);throw unauthorized(local.pipeline);}
        try{
            var reservation=local.operations.get(new Operation(request.task(),request.taskGeneration(),request.mode(),request.command()));
            if(reservation==null||!reservation.request.equals(request))throw invalid("owner.originalReservation");
            reservation.requireReserved();var identity=reservation.bound.budget().identity();
            if(!identity.owner().equals(expected))throw invalid("owner.originalReservationOwner");
            return new ValidationReportAdmission.Start(task(request),request.configurationRevision(),request.startSequence(),request.command().toString(),identity);
        }finally{local.lock.unlock();unpin(local);}
    }
    record Pending(boolean stopped,boolean drained,ValidationRunState terminal,boolean admitted,String reason,String stopReason) {
        Pending(boolean stopped,boolean drained){this(stopped,drained,null,false,null,null);}
    }
    /** Exact existing handoff only; missing status never creates a Pipeline registry or native authority. */
    Optional<Pending> pending(Request request,ValidationOwner expected,boolean stop){
        requireActive();final Pipeline local;
        synchronized(pipelines){local=pipelines.get(request.pipeline());if(local==null)return Optional.empty();local.references++;}
        boolean locked = local.lock.tryLock();
        try{
            var key = new Operation(request.task(), request.taskGeneration(), request.mode(), request.command());
            if (!locked) {
                if (local.hasReplaced(key, request)) return Optional.empty();
                throw unauthorized(local.pipeline);
            }
            var original = local.operations.get(key);
            if (original == null) return previousReceipt(local, request, expected);
            return pendingOriginal(original, request, expected, stop);
        } finally {
            if (locked) local.lock.unlock();
            unpin(local);
        }
    }

    private Optional<Pending> previousReceipt(Pipeline local, Request request, ValidationOwner expected) {
        for (var candidate : local.operations.values()) {
            var previous = candidate.previous;
            if (previous != null && previous.request().equals(request) && previous.start().run().owner().equals(expected))
                return Optional.of(previous.status());
        }
        return Optional.empty();
    }

    private Optional<Pending> pendingOriginal(Reservation original, Request request, ValidationOwner expected, boolean stop) {
        if (!original.request.equals(request) || original.bound == null || original.owner == null
                || !original.bound.budget().identity().owner().equals(expected)) return Optional.empty();
        // This is an immutable local receipt, not authority to resume or control a retired run.
        if (original.completed && original.terminal != null)
            return Optional.of(new Pending(original.terminal == ValidationRunState.STOPPED, original.bound.fullyReleased(),
                    original.terminal, original.terminalAdmitted, original.reason, original.stopReason));
        if (original.cancelledAndDrained()) return Optional.of(new Pending(true, true));
        original.requireOwner();
        if (stop ? !original.cancelIfUnused() : original.isActivated()) return Optional.empty();
        return Optional.of(new Pending(original.cancelled.get(), original.cancelled.get() && original.bound.fullyReleased()));
    }

    Reservation take(ValidationReportAdmission.Start start) {
        requireActive(); var local = pipeline(start.task().pipelineId());
        if (!local.lock.tryLock()) { unpin(local); throw unauthorized(local.pipeline); }
        try {
        UUID command; try { command = UUID.fromString(start.commandId()); } catch (IllegalArgumentException invalid) { throw invalid("owner.command"); }
        var key = new Operation(start.task().taskId(), start.task().generation(), start.run().mode().name(), command);
        var reservation = local.operations.get(key); if (reservation == null) throw invalid("owner.originalReservation");
        reservation.requireReserved();
        if (!reservation.request.command().toString().equals(start.commandId()) || !reservation.request.run().equals(start.run().runId()) || reservation.request.startSequence() != start.sequence()
                || reservation.request.configurationRevision() != start.configurationRevision() || !reservation.bound.budget().identity().equals(start.run()))
            throw invalid("owner.originalStart");
        return reservation;
        } finally { local.lock.unlock(); unpin(local); }
    }
    /** Serializes only this Pipeline's validation control, independently of normal processing. */
    boolean control(String pipeline,Runnable action) {
        var local=pipeline(pipeline);if(!local.lock.tryLock()){unpin(local);return false;}
        try{action.run();return true;}finally{local.lock.unlock();unpin(local);}
    }

    void expireRetained(ValidationControlStore.Status known){
        requireActive();final Pipeline local;
        synchronized(pipelines){local=pipelines.get(known.run().identity().owner().pipelineId());if(local==null)return;local.references++;}
        if(!local.lock.tryLock()){unpin(local);return;}
        try{
            var current=local.owner;if(current==null||current.retired.get()||!current.lease.authorized())return;
            current.lease.require();access(local).control().expire(new ValidationControlStore.Expiration(current.lease.owner(),known));
        }finally{local.lock.unlock();unpin(local);}
    }

    private record SelectedOwner(Owner owner, boolean obsoleteChecked) {}

    private SelectedOwner ensureOwner(Pipeline local, boolean manualCount, ManualStart rowStart) {
        var current = local.owner;
        if (current != null && !current.retired.get() && current.lease.authorized()) {
            if (current.countingGeneration == 0) return initializeOwner(local, current, manualCount, rowStart);
            var observed = rowStart != ManualStart.NONE ? access(local).settledRowLedger(current.lease.owner())
                    : closedCountLedger(current, manualCount);
            if (observed.isPresent()) {
                var ledger = observed.orElseThrow();
                if (!current.lease.owner().equals(ledger.owner()) || ledger.countingGeneration() != current.countingGeneration)
                    return new SelectedOwner(current, false);
            } else {
                var snapshot = ownerControl(local, current, manualCount).snapshot(current.lease.owner());
                if (!(snapshot.closed() && snapshot.active().isEmpty() && current.lease.owner().equals(snapshot.ledgerOwner())
                        && snapshot.countingGeneration() == current.countingGeneration)) return new SelectedOwner(current, false);
            }
            current.retire();
            if (!manualCount && rowStart == ManualStart.NONE) current.lease.close();
            local.owner = null;
        } else if (current != null) { current.retire(); local.owner = null; }
        var actualNode = node.get();
        long startedPreparation = System.nanoTime();
        var initialTopology = membership.committed();
        if (manualCount && local.access == null) {
            if (initialTopology == null) throw unauthorized(local.pipeline);
            local.access = configuration.prepareCountValidationAccess(local.pipeline, scope, cache, actualNode,
                    initialTopology.revision(), ttl, this::requireActive);
        }
        var access = access(local);
        var key = ValidationClaims.key(scope.clusterId(), local.pipeline);
        final long askedAt;
        final WorkloadClaim granted;
        final ClusterWorkloadClaims claims;
        MongoConfigurationDomain.ValidationAccess countAccess = null;
        if (manualCount) {
            var topology = membership.committed();
            if (topology == null) throw unauthorized(local.pipeline);
            askedAt = startedPreparation;
            var acquired = access.acquireCountTenure(actualNode, topology.revision(), ttl);
            if (acquired.isEmpty()) return null;
            var tenure = acquired.orElseThrow();
            if (!topology.equals(membership.committed())) throw unauthorized(local.pipeline);
            granted = tenure.claim();
            claims = new ClusterWorkloadClaims(tenure.claims(), membership);
            countAccess = tenure.access();
        } else if (rowStart != ManualStart.NONE) {
            // The ordinary validation claim store advances both generations in one fenced write.
            // Keep the row quota, report birth and STARTING transition separate from COUNT.
            claims = new ClusterWorkloadClaims(access.claims(), membership);
            var topology = membership.committed();
            if (topology == null) throw unauthorized(local.pipeline);
            askedAt = System.nanoTime();
            var acquired = claims.acquireValidationExecution(key, actualNode.owner(), topology.revision(), ttl);
            if (acquired.isEmpty()) return null;
            if (!topology.equals(membership.committed())) throw unauthorized(local.pipeline);
            granted = acquired.orElseThrow();
        } else {
            claims = new ClusterWorkloadClaims(access.claims(), membership);
            var previous = claims.read(key);
            if (previous.filter(WorkloadClaimReading::leased).isPresent()) {
                var held = previous.orElseThrow().claim();
                if (!held.owner().equals(actualNode.owner())) return null;
                // Registry absence is never permission to adopt an old execution, even on this boot.
                if (!claims.release(held)) throw unauthorized(local.pipeline);
            }
            askedAt = System.nanoTime();
            var topology = membership.committed();
            if (topology == null) throw unauthorized(local.pipeline);
            var acquired = claims.acquire(key, actualNode.owner(), topology.revision(), ttl).orElseThrow(() -> unauthorized(local.pipeline));
            if (!acquired.acquired()) return null;
            var advanced = claims.advanceExecution(acquired.claim(), topology.revision(), Set.of(actualNode.owner().nodeId()));
            if (advanced.isEmpty()) { claims.release(acquired.claim()); throw unauthorized(local.pipeline); }
            granted = advanced.orElseThrow();
        }
        var owner = new Owner(local, granted, claims, askedAt);
        owner.countAccess = countAccess;
        local.owner = owner;
        owner.lease.maintain(timers.renewals, timers.deadlines, renewal, Duration.ofMillis(250)); owner.lease.require();
        return initializeOwner(local, owner, manualCount, rowStart);
    }

    private SelectedOwner initializeOwner(Pipeline local, Owner owner, boolean manualCount, ManualStart rowStart) {
        var observed = rowStart != ManualStart.NONE ? access(local).settledRowLedger(owner.lease.owner()) : Optional.<MongoConfigurationDomain.ValidationAccess.ClosedCountLedger>empty();
        if (observed.isEmpty()) {
            if (!closeObsolete(local, owner, manualCount)) throw invalid("owner.obsoletePermissions");
            observed = closedCountLedger(owner, manualCount);
        }
        owner.lease.require();
        if (observed.isPresent()) {
            long generation = observed.orElseThrow().countingGeneration();
            if (generation == Long.MAX_VALUE) throw invalid("owner.countingGeneration");
            owner.countingGeneration = generation + 1;
            return new SelectedOwner(owner, true);
        }
        var control = ownerControl(local, owner, manualCount);
        var snapshot = control.snapshot(owner.lease.owner());
        // Reuse this reservation's cleanup only on an empty ledger. Recovery can change permissions.
        boolean reusable = (rowStart == ManualStart.DIRECT_FULL || manualCount && owner.countAccess != null) && snapshot.active().isEmpty();
        if (!snapshot.active().isEmpty()) {
            // Recovery must validate the obsolete report under its original identity.
            var recovery = manualCount && owner.countAccess != null ? access(local).control() : control;
            for (var old : snapshot.active()) {
                if (old.run().identity().owner().claimGeneration() >= owner.lease.owner().claimGeneration()) throw invalid("owner.unexpectedActiveRun");
                var command = new ValidationControlStore.LostOwner(owner.lease.owner(), old.run(), old.run().report());
                final ValidationControlStore.Mutation outcome;
                try {
                    outcome = recovery.terminateLostOwner(command);
                } catch (TapstateException uncertain) {
                    // CACHE may have committed and removed the old active slot before the reply was lost.
                    observeTakeover(local,old);
                    throw uncertain;
                }
                if (outcome == ValidationControlStore.Mutation.STALE) throw invalid("owner.obsoleteRun");
                observeTakeover(local,old);
            }
            snapshot = control.snapshot(owner.lease.owner());
        }
        if (!snapshot.active().isEmpty() || !snapshot.closed() || snapshot.countingGeneration() == Long.MAX_VALUE) throw invalid("owner.countingGeneration");
        owner.countingGeneration = snapshot.countingGeneration() + 1;
        return new SelectedOwner(owner, reusable);
    }

    private void observeTakeover(Pipeline local, ValidationControlStore.Status old) {
        var original = old.run().admission();
        if (alertFacts == null || original == null || old.state().terminal() && old.state() != ValidationRunState.FAILED) return;
        alertFacts.takeover(original.task(), () -> {
            var retained = configuration.loadValidationAccess(local.pipeline,scope,cache,this::requireActive);
            return retained.history().terminal(node.get(),old.run());
        });
    }

    private static Optional<MongoConfigurationDomain.ValidationAccess.ClosedCountLedger> closedCountLedger(Owner owner, boolean manualCount) {
        return manualCount && owner.countAccess != null
                ? owner.countAccess.observeClosedCountLedger(owner.lease.owner()) : Optional.empty();
    }

    private ValidationControlStore ownerControl(Pipeline pipeline, Owner owner, boolean manualCount) {
        if (manualCount && owner.countAccess != null)
            return owner.countAccess.countHandles().orElseThrow().control();
        return access(pipeline).control();
    }

    private boolean closeObsolete(Pipeline pipeline, Owner owner, boolean manualCount) {
        if (manualCount && owner.countAccess != null) {
            owner.lease.require();
            if (owner.countAccess.countPermissionsCurrent(owner.lease.owner())) {
                owner.lease.require();
                return true;
            }
        }
        for (int pass = 0; pass < 104; pass++) { owner.lease.require(); if (access(pipeline).closeObsoletePermissions(owner.lease.owner(), 20)) return true; }
        return false;
    }
    private MongoConfigurationDomain.ValidationAccess access(Pipeline pipeline) {
        requireActive();
        if (pipeline.access == null) pipeline.access = configuration.prepareValidationAccess(pipeline.pipeline, scope, cache, node.get(), this::requireActive);
        return pipeline.access;
    }
    private UUID discardStaleLifetime(Pipeline pipeline, boolean manualCount) {
        var old = pipeline.access;
        if (old == null) return null;
        // Only a proven different CONFIG lifecycle permits a fresh preparation. Transport failure,
        // stale owner proof or a retry of the same lifetime never causes rebinding or adoption.
        var current = manualCount
                ? configuration.observeCountValidationGeneration(pipeline.pipeline, scope, cache, this::requireActive)
                : configuration.currentValidationGeneration(pipeline.pipeline, scope, this::requireActive);
        if (old.generation().equals(current)) return null;
        if (pipeline.owner != null) {
            var retired = pipeline.owner; retired.retire(); process.cleanup(retired.lease::close); pipeline.owner = null;
        }
        pipeline.access = null;
        for (var entry : pipeline.operations.values()) entry.close();
        // The incoming task must still be eligible before preparing the replacement lifetime.
        return current;
    }
    private Pipeline pipeline(String id) {
        if (id == null || id.isBlank()) throw invalid("owner.pipeline"); ValidationError.fieldName(id, "owner.pipeline");
        synchronized (pipelines) {
            var existing = pipelines.get(id); if (existing != null) { existing.references++; return existing; }
            if (pipelines.size() == maxPipelines) evictQuiescent();
            if (pipelines.size() == maxPipelines) throw invalid("owner.pipelineLimit");
            var created = new Pipeline(id); created.references++; pipelines.put(id, created); return created;
        }
    }
    private void unpin(Pipeline pipeline) { synchronized (pipelines) { if (--pipeline.references < 0) throw new IllegalStateException("negative Pipeline reservation reference count"); } }
    private void reap(Pipeline pipeline) { pipeline.operations.values().removeIf(Reservation::reapable); }
    private void reapSupersededHandoffs(Pipeline pipeline) {
        // A locally returned ACCEPTED may have been lost in transport. Expiry alone cannot erase
        // that original. Only monotonic CONFIG sequence/revision/lifetime evidence supersedes it.
        try (var frame = resources.admitMetadata()) {
            var definitions = configuration.validationTasks(this::requireActive);
            record Version(UUID generation, boolean closed, long revision, long full, long incremental,
                    ValidationReportAdmission.Start fullPermission,ValidationReportAdmission.Start incrementalPermission) {}
            var saved = new HashMap<String, Optional<Version>>();
            for (var entry : pipeline.operations.values()) {
                if (!entry.closedHandoff()&&entry.previous==null) continue;
                var current = saved.computeIfAbsent(entry.request.task(), task -> definitions.read(pipeline.pipeline, task)
                        .map(value -> new Version(value.task().generation(), value.closed(), value.revision(), value.full().nextStartSequence(), value.incremental().nextStartSequence(),
                                value.full().permission()==null?null:value.full().permission().start(),value.incremental().permission()==null?null:value.incremental().permission().start())));
                if (current.isEmpty()) continue;
                var value = current.orElseThrow();
                var named=entry.request.mode().equals("FULL")?value.fullPermission():value.incrementalPermission();
                var previous=entry.previous;
                if(previous!=null&&(value.closed()||!value.generation().equals(previous.request().taskGeneration())
                        ||!previous.start().equals(named)&&(value.revision()>previous.request().configurationRevision()
                        ||(previous.request().mode().equals("FULL")?value.full():value.incremental())>previous.request().startSequence())))entry.previous=null;
                if(value.closed()||!value.generation().equals(entry.request.taskGeneration())||value.revision()>entry.request.configurationRevision()
                        ||(entry.request.mode().equals("FULL")?value.full():value.incremental())>entry.request.startSequence())entry.blocked=Set.of();
                if (!entry.closedHandoff()) continue;
                if(!value.closed()&&entry.completed&&entry.terminalWithoutReport&&entry.namesOriginal(named))continue;
                if (!value.generation().equals(entry.request.taskGeneration()) || value.closed()
                        || value.revision() > entry.request.configurationRevision()
                        || (entry.request.mode().equals("FULL") ? value.full() : value.incremental()) > entry.request.startSequence()) entry.superseded = true;
            }
            reap(pipeline);
        }
    }
    /** Reuse one existing slot with one compact predecessor, never a retained Reservation or a history chain. */
    private Handoff compactPredecessor(Pipeline pipeline,Request next){
        try(var frame=resources.admitMetadata()){
            var saved=configuration.validationTasks(this::requireActive).read(next.pipeline(),next.task()).orElse(null);
            if(saved==null||saved.closed()||!saved.task().generation().equals(next.taskGeneration())||saved.revision()!=next.configurationRevision())return null;
            var mode=saved.mode(ValidationMode.valueOf(next.mode()));var permission=mode.permission();
            if(mode.nextStartSequence()!=next.startSequence()||permission==null||permission.phase()!=ValidationTaskStore.Phase.CLOSED)return null;
            for(var candidate:pipeline.operations.entrySet()){
                var original=candidate.getValue();
                if(!original.closedHandoff()||!original.request.task().equals(next.task())||!original.request.taskGeneration().equals(next.taskGeneration())||!original.request.mode().equals(next.mode()))continue;
                if(original.previous!=null){
                    if((original.superseded||sameBlock(original.request,next))&&original.previous.start().equals(permission.start())){
                        var blocked=new HashSet<UUID>();if(sameBlock(original.request,next)){blocked.addAll(original.blocked);blocked.add(original.request.command());}
                        int used=pipeline.operations.values().stream().mapToInt(value->value.blocked.size()).sum();
                        if(used-original.blocked.size()+blocked.size()>maxOperations)return null;
                        return new Handoff(candidate.getKey(),original,original.previous,Set.copyOf(blocked));
                    }
                }else if(original.completed&&original.terminalWithoutReport&&original.namesOriginal(permission.start())){
                    var receipt=new TerminalReceipt(original.request,permission.start(),new Pending(original.terminal==ValidationRunState.STOPPED,true,original.terminal,original.terminalAdmitted,original.reason,original.stopReason));
                    return new Handoff(candidate.getKey(),original,receipt,Set.of());
                }
            }
            return null;
        }
    }
    private void evictQuiescent() {
        var entries = pipelines.values().iterator();
        while (entries.hasNext()) {
            var pipeline = entries.next();
            if (pipeline.references != 0 || !pipeline.lock.tryLock()) continue;
            try {
                reap(pipeline);
                if (!pipeline.operations.isEmpty()) continue;
                var owner = pipeline.owner;
                if (owner != null) { owner.retire(); process.cleanup(owner.lease::close); }
                entries.remove();
            } finally { pipeline.lock.unlock(); }
        }
    }
    private ValidationReportAdmission.Task task(Request request) { return new ValidationReportAdmission.Task(scope.clusterId(), request.pipeline(), request.task(), request.taskGeneration()); }
    private int retainedFrames(Request request){
        // This temporary paid read returns only a scalar. The full snapshot is read again under
        // the complete retained bundle and the original revision before any owner is acquired.
        try(var frame=resources.admitWorkMetadata()){
            var saved=configuration.validationTasks(this::requireActive).read(request.pipeline(),request.task()).orElse(null);
            return saved!=null&&saved.task().generation().equals(request.taskGeneration())&&saved.revision()==request.configurationRevision()
                    &&(!request.mode().equals("FULL")||saved.settings().full().method()!=ValidationMethod.COUNT)?2:1;
        }
    }
    private static boolean needsQuota(ValidationRunSpec spec){return spec.mode()!=ValidationMode.FULL||spec.method()!=ValidationMethod.COUNT;}
    private ValidationLocalBudget.Amount envelope(ValidationTaskStore.Snapshot saved, ValidationRunSpec spec) {
        int tables = spec.mode() == ValidationMode.FULL ? Math.min(saved.settings().full().maxConcurrentTables(), spec.task().mappings().size()) : 1;
        return executionBudget(spec, tables);
    }

    static final int ROW_CONNECTIONS_PER_TABLE = 8;

    static long scanCountBytes(int cursors) {
        return (16L + 16L * cursors) * 1024 * 1024;
    }

    static ValidationLocalBudget.Amount executionBudget(ValidationRunSpec spec, int tables) {
        boolean count = spec.method() == ValidationMethod.COUNT;
        if (count) {
            int cursors = 0;
            for (var mapping : spec.task().mappings()) {
                var binding = mapping.operator();
                if (binding == null) continue;
                if (binding.target().strategy() == ValidationOperatorBinding.Strategy.ORDERED_SCAN) cursors = Math.max(cursors,1);
                if (binding.source().strategy() == ValidationOperatorBinding.Strategy.ORDERED_SCAN) {
                    // A recursive lookup retains its parent until the child returns. Siblings are serial.
                    var depth = new HashMap<String,Integer>();
                    cursors = Math.max(cursors,1 + binding.branches().size());
                    for (var relation : binding.relations()) {
                        int parent = relation.parentId() == null ? 1 : depth.get(relation.parentId());
                        depth.put(relation.id(), parent + 1);
                        cursors = Math.max(cursors, parent + 1);
                    }
                }
            }
            if (cursors > 0) {
                // Each reader retains two worker slots and dispatches a query and a decoder.
                int slots = Math.multiplyExact(Math.max(2,cursors),tables);
                return new ValidationLocalBudget.Amount(Math.multiplyExact(scanCountBytes(cursors), tables),
                        Math.multiplyExact(3 + 4 * cursors,tables),slots,slots);
            }
        }
        // Scalar plans still retain their fixed metadata and independently admitted connector buffers.
        return new ValidationLocalBudget.Amount(Math.multiplyExact(count ? 32L * 1024 * 1024 : 64L * 1024 * 1024, tables),
                Math.multiplyExact(count ? 3 : 20, tables), Math.multiplyExact(count ? 2 : ROW_CONNECTIONS_PER_TABLE, tables), Math.multiplyExact(count ? 2 : 8, tables));
    }
    void expire() {
        long now = handoffClock.getAsLong();
        var failures = new ValidationFailureLatch();
        for (var pipeline : pipelines.values()) {
            for (var entry : pipeline.operations.values()) attempt(failures, () -> entry.expireHandoff(now));
            var owner = pipeline.owner;
            if (owner != null && !owner.retired.get() && now - owner.created >= HANDOFF_NANOS && pipeline.operations.values().stream().allMatch(value -> value.cancelled.get())) {
                attempt(failures, () -> { try { owner.retire(); } finally { process.cleanup(owner.lease::close); } });
            }
        }
        if (failures.get() instanceof Error fatal) throw fatal;
        if (failures.get() != null) LOG.log(System.Logger.Level.WARNING, "validation owner expiry cleanup failed", failures.get());
    }
    private void requireActive() {
        if (closed) throw invalid("owner.contextClosed"); active.run();
        if (!membership.businessEligible() || node.get() == null) throw invalid("owner.nodeNotAuthorized");
    }

    final class Reservation implements AutoCloseable {
        final Pipeline pipeline; final Request request; final long created = handoffClock.getAsLong();
        private long acceptedAt;
        final AtomicBoolean cancelled = new AtomicBoolean(), stopSignalled = new AtomicBoolean();
        volatile boolean preparing, activated, accepted, superseded, completed, locallyDisposed, claimUncertain, unknown, reportPending; volatile String reason;
        // Publishes lifecycle handles or snapshots; reservation, pipeline and handle guards protect mutation.
        @SuppressWarnings("java:S3077")
        volatile Owner owner;
        // Publishes lifecycle handles or snapshots; reservation, pipeline and handle guards protect mutation.
        @SuppressWarnings("java:S3077")
        volatile ValidationSavedDeclarations declarations;
        // Publishes lifecycle handles or snapshots; reservation, pipeline and handle guards protect mutation.
        @SuppressWarnings("java:S3077")
        volatile ValidationRunSpec spec;
        // Publishes lifecycle handles or snapshots; reservation, pipeline and handle guards protect mutation.
        @SuppressWarnings("java:S3077")
        volatile StartupGate startup;
        // Publishes lifecycle handles or snapshots; reservation, pipeline and handle guards protect mutation.
        @SuppressWarnings("java:S3077")
        volatile ValidationLocalBudget.Amount dataEnvelope;
        // Publishes lifecycle handles or snapshots; reservation, pipeline and handle guards protect mutation.
        @SuppressWarnings("java:S3077")
        volatile MongoConfigurationDomain.ValidationAccess access;
        // Publishes lifecycle handles or snapshots; reservation, pipeline and handle guards protect mutation.
        @SuppressWarnings("java:S3077")
        volatile ValidationMemberResources.Metadata metadata,quotaMetadata;
        // Publishes lifecycle handles or snapshots; reservation, pipeline and handle guards protect mutation.
        @SuppressWarnings("java:S3077")
        volatile ValidationMemberResources.Unbound unbound;
        // Publishes lifecycle handles or snapshots; reservation, pipeline and handle guards protect mutation.
        @SuppressWarnings("java:S3077")
        volatile ValidationMemberResources.Run bound;
        // Publishes lifecycle handles or snapshots; reservation, pipeline and handle guards protect mutation.
        @SuppressWarnings("java:S3077")
        private volatile Runnable stop;
        private volatile ValidationRunState terminal;
        private boolean terminalAdmitted,terminalWithoutReport;
        private String stopReason;
        // Publishes lifecycle handles or snapshots; reservation, pipeline and handle guards protect mutation.
        @SuppressWarnings("java:S3077")
        private volatile TerminalReceipt previous;
        private Set<UUID> blocked=Set.of();
        Reservation(Pipeline pipeline, Request request) { this.pipeline = pipeline; this.request = request; }
        synchronized ValidationMemberResources.Metadata takeQuotaMetadata(){
            requireReserved();var frame=quotaMetadata;if(frame==null)throw new IllegalStateException("root quota was not admitted with its original declaration");
            quotaMetadata=null;return frame;
        }
        // Only original mapping identifiers, bounded by the saved task's mapping count.
        final Set<String> generatedRootIds = java.util.concurrent.ConcurrentHashMap.newKeySet();
        final AtomicReference<ValidationReports.MonitorWindow> monitorWindow = new AtomicReference<>();
        private boolean directFull;
        private boolean manualOperator;
        boolean manualDirectFull() { requireReserved(); return directFull; }
        ValidationControlStore startControl() {
            requireReserved();
            if (manualOperator) return access.manualOperatorControl(bound.budget().identity());
            return directFull ? access.manualRowsControl() : access.control();
        }
        ValidationRunSpec spec() { requireReserved(); return spec; }
        ValidationMemberResources.Run resources() { requireReserved(); return bound; }
        MongoConfigurationDomain.ValidationAccess access() { return access; }
        long countingGeneration() { requireReserved(); return owner.countingGeneration; }
        ValidationRunLifecycle.Readiness readiness(){requireReserved();var answer=Objects.requireNonNull(startup.current().get());requireReserved();return answer;}
        ValidationRunLifecycle.Readiness beginExecution(){
            var ready=readiness();if(ready!=ValidationRunLifecycle.Readiness.READY)return ready;
            bound.growTo(dataEnvelope,1);requireReserved();return ready;
        }
        ValidationTaskStore.Snapshot savedTask() {
            requireReserved();
            var saved=configuration.validationTasks(this::requireReserved).read(request.pipeline(),request.task()).orElseThrow(()->invalid("owner.savedTaskUnavailable"));
            requireReserved();return saved;
        }
        void requireReserved() {
            requireOwner();
            if(cancelled.get())throw new NativeValidationCancellation(owner.lease.owner().nodeId());
            if(bound==null)throw invalid("owner.reservationClosed");
        }
        void requireOwner() {
            requireActive(); if (owner == null || owner.retired.get()) throw invalid("owner.reservationClosed");
            owner.lease.require();
        }
        private synchronized boolean cancelledAndDrained() {
            return !preparing && !unknown && !claimUncertain && !activated
                    && cancelled.get() && metadata == null && bound.fullyReleased();
        }
        synchronized boolean isActivated(){return activated;}
        synchronized boolean cancelIfUnused(){
            requireOwner();if(activated)return false;cancelled.set(true);disposeUnused();return true;
        }
        synchronized void activate(Runnable stop) {
            requireReserved(); if (activated) throw invalid("owner.alreadyActivated"); this.stop = Objects.requireNonNull(stop); activated = true;
        }
        synchronized void retainReportMetadata(){requireReserved();reportPending=true;}
        synchronized void reportSettled(){
            reportPending=false;
            if(completed&&bound!=null&&bound.fullyReleased())clearMetadata();
        }
        synchronized void rememberTerminal(ValidationRunState state,boolean admitted,String code,boolean reportBorn,String cause){
            if(!state.terminal())throw new IllegalArgumentException("original terminal receipt needs a terminal state");
            if(terminal!=null){if(terminal!=state||terminalAdmitted!=admitted)throw new IllegalStateException("original terminal receipt changed");return;}
            stopReason=cause;
            terminalAdmitted=admitted;
            terminalWithoutReport=!reportBorn;
            if (reason == null) reason = code;
            terminal = state;
        }
        private boolean namesOriginal(ValidationReportAdmission.Start start){
            return start!=null&&bound!=null&&start.equals(new ValidationReportAdmission.Start(task(request),request.configurationRevision(),
                    request.startSequence(),request.command().toString(),bound.budget().identity()));
        }
        synchronized void joinedOriginal(ValidationReportAdmission.Start start){
            if(!namesOriginal(start))throw invalid("owner.originalJoinReceipt");
            previous=null;blocked=Set.of();
        }
        void releaseAfterKnownTerminal() {
            if (bound == null) throw invalid("owner.boundResources");
            completed = true; cancelled.set(true);
            bound.close(); bound.allReleased().whenComplete((ignored, failed) -> {
                if(failed==null)synchronized(this){stop=null;if(!reportPending)clearMetadata();}
            });
        }
        boolean originalOwnerAvailable(){
            var value=owner;return value!=null&&!value.retired.get()&&value.lease.authorized();
        }
        Optional<ValidationControlStore.Status> retainedTerminal(ValidationControlStore.Run original){
            requireActive();var known=access().history().terminal(node.get(),original);requireActive();return known;
        }
        boolean expired(ValidationControlStore.Run original){requireActive();return access().history().expired(node.get(),original);}
        void releaseClosedContextMetadata(){
            // Only local ownership is relinquished. Durable unknown/terminal records remain for fenced cleanup.
            if(bound==null)throw invalid("owner.boundResources");
            cancelled.set(true);locallyDisposed=true;
            bound.allReleased().whenComplete((ignored,failed)->{
                if(failed==null)synchronized(this){reportPending=false;stop=null;clearMetadata();}
            });
        }
        Optional<ValidationTaskStore.Snapshot> retainedTask(){
            requireActive();return configuration.validationTasks(NativeValidationOwnerReservations.this::requireActive).read(request.pipeline(),request.task());
        }
        private boolean reapable() {
            return !preparing && !unknown && cancelled.get() && (!activated || completed || locallyDisposed) && metadata == null
                    && previous==null
                    && (!terminalWithoutReport || superseded)
                    && (!accepted || completed || locallyDisposed || superseded) && (bound == null || bound.fullyReleased());
        }
        private boolean closedHandoff() { return accepted && (!activated || completed&&terminalWithoutReport) && !unknown && cancelled.get() && metadata == null && bound != null && bound.fullyReleased(); }
        private synchronized void expireHandoff(long now) {
            // Preparation owns its own metadata deadline. The activation window starts only
            // after the reservation is ready for the caller to take it.
            if (!preparing && !activated && now - (accepted ? acceptedAt : created) >= HANDOFF_NANOS) close();
        }

        private synchronized Result reply() {
            if (unknown) return new Result(Outcome.UNKNOWN, null, reason);
            if (cancelled.get()) return new Result(Outcome.REJECTED, null, reason);
            if (bound == null) return new Result(Outcome.UNKNOWN, null, reason);
            requireReserved();
            if (!accepted) {
                acceptedAt = handoffClock.getAsLong();
                accepted = true;
            }
            return new Result(Outcome.ACCEPTED, owner.lease.owner(), null);
        }
        private Result reject() { cancelled.set(true); return new Result(Outcome.REJECTED, null, reason); }
        private Result redirect() { cancelled.set(true); return new Result(Outcome.REDIRECT, null, reason); }
        private Result busy() { cancelled.set(true); return new Result(Outcome.BUSY, null, reason); }
        private synchronized void disposeUnused() {
            if (preparing || activated) return;
            if (bound != null) { bound.close(); bound.processorsExited(); }
            if (unbound != null) unbound.close(); clearMetadata();
        }
        private synchronized void clearMetadata() { declarations = null; spec = null;startup=null;dataEnvelope=null; if (metadata != null) { metadata.close(); metadata = null; } if(quotaMetadata!=null){quotaMetadata.close();quotaMetadata=null;} }
        @Override public void close() {
            Runnable callback;
            synchronized (this) {
                cancelled.set(true);resources.wakeMetadataWaiters(); callback = activated && stopSignalled.compareAndSet(false, true) ? stop : null;
            }
            if (callback != null) callback.run(); else disposeUnused();
        }
    }
    private static final class Pipeline {
        final String pipeline; final ReentrantLock lock = new ReentrantLock();
        final Map<Operation, Reservation> operations = new ConcurrentHashMap<>();
        // Publishes lifecycle handles or snapshots; reservation, pipeline and handle guards protect mutation.
        @SuppressWarnings("java:S3077")
        volatile MongoConfigurationDomain.ValidationAccess access;
        // Publishes lifecycle handles or snapshots; reservation, pipeline and handle guards protect mutation.
        @SuppressWarnings("java:S3077")
        volatile Owner owner;
        int references;
        Pipeline(String pipeline) { this.pipeline = pipeline; }

        // A successor can hold the control lock while advancing. Check for an absent original
        // without waiting for control I/O, but never observe a receipt halfway through a handoff.
        boolean hasReplaced(Operation key, Request request) {
            synchronized (operations) {
                if (operations.containsKey(key)) return false;
                boolean successor = false;
                for (var candidate : operations.values()) {
                    var previous = candidate.previous;
                    if (previous != null && previous.request().equals(request)) return false;
                    var next = candidate.request;
                    if (candidate.activated && next.startSequence() > request.startSequence() && next.task().equals(key.task())
                            && next.taskGeneration().equals(key.generation()) && next.mode().equals(key.mode())) successor = true;
                }
                return successor;
            }
        }
    }
    private final class Owner {
        final Pipeline pipeline; final AtomicBoolean retired = new AtomicBoolean(); final ValidationOwnerLease lease; final long created = handoffClock.getAsLong();
        volatile long countingGeneration,quotaGeneration;
        MongoConfigurationDomain.ValidationAccess countAccess;
        // Publishes lifecycle handles or snapshots; reservation, pipeline and handle guards protect mutation.
        @SuppressWarnings("java:S3077")
        volatile ValidationMemberResources.Metadata quotaMetadata;
        Owner(Pipeline pipeline, WorkloadClaim claim, ClusterWorkloadClaims claims, long askedAt) {
            this.pipeline = pipeline;
            lease = new ValidationOwnerLease(pipeline.pipeline, claim, askedAt, ttl, System::nanoTime, () -> {
                try { requireActive(); return true; } catch (TapstateException unavailable) { return false; }
            }, value -> claims.renew(value, ttl), claims::release, ignored -> retire());
        }
        void retire() {
            if (!retired.compareAndSet(false, true)) return;
            var failures = new ValidationFailureLatch();
            attempt(failures, lease::revoke);
            for (var entry : pipeline.operations.values()) if (entry.owner == this) attempt(failures, entry::close);
            throwFailure(failures);
        }
    }
    boolean closed(){return closed;}
    @Override public void close() {
        if (closed) return; closed = true;resources.wakeMetadataWaiters(); expiry.cancel(false); member.getUserContext().remove(CONTEXT, this);
        var failures = new ValidationFailureLatch();
        for (var pipeline : pipelines.values()) {
            for (var entry : pipeline.operations.values()) attempt(failures, entry::close);
            var owner = pipeline.owner; if (owner != null) { attempt(failures, owner::retire); process.cleanup(owner.lease::close); }
        }
        throwFailure(failures);
    }
    private static void attempt(ValidationFailureLatch failures, Runnable action) {
        try { action.run(); } catch (RuntimeException | Error failure) { failures.record(failure); ValidationFailureLatch.addContext(failures.get(), failure); }
    }
    private static void throwFailure(ValidationFailureLatch failures) {
        if (failures.get() instanceof Error fatal) throw fatal;
        if (failures.get() instanceof RuntimeException failed) throw failed;
    }
    private static TapstateException invalid(String field) { return new TapstateException(ValidationError.INVALID_CONTRACT, Map.of("field", field), null); }
    private static TapstateException unauthorized(String pipeline) { return new TapstateException(ValidationError.OWNER_NOT_AUTHORIZED, Map.of(PIPELINE, pipeline), null); }
}
