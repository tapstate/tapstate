package io.tapstate.app;

import com.hazelcast.cluster.Member;
import com.hazelcast.core.*;
import com.hazelcast.spi.exception.TargetDisconnectedException;
import com.hazelcast.spi.exception.TargetNotMemberException;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationOwner;
import io.tapstate.core.validation.ValidationOwnerRanking;
import io.tapstate.runtime.probe.ValidationOperation.OwnerLease;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimReading;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.ValidationClaims;
import io.tapstate.spi.store.ValidationReportAdmission;
import java.io.Serializable;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Bounded owner-reservation routing to one actual committed member. A visible member alone is not eligible.
 * Existing ownership is always reused; only an explicit, side-effect-free capacity refusal permits
 * another ranked candidate. Unknown replies retain the original request and never start a second
 * attempt. Receivers load saved configuration and obtain native authority themselves; these wire
 * coordinates grant no claim, business-read permission or right to reconstruct an old local run.
 * ACCEPTED means only that an owner/envelope is reserved. This phase never creates a CONFIG launch
 * ticket or starts a Job, business query or key subscription. Activation requires the separate exact
 * saved ticket and original owner-local reservation; an unknown reservation cannot activate itself.
 */
final class ValidationOwnerRouter implements AutoCloseable {
    static final String EXECUTOR = "tapstate.validation-control";
    private static final String CONTEXT = "tapstate.validation-control.receiver";

    record Request(String pipeline, String task, UUID taskGeneration, long configurationRevision, long startSequence,
                   String mode, UUID command, String run) implements Serializable {
        Request {
            id(pipeline); id(task); id(run); Objects.requireNonNull(taskGeneration); Objects.requireNonNull(command);
            if (configurationRevision < 1 || configurationRevision == Long.MAX_VALUE || startSequence < 1 || startSequence == Long.MAX_VALUE
                    || mode == null || !Set.of("FULL", "INCREMENTAL").contains(mode)) throw invalid("routing.request");
        }
    }
    enum Outcome { ACCEPTED, CAPACITY, BUSY, REDIRECT, REJECTED, UNKNOWN }
    record Identity(String node, String boot, UUID member) implements Serializable {
        Identity { id(node); id(boot); Objects.requireNonNull(member); }
        boolean matches(Member value) {
            return !value.isLiteMember() && member.equals(value.getUuid())
                    && node.equals(value.getAttribute(ClusterMembershipGate.NODE_ID_ATTRIBUTE))
                    && boot.equals(value.getAttribute(ClusterMembershipGate.BOOT_ID_ATTRIBUTE));
        }
    }
    record Reply(Outcome outcome, UUID command, Identity receiver, long claimGeneration,
                 long executionGeneration, long topologyRevision, String reasonCode) implements Serializable {
        Reply {
            Objects.requireNonNull(outcome); Objects.requireNonNull(command);
            if (outcome == Outcome.ACCEPTED && (receiver == null || claimGeneration < 1 || executionGeneration < 1 || topologyRevision < 0)
                    || outcome != Outcome.ACCEPTED && (claimGeneration != 0 || executionGeneration != 0 || topologyRevision != 0)
                    || reasonCode != null && !reasonCode.matches("(?:[a-z][a-z0-9.-]{0,127}|TS(?!000)[0-9]{3}(?!0000)[0-9]{4})")) throw invalid("routing.reply");
        }
    }
    record Result(Outcome outcome, ValidationOwner owner, String reasonCode) {
        Result {
            Objects.requireNonNull(outcome);
            if (outcome == Outcome.ACCEPTED != (owner != null)) throw invalid("routing.localResult");
        }
        static Result capacity() { return new Result(Outcome.CAPACITY, null, null); }
    }
    record Receiver(UUID incarnation, Identity identity, long topologyRevision) implements Serializable {
        Receiver { Objects.requireNonNull(incarnation); Objects.requireNonNull(identity); if (topologyRevision < 1) throw invalid("routing.receiver"); }
    }
    /** Sender-local proof of the sole dispatched reservation; it is never reconstructed from a claim. */
    record Attempt(Reply reply,Receiver receiver,boolean dispatched) {
        Attempt{Objects.requireNonNull(reply);if(dispatched&&receiver==null)throw invalid("routing.attempt");}
    }
    record LocalReceipt(Result result,boolean disposed) {
        LocalReceipt{Objects.requireNonNull(result);if(disposed&&result.outcome()!=Outcome.REJECTED)throw invalid("routing.disposedReceipt");}
        static LocalReceipt unknown(){return new LocalReceipt(new Result(Outcome.UNKNOWN,null,null),false);}
    }
    record Receipt(Reply reply,boolean disposed) implements Serializable {
        Receipt{Objects.requireNonNull(reply);if(disposed&&reply.outcome()!=Outcome.REJECTED)throw invalid("routing.disposedReceipt");}
    }
    enum ManualStart { NONE, COUNT, DIRECT_FULL, OPERATOR_FULL }
    @FunctionalInterface interface Local {
        /** CAPACITY/REDIRECT must prove no claim, ticket, Job or unknown allocation was retained. */
        Result reserve(Request request);
        default Result reserve(Request request, boolean manualFull) { return reserve(request); }
        default Result reserveManualRows(Request request) { return reserve(request); }
        default Result reserveManualOperators(Request request) { return reserve(request); }
        /** Passive lookup only. Missing original state never authorizes preparation or a new reservation. */
        default boolean reportlessDrained(ValidationReportAdmission.Start start) { return false; }
        default LocalReceipt receipt(Request request){return LocalReceipt.unknown();}
    }
    enum Action { ACTIVATE,STATUS,STOP,CANCEL_UNUSED }
    /** Immutable original coordinates only. No spec, executable object, model or connection crosses the wire. */
    record Command(Action action,Request request,String cluster,String node,String boot,long claim,long execution,long topology,java.time.Instant scheduledDue) implements Serializable {
        Command(Action action,Request request,String cluster,String node,String boot,long claim,long execution,long topology){this(action,request,cluster,node,boot,claim,execution,topology,null);}
        Command{Objects.requireNonNull(action);Objects.requireNonNull(request);id(cluster);id(node);id(boot);
            if(claim<1||execution<1||topology<0)throw invalid("routing.commandOwner");}
        Command scheduled(java.time.Instant due){if(action!=Action.ACTIVATE)throw invalid("routing.scheduledAction");return new Command(action,request,cluster,node,boot,claim,execution,topology,Objects.requireNonNull(due));}
        ValidationOwner owner(){return new ValidationOwner(cluster,request.pipeline(),node,boot,claim,execution,topology);}
        static Command of(Action action,Request request,ValidationOwner owner){return new Command(action,request,owner.clusterId(),owner.nodeId(),owner.bootId(),owner.claimGeneration(),owner.executionGeneration(),owner.topologyRevision());}
    }
    record CommandReply(Outcome outcome,Command original,String state,boolean admitted,boolean waiting,boolean unknown,boolean retired,boolean drained,String reasonCode,List<ValidationRunLifecycle.Table> tables,String stopReason) implements Serializable {
        CommandReply(Outcome outcome,Command original,String state,boolean admitted,boolean waiting,boolean unknown,boolean retired,boolean drained,String reasonCode,List<ValidationRunLifecycle.Table> tables){
            this(outcome,original,state,admitted,waiting,unknown,retired,drained,reasonCode,tables,null);
        }
        CommandReply{Objects.requireNonNull(outcome);Objects.requireNonNull(original);
            tables=List.copyOf(tables);if(tables.size()>io.tapstate.core.validation.ValidationTaskSpec.MAX_MAPPINGS)throw invalid("routing.tableProgress");
            if(outcome==Outcome.ACCEPTED){if(state==null)throw invalid("routing.commandState");io.tapstate.core.validation.ValidationRunState.valueOf(state);}
            else if(state!=null||admitted||waiting||unknown||retired||drained||!tables.isEmpty())throw invalid("routing.commandReply");
            if(reasonCode!=null&&!reasonCode.matches("(?:[a-z][a-z0-9.-]{0,127}|TS(?!000)[0-9]{3}(?!0000)[0-9]{4})"))throw invalid("routing.commandReason");}
        CommandReply(Outcome outcome,Command original,String state,boolean admitted,boolean waiting,boolean unknown,boolean retired,boolean drained,String reasonCode){
            this(outcome,original,state,admitted,waiting,unknown,retired,drained,reasonCode,List.of());}
    }
    @FunctionalInterface interface Commands {CommandReply execute(Command command);}
    private record Roster(String cluster, long revision, Map<String, Identity> identities, Map<String, Member> members) {
        boolean same(Roster other) { return cluster.equals(other.cluster) && revision == other.revision && identities.equals(other.identities); }
    }

    private final HazelcastInstance member;
    private final ClusterMembershipGate membership;
    private final Supplier<WorkloadClaimFence> node;
    private final Function<String, Optional<WorkloadClaimReading>> readOwner;
    private final Function<String, Optional<WorkloadClaimReading>> readPreparedOwner;
    private final Local local;
    private final Commands commands;
    private final Runnable active;
    private final long timeoutNanos;
    private final LongSupplier nanoTime;
    private final UUID incarnation = UUID.randomUUID();
    private volatile boolean closed;

    ValidationOwnerRouter(HazelcastInstance member, ClusterMembershipGate membership,
            Supplier<WorkloadClaimFence> node, Function<String, Optional<WorkloadClaimReading>> readOwner,
            Local local, Runnable active, Duration timeout) {
        this(member,membership,node,readOwner,local,command->commandUnavailable(command,Outcome.REJECTED,null),active,timeout);
    }
    ValidationOwnerRouter(HazelcastInstance member,ClusterMembershipGate membership,Supplier<WorkloadClaimFence> node,
            Function<String,Optional<WorkloadClaimReading>> readOwner,Local local,Commands commands,Runnable active,Duration timeout){
        this(member,membership,node,readOwner,local,commands,active,timeout,System::nanoTime);
    }
    ValidationOwnerRouter(HazelcastInstance member,ClusterMembershipGate membership,Supplier<WorkloadClaimFence> node,
            Function<String,Optional<WorkloadClaimReading>> readOwner,Local local,Commands commands,Runnable active,Duration timeout,LongSupplier nanoTime){
        this(member,membership,node,readOwner,local,commands,active,timeout,nanoTime,ignored->Optional.empty());
    }
    ValidationOwnerRouter(HazelcastInstance member,ClusterMembershipGate membership,Supplier<WorkloadClaimFence> node,
            Function<String,Optional<WorkloadClaimReading>> readOwner,Local local,Commands commands,Runnable active,Duration timeout,LongSupplier nanoTime,
            Function<String,Optional<WorkloadClaimReading>> readPreparedOwner){
        this.member = Objects.requireNonNull(member); this.membership = Objects.requireNonNull(membership);
        this.node = Objects.requireNonNull(node); this.readOwner = Objects.requireNonNull(readOwner);
        this.readPreparedOwner=Objects.requireNonNull(readPreparedOwner);
        this.local = Objects.requireNonNull(local); this.active = Objects.requireNonNull(active);
        this.commands=Objects.requireNonNull(commands);
        this.nanoTime=Objects.requireNonNull(nanoTime);
        if (timeout == null || timeout.isNegative() || timeout.isZero() || timeout.compareTo(Duration.ofSeconds(30)) > 0) throw invalid("routing.timeout");
        timeoutNanos = timeout.toNanos();
        var executor = member.getConfig().findExecutorConfig(EXECUTOR);
        if (executor.getPoolSize() < 1 || executor.getPoolSize() > 4 || executor.getQueueCapacity() < 1 || executor.getQueueCapacity() > 64)
            throw invalid("routing.executorBudget");
        if (member.getUserContext().putIfAbsent(CONTEXT, this) != null) throw invalid("routing.alreadyBound");
    }

    /** One exact original owner only; missing/unknown status never causes a reservation or replacement start. */
    CommandReply command(Command command){return command(command,null);}
    CommandReply command(Command command,Receiver pinned){
        Objects.requireNonNull(command);var before=roster();
        var target=before.identities.get(command.node());
        if(!before.cluster.equals(command.cluster())||target==null||!target.boot().equals(command.boot())||command.topology()>before.revision
                ||pinned!=null&&!pinned.identity().equals(target))
            return commandUnavailable(command,Outcome.REJECTED,null);
        try{
            var executor=member.getExecutorService(EXECUTOR);long deadline=nanoTime.getAsLong()+timeoutNanos;
            var destination=before.members.get(target.node());
            var receiver=executor.submitToMember(new Probe(target,before.revision),destination).get(timeoutNanos,TimeUnit.NANOSECONDS);
            if(receiver==null||!target.equals(receiver.identity())||before.revision!=receiver.topologyRevision()
                    ||pinned!=null&&!pinned.incarnation().equals(receiver.incarnation()))return commandUnavailable(command,Outcome.REJECTED,null);
            long remaining=deadline-nanoTime.getAsLong();if(remaining<=0)return commandUnavailable(command,Outcome.UNKNOWN,null);
            var answer=executor.submitToMember(new CommandCall(command,target,before.revision,receiver.incarnation()),destination).get(remaining,TimeUnit.NANOSECONDS);
            requireActive();if(!before.same(roster())||answer==null||!command.equals(answer.original()))return commandUnavailable(command,Outcome.UNKNOWN,null);
            return answer;
        }catch(InterruptedException interrupted){Thread.currentThread().interrupt();return commandUnavailable(command,Outcome.UNKNOWN,null);}
        catch(TimeoutException|CancellationException|RejectedExecutionException|HazelcastInstanceNotActiveException|MemberLeftException
                |TargetDisconnectedException|TargetNotMemberException|OperationTimeoutException unavailable){return commandUnavailable(command,Outcome.UNKNOWN,null);}
        catch(ExecutionException failed){
            var cause=failed.getCause();if(cause instanceof TapstateException coded)return commandUnavailable(command,Outcome.UNKNOWN,coded.code().code());
            if(cause instanceof MemberLeftException||cause instanceof TargetDisconnectedException||cause instanceof TargetNotMemberException
                    ||cause instanceof OperationTimeoutException||cause instanceof HazelcastInstanceNotActiveException||cause instanceof RejectedExecutionException)
                return commandUnavailable(command,Outcome.UNKNOWN,null);
            if(cause instanceof Error fatal)throw fatal;throw new IllegalStateException("validation original command failed",cause);
        }catch(TapstateException unavailable){return commandUnavailable(command,Outcome.UNKNOWN,unavailable.code().code());}
    }
    private CommandReply receive(Command command,Identity expected,long revision){
        var current=roster();
        if(current.revision!=revision||!expected.matches(member.getCluster().getLocalMember())||!expected.equals(current.identities.get(expected.node))
                ||!command.cluster().equals(current.cluster)||!command.node().equals(expected.node)||!command.boot().equals(expected.boot)
                ||command.topology()>current.revision)return commandUnavailable(command,Outcome.REJECTED,null);
        var answer=Objects.requireNonNull(commands.execute(command));requireActive();
        return current.same(roster())&&command.equals(answer.original())?answer:commandUnavailable(command,Outcome.UNKNOWN,null);
    }
    static CommandReply commandUnavailable(Command command,Outcome outcome,String reason){return new CommandReply(outcome,command,null,false,false,false,false,false,reason);}

    Reply reserve(Request request) {return reserveAttempt(request).reply();}
    OwnerLease ownerLease(ValidationOwner original) {
        requireActive();var reading=Objects.requireNonNull(readPreparedOwner.apply(original.pipelineId()));requireActive();
        return projectOwnerLease(original, reading);
    }
    static OwnerLease projectOwnerLease(ValidationOwner original, Optional<WorkloadClaimReading> reading) {
        if(reading.isEmpty())return OwnerLease.UNKNOWN;
        var value=reading.orElseThrow();var claim=value.claim();
        if(!claim.key().equals(ValidationClaims.key(original.clusterId(),original.pipelineId()))
                ||claim.claimGeneration()<original.claimGeneration()
                ||claim.claimGeneration()==original.claimGeneration()&&(!claim.owner().nodeId().equals(original.nodeId())
                ||!claim.owner().bootId().equals(original.bootId())||claim.executionGeneration()<original.executionGeneration()))return OwnerLease.UNKNOWN;
        return value.leased()?OwnerLease.LIVE:OwnerLease.NOT_LIVE;
    }
    Attempt reserveAttempt(Request request) { return reserveAttempt(request, false); }

    Attempt reserveAttempt(Request request, boolean manualFull) {
        return reserveAttempt(request, manualFull ? ManualStart.COUNT : ManualStart.NONE);
    }

    Attempt reserveAttempt(Request request, ManualStart start) {
        return reserveAttempt(request, start, timeoutNanos);
    }

    // A remote reservation includes native metadata preparation. Keep ordinary command,
    // stop and receipt RPCs on their shorter routing timeout.
    Attempt reserveAttempt(Request request, ManualStart start, long preparationTimeoutNanos) {
        Objects.requireNonNull(request);
        var before = roster();
        long deadline = nanoTime.getAsLong() + preparationTimeoutNanos;
        return new ReservationRoute(request, before, deadline).reserve(start);
    }

    /** Keep the original roster, deadline and cleanup receipt across capacity retries. */
    private final class ReservationRoute {
        private final Request request;
        private final Roster before;
        private final long deadline;
        private final Set<Identity> tried = new HashSet<>();
        private Attempt lastCapacity;

        ReservationRoute(Request request, Roster before, long deadline) {
            this.request = request;
            this.before = before;
            this.deadline = deadline;
        }

        Attempt reserve(ManualStart start) {
            try {
                for (int index = 0; index <= before.members.size(); index++) {
                    requireActive();
                    if (!before.same(roster()) || nanoTime.getAsLong() - deadline >= 0) break;
                    var result = tryCandidate(start);
                    if (result.isPresent()) return result.get();
                }
            } catch (TapstateException unavailable) {
                if (lastCapacity == null) throw unavailable;
                return uncertain(request, null, unavailable.code().code(), lastCapacity);
            }
            return uncertain(request, null, null, lastCapacity);
        }

        private Optional<WorkloadClaimReading> currentOwner() {
            var reading = Objects.requireNonNull(readOwner.apply(request.pipeline()));
            reading.ifPresent(value -> {
                if (!value.claim().key().equals(ValidationClaims.key(before.cluster, request.pipeline())))
                    throw invalid("routing.claim");
            });
            return reading.filter(WorkloadClaimReading::leased);
        }

        // An empty result allows another candidate only for an unowned pipeline.
        private Optional<Attempt> tryCandidate(ManualStart start) {
            var owner = currentOwner();
            Identity selected;
            if (owner.isPresent()) {
                var claim = owner.get().claim();
                selected = before.identities.get(claim.owner().nodeId());
                if (selected == null || !selected.boot.equals(claim.owner().bootId()) || tried.contains(selected))
                    return Optional.of(uncertain(request, selected, null, lastCapacity));
            } else {
                selected = ValidationOwnerRanking.rank(before.cluster, request.pipeline(), before.identities.keySet()).stream()
                        .map(before.identities::get).filter(value -> !tried.contains(value)).findFirst().orElse(null);
                if (selected == null) return Optional.of(capacity());
            }
            tried.add(selected);
            var attempt = dispatchReservation(selected, start);
            return checkReply(selected, attempt, owner.isPresent());
        }

        private Attempt capacity() {
            if (lastCapacity != null) return lastCapacity;
            return new Attempt(new Reply(Outcome.CAPACITY, request.command(), null, 0, 0, 0, null), null, false);
        }

        private Attempt dispatchReservation(Identity selected, ManualStart start) {
            var destination = before.members.get(selected.node);
            // Full-column shortcuts require a single local member. Only COUNT has a wire hint.
            return before.members.size() == 1 && destination.localMember()
                    ? invokeLocal(request, selected, before.revision, start)
                    : invoke(request, selected, before.revision, destination, deadline, start == ManualStart.COUNT);
        }

        private Optional<Attempt> checkReply(Identity selected, Attempt attempt, boolean owned) {
            var reply = attempt.reply();
            var retained = attempt.dispatched() ? attempt : lastCapacity;
            try {
                requireActive();
                if (!before.same(roster())) return Optional.of(uncertain(request, selected, reply.reasonCode(), retained));
            } catch (TapstateException unavailable) {
                return Optional.of(uncertain(request, selected, unavailable.code().code(), retained));
            } catch (CancellationException | RejectedExecutionException | HazelcastInstanceNotActiveException
                    | TargetDisconnectedException | TargetNotMemberException | OperationTimeoutException unavailable) {
                return Optional.of(uncertain(request, selected, null, retained));
            }
            if (reply.outcome() == Outcome.CAPACITY && !owned) {
                // The original receiver owns the cleanup receipt after the candidate list is exhausted.
                lastCapacity = attempt;
                return Optional.empty();
            }
            if (reply.outcome() == Outcome.REDIRECT && !owned) return Optional.empty();
            if (!attempt.dispatched() && lastCapacity != null)
                return Optional.of(uncertain(request, selected, reply.reasonCode(), lastCapacity));
            return Optional.of(attempt);
        }
    }

    private static Attempt uncertain(Request request,Identity target,String reason,Attempt retained) {
        var receiver=retained==null?null:retained.receiver();
        return new Attempt(unknown(request,receiver==null?target:receiver.identity(),reason),receiver,retained!=null&&retained.dispatched());
    }

    private Attempt invokeLocal(Request request, Identity target, long revision, ManualStart start) {
        // The entry already owns a paid control worker. Local storage preparation can outlast
        // the member RPC deadline, so reserve locally under the same identity and roster checks.
        Receiver receiver = null;
        try {
            receiver = probe(target, revision);
            if (receiver == null) return new Attempt(rejected(request, target, null), null, false);
            return new Attempt(receive(request, target, revision, start), receiver, true);
        } catch (CancellationException | RejectedExecutionException | HazelcastInstanceNotActiveException
                | TargetDisconnectedException | TargetNotMemberException | OperationTimeoutException unavailable) {
            return new Attempt(unknown(request, target, null), receiver, receiver != null);
        }
    }

    private Attempt invoke(Request request, Identity target, long revision, Member destination, long deadline, boolean manualFull) {
        Receiver verified=null;boolean dispatched=false;
        try {
            long remaining = deadline - nanoTime.getAsLong(); if (remaining <= 0) return new Attempt(unknown(request,target,null),verified,dispatched);
            var executor = member.getExecutorService(EXECUTOR);
            var receiver = executor.submitToMember(new Probe(target, revision), destination).get(remaining, TimeUnit.NANOSECONDS);
            if (receiver == null) return new Attempt(rejected(request,target,null),null,false);
            if (!target.equals(receiver.identity()) || revision != receiver.topologyRevision()) return new Attempt(unknown(request,target,null),verified,dispatched);
            verified=receiver;
            remaining = deadline - nanoTime.getAsLong(); if (remaining <= 0) return new Attempt(unknown(request,target,null),verified,dispatched);
            dispatched=true;
            var future = executor.submitToMember(new Call(request, target, revision, receiver.incarnation(), manualFull), destination);
            var reply = future.get(remaining, TimeUnit.NANOSECONDS);
            if (reply == null || !request.command().equals(reply.command()) || !target.equals(reply.receiver())) return new Attempt(unknown(request,target,null),verified,dispatched);
            return new Attempt(reply,verified,dispatched);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt(); return new Attempt(unknown(request,target,null),verified,dispatched);
        } catch (TimeoutException | CancellationException | RejectedExecutionException | HazelcastInstanceNotActiveException
                | MemberLeftException | TargetDisconnectedException | TargetNotMemberException | OperationTimeoutException unavailable) {
            return new Attempt(unknown(request,target,null),verified,dispatched);
        } catch (ExecutionException failed) {
            var cause = failed.getCause();
            if (cause instanceof TapstateException coded) return new Attempt(unknown(request,target,coded.code().code()),verified,dispatched);
            if (cause instanceof MemberLeftException || cause instanceof TargetDisconnectedException || cause instanceof TargetNotMemberException
                    || cause instanceof OperationTimeoutException || cause instanceof HazelcastInstanceNotActiveException
                    || cause instanceof RejectedExecutionException) return new Attempt(unknown(request,target,null),verified,dispatched);
            if (cause instanceof Error fatal) throw fatal;
            throw new IllegalStateException("validation control receiver failed", cause);
        }
    }

    /** One original receiver/context only. This path never invokes ranking, preparation or reserve. */
    Receipt receipt(Request request,Receiver pinned){
        Objects.requireNonNull(request);Objects.requireNonNull(pinned);var before=roster();var expected=pinned.identity();
        if(!expected.equals(before.identities.get(expected.node())))return new Receipt(unknown(request,expected,null),false);
        try{
            var reply=member.getExecutorService(EXECUTOR).submitToMember(new ReceiptCall(request,pinned,before.revision),before.members.get(expected.node()))
                    .get(timeoutNanos,TimeUnit.NANOSECONDS);
            requireActive();
            if(!before.same(roster())||reply==null||!request.command().equals(reply.reply().command())||!expected.equals(reply.reply().receiver()))
                return new Receipt(unknown(request,expected,null),false);
            return reply;
        }catch(InterruptedException interrupted){Thread.currentThread().interrupt();return new Receipt(unknown(request,expected,null),false);}
        catch(TimeoutException|CancellationException|RejectedExecutionException|HazelcastInstanceNotActiveException|MemberLeftException
                |TargetDisconnectedException|TargetNotMemberException|OperationTimeoutException unavailable){return new Receipt(unknown(request,expected,null),false);}
        catch(ExecutionException failed){
            var cause=failed.getCause();if(cause instanceof TapstateException coded)return new Receipt(unknown(request,expected,coded.code().code()),false);
            if(cause instanceof MemberLeftException||cause instanceof TargetDisconnectedException||cause instanceof TargetNotMemberException
                    ||cause instanceof OperationTimeoutException||cause instanceof HazelcastInstanceNotActiveException||cause instanceof RejectedExecutionException)
                return new Receipt(unknown(request,expected,null),false);
            if(cause instanceof Error fatal)throw fatal;throw new IllegalStateException("validation original receipt failed",cause);
        }
    }
    private Receipt receiveReceipt(Request request,Receiver pinned,long revision){
        var current=roster();var expected=pinned.identity();
        if(!incarnation.equals(pinned.incarnation())||current.revision!=revision||!expected.matches(member.getCluster().getLocalMember())
                ||!expected.equals(current.identities.get(expected.node())))return new Receipt(unknown(request,expected,null),false);
        var result=Objects.requireNonNull(local.receipt(request));requireActive();
        if(!current.same(roster()))return new Receipt(unknown(request,expected,null),false);
        var value=result.result();var owner=value.owner();
        if(owner!=null&&(!owner.clusterId().equals(current.cluster)||!owner.pipelineId().equals(request.pipeline())
                ||!owner.nodeId().equals(expected.node())||!owner.bootId().equals(expected.boot())||owner.topologyRevision()>current.revision))throw invalid("routing.receiptOwner");
        return new Receipt(new Reply(value.outcome(),request.command(),expected,owner==null?0:owner.claimGeneration(),
                owner==null?0:owner.executionGeneration(),owner==null?0:owner.topologyRevision(),value.reasonCode()),result.disposed());
    }
    private Reply receive(Request request, Identity expected, long revision, boolean manualFull) {
        return receive(request, expected, revision, manualFull ? ManualStart.COUNT : ManualStart.NONE);
    }
    private Reply receive(Request request, Identity expected, long revision, ManualStart start) {
        boolean entered = false;
        try {
            var current = roster();
            if (current.revision != revision || !expected.matches(member.getCluster().getLocalMember())
                    || !expected.equals(current.identities.get(expected.node))) return rejected(request, expected, null);
            entered = true;
            var result = Objects.requireNonNull(switch (start) {
                case DIRECT_FULL -> local.reserveManualRows(request);
                case OPERATOR_FULL -> local.reserveManualOperators(request);
                default -> local.reserve(request, start == ManualStart.COUNT);
            });
            requireActive(); if (!current.same(roster())) return unknown(request, expected, result.reasonCode());
            var owner = result.owner();
            if (owner != null && (!owner.clusterId().equals(current.cluster) || !owner.pipelineId().equals(request.pipeline())
                    || !owner.nodeId().equals(expected.node) || !owner.bootId().equals(expected.boot)
                    || owner.topologyRevision() > current.revision)) throw invalid("routing.resultOwner");
            return new Reply(result.outcome(), request.command(), expected, owner == null ? 0 : owner.claimGeneration(),
                    owner == null ? 0 : owner.executionGeneration(), owner == null ? 0 : owner.topologyRevision(), result.reasonCode());
        } catch (TapstateException unavailable) {
            return entered ? unknown(request, expected, unavailable.code().code()) : rejected(request, expected, unavailable.code().code());
        }
    }

    private Receiver probe(Identity expected, long revision) {
        try {
            var current = roster();
            if (current.revision != revision || !expected.matches(member.getCluster().getLocalMember())
                    || !expected.equals(current.identities.get(expected.node))) return null;
            return new Receiver(incarnation, expected, revision);
        } catch (TapstateException unavailable) { return null; }
    }

    private Roster roster() {
        requireActive(); var committed = membership.committed();
        if (committed == null || !membership.businessEligible()) throw unauthorized();
        var identities = new TreeMap<String, Identity>(); var members = new TreeMap<String, Member>();
        for (var candidate : member.getCluster().getMembers()) {
            if (candidate.isLiteMember()) continue;
            var stable = candidate.getAttribute(ClusterMembershipGate.NODE_ID_ATTRIBUTE);
            if (stable == null || !committed.activeNodeIds().contains(stable)) continue;
            var boot = candidate.getAttribute(ClusterMembershipGate.BOOT_ID_ATTRIBUTE);
            if (boot == null || boot.isBlank()) continue;
            var identity = new Identity(stable, boot, candidate.getUuid());
            if (identities.put(stable, identity) != null) throw unauthorized();
            members.put(stable, candidate);
        }
        if (members.isEmpty() || members.size() > 1024) throw unauthorized();
        return new Roster(committed.clusterId(), committed.revision(), Map.copyOf(identities), Map.copyOf(members));
    }
    boolean reportlessDrained(ValidationReportAdmission.Start start) {
        requireActive();
        boolean confirmed = local.reportlessDrained(start);
        requireActive();
        return confirmed;
    }
    private void requireActive() {
        if (closed) throw unauthorized(); active.run();
        var proof = Objects.requireNonNull(node.get()); var actual = member.getCluster().getLocalMember();
        if (proof.key().type() != WorkloadClaimType.NODE_SESSION || !proof.key().resourceId().equals(proof.owner().nodeId())
                || !proof.owner().nodeId().equals(actual.getAttribute(ClusterMembershipGate.NODE_ID_ATTRIBUTE))
                || !proof.owner().bootId().equals(actual.getAttribute(ClusterMembershipGate.BOOT_ID_ATTRIBUTE))) throw unauthorized();
        var committed = membership.committed();
        if (committed == null || !committed.clusterId().equals(proof.key().clusterId()) || !committed.activeNodeIds().contains(proof.owner().nodeId())) throw unauthorized();
    }
    @Override public void close() { closed = true; member.getUserContext().remove(CONTEXT, this); }
    private static Reply unknown(Request request, Identity target, String reason) { return new Reply(Outcome.UNKNOWN, request.command(), target, 0, 0, 0, reason); }
    private static Reply rejected(Request request, Identity target, String reason) { return new Reply(Outcome.REJECTED, request.command(), target, 0, 0, 0, reason); }
    private static void id(String value) { if (value == null || value.isBlank()) throw invalid("routing.identity"); ValidationError.fieldName(value, "routing.identity"); }
    private static TapstateException invalid(String field) { return new TapstateException(ValidationError.INVALID_CONTRACT, Map.of("field", field), null); }
    private static TapstateException unauthorized() { return new TapstateException(ValidationError.OWNER_NOT_AUTHORIZED, Map.of("pipeline", "validation-control"), null); }

    private static final class ReceiptCall implements Callable<Receipt>,Serializable,HazelcastInstanceAware {
        private static final long serialVersionUID=1L;
        private final Request request;private final Receiver pinned;private final long revision;private transient HazelcastInstance member;
        ReceiptCall(Request request,Receiver pinned,long revision){this.request=request;this.pinned=pinned;this.revision=revision;}
        @Override public void setHazelcastInstance(HazelcastInstance member){this.member=member;}
        @Override public Receipt call(){
            var receiver=member.getUserContext().get(CONTEXT);
            return receiver instanceof ValidationOwnerRouter router&&router.incarnation.equals(pinned.incarnation())
                    ?router.receiveReceipt(request,pinned,revision):new Receipt(unknown(request,pinned.identity(),null),false);
        }
    }
    static final class Call implements Callable<Reply>, Serializable, HazelcastInstanceAware {
        private static final long serialVersionUID = 1L;
        private final Request request; private final Identity expected; private final long revision;
        private final UUID receiver;
        private final boolean manualFull;
        private transient HazelcastInstance member;
        Call(Request request, Identity expected, long revision, UUID receiver) {
            this(request, expected, revision, receiver, false);
        }
        Call(Request request, Identity expected, long revision, UUID receiver, boolean manualFull) {
            this.request = request; this.expected = expected; this.revision = revision; this.receiver = Objects.requireNonNull(receiver);
            this.manualFull = manualFull;
        }
        @Override public void setHazelcastInstance(HazelcastInstance member) { this.member = member; }
        @Override public Reply call() {
            Object receiver = member.getUserContext().get(CONTEXT);
            return receiver instanceof ValidationOwnerRouter router && this.receiver.equals(router.incarnation)
                    ? router.receive(request, expected, revision, manualFull) : rejected(request, expected, null);
        }
    }
    static final class Probe implements Callable<Receiver>, Serializable, HazelcastInstanceAware {
        private static final long serialVersionUID = 1L;
        private final Identity expected; private final long revision;
        private transient HazelcastInstance member;
        Probe(Identity expected, long revision) { this.expected = expected; this.revision = revision; }
        @Override public void setHazelcastInstance(HazelcastInstance member) { this.member = member; }
        @Override public Receiver call() {
            Object receiver = member.getUserContext().get(CONTEXT);
            return receiver instanceof ValidationOwnerRouter router ? router.probe(expected, revision) : null;
        }
    }
    static final class CommandCall implements Callable<CommandReply>,Serializable,HazelcastInstanceAware{
        private static final long serialVersionUID=1L;
        private final Command command;private final Identity expected;private final long revision;private final UUID receiver;
        private transient HazelcastInstance member;
        CommandCall(Command command,Identity expected,long revision,UUID receiver){this.command=Objects.requireNonNull(command);this.expected=Objects.requireNonNull(expected);this.revision=revision;this.receiver=Objects.requireNonNull(receiver);}
        @Override public void setHazelcastInstance(HazelcastInstance member){this.member=member;}
        @Override public CommandReply call(){var context=member.getUserContext().get(CONTEXT);
            return context instanceof ValidationOwnerRouter router&&receiver.equals(router.incarnation)?router.receive(command,expected,revision):commandUnavailable(command,Outcome.REJECTED,null);}
    }
}
