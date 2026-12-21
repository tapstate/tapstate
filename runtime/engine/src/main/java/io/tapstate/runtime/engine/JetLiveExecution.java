package io.tapstate.runtime.engine;

import com.hazelcast.core.HazelcastException;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.HazelcastInstanceAware;
import com.hazelcast.core.HazelcastInstanceNotActiveException;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.instance.impl.HazelcastInstanceProxy;
import com.hazelcast.jet.core.JobStatus;
import com.hazelcast.jet.core.ProcessorMetaSupplier;
import com.hazelcast.jet.impl.JetServiceBackend;
import com.hazelcast.jet.impl.MasterContext;
import java.io.Serializable;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.WeakHashMap;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/**
 * Exact local live execution identity from the pinned Jet implementation. No metrics, arrival order
 * or numeric ID ordering is used. This implementation seam must be revalidated on a Jet upgrade.
 * Absence is normal before execution/on nonparticipants/after completion, never an exit receipt.
 */
public final class JetLiveExecution {
    private static final String START_ORDER = JetLiveExecution.class.getName() + ".startOrder";

    private JetLiveExecution() {}

    record StartOrder(long previous, long current) {}

    record OrderedExecution(UUID coordinator, long previous, long current,
            JobStatus status) implements Serializable {}

    /** Per coordinator context: a cancelled or completed Job leaves no permanent observation entry. */
    private static final class StartOrders {
        final Map<MasterContext, StartOrder> jobs = new WeakHashMap<>();
    }

    static void recordPlannedExecution(ProcessorMetaSupplier.Context plan) {
        var member = plan.hazelcastInstance();
        var context = masterContext(member, plan.jobId());
        if (context == null || context.executionId() != plan.executionId()) return;
        var orders = (StartOrders) member.getUserContext().computeIfAbsent(START_ORDER, ignored -> new StartOrders());
        synchronized (orders) {
            // The supplier can be offloaded. A late callback must not displace a newer plan.
            if (context.executionId() != plan.executionId()) return;
            var old = orders.jobs.get(context);
            if (old == null || old.current() != plan.executionId()) {
                orders.jobs.put(context, new StartOrder(old == null ? 0 : old.current(), plan.executionId()));
            }
        }
    }

    static OrderedExecution orderedExecution(HazelcastInstance member, long jobId) {
        var actual = localMember(member);
        if (actual == null) return null;
        try {
            var master = actual.node.getNodeEngine().getMasterAddress();
            if (master == null) return null;
            var target = member.getCluster().getMembers().stream()
                    .filter(value -> value.getAddress().equals(master)).findFirst().orElse(null);
            if (target == null) return null;
            if (target.localMember()) return localOrder(member, jobId);
            PeriodicReading.checkInterrupted();
            var executor = member.getExecutorService(START_ORDER);
            PeriodicReading.checkInterrupted();
            var result = executor.submitToMember(new ReadOrder(jobId), target)
                    .get(500, TimeUnit.MILLISECONDS);
            return result != null && result.coordinator().equals(target.getUuid())
                    && master.equals(actual.node.getNodeEngine().getMasterAddress()) ? result : null;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return null;
        } catch (ExecutionException | TimeoutException | HazelcastException | RejectedExecutionException unavailable) {
            return null;
        }
    }

    private static OrderedExecution localOrder(HazelcastInstance member, long jobId) {
        var context = masterContext(member, jobId);
        var orders = (StartOrders) member.getUserContext().get(START_ORDER);
        if (context == null || orders == null) return null;
        synchronized (orders) {
            var order = orders.jobs.get(context);
            if (order == null || order.current() != context.executionId()) return null;
            return new OrderedExecution(member.getCluster().getLocalMember().getUuid(), order.previous(),
                    order.current(), context.jobStatus());
        }
    }

    private static MasterContext masterContext(HazelcastInstance member, long jobId) {
        if (member == null) return null;
        var actual = localMember(member);
        if (actual == null) return null;
        JetServiceBackend jet = actual.node.getNodeEngine().getServiceOrNull(JetServiceBackend.SERVICE_NAME);
        return jet == null ? null : jet.getJobCoordinationService().getMasterContext(jobId);
    }

    private static final class ReadOrder implements Callable<OrderedExecution>, Serializable, HazelcastInstanceAware {
        private final long jobId;
        private transient HazelcastInstance member;

        ReadOrder(long jobId) { this.jobId = jobId; }

        @Override public void setHazelcastInstance(HazelcastInstance member) { this.member = member; }
        @Override public OrderedExecution call() { return localOrder(member, jobId); }
    }

    public static OptionalLong current(HazelcastInstance member, long jobId) {
        var actual = localMember(member);
        if (actual == null) return OptionalLong.empty();
        Long execution = jetService(actual).getJobExecutionService().getExecutionIdForJobId(jobId);
        return execution == null ? OptionalLong.empty() : OptionalLong.of(execution);
    }

    /** A coordinator has an exact attempt before the local writer execution context has opened. */
    static OptionalLong forHistory(HazelcastInstance member, long jobId) {
        var local = current(member, jobId);
        if (local.isPresent()) return local;
        var actual = localMember(member);
        if (actual == null) return OptionalLong.empty();
        var context = jetService(actual).getJobCoordinationService().getMasterContext(jobId);
        if (context == null) return OptionalLong.empty();
        var status = context.jobStatus();
        long execution = context.executionId();
        return execution != 0 && (status == JobStatus.STARTING || status == JobStatus.RUNNING)
                ? OptionalLong.of(execution) : OptionalLong.empty();
    }

    static Set<String> historyParticipantAddresses(HazelcastInstance member, long jobId, long executionId) {
        var actual = localMember(member);
        if (actual == null) return Set.of();
        var context = jetService(actual).getJobExecutionService().getExecutionContext(executionId);
        if (context == null || context.jobId() != jobId || context.participants() == null) return Set.of();
        return context.participants().stream().map(Object::toString).collect(Collectors.toSet());
    }

    enum StartupPhase { PROCESSOR, PLANNING }

    record Startup(String pipelineId, long jobId, long executionId, Serializable identity, StartupPhase phase) {
        boolean isLocalTo(HazelcastInstance member) {
            HazelcastInstanceImpl actual;
            try {
                actual = localMember(member);
            } catch (HazelcastInstanceNotActiveException stopped) {
                return false;
            }
            if (actual == null || !actual.isRunning()) return false;
            var service = jetService(actual);
            if (phase == StartupPhase.PLANNING) {
                // A meta-supplier can reject the plan before any member has an execution context.
                var context = service.getJobCoordinationService().getMasterContext(jobId);
                return context != null && context.executionId() == executionId
                        && pipelineId.equals(context.jobConfig().getName())
                        && identity.equals(context.jobConfig().getArgument(Engine.RUN_IDENTITY_ARGUMENT));
            }
            var context = service.getJobExecutionService().getExecutionContext(executionId);
            // The run identity comes from the immutable JobConfig given to this exact processor.
            return context != null && context.jobId() == jobId && pipelineId.equals(context.jobName())
                    && context.coordinator().equals(actual.node.getNodeEngine().getMasterAddress());
        }
    }

    private static HazelcastInstanceImpl localMember(HazelcastInstance member) {
        if (member instanceof HazelcastInstanceProxy proxy) return proxy.getOriginal();
        return member instanceof HazelcastInstanceImpl embedded ? embedded : null;
    }

    private static JetServiceBackend jetService(HazelcastInstanceImpl member) {
        return member.node.getNodeEngine().getService(JetServiceBackend.SERVICE_NAME);
    }
}
