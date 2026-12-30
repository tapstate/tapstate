package io.tapstate.e2e;

import static io.tapstate.e2e.SrsLogJobRecoveryIT.TABLES;
import static io.tapstate.e2e.SrsLogJobRecoveryIT.logSequence;
import static org.assertj.core.api.Assertions.assertThat;

import com.sun.jdi.IncompatibleThreadStateException;
import com.sun.jdi.ThreadReference;
import com.sun.jdi.VirtualMachine;
import com.sun.jdi.event.BreakpointEvent;
import com.sun.jdi.event.EventSet;
import com.sun.jdi.request.BreakpointRequest;
import com.sun.jdi.request.EventRequest;
import io.tapstate.testsupport.DockerGate;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/**
 * A captured batch is written to the SRS off the source's read path: while one batch's append is held, the
 * original MongoDB connector hands over its next batch, and both still reach the log and the targets in order.
 */
class ASourceHandsOverItsNextBatchWhileTheLastIsWrittenIT {
    private static final Duration WAIT = Duration.ofSeconds(90);
    private static final int HELD = 300;
    private static final int NEXT = 400;

    @Test
    void theSourceReadsItsNextBatchWhileTheLastIsWrittenDown() throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        try (var fixture = new SrsLogJobRecoveryIT.Fixture(); var process = fixture.debuggableProcess()) {
            var control = fixture.configure(process);
            String chain = fixture.warm(control);
            var confirmed = fixture.confirmed(chain);
            var vm = process.attachDebugger();
            var append = vm.eventRequestManager().createBreakpointRequest(vm.classesByName("io.tapstate.runtime.srs.CdcPhase")
                    .getFirst().methodsByName("admitDurable").getFirst().location());
            append.setSuspendPolicy(EventRequest.SUSPEND_EVENT_THREAD);
            append.enable();
            fixture.writeMixedBatch(HELD, 48);
            var held = SrsLogJobRecoveryIT.awaitMixedBatch(vm, append, SrsLogJobRecoveryIT.Cut.BETWEEN_TABLE_APPENDS, null, null);
            append.disable();
            boolean resumed = false;
            try {
                var appending = heldThread(held.events(), append);
                fixture.writeMixedBatch(NEXT);
                Await.until("the source to hand over its next batch while the last one is still being written", WAIT,
                        () -> handingOver(vm, appending), () -> "held append on " + appending.name());
                held.events().resume();
                resumed = true;
                fixture.awaitTargets(control, chain, NEXT, confirmed);
                for (String table : TABLES) {
                    var lastHeld = fixture.marks(chain, table, HELD + 47);
                    var next = fixture.marks(chain, table, NEXT);
                    assertThat(lastHeld).as(table + " held batch logged once").hasSize(1);
                    assertThat(next).as(table + " next batch logged once").hasSize(1);
                    assertThat(logSequence(next.getFirst())).as(table + " logged in source order")
                            .isGreaterThan(logSequence(lastHeld.getFirst()));
                }
            } finally {
                if (!resumed && process.isAlive()) held.events().resume();
            }
        }
    }

    private static ThreadReference heldThread(EventSet events, BreakpointRequest request) {
        return events.stream().filter(event -> event instanceof BreakpointEvent hit && request.equals(hit.request()))
                .map(event -> ((BreakpointEvent) event).thread()).findFirst().orElseThrow();
    }

    /** Whether a thread other than the held append is inside the SRS writer, called from the connector's delivery. */
    private static boolean handingOver(VirtualMachine vm, ThreadReference appending) {
        for (var thread : vm.allThreads()) {
            if (thread.equals(appending)) continue;
            thread.suspend();
            try {
                var frames = thread.frames();
                boolean delivering = frames.stream().anyMatch(frame -> frame.location().declaringType().name()
                        .equals("io.tapstate.adapters.pdk.PdkCapturePort") && frame.location().method().name().equals("handOver"));
                boolean writing = frames.stream().anyMatch(frame -> frame.location().declaringType().name()
                        .startsWith("io.tapstate.runtime.srs.SrsCaptureWriter"));
                if (delivering && writing) return true;
            } catch (IncompatibleThreadStateException exited) {
                // The thread ended between listing and suspending; it is not the one handing over.
            } finally {
                thread.resume();
            }
        }
        return false;
    }
}
