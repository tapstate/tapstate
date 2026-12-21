package io.tapstate.runtime.engine;

import java.util.function.Supplier;

/** The assembly's admission check follows synchronous periodic reads down to each Jet operation. */
public final class PeriodicReading {
    private static final ThreadLocal<Runnable> TICKET_CHECK = new ThreadLocal<>();

    private PeriodicReading() {}

    public static <T> T measure(Runnable requireCurrentTicket, Supplier<T> measurement) {
        var previous = TICKET_CHECK.get();
        TICKET_CHECK.set(requireCurrentTicket);
        try {
            return measurement.get();
        } finally {
            if (previous == null) TICKET_CHECK.remove();
            else TICKET_CHECK.set(previous);
        }
    }

    public static void checkInterrupted() {
        if (Thread.currentThread().isInterrupted()) {
            var check = TICKET_CHECK.get();
            if (check != null) check.run();
        }
    }
}
