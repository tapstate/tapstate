package io.tapstate.hostedmcp;

import io.tapstate.control.core.Operation;

/** Resolves a read against the currently admitted runtime context. */
@FunctionalInterface
public interface HostedMcpReadAccess {
    Object execute(String subject, String clusterId, Operation operation, int offset, int limit);
}
