package io.tapstate.mcphttp;

import java.util.function.Supplier;

/** Binds a verified On-Prem MCP session into the request security context for in-process MVC dispatch. */
@FunctionalInterface
public interface OnPremMcpContextBinder {

    <T> T runAs(OnPremMcpAuthenticator.AuthenticatedSession session, Supplier<T> action);
}
