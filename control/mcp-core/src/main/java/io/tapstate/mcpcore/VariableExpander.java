package io.tapstate.mcpcore;

/**
 * Policy for expanding client-local environment placeholders before dispatching connection or Source draft
 * parameters. Server-hosted MCP transports must always use {@link #disabled()} so host environment variables
 * are never interpolated into caller payloads.
 */
public interface VariableExpander {

    Object expand(Object value);

    boolean containsReference(Object value);

    Object restoreReferences(Object value, Object original);

    /** Returns an explicit no-op expander that never reads process environment variables. */
    static VariableExpander disabled() {
        return Disabled.INSTANCE;
    }

    enum Disabled implements VariableExpander {
        INSTANCE;

        @Override
        public Object expand(Object value) {
            return value;
        }

        @Override
        public boolean containsReference(Object value) {
            return false;
        }

        @Override
        public Object restoreReferences(Object value, Object original) {
            return value;
        }
    }
}
