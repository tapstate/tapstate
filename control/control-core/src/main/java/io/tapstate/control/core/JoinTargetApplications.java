package io.tapstate.control.core;

/** The stopped Pipeline exchanges only an unsigned statement and a detached signature. */
public interface JoinTargetApplications {
    record Request(String step, String node, String destination, String principal, String allocation, long expiresAt,
            Boolean retire) {
        public Request(String step, String node, String destination, String principal, String allocation, long expiresAt) {
            this(step, node, destination, principal, allocation, expiresAt, false);
        }
    }
    record Submission(String step, String node, String destination, String principal, String signature, Boolean retire) {
        public Submission(String step, String node, String destination, String principal, String signature) {
            this(step, node, destination, principal, signature, false);
        }
    }

    String request(String caller, String pipeline, Request request);
    void submit(String caller, String pipeline, Submission submission);
}
