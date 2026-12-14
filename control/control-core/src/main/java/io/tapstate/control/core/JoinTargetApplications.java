package io.tapstate.control.core;

/** The stopped Pipeline exchanges only an unsigned statement and a detached signature. */
public interface JoinTargetApplications {
    record Request(String step, String node, String destination, String principal, String allocation, long expiresAt) {}
    record Submission(String step, String node, String destination, String principal, String signature) {}

    String request(String caller, String pipeline, Request request);
    void submit(String caller, String pipeline, Submission submission);
}
