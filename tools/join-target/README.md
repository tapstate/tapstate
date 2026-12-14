# Offline Join target receipts

The target administrator controls a dedicated Ed25519 signing key. Install only the
corresponding public key in the trusted runtime. Never accept a public key from the
pipeline or its receipt. Keep the private PKCS#8 DER file on the offline signing host.

Review the entire request before signing. Its ordered fields are the protocol tag,
cluster, binding version, cache incarnation, pipeline, state generation, step,
canonical physical destination, restricted principal, allocation ID, write contract,
new writer, previous writer, previous revision, outstanding operation and expiration
in Unix seconds. Compare these values with the independent allocation record.

1. Resolve aliases to the same physical server, database, schema and table. Verify
   that only the allocated principal can write this table and that no other job
   can use that principal. Verify an empty prepared table on first allocation.
2. Block the old writer from reconnecting, revoke its write authority, close its
   sessions and verify every outstanding transaction has committed or rolled back.
   Include the named outstanding operation. If any fact is unknown, do not sign.
3. Sign the exact reviewed request on the offline host using Java 21.

```sh
java tools/join-target/JoinTargetReceipt.java request.json signing-key.pk8 --exclusive-and-drained
```

The output is a Base64 signature. Return it with the original allocation ID and
expiration. It grants one admission for the named writer and predecessor revision.
A new writer or a changed outstanding operation requires a fresh request.

Request the allocation before starting the new writer. Preparing a request freezes
dispatch by the previous writer and saves the reviewed bytes in the target owner
record. Reopening that same scope returns the pending request. A failed check leaves
it intact. Successful admission consumes it atomically with the writer assignment.
If it expires, prepare and review a fresh request. Expiration never restores the
previous writer's permission to dispatch.
