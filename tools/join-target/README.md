# Offline Join target receipts

The target administrator controls a dedicated Ed25519 signing key. Install only the
corresponding public key in the trusted runtime. Never accept a public key from the
pipeline or its receipt. Keep the private PKCS#8 DER file on the offline signing host.

Configure `tapstate.join.target-public-key` on each runtime member with the Base64
encoding of the Ed25519 X.509 SubjectPublicKeyInfo DER. Use the normal authenticated
Pipeline write permission for both POST operations. Both record an audit attempt.
Keep the pipeline stopped during the exchange.

Send JSON to `/api/pipelines/{id}:request-join-target`. For example, replace the
expiration below with the intended deadline in Unix seconds.

```json
{"step":"joined","node":"out","destination":"server/database/orders","principal":"orders-only","allocation":"dedicated","expiresAt":1800000000}
```

Use the Join step ID and the sync node ID. The destination is the canonical
physical allocation identifier agreed with the administrator. Extract the
`statement` string from the response into `request.json` without formatting
or re-encoding its contents. Re-export returns the same statement until expiry.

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

Send the Base64 output to `/api/pipelines/{id}:submit-join-receipt` as JSON.

```json
{"step":"joined","node":"out","destination":"server/database/orders","principal":"orders-only","signature":"<Base64 output>"}
```

HTTP 204 confirms storage of the verified signature. The ordinary start request
stays unchanged. The receipt grants one admission for the named writer and predecessor revision.
A new writer or a changed outstanding operation requires a fresh request.

Request the allocation before starting the new writer. Preparing a request freezes
dispatch by the previous writer and saves the reviewed bytes in the target owner
record. Reopening that same scope returns the pending request. A failed check leaves
it intact. Successful admission consumes it atomically with the writer assignment.
If it expires, prepare and review a fresh request. Expiration never restores the
previous writer's permission to dispatch.
