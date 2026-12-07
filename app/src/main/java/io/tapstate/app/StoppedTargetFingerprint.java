package io.tapstate.app;

import io.tapstate.core.validation.ValidationValues;
import io.tapstate.spi.store.ValidationRowCursor;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.List;
import java.util.Optional;

/** Fingerprint a complete, uniquely ordered projection while the pairing sort borrows each row. */
final class StoppedTargetFingerprint implements ValidationRowCursor {
    private final ValidationRowCursor input;
    private final List<String> fields;
    private final MessageDigest hash;
    private final DataOutputStream out;
    private long ordinal;
    private boolean complete;

    StoppedTargetFingerprint(ValidationRowCursor input, List<String> fields) {
        this.input = input;
        this.fields = fields;
        try {
            hash = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
        out = new DataOutputStream(new DigestOutputStream(OutputStream.nullOutputStream(), hash));
    }

    @Override public Optional<Row> next() {
        if (complete) return Optional.empty();
        var next = input.next();
        if (next.isEmpty()) {
            complete = true;
            return next;
        }
        var row = next.orElseThrow();
        try {
            if (row.ordinal() != ordinal++) throw ThreeLayerStorePort.refused();
            var values = row.values().fields();
            for (String field : fields) {
                var value = values.get(field);
                // A mixed collection can sample STRING and OBJECT_ID on successive discoveries.
                // Bind the decoded BSON domain and value, independent of that model hint.
                if (value instanceof ValidationValues.Typed typed) {
                    ValidationSpillRows.write(out, typed.logicalType());
                    ValidationSpillRows.write(out, typed.value());
                } else {
                    if (value == null && field.equals("_id")) throw ThreeLayerStorePort.refused();
                    ValidationSpillRows.write(out, null);
                    ValidationSpillRows.write(out, value);
                }
            }
            return next;
        } catch (IOException impossible) {
            row.close();
            throw new IllegalStateException(impossible);
        } catch (RuntimeException | Error failure) {
            row.close();
            throw failure;
        }
    }

    byte[] finish() {
        if (!complete) throw ThreeLayerStorePort.refused();
        return hash.digest();
    }

    @Override public void close() { input.close(); }
}
