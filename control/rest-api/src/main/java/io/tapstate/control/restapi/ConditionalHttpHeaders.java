package io.tapstate.control.restapi;

import org.springframework.http.CacheControl;
import org.springframework.http.ResponseEntity;

import java.net.URI;

/**
 * Shared response builders for conditional-write resources that carry strong ETags.
 *
 * <p>Setting {@code no-store, no-transform} prevents caching and instructs RFC-compliant
 * intermediaries not to re-encode the representation and mutate its strong ETag.
 */
final class ConditionalHttpHeaders {

    private static final CacheControl NO_STORE_NO_TRANSFORM = CacheControl.noStore().noTransform();

    private ConditionalHttpHeaders() {
    }

    static <T> ResponseEntity<T> ok(String etag, T body) {
        return ResponseEntity.ok()
                .cacheControl(NO_STORE_NO_TRANSFORM)
                .eTag(etag)
                .body(body);
    }

    static <T> ResponseEntity<T> created(URI location, String etag, T body) {
        return ResponseEntity.created(location)
                .cacheControl(NO_STORE_NO_TRANSFORM)
                .eTag(etag)
                .body(body);
    }
}
