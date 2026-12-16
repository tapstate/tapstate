package io.tapstate.control.restapi;

import io.tapstate.control.core.ConnectorCatalogView;
import io.tapstate.control.core.ConnectorIcon;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.context.request.WebRequest;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * Anonymous image projection for the connector picker. Only the icon bytes of a connector already
 * registered in the catalog are exposed; the authenticated connector REST surface remains unchanged.
 */
@Controller
class ConnectorIconController {

    private final ConnectorCatalogView catalogView;

    ConnectorIconController(ConnectorCatalogView catalogView) {
        this.catalogView = catalogView;
    }

    @GetMapping("/connector-icons/{id}")
    ResponseEntity<byte[]> icon(@PathVariable("id") String id, WebRequest request) {
        return catalogView.icon(id)
                .map(icon -> iconResponse(icon, request))
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    private static ResponseEntity<byte[]> iconResponse(ConnectorIcon icon, WebRequest request) {
        byte[] bytes = icon.bytes();
        String etag = contentEtag(icon.mediaType(), bytes);
        if (request.checkNotModified(etag)) {
            return ResponseEntity.status(HttpStatus.NOT_MODIFIED)
                    .cacheControl(StaticImageCacheControlFilter.UNVERSIONED_IMAGE_CACHE)
                    .eTag(etag)
                    .build();
        }
        return ResponseEntity.ok()
                .cacheControl(StaticImageCacheControlFilter.UNVERSIONED_IMAGE_CACHE)
                .eTag(etag)
                .contentType(MediaType.parseMediaType(icon.mediaType()))
                .body(bytes);
    }

    private static String contentEtag(String mediaType, byte[] bytes) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            digest.update(mediaType.getBytes(StandardCharsets.UTF_8));
            digest.update((byte) 0);
            digest.update(bytes);
            return "\"" + HexFormat.of().formatHex(digest.digest()) + "\"";
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 digest is unavailable", impossible);
        }
    }
}
