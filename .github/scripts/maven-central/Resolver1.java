package io.tapstate.ci;

import org.apache.http.client.HttpResponseException;

final class ResolverHttp {
    static int status(Exception failure) {
        return failure instanceof HttpResponseException http ? http.getStatusCode() : -1;
    }

    static Exception failure(int status) {
        return new HttpResponseException(status, "Maven Central after mirror HTTP 404");
    }
}
