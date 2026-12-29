package io.tapstate.ci;

import org.eclipse.aether.spi.connector.transport.http.HttpTransporterException;

final class ResolverHttp {
    static int status(Exception failure) {
        return failure instanceof HttpTransporterException http ? http.getStatusCode() : -1;
    }

    static Exception failure(int status) {
        return new HttpTransporterException(status);
    }
}
