// Match the factory symbol used by the already compiled transport, only in the test JVM.
package org.apache.http.impl.client;

public final class HttpClients {
    private static CloseableHttpClient responseClient;

    public static void use(CloseableHttpClient client) {
        responseClient = client;
    }

    public static HttpClientBuilder custom() {
        return new HttpClientBuilder() {
            @Override public CloseableHttpClient build() {
                if (responseClient == null) throw new AssertionError("Missing offline client");
                return responseClient;
            }
        };
    }
}
