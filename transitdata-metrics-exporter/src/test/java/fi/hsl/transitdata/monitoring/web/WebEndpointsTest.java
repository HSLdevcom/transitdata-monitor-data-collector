package fi.hsl.transitdata.monitoring.web;

import com.sun.net.httpserver.HttpServer;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import static org.assertj.core.api.Assertions.assertThat;

class WebEndpointsTest {

    private final PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    private final HealthEndpoint healthEndpoint = new HealthEndpoint();
    private final HttpClient client = HttpClient.newHttpClient();
    private HttpServer server;

    @BeforeEach
    void startServer() throws Exception {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/liveness", new LivenessEndpoint());
        server.createContext("/health", healthEndpoint);
        server.createContext("/metrics", new MetricsEndpoint(registry));
        server.start();
    }

    @AfterEach
    void stopServer() {
        client.close();
        server.stop(0);
    }

    @Test
    void livenessIsAlwaysOk() throws Exception {
        var response = get("/liveness");

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).isEqualTo("OK");
    }

    @Test
    void healthIsUnavailableUntilMarkedReady() throws Exception {
        var before = get("/health");
        healthEndpoint.markReady();
        var after = get("/health");

        assertThat(before.statusCode()).isEqualTo(503);
        assertThat(before.body()).isEqualTo("Not ready");
        assertThat(after.statusCode()).isEqualTo(200);
        assertThat(after.body()).isEqualTo("Ready");
    }

    @Test
    void healthIsUnavailableAgainAfterClose() throws Exception {
        healthEndpoint.markReady();
        healthEndpoint.close();

        assertThat(get("/health").statusCode()).isEqualTo(503);
    }

    @Test
    void metricsReturnsTheCurrentRegistryContent() throws Exception {
        var counter = registry.counter("test_events_total", "name", "häiriö");
        counter.increment();
        var first = get("/metrics");
        counter.increment();
        var second = get("/metrics");

        assertThat(first.statusCode()).isEqualTo(200);
        assertThat(first.body()).contains("test_events_total{name=\"häiriö\"} 1.0");
        assertThat(second.body()).contains("test_events_total{name=\"häiriö\"} 2.0");
    }

    private HttpResponse<String> get(String path) throws Exception {
        var uri = URI.create("http://" + server.getAddress().getAddress().getHostAddress() + ":"
                + server.getAddress().getPort() + path);
        return client.send(HttpRequest.newBuilder(uri).build(), HttpResponse.BodyHandlers.ofString());
    }
}
