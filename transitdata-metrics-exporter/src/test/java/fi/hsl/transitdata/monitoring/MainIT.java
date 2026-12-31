package fi.hsl.transitdata.monitoring;

import com.google.transit.realtime.GtfsRealtime.FeedEntity;
import com.google.transit.realtime.GtfsRealtime.FeedHeader;
import com.google.transit.realtime.GtfsRealtime.FeedMessage;
import com.sun.net.httpserver.HttpServer;
import com.typesafe.config.ConfigFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** Runs the packaged jar as its own process, configured with environment variables as in AKS */
class MainIT {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @TempDir
    private Path tempDir;
    private Process process;

    @AfterEach
    void stopProcess() throws Exception {
        if (process != null) {
            process.destroyForcibly().waitFor();
        }
    }

    @Test
    void listensOnPort8080() {
        assertThat(ConfigFactory.parseResources("application.conf").getInt("port")).isEqualTo(8080);
    }

    @Test
    void exposesMetricsForMqttAndGtfsRtAndStopsCleanly() throws Exception {
        try (var broker = new MosquittoBroker(); var client = HttpClient.newHttpClient()) {
            broker.start();
            var feedServer = startFeedServer();
            try {
                var feedUrl = "http://127.0.0.1:" + feedServer.getAddress().getPort() + "/feed";
                var missingUrl = "http://127.0.0.1:" + feedServer.getAddress().getPort() + "/missing";
                var port = startApplication(
                        Map.of("GTFSRT_URLS", "[\"" + feedUrl + "\", \"" + missingUrl + "\"]", "MQTT_BROKERS",
                                "[{\"address\": \"" + broker.address()
                                        + "\", \"topicFilters\": [\"/hfp/v2/journey/#\"]}]",
                                "MQTT_CLIENT_ID", "main-it"));

                Await.until("ready", TIMEOUT, () -> status(client, port, "/health") == 200);
                assertThat(status(client, port, "/liveness")).isEqualTo(200);

                var brokerTag = "{broker=\"" + broker.address() + "\"";
                Await.until("messages counted", TIMEOUT, () -> {
                    broker.publish("/hfp/v2/journey/ongoing/vp/bus", 1);
                    return metrics(client, port).lines()
                            .anyMatch(line -> line.startsWith(
                                    "mqtt_messages_received_total" + brokerTag + ",topic_filter=\"/hfp/v2/journey/#\"}")
                                    && !line.endsWith(" 0.0"));
                });
                Await.until("feeds polled", TIMEOUT,
                        () -> metrics(client, port).contains("result=\"http_404\",url=\"" + missingUrl + "\"} 1.0")
                                && metrics(client, port).contains("result=\"success\",url=\"" + feedUrl + "\"} 1.0"));

                assertThat(metrics(client, port)).contains("mqtt_connected" + brokerTag + "} 1.0",
                        "mqtt_connection_lost_total" + brokerTag + "} 0.0",
                        "gtfsrt_last_scrape_success{url=\"" + feedUrl + "\"} 1.0",
                        "gtfsrt_last_scrape_success{url=\"" + missingUrl + "\"} 0.0",
                        "gtfsrt_entity_count_sum{url=\"" + feedUrl + "\"} 2.0",
                        "gtfsrt_timestamp_age_seconds_count{url=\"" + feedUrl + "\"} 1", "jvm_memory_used_bytes")
                        .doesNotContain("transitlog_");
            } finally {
                feedServer.stop(0);
            }

            process.destroy();
            assertThat(process.waitFor(20, TimeUnit.SECONDS)).isTrue();
            assertThat(log()).contains("Application started on port", "Application shutdown")
                    .doesNotContain("Failed to close");
        }
    }

    @Test
    void exitsWithAnErrorWhenTheConfigurationIsIncomplete() throws Exception {
        startApplication(Map.of());

        assertThat(process.waitFor(20, TimeUnit.SECONDS)).isTrue();
        assertThat(process.exitValue()).isEqualTo(1);
        assertThat(log()).contains("Application startup failed", "gtfsrt.urls is required");
    }

    private int startApplication(Map<String, String> environment) throws IOException {
        int port;
        try (var socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        // The port cannot be set with an environment variable, so put a copy of the configuration first in the class path
        var configuration = Files.readString(Path.of("src/main/resources/application.conf"));
        assertThat(configuration).contains("port = 8080");
        Files.writeString(tempDir.resolve("application.conf"), configuration.replace("port = 8080", "port = " + port));

        var jar = System.getProperty("app.jar");
        assertThat(jar).as("system property app.jar, set by the failsafe plugin").isNotNull();
        var java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        var builder = new ProcessBuilder(java, "-cp", tempDir + File.pathSeparator + jar,
                "fi.hsl.transitdata.monitoring.Main").redirectErrorStream(true)
                .redirectOutput(tempDir.resolve("application.log").toFile());
        builder.environment().keySet().removeIf(key -> key.matches("(GTFSRT|MQTT|TRANSITLOG)_.*"));
        builder.environment().putAll(environment);
        process = builder.start();
        return port;
    }

    private HttpServer startFeedServer() throws IOException {
        var feed = FeedMessage.newBuilder()
                .setHeader(FeedHeader.newBuilder()
                        .setGtfsRealtimeVersion("2.0")
                        .setTimestamp(Instant.now().getEpochSecond()))
                .addEntity(FeedEntity.newBuilder().setId("1"))
                .addEntity(FeedEntity.newBuilder().setId("2"))
                .build()
                .toByteArray();
        var server = HttpServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0);
        server.createContext("/feed", exchange -> {
            exchange.sendResponseHeaders(200, feed.length);
            try (var body = exchange.getResponseBody()) {
                body.write(feed);
            }
        });
        server.start();
        return server;
    }

    private String log() throws IOException {
        return Files.readString(tempDir.resolve("application.log"));
    }

    private int status(HttpClient client, int port, String path) throws Exception {
        try {
            return get(client, port, path).statusCode();
        } catch (IOException e) {
            assertThat(process.isAlive()).as("application is running, log:\n%s", log()).isTrue();
            return -1;
        }
    }

    private static String metrics(HttpClient client, int port) throws Exception {
        return get(client, port, "/metrics").body();
    }

    private static HttpResponse<String> get(HttpClient client, int port, String path) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path)).build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }
}
