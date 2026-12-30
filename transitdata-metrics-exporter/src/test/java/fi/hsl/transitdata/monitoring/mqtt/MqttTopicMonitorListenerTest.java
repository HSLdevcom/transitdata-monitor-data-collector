package fi.hsl.transitdata.monitoring.mqtt;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MqttTopicMonitorListenerTest {

    private static final String BROKER = "tcp://localhost:1883";

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();

    @Test
    void registersAllMetricsWithZeroBeforeConnecting() {
        listener(List.of("/hfp/v2/journey/#", "gtfsrt/v2/fi/hsl/tu"));

        assertThat(registry.get("mqtt_connected").tag("broker", BROKER).gauge().value()).isZero();
        assertThat(registry.get("mqtt_connection_lost").tag("broker", BROKER).counter().count()).isZero();
        assertThat(received("/hfp/v2/journey/#")).isZero();
        assertThat(received("gtfsrt/v2/fi/hsl/tu")).isZero();
        assertThat(received("unknown")).isZero();
    }

    @Test
    void countsAMessageForEveryMatchingFilter() {
        // The same overlap exists in the dev and prod configuration
        var listener = listener(
                List.of("/hfp/v2/journey/#", "/hfp/v2/journey/ongoing/+/ferry/#", "/hfp/v2/journey/ongoing/+/metro/#"));

        listener.messageArrived("/hfp/v2/journey/ongoing/vp/ferry/60/1", new MqttMessage());
        listener.messageArrived("/hfp/v2/journey/ongoing/vp/bus/22/1", new MqttMessage());

        assertThat(received("/hfp/v2/journey/#")).isEqualTo(2);
        assertThat(received("/hfp/v2/journey/ongoing/+/ferry/#")).isEqualTo(1);
        assertThat(received("/hfp/v2/journey/ongoing/+/metro/#")).isZero();
        assertThat(received("unknown")).isZero();
    }

    @Test
    void countsAMessageThatMatchesNoFilterAsUnknown() {
        var listener = listener(List.of("/hfp/v2/journey/#"));

        listener.messageArrived("/other/topic", new MqttMessage());

        assertThat(received("unknown")).isEqualTo(1);
        assertThat(received("/hfp/v2/journey/#")).isZero();
    }

    @Test
    void countsLostConnectionsWithAndWithoutACause() {
        var listener = listener(List.of("/hfp/v2/journey/#"));

        listener.connectionLost(new RuntimeException("broker went away"));
        listener.connectionLost(null);

        assertThat(registry.get("mqtt_connection_lost").tag("broker", BROKER).counter().count()).isEqualTo(2);
    }

    @Test
    void closeBeforeConnectingDoesNothing() {
        var listener = listener(List.of("/hfp/v2/journey/#"));

        assertThatCode(listener::close).doesNotThrowAnyException();
    }

    @Test
    void rejectsAnInvalidBrokerAddress() {
        assertThatThrownBy(() -> new MqttTopicMonitorListener("not-a-uri", "test", List.of("a"), Duration.ofSeconds(1),
                Duration.ofSeconds(1), 0, registry)).isInstanceOf(IllegalArgumentException.class);
    }

    private MqttTopicMonitorListener listener(List<String> topicFilters) {
        return new MqttTopicMonitorListener(BROKER, "test", topicFilters, Duration.ofSeconds(5), Duration.ofSeconds(5),
                0, registry);
    }

    private double received(String topicFilter) {
        return registry.get("mqtt_messages_received_total")
                .tag("broker", BROKER)
                .tag("topic_filter", topicFilter)
                .counter()
                .count();
    }
}
