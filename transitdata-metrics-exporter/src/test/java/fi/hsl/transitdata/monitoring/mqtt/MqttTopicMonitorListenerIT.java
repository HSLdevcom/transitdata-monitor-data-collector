package fi.hsl.transitdata.monitoring.mqtt;

import fi.hsl.transitdata.monitoring.Await;
import fi.hsl.transitdata.monitoring.MosquittoBroker;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class MqttTopicMonitorListenerIT {

    private static final MosquittoBroker BROKER = new MosquittoBroker();
    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final String prefix = "/test/" + UUID.randomUUID();
    private TcpProxy proxy;
    private MqttTopicMonitorListener listener;

    @BeforeAll
    static void startBroker() {
        BROKER.start();
    }

    @AfterAll
    static void stopBroker() {
        BROKER.stop();
    }

    @BeforeEach
    void createProxy() throws Exception {
        proxy = new TcpProxy(BROKER.getHost(), BROKER.port());
    }

    @AfterEach
    void close() throws Exception {
        if (listener != null) {
            listener.close();
        }
        proxy.close();
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    void subscribesAndCountsReceivedMessages(int qos) throws Exception {
        proxy.open();
        startListener(qos);
        awaitSubscribed();
        var before = received("/journey/#");

        BROKER.publish(prefix + "/journey/bus", 5);
        BROKER.publish(prefix + "/other", 3);
        BROKER.publish(prefix + "/feed", 2);

        Await.until("feed messages", TIMEOUT, () -> received("/feed") == 2);
        assertThat(received("/journey/#") - before).isEqualTo(5);
        assertThat(unknown()).isZero();
        assertThat(connected()).isEqualTo(1);
        assertThat(connectionsLost()).isZero();
    }

    @Test
    void reconnectsAndSubscribesAgainAfterALostConnection() throws Exception {
        proxy.open();
        startListener(0);
        awaitSubscribed();

        proxy.close();
        Await.until("connection lost", TIMEOUT, () -> connected() == 0 && connectionsLost() == 1);

        proxy.open();
        Await.until("reconnected", TIMEOUT, () -> connected() == 1);
        awaitSubscribed();
        assertThat(connectionsLost()).isEqualTo(1);
    }

    /**
     * Documents the current behaviour: Paho reconnects automatically only after the first successful
     * connection. If the broker is down when the exporter starts, it stays disconnected until a restart.
     */
    @Test
    void doesNotRetryWhenTheFirstConnectionFails() throws Exception {
        startListener(0);
        Thread.sleep(1000);

        proxy.open();
        Thread.sleep(5000);

        assertThat(connected()).isZero();
        assertThat(connectionsLost()).isZero();
    }

    @Test
    void closeDisconnectsFromTheBroker() throws Exception {
        proxy.open();
        startListener(0);
        awaitSubscribed();

        listener.close();

        Await.until("disconnected", TIMEOUT, () -> connected() == 0);
        assertThat(connectionsLost()).isZero();
    }

    private void startListener(int qos) {
        listener = new MqttTopicMonitorListener(proxy.address(), "listener-" + UUID.randomUUID(),
                List.of(prefix + "/journey/#", prefix + "/feed"), Duration.ofSeconds(5), Duration.ofSeconds(5), qos,
                registry);
        listener.start();
    }

    /** The gauge shows connected before the subscription is active, so publish until a message arrives */
    private void awaitSubscribed() throws Exception {
        var before = received("/journey/#");
        Await.until("subscribed", TIMEOUT, () -> {
            BROKER.publish(prefix + "/journey/probe", 1);
            Thread.sleep(100);
            return received("/journey/#") > before;
        });
        // Let probes that are still on their way arrive before the test counts messages
        Thread.sleep(500);
    }

    private double connected() {
        return registry.get("mqtt_connected").gauge().value();
    }

    private double connectionsLost() {
        return registry.get("mqtt_connection_lost").counter().count();
    }

    private double received(String topic) {
        return registry.get("mqtt_messages_received_total").tag("topic_filter", prefix + topic).counter().count();
    }

    private double unknown() {
        return registry.get("mqtt_messages_received_total").tag("topic_filter", "unknown").counter().count();
    }
}
