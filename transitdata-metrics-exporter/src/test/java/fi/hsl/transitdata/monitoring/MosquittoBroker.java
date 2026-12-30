package fi.hsl.transitdata.monitoring;

import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

import java.util.UUID;

/** A real MQTT broker for the integration tests */
public class MosquittoBroker extends GenericContainer<MosquittoBroker> {

    private static final int MQTT_PORT = 1883;

    public MosquittoBroker() {
        super(DockerImageName.parse("eclipse-mosquitto:2.0.20"));
        withExposedPorts(MQTT_PORT);
        withCommand("mosquitto", "-c", "/mosquitto-no-auth.conf");
        waitingFor(Wait.forListeningPort());
    }

    public int port() {
        return getMappedPort(MQTT_PORT);
    }

    public String address() {
        return "tcp://" + getHost() + ":" + port();
    }

    public void publish(String topic, int count) throws MqttException {
        try (var client = new MqttClient(address(), "publisher-" + UUID.randomUUID(), new MemoryPersistence())) {
            client.connect();
            for (int i = 0; i < count; i++) {
                client.publish(topic, "test".getBytes(), 1, false);
            }
            client.disconnect();
        }
    }
}
