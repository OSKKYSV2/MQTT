package utb.fai;

import java.nio.charset.StandardCharsets;

import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;

import utb.fai.API.HumiditySensor;
import utb.fai.API.IrrigationSystem;

/**
 * Trida MQTT klienta pro mereni vhlkosti pudy a rizeni zavlazovaciho systemu.
 *
 * V teto tride implementuje MQTT klienta
 */
public class SoilMoistureMQTTClient {

    private static final int QOS = 1;
    private static final long CONNECT_RETRY_DELAY_MS = 1000;

    // MQTT klient pro komunikaci s brokerem
    private MqttClient client;

    // API pro senzory a zavlazovaci system
    private HumiditySensor humiditySensor;
    private IrrigationSystem irrigationSystem;

    // aplikacni logika (mereni, zavlaha, casovace)
    private SoilMoistureController controller;

    /**
     * Vytvori instacni tridy MQTT klienta pro mereni vhlkosti pudy a rizeni
     * zavlazovaciho systemu
     *
     * @param sensor     Senzor vlhkosti
     * @param irrigation Zarizeni pro zavlahu pudy
     */
    public SoilMoistureMQTTClient(HumiditySensor sensor, IrrigationSystem irrigation) {
        this.humiditySensor = sensor;
        this.irrigationSystem = irrigation;
    }

    /**
     * Metoda pro spusteni klienta
     */
    public void start() {
        try {
            client = new MqttClient(Config.BROKER, Config.CLIENT_ID, new MemoryPersistence());
        } catch (MqttException e) {
            log("[mqtt] Unable to create client: " + e.getMessage());
            return;
        }

        controller = new SoilMoistureController(humiditySensor, irrigationSystem, this::publish);

        client.setCallback(new MqttCallback() {
            @Override
            public void connectionLost(Throwable cause) {
                log("[mqtt] Connection lost: " + cause);
            }

            @Override
            public void messageArrived(String topic, MqttMessage message) {
                // zpracovani probiha mimo vlakno Paho klienta (neblokuje prijem dalsich zprav)
                controller.handleCommand(new String(message.getPayload(), StandardCharsets.UTF_8));
            }

            @Override
            public void deliveryComplete(IMqttDeliveryToken token) {
            }
        });

        MqttConnectOptions options = new MqttConnectOptions();
        options.setCleanSession(true);

        connect(options);

        try {
            client.subscribe(Config.TOPIC_IN, QOS);
        } catch (MqttException e) {
            log("[mqtt] Unable to subscribe " + Config.TOPIC_IN + ": " + e.getMessage());
        }

        // prvni hodnota vlhkosti ihned po pripojeni, pak kazdych 10 s
        controller.start();

        Runtime.getRuntime().addShutdownHook(new Thread(this::stop, "mqtt-shutdown"));
    }

    /**
     * Ukonci klienta a odpoji se od brokeru.
     */
    public void stop() {
        if (controller != null) {
            controller.shutdown();
        }
        try {
            if (client != null && client.isConnected()) {
                client.disconnect();
            }
        } catch (MqttException e) {
            log("[mqtt] Disconnect failed: " + e.getMessage());
        }
    }

    /**
     * Pripojeni k brokeru; pokud broker jeste nebezi, pokus se opakuje.
     */
    private void connect(MqttConnectOptions options) {
        while (true) {
            try {
                client.connect(options);
                log("[mqtt] Connected to " + Config.BROKER);
                return;
            } catch (MqttException e) {
                log("[mqtt] Connection to " + Config.BROKER + " failed: " + e.getMessage()
                        + ", retrying...");
                try {
                    Thread.sleep(CONNECT_RETRY_DELAY_MS);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    /**
     * Odesle zpravu na vystupni topic.
     */
    private void publish(String message) {
        try {
            if (client == null || !client.isConnected()) {
                log("[mqtt] Not connected, message dropped: " + message);
                return;
            }
            MqttMessage mqttMessage = new MqttMessage(message.getBytes(StandardCharsets.UTF_8));
            mqttMessage.setQos(QOS);
            client.publish(Config.TOPIC_OUT, mqttMessage);
            log("[mqtt] Sent: " + message);
        } catch (MqttException e) {
            log("[mqtt] Publish failed (" + message + "): " + e.getMessage());
        }
    }

    /**
     * Logovani na standardni vystup. Zamerne se nepouziva System.err: pokud
     * nadrazeny proces (napr. testovaci nastroj) chybovy vystup prubezne necte,
     * zaplni se jeho buffer a zapis by zablokoval vlakno klienta.
     */
    static void log(String text) {
        System.out.println(text);
    }

}
