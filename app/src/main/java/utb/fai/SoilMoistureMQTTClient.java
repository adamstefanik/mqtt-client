package utb.fai;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallbackExtended;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import utb.fai.API.HumiditySensor;
import utb.fai.API.IrrigationSystem;
import utb.fai.Types.FaultType;

/**
 * Trida MQTT klienta pro mereni vlhkosti pudy a rizeni zavlazovaciho systemu. 
 * 
 * V teto tride implementuje MQTT klienta
 */
public class SoilMoistureMQTTClient {

    private static final int QOS = 1;
    private static final long HUMIDITY_PERIOD_SECONDS = 10;
    private static final long IRRIGATION_TIMEOUT_SECONDS = 30;

    // MQTT klient pro komunikaci s brokerem
    private MqttClient client;

    // API pro senzory a zavlazovaci system
    private HumiditySensor humiditySensor;
    private IrrigationSystem irrigationSystem;

    // Jedine vlakno pro prikazy i casovace, sdileny stav tak nepotrebuje zamky.
    // Zaroven se nepublikuje z callback vlakna MQTT klienta (hrozil by deadlock).
    private final ScheduledExecutorService worker = Executors.newSingleThreadScheduledExecutor();

    // casovac automatickeho zastaveni zavlahy
    private ScheduledFuture<?> autoStop;

    /**
     * Vytvori instacni tridy MQTT klienta pro mereni vlhkosti pudy a rizeni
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
            client.setCallback(new MqttCallbackExtended() {
                @Override
                public void connectComplete(boolean reconnect, String serverURI) {
                    // po znovupripojeni je nutne obnovit odber
                    if (reconnect) {
                        worker.execute(SoilMoistureMQTTClient.this::subscribe);
                    }
                }

                @Override
                public void connectionLost(Throwable cause) {
                    System.err.println("Connection lost: " + cause.getMessage());
                }

                @Override
                public void messageArrived(String topic, MqttMessage message) {
                    String command = new String(message.getPayload(), StandardCharsets.UTF_8).trim();
                    worker.execute(() -> handleCommand(command));
                }

                @Override
                public void deliveryComplete(IMqttDeliveryToken token) {
                }
            });

            MqttConnectOptions options = new MqttConnectOptions();
            options.setCleanSession(true);
            options.setAutomaticReconnect(true);
            client.connect(options);
        } catch (MqttException e) {
            worker.shutdown();
            throw new IllegalStateException("Cannot connect to broker " + Config.BROKER, e);
        }

        worker.execute(this::subscribe);
        worker.scheduleAtFixedRate(this::sendHumidity, 0, HUMIDITY_PERIOD_SECONDS, TimeUnit.SECONDS);
    }

    private void subscribe() {
        try {
            client.subscribe(Config.TOPIC_IN, QOS);
        } catch (MqttException e) {
            System.err.println("Subscribe failed: " + e.getMessage());
        }
    }

    private void handleCommand(String command) {
        switch (command) {
            case Config.REQUEST_GET_HUMIDITY -> sendHumidity();
            case Config.REQUEST_GET_STATUS -> sendStatus();
            case Config.REQUEST_START_IRRIGATION -> startIrrigation();
            case Config.REQUEST_STOP_IRRIGATION -> stopIrrigation();
            default -> {
                // nezname prikazy se ignoruji
            }
        }
    }

    private void sendHumidity() {
        float value = humiditySensor.readRAWValue();
        if (humiditySensor.hasFault()) {
            sendFault(FaultType.HUMIDITY_SENSOR_FAULT);
        } else {
            publish(Config.RESPONSE_HUMIDITY, String.valueOf(value));
        }
    }

    private void startIrrigation() {
        if (!irrigationSystem.isActive()) {
            irrigationSystem.activate();
        }
        // kazdy start (i opakovany) obnovi casovac, pokud zavlaha bezi
        if (irrigationSystem.isActive()) {
            cancelAutoStop();
            autoStop = worker.schedule(this::stopIrrigation, IRRIGATION_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
        reportIrrigation();
    }

    private void stopIrrigation() {
        if (irrigationSystem.isActive()) {
            irrigationSystem.deactivate();
        }
        if (!irrigationSystem.isActive()) {
            cancelAutoStop();
        }
        reportIrrigation();
    }

    private void cancelAutoStop() {
        if (autoStop != null) {
            autoStop.cancel(false);
            autoStop = null;
        }
    }

    // vysledek zmeny: pri poruse hlasi chybu, jinak aktualni stav
    private void reportIrrigation() {
        if (irrigationSystem.hasFault()) {
            sendFault(FaultType.IRRIGATION_SYSTEM_FAULT);
        } else {
            sendStatus();
        }
    }

    private void sendStatus() {
        publish(Config.RESPONSE_STATUS, irrigationSystem.isActive() ? "irrigation_on" : "irrigation_off");
    }

    private void sendFault(FaultType fault) {
        publish(Config.RESPONSE_FAULT, fault.toString());
    }

    private void publish(String name, String value) {
        try {
            client.publish(Config.TOPIC_OUT, (name + ";" + value).getBytes(StandardCharsets.UTF_8), QOS, false);
        } catch (MqttException e) {
            System.err.println("Publish failed: " + e.getMessage());
        }
    }

}
