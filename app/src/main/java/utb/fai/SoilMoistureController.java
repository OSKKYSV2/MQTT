package utb.fai;

import java.math.BigDecimal;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import utb.fai.API.HumiditySensor;
import utb.fai.API.IrrigationSystem;
import utb.fai.Types.FaultType;

/**
 * Aplikacni logika zarizeni: periodicke odesilani vlhkosti, rizeni zavlahy,
 * automaticke vypnuti zavlahy a hlaseni poruch.
 *
 * Veskera prace (zpracovani prikazu, periodicke mereni i casovac zavlahy) se
 * provadi na jednom vlakne planovace. Sdileny stav (casovace, volani API) tak
 * neni nikdy menen soubezne a neni potreba dalsi synchronizace. Prichozi
 * prikazy se do fronty planovace pouze vlozi, takze zpracovani prikazu nikdy
 * neceka na uplynuti casovace.
 */
public class SoilMoistureController {

    /** Odesilatel odchozich zprav (napr. publikace na MQTT topic). */
    @FunctionalInterface
    public interface MessageSender {
        void send(String message);
    }

    public static final long DEFAULT_HUMIDITY_PERIOD_MS = 10_000;
    public static final long DEFAULT_IRRIGATION_TIMEOUT_MS = 30_000;

    private final HumiditySensor humiditySensor;
    private final IrrigationSystem irrigationSystem;
    private final MessageSender sender;
    private final long humidityPeriodMs;
    private final long irrigationTimeoutMs;
    private final ScheduledExecutorService scheduler;

    // pristupovano pouze z vlakna planovace
    private ScheduledFuture<?> humidityTask;
    private ScheduledFuture<?> irrigationStopTask;

    public SoilMoistureController(HumiditySensor sensor, IrrigationSystem irrigation, MessageSender sender) {
        this(sensor, irrigation, sender, DEFAULT_HUMIDITY_PERIOD_MS, DEFAULT_IRRIGATION_TIMEOUT_MS);
    }

    public SoilMoistureController(HumiditySensor sensor, IrrigationSystem irrigation, MessageSender sender,
            long humidityPeriodMs, long irrigationTimeoutMs) {
        this.humiditySensor = sensor;
        this.irrigationSystem = irrigation;
        this.sender = sender;
        this.humidityPeriodMs = humidityPeriodMs;
        this.irrigationTimeoutMs = irrigationTimeoutMs;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "soil-moisture-controller");
            thread.setDaemon(false);
            return thread;
        });
    }

    /**
     * Spusti periodicke odesilani vlhkosti. Prvni hodnota je odeslana ihned.
     */
    public void start() {
        scheduler.execute(() -> {
            if (humidityTask == null) {
                humidityTask = scheduler.scheduleAtFixedRate(this::safeSendHumidity, 0, humidityPeriodMs,
                        TimeUnit.MILLISECONDS);
            }
        });
    }

    /**
     * Zaradi prijaty prikaz ke zpracovani. Metoda se vraci okamzite.
     */
    public void handleCommand(String command) {
        if (command == null) {
            return;
        }
        String cmd = command.trim();
        scheduler.execute(() -> safely(() -> processCommand(cmd)));
    }

    /**
     * Ukonci planovac (casovace i periodicke mereni).
     */
    public void shutdown() {
        scheduler.shutdownNow();
    }

    // ------------------------------------------------------------------
    // Zpracovani prikazu (bezi na vlakne planovace)
    // ------------------------------------------------------------------

    private void processCommand(String cmd) {
        switch (cmd) {
            case Config.REQUEST_GET_HUMIDITY:
                sendHumidity();
                break;
            case Config.REQUEST_GET_STATUS:
                sendStatus();
                break;
            case Config.REQUEST_START_IRRIGATION:
                startIrrigation();
                break;
            case Config.REQUEST_STOP_IRRIGATION:
                stopIrrigation();
                break;
            default:
                // nezname prikazy jsou ignorovany
                break;
        }
    }

    private void safeSendHumidity() {
        // vyjimka v periodicke uloze by zastavila dalsi planovani -> vzdy odchytit
        safely(this::sendHumidity);
    }

    private void sendHumidity() {
        float value = humiditySensor.readRAWValue();
        if (humiditySensor.hasFault()) {
            sendFault(FaultType.HUMIDITY_SENSOR_FAULT);
            return;
        }
        send(Config.RESPONSE_HUMIDITY + ";" + formatValue(value));
    }

    private void startIrrigation() {
        if (!irrigationSystem.isActive()) {
            irrigationSystem.activate();
            if (irrigationSystem.hasFault() || !irrigationSystem.isActive()) {
                // zmena se nepovedla -> neoznamovat jako uspesnou
                sendFault(FaultType.IRRIGATION_SYSTEM_FAULT);
                return;
            }
        }
        // kazdy (i opakovany) start obnovi casovac automatickeho vypnuti
        scheduleAutoStop();
        sendStatus();
    }

    private void stopIrrigation() {
        if (irrigationSystem.isActive()) {
            irrigationSystem.deactivate();
            if (irrigationSystem.hasFault() || irrigationSystem.isActive()) {
                sendFault(FaultType.IRRIGATION_SYSTEM_FAULT);
                return;
            }
        }
        cancelAutoStop();
        sendStatus();
    }

    private void scheduleAutoStop() {
        cancelAutoStop();
        irrigationStopTask = scheduler.schedule(() -> safely(() -> {
            irrigationStopTask = null;
            stopIrrigation();
        }), irrigationTimeoutMs, TimeUnit.MILLISECONDS);
    }

    private void cancelAutoStop() {
        if (irrigationStopTask != null) {
            irrigationStopTask.cancel(false);
            irrigationStopTask = null;
        }
    }

    private void sendStatus() {
        String state = irrigationSystem.isActive() ? "irrigation_on" : "irrigation_off";
        send(Config.RESPONSE_STATUS + ";" + state);
    }

    private void sendFault(FaultType type) {
        send(Config.RESPONSE_FAULT + ";" + type);
    }

    private void send(String message) {
        sender.send(message);
    }

    private static void safely(Runnable action) {
        try {
            action.run();
        } catch (RuntimeException e) {
            SoilMoistureMQTTClient.log("[controller] Error: " + e);
        }
    }

    /**
     * Hodnota bez prepoctu jako cislo s desetinnou teckou (napr. 20.0), nikdy
     * ve vedecke notaci.
     */
    static String formatValue(float value) {
        String text = Float.toString(value);
        if (text.contains("E")) {
            text = new BigDecimal(text).stripTrailingZeros().toPlainString();
            if (!text.contains(".")) {
                text += ".0";
            }
        }
        return text;
    }
}
