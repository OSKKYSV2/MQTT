package utb.fai;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import utb.fai.API.HumiditySensor;
import utb.fai.API.IrrigationSystem;

class SoilMoistureControllerTest {

    /** Dostatecne dlouha perioda, aby periodicke mereni nerusilo testy prikazu. */
    private static final long LONG_PERIOD = 60_000;

    private final FakeSensor sensor = new FakeSensor();
    private final FakeIrrigation irrigation = new FakeIrrigation();
    private final BlockingQueue<String> messages = new LinkedBlockingQueue<>();
    private SoilMoistureController controller;

    @AfterEach
    void tearDown() {
        if (controller != null) {
            controller.shutdown();
        }
    }

    private SoilMoistureController create(long humidityPeriodMs, long irrigationTimeoutMs) {
        controller = new SoilMoistureController(sensor, irrigation, messages::add, humidityPeriodMs,
                irrigationTimeoutMs);
        return controller;
    }

    private String next() throws InterruptedException {
        String msg = messages.poll(2, TimeUnit.SECONDS);
        assertNotNull(msg, "Expected a message but none arrived");
        return msg;
    }

    private void assertNoMessage(long millis) throws InterruptedException {
        assertNull(messages.poll(millis, TimeUnit.MILLISECONDS), "No message was expected");
    }

    // ------------------------------------------------------------------ vlhkost

    @Test
    void sendsHumidityImmediatelyAndThenPeriodically() throws Exception {
        sensor.value = 20.0f;
        create(300, LONG_PERIOD).start();

        long t0 = System.nanoTime();
        assertEquals("humidity;20.0", next());
        assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0) < 250, "First value must be sent at once");

        sensor.value = 21.5f;
        assertEquals("humidity;21.5", next());
        assertEquals("humidity;21.5", next());
    }

    @Test
    void getHumidityRespondsImmediately() throws Exception {
        sensor.value = 33.25f;
        SoilMoistureController c = create(LONG_PERIOD, LONG_PERIOD);
        c.start();
        assertEquals("humidity;33.25", next());

        sensor.value = 34.0f;
        c.handleCommand("get-humidity");
        assertEquals("humidity;34.0", next());
        assertNoMessage(200);
    }

    @Test
    void sensorFaultSendsFaultInsteadOfValue() throws Exception {
        sensor.fault = true;
        SoilMoistureController c = create(LONG_PERIOD, LONG_PERIOD);
        c.start();
        assertEquals("fault;HUMIDITY_SENSOR", next());

        c.handleCommand("get-humidity");
        assertEquals("fault;HUMIDITY_SENSOR", next());
        assertNoMessage(200);
    }

    @Test
    void humidityIsFormattedWithDecimalPoint() {
        assertEquals("20.0", SoilMoistureController.formatValue(20.0f));
        assertEquals("0.0", SoilMoistureController.formatValue(0.0f));
        assertEquals("100.0", SoilMoistureController.formatValue(100.0f));
        assertEquals("0.0001", SoilMoistureController.formatValue(0.0001f));
    }

    // ------------------------------------------------------------------ zavlaha

    @Test
    void getStatusReportsCurrentState() throws Exception {
        SoilMoistureController c = create(LONG_PERIOD, LONG_PERIOD);
        c.handleCommand("get-status");
        assertEquals("status;irrigation_off", next());

        irrigation.active = true;
        c.handleCommand("get-status");
        assertEquals("status;irrigation_on", next());
    }

    @Test
    void startAndStopIrrigation() throws Exception {
        SoilMoistureController c = create(LONG_PERIOD, LONG_PERIOD);

        c.handleCommand("start-irrigation");
        assertEquals("status;irrigation_on", next());
        assertTrue(irrigation.active);

        c.handleCommand("stop-irrigation");
        assertEquals("status;irrigation_off", next());
        assertFalse(irrigation.active);
    }

    @Test
    void repeatedCommandsReportCurrentState() throws Exception {
        SoilMoistureController c = create(LONG_PERIOD, LONG_PERIOD);

        c.handleCommand("stop-irrigation");
        assertEquals("status;irrigation_off", next());
        assertEquals(0, irrigation.deactivateCalls, "Inactive irrigation does not need to be deactivated");

        c.handleCommand("start-irrigation");
        c.handleCommand("start-irrigation");
        assertEquals("status;irrigation_on", next());
        assertEquals("status;irrigation_on", next());
        assertEquals(1, irrigation.activateCalls, "Running irrigation does not need to be activated again");
    }

    @Test
    void irrigationStopsAutomaticallyAfterTimeout() throws Exception {
        SoilMoistureController c = create(LONG_PERIOD, 500);

        c.handleCommand("start-irrigation");
        assertEquals("status;irrigation_on", next());

        assertNoMessage(300);
        assertTrue(irrigation.active);

        assertEquals("status;irrigation_off", next());
        assertFalse(irrigation.active);
    }

    @Test
    void anotherStartRestartsTheTimer() throws Exception {
        SoilMoistureController c = create(LONG_PERIOD, 1000);

        c.handleCommand("start-irrigation");
        assertEquals("status;irrigation_on", next());
        Thread.sleep(600);

        c.handleCommand("start-irrigation");
        assertEquals("status;irrigation_on", next());

        // puvodni casovac by vyprsel ~400 ms po druhem startu, nesmi se tak stat
        assertNoMessage(700);
        assertTrue(irrigation.active);

        assertEquals("status;irrigation_off", next());
        assertFalse(irrigation.active);
    }

    @Test
    void manualStopCancelsTheTimer() throws Exception {
        SoilMoistureController c = create(LONG_PERIOD, 400);

        c.handleCommand("start-irrigation");
        assertEquals("status;irrigation_on", next());
        c.handleCommand("stop-irrigation");
        assertEquals("status;irrigation_off", next());

        assertNoMessage(700);
        assertEquals(1, irrigation.deactivateCalls);
    }

    @Test
    void commandsAreNotBlockedByTimer() throws Exception {
        SoilMoistureController c = create(LONG_PERIOD, 30_000);

        c.handleCommand("start-irrigation");
        assertEquals("status;irrigation_on", next());

        long t0 = System.nanoTime();
        c.handleCommand("get-status");
        assertEquals("status;irrigation_on", next());
        assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0) < 500);
    }

    // ------------------------------------------------------------------ poruchy

    @Test
    void failedActivationReportsFault() throws Exception {
        irrigation.failNext = true;
        SoilMoistureController c = create(LONG_PERIOD, LONG_PERIOD);

        c.handleCommand("start-irrigation");
        assertEquals("fault;IRRIGATION_SYSTEM", next());
        assertNoMessage(200);
        assertFalse(irrigation.active);
    }

    @Test
    void failedDeactivationReportsFault() throws Exception {
        SoilMoistureController c = create(LONG_PERIOD, LONG_PERIOD);
        c.handleCommand("start-irrigation");
        assertEquals("status;irrigation_on", next());

        irrigation.failNext = true;
        c.handleCommand("stop-irrigation");
        assertEquals("fault;IRRIGATION_SYSTEM", next());
        assertNoMessage(200);
        assertTrue(irrigation.active);
    }

    @Test
    void failedAutomaticStopReportsFault() throws Exception {
        SoilMoistureController c = create(LONG_PERIOD, 300);
        c.handleCommand("start-irrigation");
        assertEquals("status;irrigation_on", next());

        irrigation.failNext = true;
        assertEquals("fault;IRRIGATION_SYSTEM", next());
        assertTrue(irrigation.active);
    }

    @Test
    void unknownCommandsAreIgnored() throws Exception {
        SoilMoistureController c = create(LONG_PERIOD, LONG_PERIOD);
        c.handleCommand("hello");
        c.handleCommand("");
        c.handleCommand(null);
        c.handleCommand(" get-status \n");
        assertEquals("status;irrigation_off", next());
        assertNoMessage(200);
    }

    // ------------------------------------------------------------------ testovaci implementace API

    private static class FakeSensor implements HumiditySensor {
        volatile float value = 20.0f;
        volatile boolean fault = false;

        @Override
        public float readRAWValue() {
            return fault ? -1 : value;
        }

        @Override
        public boolean hasFault() {
            return fault;
        }
    }

    private static class FakeIrrigation implements IrrigationSystem {
        volatile boolean active = false;
        volatile boolean fault = false;
        volatile boolean failNext = false;
        volatile int activateCalls = 0;
        volatile int deactivateCalls = 0;

        @Override
        public boolean isActive() {
            return active;
        }

        @Override
        public void activate() {
            activateCalls++;
            if (fault) {
                return;
            }
            if (failNext) {
                fault = true;
                return;
            }
            active = true;
        }

        @Override
        public void deactivate() {
            deactivateCalls++;
            if (fault) {
                return;
            }
            if (failNext) {
                fault = true;
                return;
            }
            active = false;
        }

        @Override
        public boolean hasFault() {
            return fault;
        }
    }
}
