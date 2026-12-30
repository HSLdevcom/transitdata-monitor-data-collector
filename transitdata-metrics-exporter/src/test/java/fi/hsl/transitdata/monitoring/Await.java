package fi.hsl.transitdata.monitoring;

import java.time.Duration;
import java.util.concurrent.Callable;

public final class Await {

    private Await() {
    }

    public static void until(String description, Duration timeout, Callable<Boolean> condition) throws Exception {
        var deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.call()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Not reached within " + timeout + ": " + description);
            }
            Thread.sleep(50);
        }
    }
}
