package com.sunkafka.delivery;

import com.sunkafka.support.TestEnvironment;
import java.time.Duration;
import java.util.List;

/** Collects evidence repeatedly until the four guarantees hold or the time is up, and returns the last verdict. */
public final class DeliveryChecker {

    private DeliveryChecker() {
    }

    /**
     * Waits for the run to settle (every order processed or dead-lettered, every offset committed) and then judges it. If
     * it does not settle in time, the returned verdict describes exactly what is still missing.
     */
    public static Verdict awaitAndCheck(TestEnvironment env, List<Expectation> expectations, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        Verdict verdict;
        do {
            verdict = DeliveryRules.check(expectations, EvidenceCollector.collect(env, expectations));
            if (verdict.holds()) {
                return verdict;
            }
            pause(300);
        } while (System.nanoTime() < deadline);
        return DeliveryRules.check(expectations, EvidenceCollector.collect(env, expectations));
    }

    private static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
