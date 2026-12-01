package karate;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.intuit.karate.Results;
import com.intuit.karate.Runner;
import org.junit.jupiter.api.Test;

/** Runs every feature file under src/test/resources/features. HTML report: build/karate-reports/karate-summary.html */
class KarateRunner {

    @Test
    void runAllFeatures() {
        // one thread: scenarios that share a Kafka topic or a database must not overlap
        Results results = Runner.path("classpath:features")
                .reportDir("build/karate-reports")
                .parallel(1);
        assertEquals(0, results.getFailCount(), results.getErrorMessages());
    }
}
