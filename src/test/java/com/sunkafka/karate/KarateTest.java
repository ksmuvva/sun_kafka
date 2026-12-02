package com.sunkafka.karate;

import static org.assertj.core.api.Assertions.assertThat;

import com.intuit.karate.Results;
import com.intuit.karate.Runner;
import com.sunkafka.support.TestEnvironment;
import org.junit.jupiter.api.Test;

/**
 * Proof of concept: Karate (Gherkin-style API tests) against the real running application.
 * The shared test environment starts the app on a random HTTP port with an embedded Kafka broker; this test hands
 * that port to Karate and runs every feature under {@code src/test/resources/karate}. Karate drives the HTTP API
 * and, through {@link KafkaSupport}, Kafka itself.
 * Reports: target/karate-reports/karate-summary.html
 */
class KarateTest {

    @Test
    void karateFeatures() {
        TestEnvironment env = TestEnvironment.get();
        KafkaSupport.init(env.brokers(), env.schemaRegistryUrl());
        System.setProperty("karate.baseUrl", "http://localhost:" + env.httpPort());

        // one thread: scenarios share one fake linking service, so they must not overlap
        Results results = Runner.path("classpath:karate").parallel(1);

        assertThat(results.getFailCount()).as(results.getErrorMessages()).isZero();
        assertThat(results.getScenariosTotal()).isGreaterThan(0);
    }
}
