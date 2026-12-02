package com.sunkafka;

import static com.sunkafka.support.OrderEvents.uniqueId;
import static com.sunkafka.support.OrderEvents.valid;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.awaitility.Awaitility.await;

import com.sunkafka.delivery.DeliveryChecker;
import com.sunkafka.delivery.Expectation;
import com.sunkafka.support.HttpTestClient;
import com.sunkafka.support.ServiceControl;
import com.sunkafka.support.ServiceControl.Service;
import com.sunkafka.support.TestEnvironment;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Stops and starts the real Kafka and PostgreSQL and checks that the running application notices (its health endpoint goes
 * DOWN) and recovers (UP again, and a new order is processed with all four delivery guarantees intact).
 *
 * <p>Skipped unless the run is against real services AND {@code TEST_SERVICE_CONTROL} gave permission to stop them (see
 * {@link ServiceControl}); the services are always started again, even when an assertion fails.
 */
class ServiceOutageTest extends KafkaE2ETestBase {

    private static final Duration OUTAGE = Duration.ofSeconds(90);
    private static final Duration RECOVERY = Duration.ofSeconds(180);

    private ServiceControl control() {
        assumeThat(TestEnvironment.get().external()).as("needs real Kafka and PostgreSQL (TEST_KAFKA_BOOTSTRAP ...)").isTrue();
        var control = ServiceControl.fromEnv(System::getenv);
        assumeThat(control).as("needs permission to stop the services (TEST_SERVICE_CONTROL)").isPresent();
        return control.get();
    }

    private String componentStatus(String component) {
        return new HttpTestClient(httpPort).get("/actuator/health").json().at("/components/" + component + "/status").asText();
    }

    private void outageAndRecovery(Service service, String component) {
        ServiceControl control = control();
        assertThat(componentStatus(component)).as("healthy before the outage").isEqualTo("UP");

        control.stop(service);
        try {
            await().atMost(OUTAGE).pollInterval(Duration.ofSeconds(1)).untilAsserted(() ->
                    assertThat(componentStatus(component)).as("the health endpoint notices the outage").isEqualTo("DOWN"));
        } finally {
            control.start(service);
        }
        await().atMost(RECOVERY).pollInterval(Duration.ofSeconds(2)).untilAsserted(() ->
                assertThat(componentStatus(component)).as("the health endpoint sees it come back").isEqualTo("UP"));

        // the whole pipeline works again, not just the health check
        var order = valid(uniqueId());
        producer.send(order).join();
        var verdict = DeliveryChecker.awaitAndCheck(TestEnvironment.get(), List.of(Expectation.processed(order.getOrderId())), RECOVERY);
        assertThat(verdict.holds()).as(verdict.describe()).isTrue();
    }

    @Test
    void kafkaCanBeStoppedAndStartedAndTheApplicationRecovers() {
        outageAndRecovery(Service.KAFKA, "kafka");
    }

    @Test
    void postgresCanBeStoppedAndStartedAndTheApplicationRecovers() {
        outageAndRecovery(Service.POSTGRES, "db");
    }
}
