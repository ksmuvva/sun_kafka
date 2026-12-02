package com.sunkafka;

import static com.sunkafka.support.OrderEvents.uniqueId;
import static com.sunkafka.support.OrderEvents.valid;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.awaitility.Awaitility.await;

import com.sunkafka.delivery.DeliveryChecker;
import com.sunkafka.delivery.Expectation;
import com.sunkafka.delivery.Verdict;
import com.sunkafka.support.HttpTestClient;
import com.sunkafka.support.LinkingStub;
import com.sunkafka.support.ServiceControl;
import com.sunkafka.support.ServiceControl.Service;
import com.sunkafka.support.TestEnvironment;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * T5: PostgreSQL goes away for a while in the middle of a backlog of perfectly good orders. A database error is not the
 * order's fault, so none of these orders may end up on the dead-letter topic (G4), and none may be lost (G1).
 *
 * <p>Skipped unless the run is against real services and {@code TEST_SERVICE_CONTROL} gives permission to stop them.
 */
class DatabaseOutageDeliveryTest extends KafkaE2ETestBase {

    private static final Duration RECOVERY = Duration.ofSeconds(240);

    private Verdict outageOf(Duration down) throws Exception {
        assumeThat(TestEnvironment.get().external()).as("needs real Kafka and PostgreSQL (TEST_KAFKA_BOOTSTRAP ...)").isTrue();
        var control = ServiceControl.fromEnv(System::getenv);
        assumeThat(control).as("needs permission to stop the services (TEST_SERVICE_CONTROL)").isPresent();

        List<Expectation> expected = new ArrayList<>();
        List<String> backlog = new ArrayList<>();
        for (int i = 0; i < 24; i++) {
            var order = valid(uniqueId());
            LinkingStub.delay(order.getOrderId(), 300);
            producer.send(order).join();
            backlog.add(order.getOrderId());
            expected.add(Expectation.processed(order.getOrderId()));
        }
        await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(100)).until(() -> linked(backlog) >= 4);

        control.get().stop(Service.POSTGRES);
        try {
            Thread.sleep(down.toMillis());
        } finally {
            control.get().start(Service.POSTGRES);
        }
        await().atMost(RECOVERY).pollInterval(Duration.ofSeconds(2)).untilAsserted(() ->
                assertThat(new HttpTestClient(httpPort).get("/actuator/health").json().at("/components/db/status").asText())
                        .isEqualTo("UP"));
        return DeliveryChecker.awaitAndCheck(TestEnvironment.get(), expected, RECOVERY);
    }

    private static int linked(List<String> orderIds) {
        return (int) orderIds.stream().filter(id -> !LinkingStub.requestsFor(id).isEmpty()).count();
    }

    @Test
    void aShortDatabaseOutageLosesNothingAndDeadLettersNothing() throws Exception {
        Verdict verdict = outageOf(Duration.ofSeconds(10));
        assertThat(verdict.holds()).as(verdict.describe()).isTrue();
    }

    @Test
    void aLongDatabaseOutageLosesNothingAndDeadLettersNothing() throws Exception {
        Verdict verdict = outageOf(Duration.ofSeconds(150));
        assertThat(verdict.holds()).as(verdict.describe()).isTrue();
    }
}
