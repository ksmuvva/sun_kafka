package com.sunkafka;

import static com.sunkafka.support.OrderEvents.uniqueId;
import static com.sunkafka.support.OrderEvents.valid;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.awaitility.Awaitility.await;

import com.sunkafka.delivery.DeliveryChecker;
import com.sunkafka.delivery.Expectation;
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
 * T4: the Kafka broker is stopped and started again while the consumer is part-way through a backlog. Each order takes a
 * third of a second to link, so when the broker goes away several orders are done and several are not. Offsets of finished
 * orders may not have been committed, and commits made during the outage fail, so redelivery is expected; what must not
 * happen is a lost order, an order linked under two different keys, or one out of order within its partition.
 *
 * <p>Skipped unless the run is against real services and {@code TEST_SERVICE_CONTROL} gives permission to stop them.
 */
class BrokerRestartTest extends KafkaE2ETestBase {

    private static final Duration RECOVERY = Duration.ofSeconds(180);

    @Test
    void brokerRestartedWhileTheConsumerIsPartWayThroughABacklogLosesNothing() throws Exception {
        assumeThat(TestEnvironment.get().external()).as("needs real Kafka and PostgreSQL (TEST_KAFKA_BOOTSTRAP ...)").isTrue();
        var control = ServiceControl.fromEnv(System::getenv);
        assumeThat(control).as("needs permission to stop the services (TEST_SERVICE_CONTROL)").isPresent();

        List<Expectation> expected = new ArrayList<>();
        List<String> backlog = new ArrayList<>();
        for (int i = 0; i < 30; i++) {
            var order = valid(uniqueId());
            LinkingStub.delay(order.getOrderId(), 300);
            producer.send(order).join();
            backlog.add(order.getOrderId());
            expected.add(Expectation.processed(order.getOrderId()));
        }

        // wait until the consumer is demonstrably part-way: some orders linked, most not yet
        await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(100)).until(() -> linked(backlog) >= 6);
        int linkedBeforeStop = linked(backlog);
        assertThat(linkedBeforeStop).as("the broker must go away while the backlog is only part done").isLessThan(backlog.size());

        control.get().stop(Service.KAFKA);
        try {
            Thread.sleep(8_000); // long enough for the consumer to hit poll and commit errors
        } finally {
            control.get().start(Service.KAFKA);
        }
        await().atMost(RECOVERY).pollInterval(Duration.ofSeconds(2)).untilAsserted(() ->
                assertThat(new HttpTestClient(httpPort).get("/actuator/health").json().at("/components/kafka/status").asText())
                        .isEqualTo("UP"));

        // orders produced after the restart too: the whole pipeline is back
        for (int i = 0; i < 5; i++) {
            var order = valid(uniqueId());
            producer.send(order).join();
            expected.add(Expectation.processed(order.getOrderId()));
        }

        var verdict = DeliveryChecker.awaitAndCheck(TestEnvironment.get(), expected, RECOVERY);
        assertThat(verdict.holds()).as(verdict.describe()).isTrue();
    }

    private static int linked(List<String> orderIds) {
        return (int) orderIds.stream().filter(id -> !LinkingStub.requestsFor(id).isEmpty()).count();
    }
}
