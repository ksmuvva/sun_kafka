package com.sunkafka;

import static com.sunkafka.support.OrderEvents.uniqueId;
import static com.sunkafka.support.OrderEvents.valid;
import static com.sunkafka.support.OrderEvents.withAmount;
import static org.assertj.core.api.Assertions.assertThat;

import com.sunkafka.delivery.DeliveryChecker;
import com.sunkafka.delivery.Expectation;
import com.sunkafka.karate.KafkaSupport;
import com.sunkafka.support.LinkingStub;
import com.sunkafka.support.TestEnvironment;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * A mixed workload (good orders spread over the partitions, bad orders, linking failures that are permanent, temporary
 * and exhausted, and a message that is not Avro) judged against the four delivery guarantees using evidence taken from
 * Kafka, the linking service and the database. Runs on the embedded stand-ins and, with the TEST_* variables, on real
 * Kafka, Schema Registry and PostgreSQL.
 */
class DeliveryGuaranteesTest extends KafkaE2ETestBase {

    @Test
    void aMixedWorkloadKeepsAllFourGuarantees() throws Exception {
        List<Expectation> expected = new ArrayList<>();

        // good orders: different keys land on different partitions
        for (int i = 0; i < 12; i++) {
            var order = valid(uniqueId());
            producer.send(order).join();
            expected.add(Expectation.processed(order.getOrderId()));
        }
        // bad orders: rejected by validation, never retried, dead-lettered
        for (double amount : new double[] {-5, 0}) {
            var order = withAmount(uniqueId(), amount);
            producer.send(order).join();
            expected.add(Expectation.deadLettered(order.getOrderId()));
        }
        // the linking service rejects it for good (400): dead-lettered without retries
        var rejected = valid(uniqueId());
        LinkingStub.failWith(rejected.getOrderId(), 400);
        producer.send(rejected).join();
        expected.add(Expectation.deadLettered(rejected.getOrderId()));
        // the linking service keeps failing (503): retried, then dead-lettered
        var failing = valid(uniqueId());
        LinkingStub.failWith(failing.getOrderId(), 503);
        producer.send(failing).join();
        expected.add(Expectation.deadLettered(failing.getOrderId()));
        // the linking service fails once and then recovers: retried and processed
        var recovering = valid(uniqueId());
        LinkingStub.failThenSucceed(recovering.getOrderId(), 503, 1);
        producer.send(recovering).join();
        expected.add(Expectation.processed(recovering.getOrderId()));
        // not Avro at all: a poison pill, dead-lettered
        String poisonKey = uniqueId();
        KafkaSupport.publishRaw(poisonKey, "this-is-not-avro-" + poisonKey);
        expected.add(Expectation.deadLettered(poisonKey));

        var verdict = DeliveryChecker.awaitAndCheck(TestEnvironment.get(), expected, Duration.ofSeconds(60));

        assertThat(verdict.holds()).as(verdict.describe()).isTrue();
    }
}
