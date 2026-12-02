package com.sunkafka;

import static com.sunkafka.support.OrderEvents.uniqueId;
import static com.sunkafka.support.OrderEvents.valid;
import static org.assertj.core.api.Assertions.assertThat;

import com.sunkafka.config.AppConfig;
import com.sunkafka.delivery.DeliveryChecker;
import com.sunkafka.delivery.Expectation;
import com.sunkafka.support.TestEnvironment;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * T7: a second application instance joins the same consumer group while orders are flowing, and later leaves again, so the
 * partitions change hands twice mid-run. The four delivery guarantees must still hold: nothing lost, no order linked under
 * two different keys, order kept inside each partition, nothing wrongly dead-lettered.
 *
 * <p>The second instance shares the broker, registry, database and linking service of the first; only its HTTP port and
 * its consumer thread are its own.
 */
class RebalanceTest extends KafkaE2ETestBase {

    private Expectation sendOne() throws Exception {
        var order = valid(uniqueId());
        producer.send(order).join();
        Thread.sleep(150);
        return Expectation.processed(order.getOrderId());
    }

    @Test
    void aSecondConsumerJoiningAndLeavingMidRunKeepsAllFourGuarantees() throws Exception {
        AppConfig first = TestEnvironment.get().app().config();
        AppConfig secondConfig = AppConfig.builder()
                .bootstrapServers(first.bootstrapServers()).schemaRegistryUrl(first.schemaRegistryUrl())
                .consumerGroup(first.consumerGroup()).linkingBaseUrl(first.linkingBaseUrl())
                .linkingConnectTimeout(first.linkingConnectTimeout()).linkingReadTimeout(first.linkingReadTimeout())
                .dbUrl(first.dbUrl()).dbUser(first.dbUser()).dbPassword(first.dbPassword())
                .httpPort(0).build();

        List<Expectation> expected = new ArrayList<>();
        Application second = null;
        int handledByNewcomer = 0;
        try {
            // phase 1: the first instance works alone
            for (int i = 0; i < 15; i++) {
                expected.add(sendOne());
            }
            // phase 2: the newcomer joins (first rebalance). Joining takes a few seconds, so keep producing until it has really
            // handled some orders, rather than guessing how long that takes.
            second = Application.start(secondConfig);
            long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
            while (second.consumer().getDeliveries().size() < 3 && System.nanoTime() < deadline) {
                expected.add(sendOne());
            }
            handledByNewcomer = second.consumer().getDeliveries().size();
            // phase 3: the newcomer leaves (second rebalance) while orders keep coming
            second.close();
            second = null;
            for (int i = 0; i < 20; i++) {
                expected.add(sendOne());
            }
        } finally {
            if (second != null) {
                second.close();
            }
        }

        var verdict = DeliveryChecker.awaitAndCheck(TestEnvironment.get(), expected, Duration.ofSeconds(120));

        assertThat(verdict.holds()).as(verdict.describe()).isTrue();
        // not vacuous: the partitions really changed hands, so the newcomer did part of the work
        assertThat(handledByNewcomer).as("orders handled by the second instance while it was a member").isPositive();
    }
}
