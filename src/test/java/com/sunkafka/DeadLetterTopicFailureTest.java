package com.sunkafka;

import static com.sunkafka.support.OrderEvents.uniqueId;
import static com.sunkafka.support.OrderEvents.valid;
import static org.assertj.core.api.Assertions.assertThat;

import com.sunkafka.delivery.DeliveryChecker;
import com.sunkafka.delivery.Expectation;
import com.sunkafka.karate.KafkaSupport;
import com.sunkafka.support.LinkingStub;
import com.sunkafka.support.TestEnvironment;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.common.config.ConfigResource;
import org.junit.jupiter.api.Test;

/**
 * T6: the dead-letter topic alone stops accepting records while the orders topic works normally. The broker is made to
 * reject every dead-letter record by giving {@code orders.DLT} a tiny {@code max.message.bytes}; removing that setting is
 * the repair. No service has to be stopped, so this runs on the embedded broker and on a real one.
 *
 * <p>A poison pill cannot be dead-lettered, so it is neither processed nor dead-lettered: it must not be committed (G1),
 * nothing behind it in its partition may be handled meanwhile (G3), and once the topic is repaired it must end up on the
 * dead-letter topic with every good order processed.
 */
class DeadLetterTopicFailureTest extends KafkaE2ETestBase {

    private static final String DLT = "orders.DLT";

    private void setDeadLetterLimit(Admin admin, Integer bytes) throws Exception {
        var resource = new ConfigResource(ConfigResource.Type.TOPIC, DLT);
        var entry = new ConfigEntry("max.message.bytes", bytes == null ? null : String.valueOf(bytes));
        var op = new AlterConfigOp(entry, bytes == null ? AlterConfigOp.OpType.DELETE : AlterConfigOp.OpType.SET);
        admin.incrementalAlterConfigs(Map.of(resource, List.of(op))).all().get();
    }

    @Test
    void whenTheDeadLetterTopicRejectsRecordsAPoisonPillIsHeldNotLostAndNothingBehindItIsSkipped() throws Exception {
        List<Expectation> expected = new ArrayList<>();
        try (Admin admin = Admin.create(Map.<String, Object>of("bootstrap.servers", brokers))) {
            setDeadLetterLimit(admin, 50);
            try {
                String pill = uniqueId();
                KafkaSupport.publishRaw(pill, "this-is-not-avro-" + pill);
                expected.add(Expectation.deadLettered(pill));
                List<String> good = new ArrayList<>();
                for (int i = 0; i < 15; i++) {
                    var order = valid(uniqueId());
                    producer.send(order).join();
                    good.add(order.getOrderId());
                    expected.add(Expectation.processed(order.getOrderId()));
                }

                Thread.sleep(8_000); // the consumer tries again every second or so, and every try is rejected by the broker

                var pillRecord = KafkaSupport.rawRecords("orders").stream().filter(r -> pill.equals(r.key())).findFirst().orElseThrow();
                assertThat(KafkaSupport.awaitDeadLetters(pill, 1, 1)).as("the broker rejects dead letters, so none got through").isEmpty();
                var behind = KafkaSupport.rawRecords("orders").stream()
                        .filter(r -> r.partition() == pillRecord.partition() && r.offset() > pillRecord.offset() && good.contains(r.key()))
                        .toList();
                assertThat(behind).as("good orders sharing the poison pill's partition, behind it").isNotEmpty();
                for (var record : behind) {
                    assertThat(LinkingStub.requestsFor(record.key()))
                            .as("order %s sits behind an unhandled record in partition %d, so it must wait", record.key(), record.partition())
                            .isEmpty();
                }
            } finally {
                setDeadLetterLimit(admin, null); // the repair, also when an assertion above failed
            }
        }

        var verdict = DeliveryChecker.awaitAndCheck(TestEnvironment.get(), expected, Duration.ofSeconds(90));
        assertThat(verdict.holds()).as(verdict.describe()).isTrue();
    }
}
