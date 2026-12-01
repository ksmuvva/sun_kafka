package com.sunkafka;

import static com.sunkafka.support.OrderEvents.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.sunkafka.karate.KafkaSupport;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/** Failure handling for bad messages: dead-letter topic and poison pills (linking failures: LinkingServiceTest). */
class DeadLetterTest extends KafkaE2ETestBase {

    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    @Test
    void invalidEventIsDeadLetteredWithoutRetry() {
        var id = uniqueId();
        producer.send(withAmount(id, -5)).join();

        var records = KafkaSupport.deadLetters(id, 1, TIMEOUT);

        assertThat(records).hasSize(1);
        assertThat(records.get(0).value()).contains(id);
        assertThat(records.get(0).headers()).containsKey("kafka_dlt-exception-fqcn");
        // validation failures cannot be fixed by retrying: exactly one attempt
        assertThat(consumer.attemptsFor(id)).isEqualTo(1);
        assertThat(consumer.getReceived()).noneMatch(e -> e.getOrderId().equals(id));
    }

    @Test
    void poisonPillIsDeadLetteredWithoutBlockingTheConsumer() throws Exception {
        var poisonKey = uniqueId();
        var garbage = "{this is not json " + poisonKey;
        var goodId = uniqueId();

        KafkaSupport.publishRaw(poisonKey, garbage);
        producer.send(valid(goodId)).join();

        var records = KafkaSupport.deadLetters(garbage, 1, TIMEOUT);
        assertThat(records).hasSize(1);
        assertThat(records.get(0).value()).contains(garbage);
        // consumer is not stuck behind the bad record
        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(consumer.getReceived()).anyMatch(e -> e.getOrderId().equals(goodId)));
    }
}
