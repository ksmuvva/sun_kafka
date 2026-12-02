package com.sunkafka.karate;

import static org.assertj.core.api.Assertions.assertThat;

import com.sunkafka.support.TestEnvironment;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * The Karate helper must create its Kafka clients once and reuse them, however many events a run publishes
 * (feedback from the demo: a consumer must not be created for every event).
 */
class KafkaSupportTest {

    private static long readerThreads() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(t -> "karate-kafka-reader".equals(t.getName()) && t.isAlive())
                .count();
    }

    @Test
    void publishingAndReadingManyEventsUsesOneBackgroundReader() throws Exception {
        var env = TestEnvironment.get();
        KafkaSupport.init(env.brokers(), env.schemaRegistryUrl());
        KafkaSupport.init(env.brokers(), env.schemaRegistryUrl()); // a second call must not start a second reader

        for (int i = 0; i < 10; i++) {
            String id = "reuse-" + UUID.randomUUID();
            KafkaSupport.publish(id, "alice", 1.0 + i, "USD");
            assertThat(KafkaSupport.readEvents("orders", id, 15)).hasSize(1);
        }

        assertThat(readerThreads()).isEqualTo(1);
    }

    @Test
    void aMessageThatIsNotAvroIsNotReadAsAnEvent() throws Exception {
        var env = TestEnvironment.get();
        KafkaSupport.init(env.brokers(), env.schemaRegistryUrl());
        String key = "raw-" + UUID.randomUUID();

        KafkaSupport.publishRaw(key, "not-avro-" + key);

        assertThat(KafkaSupport.awaitDeadLetters(key, 1, 20)).hasSize(1);
        assertThat(KafkaSupport.readEvents("orders", key, 1)).isEmpty();
    }
}
