package com.sunkafka.karate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

/**
 * Regression tests for review findings on the Karate Kafka helper. Synthetic: Kafka's {@code MockConsumer} and
 * {@code MockProducer} stand in for a broker.
 */
class KafkaSessionTest {

    private static long readerThreads() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(t -> "karate-kafka-reader".equals(t.getName()) && t.isAlive())
                .count();
    }

    private static MockProducer<String, byte[]> producer() {
        return new MockProducer<>(true, new StringSerializer(), new ByteArraySerializer());
    }

    /** A consumer that has both topics (one partition each) and, once told to, fails on its next poll. */
    private static final class DyingConsumer extends MockConsumer<String, byte[]> {
        final AtomicBoolean die = new AtomicBoolean();

        DyingConsumer() {
            super(OffsetResetStrategy.EARLIEST);
            for (String topic : List.of(KafkaSession.ORDERS, KafkaSession.DEAD_LETTERS)) {
                updatePartitions(topic, List.of(new PartitionInfo(topic, 0, null, null, null)));
                updateBeginningOffsets(Map.of(new TopicPartition(topic, 0), 0L));
            }
        }

        @Override
        public synchronized ConsumerRecords<String, byte[]> poll(Duration timeout) {
            if (die.get()) {
                throw new TimeoutException("broker went away");
            }
            return super.poll(timeout);
        }
    }

    @Test
    void ifStartingFailsBothClientsAreClosedAndNoReaderIsLeftRunning() {
        long readersBefore = readerThreads();
        var producer = producer();
        var consumer = new MockConsumer<String, byte[]>(OffsetResetStrategy.EARLIEST) {
            @Override
            public synchronized List<PartitionInfo> partitionsFor(String topic) {
                throw new TimeoutException("could not get topic metadata");
            }
        };

        assertThatThrownBy(() -> new KafkaSession(producer, consumer)).isInstanceOf(TimeoutException.class);

        assertThat(producer.closed()).isTrue();
        assertThat(consumer.closed()).isTrue();
        assertThat(readerThreads()).isEqualTo(readersBefore);
    }

    @Test
    void ifTheReaderStopsEveryReadFailsInsteadOfAnsweringFromAFrozenLog() {
        var consumer = new DyingConsumer();
        try (var session = new KafkaSession(producer(), consumer)) {
            // while the reader is healthy, "nothing was published" is a real answer
            assertThat(session.readEvents("orders", "no-such-key", Duration.ofMillis(100))).isEmpty();

            consumer.die.set(true);

            await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                    assertThatThrownBy(() -> session.readEvents("orders", "no-such-key", Duration.ofMillis(100)))
                            .isInstanceOf(IllegalStateException.class)
                            .hasMessageContaining("reader stopped"));
            assertThatThrownBy(() -> session.deadLetters("anything", 1, Duration.ofMillis(100)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("reader stopped");
        }
    }
}
