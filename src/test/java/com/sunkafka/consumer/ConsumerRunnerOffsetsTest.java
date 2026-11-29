package com.sunkafka.consumer;

import static org.assertj.core.api.Assertions.assertThat;

import com.sunkafka.config.AppConfig;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Regression tests for the offset handling in {@link ConsumerRunner#processBatch}: offsets must never advance past a
 * record that was neither processed nor dead-lettered.
 *
 * <p>These are <b>synthetic</b> tests: Kafka's {@code MockConsumer} and {@code MockProducer} stand in for a broker, so
 * they check our offset logic, not real broker behaviour. Real-broker behaviour (normal processing and dead-lettering)
 * is covered by the embedded-broker tests ({@code DeadLetterTest}, the Cucumber and Karate suites).
 *
 * <p>Every record here is not valid Avro, so each one is "handled" by being published to the dead-letter topic; that
 * lets the tests drive success and failure through the producer alone, with no linking service or database.
 */
class ConsumerRunnerOffsetsTest {

    private static final String TOPIC = "orders";
    private static final TopicPartition P0 = new TopicPartition(TOPIC, 0);
    private static final TopicPartition P1 = new TopicPartition(TOPIC, 1);

    /** A dead-letter producer that can be told to fail every send, or every send after the first {@code n}. */
    private static final class FlakyProducer extends MockProducer<String, byte[]> {
        private final AtomicInteger allowed = new AtomicInteger(Integer.MAX_VALUE);

        FlakyProducer() {
            super(true, new StringSerializer(), new ByteArraySerializer());
        }

        void failAfter(int sends) {
            allowed.set(sends);
        }

        void recover() {
            allowed.set(Integer.MAX_VALUE);
        }

        @Override
        public Future<RecordMetadata> send(ProducerRecord<String, byte[]> record) {
            if (allowed.getAndUpdate(n -> n == Integer.MAX_VALUE ? n : Math.max(0, n - 1)) == 0) {
                return CompletableFuture.failedFuture(new TimeoutException("dead-letter topic unreachable"));
            }
            return super.send(record);
        }
    }

    private MockConsumer<String, byte[]> consumer;
    private FlakyProducer dlt;
    private ConsumerRunner runner;

    @BeforeEach
    void setUp() {
        consumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        consumer.assign(List.of(P0, P1));
        consumer.updateBeginningOffsets(Map.of(P0, 0L, P1, 0L));
        dlt = new FlakyProducer();
        var config = AppConfig.builder().schemaRegistryUrl("mock://consumer-runner-offsets-test").build();
        // the handler is never reached: every record is invalid, so it goes straight to the dead-letter topic
        runner = new ConsumerRunner(config, null, consumer, dlt);
    }

    @AfterEach
    void tearDown() {
        runner.close();
    }

    /** The batch from the defect report: partition 0 offset 10; partition 1 offsets 20 and 21. */
    private ConsumerRecords<String, byte[]> batch() {
        consumer.seek(P0, 10);
        consumer.seek(P1, 20);
        add(P0, 10);
        add(P1, 20);
        add(P1, 21);
        return consumer.poll(Duration.ZERO);
    }

    private void add(TopicPartition partition, long offset) {
        consumer.addRecord(new org.apache.kafka.clients.consumer.ConsumerRecord<>(
                partition.topic(), partition.partition(), offset, "k" + offset, ("not-avro-" + offset).getBytes(StandardCharsets.UTF_8)));
    }

    private Set<Long> deadLettered(int partition) {
        var offsets = new java.util.TreeSet<Long>();
        for (var sent : dlt.history()) {
            if (sent.partition() == partition) {
                offsets.add(Long.valueOf(new String(sent.value(), StandardCharsets.UTF_8).substring("not-avro-".length())));
            }
        }
        return offsets;
    }

    private Long committed(TopicPartition partition) {
        OffsetAndMetadata offset = consumer.committed(Set.of(partition)).get(partition);
        return offset == null ? null : offset.offset();
    }

    @Test
    void everythingHandled_commitsTheNextOffsetOfEveryPartition() {
        runner.processBatch(batch());

        assertThat(committed(P0)).isEqualTo(11L);
        assertThat(committed(P1)).isEqualTo(22L);
        assertThat(deadLettered(0)).containsExactly(10L);
        assertThat(deadLettered(1)).containsExactly(20L, 21L);
    }

    @Test
    void deadLetterPublishFailsOnFirstRecord_commitsNothingAndRewindsEveryPartition() {
        dlt.failAfter(0);

        runner.processBatch(batch());

        // before the fix, partition 1 was committed at 22 although neither of its records had been handled
        assertThat(committed(P0)).isNull();
        assertThat(committed(P1)).isNull();
        assertThat(consumer.position(P0)).isEqualTo(10L);
        assertThat(consumer.position(P1)).isEqualTo(20L);
        assertThat(dlt.history()).isEmpty();
    }

    @Test
    void failureMidBatch_commitsOnlyWhatWasHandled_andKeepsOrderWithinAPartition() {
        dlt.failAfter(2); // the first two records (in iteration order) succeed, the third cannot be published

        runner.processBatch(batch());

        for (var partition : List.of(P0, P1)) {
            long start = partition.equals(P0) ? 10 : 20;
            var sent = deadLettered(partition.partition());
            // handled records are a gapless run from the partition's first offset: no record was skipped or reordered
            List<Long> expected = new ArrayList<>();
            for (long i = 0; i < sent.size(); i++) {
                expected.add(start + i);
            }
            assertThat(sent).containsExactlyElementsOf(expected);

            long nextToRead = start + sent.size();
            assertThat(committed(partition)).isEqualTo(sent.isEmpty() ? null : Long.valueOf(nextToRead));
            assertThat(consumer.position(partition)).isEqualTo(nextToRead);
        }
        assertThat(dlt.history()).hasSize(2);
    }

    @Test
    void afterTheDeadLetterTopicRecovers_everyRecordIsHandledOnceAndCommitted() {
        dlt.failAfter(0);
        runner.processBatch(batch());
        dlt.recover();

        // Kafka redelivers from the rewound positions
        add(P0, 10);
        add(P1, 20);
        add(P1, 21);
        runner.processBatch(consumer.poll(Duration.ZERO));

        assertThat(committed(P0)).isEqualTo(11L);
        assertThat(committed(P1)).isEqualTo(22L);
        assertThat(deadLettered(0)).containsExactly(10L);
        assertThat(deadLettered(1)).containsExactly(20L, 21L);
        assertThat(dlt.history()).hasSize(3);
    }

    @Test
    void deadLettersGoToTheSamePartitionNumberWithTheOriginalPosition() {
        runner.processBatch(batch());

        var sentToP1 = dlt.history().stream().filter(r -> r.partition() == 1).toList();
        assertThat(sentToP1).hasSize(2);
        assertThat(sentToP1).allSatisfy(r -> {
            assertThat(r.topic()).isEqualTo("orders.DLT");
            assertThat(new String(r.headers().lastHeader("kafka_dlt-original-partition").value(), StandardCharsets.UTF_8)).isEqualTo("1");
        });
    }
}
