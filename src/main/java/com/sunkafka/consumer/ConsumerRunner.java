package com.sunkafka.consumer;

import com.sunkafka.config.AppConfig;
import com.sunkafka.linking.LinkingPermanentException;
import com.sunkafka.model.OrderEvent;
import com.sunkafka.persistence.PersistenceException;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads the orders topic on its own thread and hands each record to {@link OrderConsumer}.
 *
 * <p>Failure rules:
 * <ul>
 *   <li>bytes that are not valid Avro ("poison pill"): no retry, straight to the dead-letter topic</li>
 *   <li>{@link InvalidOrderException}, {@link LinkingPermanentException}: no retry, dead-letter topic</li>
 *   <li>{@link PersistenceException} (the database is unreachable or failing): not the order's fault, so no retry here
 *       and never the dead-letter topic; the record is left uncommitted and read again after a pause, for as long as the
 *       database is down</li>
 *   <li>anything else (linking 5xx, timeouts): retried {@code maxRetries} more times, waiting
 *       {@code retryBackoff} between tries, then dead-letter topic</li>
 * </ul>
 * A dead-lettered record goes to the same partition number on the dead-letter topic, with the reason in its headers.
 * Records are handled one at a time, in order. After each batch only the offsets of records that were actually handled
 * (processed, or published to the dead-letter topic) are committed; so a crash, a failed commit or a rebalance means a
 * redelivery (which {@link OrderConsumer} recognises and skips), never a skipped record. If the dead-letter topic is
 * unreachable, every partition with an unhandled record is rewound to its first unhandled record before committing.
 */
public final class ConsumerRunner implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ConsumerRunner.class);

    private final AppConfig config;
    /** How long to wait before polling again after trouble (a batch that could not be fully handled, or a poll error). */
    private volatile Duration failurePause = Duration.ofSeconds(1);
    private final OrderConsumer handler;
    private final KafkaAvroDeserializer deserializer = new KafkaAvroDeserializer();
    private final Producer<String, byte[]> deadLetterProducer;
    private final Consumer<String, byte[]> consumer;
    private final Thread thread;
    private volatile boolean running = true;

    public ConsumerRunner(AppConfig config, OrderConsumer handler) {
        this(config, handler,
                new KafkaConsumer<>(Map.<String, Object>of(
                        "bootstrap.servers", config.bootstrapServers(),
                        "group.id", config.consumerGroup(),
                        "auto.offset.reset", "earliest",
                        "enable.auto.commit", false),
                        new StringDeserializer(), new ByteArrayDeserializer()),
                new KafkaProducer<>(Map.<String, Object>of(
                        "bootstrap.servers", config.bootstrapServers(), "acks", "all"),
                        new StringSerializer(), new ByteArraySerializer()));
    }

    /** Lets tests supply their own consumer and dead-letter producer. */
    ConsumerRunner(AppConfig config, OrderConsumer handler, Consumer<String, byte[]> consumer,
                   Producer<String, byte[]> deadLetterProducer) {
        this.config = config;
        this.handler = handler;
        this.deserializer.configure(Map.of("schema.registry.url", config.schemaRegistryUrl(), "specific.avro.reader", true), false);
        this.consumer = consumer;
        this.deadLetterProducer = deadLetterProducer;
        this.thread = new Thread(this::runLoop, "order-consumer");
        this.thread.setDaemon(true);
    }

    /** For tests: shorten the wait after trouble. */
    void failurePause(Duration pause) {
        this.failurePause = pause;
    }

    public void start() {
        thread.start();
    }

    private void runLoop() {
        try {
            consumer.subscribe(List.of(config.topic()));
            while (running) {
                try {
                    ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(200));
                    if (!records.isEmpty()) {
                        processBatch(records);
                    }
                } catch (WakeupException e) {
                    if (!running) {
                        return;
                    }
                } catch (RuntimeException e) {
                    log.error("Consumer loop error, continuing", e);
                    pause(failurePause);
                }
            }
        } finally {
            consumer.close();
        }
    }

    /**
     * Handles one poll result and commits exactly what was handled.
     *
     * <p>Within a partition records are handled in order, and the first record that cannot be handled (its
     * dead-letter publish failed) stops the whole batch. Kafka has already moved the consumer's position past every
     * record the poll returned, so each partition with an unhandled record is rewound to its first such record, and only
     * the offsets of handled records are committed. Rewinding comes first so that a failed commit cannot leave the
     * position ahead of the unhandled records.
     */
    void processBatch(ConsumerRecords<String, byte[]> records) {
        Map<TopicPartition, OffsetAndMetadata> handled = new LinkedHashMap<>();
        Map<TopicPartition, Long> firstUnhandled = new HashMap<>();
        boolean failed = false;
        for (TopicPartition partition : records.partitions()) {
            for (ConsumerRecord<String, byte[]> record : records.records(partition)) {
                if (!failed && handle(record)) {
                    handled.put(partition, new OffsetAndMetadata(record.offset() + 1));
                } else {
                    failed = true;
                    firstUnhandled.putIfAbsent(partition, record.offset());
                }
            }
        }
        for (Map.Entry<TopicPartition, Long> entry : firstUnhandled.entrySet()) {
            if (consumer.assignment().contains(entry.getKey())) { // a rebalance may have taken it away
                consumer.seek(entry.getKey(), entry.getValue());
            }
        }
        if (!handled.isEmpty()) {
            consumer.commitSync(handled);
        }
        if (failed) {
            // the dead-letter topic itself was unreachable: wait a moment, then the next poll tries again
            pause(failurePause);
        }
    }

    /** @return false if the record was neither handled nor dead-lettered: the dead-letter topic is unreachable, or the database failed */
    private boolean handle(ConsumerRecord<String, byte[]> record) {
        OrderEvent event;
        try {
            event = (OrderEvent) deserializer.deserialize(record.topic(), record.value());
            if (event == null) {
                throw new IllegalArgumentException("empty message");
            }
        } catch (RuntimeException notAvro) {
            log.warn("Not a valid order message at {}-{}@{}: {}", record.topic(), record.partition(), record.offset(), notAvro.getMessage());
            return deadLetter(record, notAvro);
        }

        for (int attempt = 1; ; attempt++) {
            try {
                handler.onMessage(event, record.topic(), record.partition(), record.offset());
                return true;
            } catch (PersistenceException failure) {
                // The database is unreachable or failing: that is not the order's fault, so it must not end up on the
                // dead-letter topic. Report it as not handled; processBatch rewinds, waits and the order is read again.
                log.warn("Database problem while handling order {}, will read it again: {}", event.getOrderId(), failure.getMessage());
                return false;
            } catch (RuntimeException failure) {
                boolean retryable = !(failure instanceof InvalidOrderException || failure instanceof LinkingPermanentException);
                if (!retryable || attempt > config.maxRetries()) {
                    log.warn("Giving up on order {} after {} attempt(s): {}", event.getOrderId(), attempt, failure.getMessage());
                    return deadLetter(record, failure);
                }
                log.warn("Order {} failed (attempt {} of {}), retrying: {}", event.getOrderId(), attempt, config.maxRetries() + 1, failure.getMessage());
                pause(config.retryBackoff());
            }
        }
    }

    private boolean deadLetter(ConsumerRecord<String, byte[]> record, Throwable reason) {
        ProducerRecord<String, byte[]> out = new ProducerRecord<>(config.dltTopic(), record.partition(), record.key(), record.value());
        header(out, "kafka_dlt-original-topic", record.topic());
        header(out, "kafka_dlt-original-partition", String.valueOf(record.partition()));
        header(out, "kafka_dlt-original-offset", String.valueOf(record.offset()));
        header(out, "kafka_dlt-exception-fqcn", reason.getClass().getName());
        header(out, "kafka_dlt-exception-message", String.valueOf(reason.getMessage()));
        try {
            deadLetterProducer.send(out).get(30, TimeUnit.SECONDS);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (Exception e) {
            log.error("Could not publish to {}", config.dltTopic(), e);
            return false;
        }
    }

    private static void header(ProducerRecord<String, byte[]> record, String name, String value) {
        record.headers().add(new RecordHeader(name, value.getBytes(StandardCharsets.UTF_8)));
    }

    private static void pause(Duration duration) {
        try {
            Thread.sleep(duration.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        running = false;
        consumer.wakeup();
        try {
            thread.join(10_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        deadLetterProducer.close();
    }
}
