package com.sunkafka.consumer;

import com.sunkafka.config.AppConfig;
import com.sunkafka.linking.LinkingPermanentException;
import com.sunkafka.model.OrderEvent;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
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
 *   <li>anything else (linking 5xx, timeouts, database errors): retried {@code maxRetries} more times, waiting
 *       {@code retryBackoff} between tries, then dead-letter topic</li>
 * </ul>
 * A dead-lettered record goes to the same partition number on the dead-letter topic, with the reason in its headers.
 * Records are handled one at a time, in order; offsets are committed after each batch, so a crash means a redelivery
 * (which {@link OrderConsumer} recognises and skips).
 */
public final class ConsumerRunner implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ConsumerRunner.class);

    private final AppConfig config;
    private final OrderConsumer handler;
    private final KafkaAvroDeserializer deserializer = new KafkaAvroDeserializer();
    private final KafkaProducer<String, byte[]> deadLetterProducer;
    private final KafkaConsumer<String, byte[]> consumer;
    private final Thread thread;
    private volatile boolean running = true;

    public ConsumerRunner(AppConfig config, OrderConsumer handler) {
        this.config = config;
        this.handler = handler;
        this.deserializer.configure(Map.of("schema.registry.url", config.schemaRegistryUrl(), "specific.avro.reader", true), false);
        this.deadLetterProducer = new KafkaProducer<>(Map.<String, Object>of(
                "bootstrap.servers", config.bootstrapServers(), "acks", "all"),
                new StringSerializer(), new ByteArraySerializer());
        this.consumer = new KafkaConsumer<>(Map.<String, Object>of(
                "bootstrap.servers", config.bootstrapServers(),
                "group.id", config.consumerGroup(),
                "auto.offset.reset", "earliest",
                "enable.auto.commit", false),
                new StringDeserializer(), new ByteArrayDeserializer());
        this.thread = new Thread(this::runLoop, "order-consumer");
        this.thread.setDaemon(true);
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
                    for (ConsumerRecord<String, byte[]> record : records) {
                        if (!handle(record)) {
                            // the dead-letter topic itself was unreachable: go back and try this record again
                            consumer.seek(new TopicPartition(record.topic(), record.partition()), record.offset());
                            pause(Duration.ofSeconds(1));
                            break;
                        }
                    }
                    if (!records.isEmpty()) {
                        consumer.commitSync();
                    }
                } catch (WakeupException e) {
                    if (!running) {
                        return;
                    }
                } catch (RuntimeException e) {
                    log.error("Consumer loop error, continuing", e);
                    pause(Duration.ofSeconds(1));
                }
            }
        } finally {
            consumer.close();
        }
    }

    /** @return false only if the record could not be handled AND could not be dead-lettered */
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
