package com.sunkafka.producer;

import com.sunkafka.config.AppConfig;
import com.sunkafka.model.OrderEvent;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Publishes orders as Avro, keyed by order id so all events of one order stay in order on one partition. */
public final class OrderProducer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(OrderProducer.class);

    private final Producer<String, OrderEvent> producer;
    private final String topic;

    public OrderProducer(AppConfig config) {
        this.topic = config.topic();
        this.producer = new KafkaProducer<>(Map.<String, Object>of(
                "bootstrap.servers", config.bootstrapServers(),
                "key.serializer", StringSerializer.class,
                "value.serializer", KafkaAvroSerializer.class,
                "schema.registry.url", config.schemaRegistryUrl(),
                "acks", "all",
                "enable.idempotence", true));
    }

    public CompletableFuture<RecordMetadata> send(OrderEvent event) {
        CompletableFuture<RecordMetadata> result = new CompletableFuture<>();
        producer.send(new ProducerRecord<>(topic, event.getOrderId(), event), (metadata, error) -> {
            if (error != null) {
                log.error("Failed to publish {}", event, error);
                result.completeExceptionally(error);
            } else {
                log.info("Published {} to {}-{}@{}", event.getOrderId(), metadata.topic(), metadata.partition(), metadata.offset());
                result.complete(metadata);
            }
        });
        return result;
    }

    @Override
    public void close() {
        producer.close();
    }
}
