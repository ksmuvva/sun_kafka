package com.sunkafka.karate;

import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.verification.LoggedRequest;
import com.sunkafka.model.OrderEvent;
import com.sunkafka.support.LinkingStub;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * The bridge between Karate feature files and Kafka. Karate has no built-in Kafka support, so features call these
 * static methods through Java interop: {@code * def Kafka = Java.type('com.sunkafka.karate.KafkaSupport')}.
 * Everything returns plain maps and lists, which Karate can match against directly.
 *
 * <p>Kafka clients are expensive to create, so {@link #init} creates them <b>once</b>: one producer that every
 * {@code publish} call reuses, and one consumer that runs on a background thread ({@code karate-kafka-reader}) for
 * the life of the test run. The reader copies every record on {@code orders} and {@code orders.DLT} into an in-memory
 * log from the start of each topic, and the {@code read}/{@code await} methods look in that log. No scenario creates a
 * producer or consumer of its own.
 */
public final class KafkaSupport {

    private static final String SCHEMA_REGISTRY = "mock://sun-kafka";
    private static final String ORDERS = "orders";
    private static final String DEAD_LETTERS = "orders.DLT";
    private static final ObjectMapper JSON = new ObjectMapper();

    private static final Object LOCK = new Object();
    private static KafkaProducer<String, byte[]> producer;
    private static KafkaAvroSerializer avroSerializer;
    private static KafkaAvroDeserializer avroDeserializer;
    private static Thread readerThread;
    private static volatile boolean running;
    private static String startedWith;

    private static final List<ConsumerRecord<String, byte[]>> ordersLog = new CopyOnWriteArrayList<>();
    private static final List<ConsumerRecord<String, byte[]>> deadLetterLog = new CopyOnWriteArrayList<>();

    private KafkaSupport() {
    }

    /**
     * Called once by the JUnit runner with the address of the embedded broker: creates the shared producer and
     * starts the background reader. Calling it again with the same address does nothing.
     */
    public static void init(String bootstrapServers) {
        synchronized (LOCK) {
            if (producer != null) {
                if (!bootstrapServers.equals(startedWith)) {
                    throw new IllegalStateException("KafkaSupport is already running against " + startedWith);
                }
                return;
            }
            startedWith = bootstrapServers;
            avroSerializer = new KafkaAvroSerializer();
            avroSerializer.configure(Map.of("schema.registry.url", SCHEMA_REGISTRY), false);
            avroDeserializer = new KafkaAvroDeserializer();
            avroDeserializer.configure(Map.of("schema.registry.url", SCHEMA_REGISTRY, "specific.avro.reader", true), false);
            producer = new KafkaProducer<>(Map.<String, Object>of(
                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                    ProducerConfig.ACKS_CONFIG, "all"),
                    new StringSerializer(), new ByteArraySerializer());
            startReader(bootstrapServers);
            Runtime.getRuntime().addShutdownHook(new Thread(KafkaSupport::shutdown, "karate-kafka-shutdown"));
        }
    }

    /**
     * Starts the reader and returns once it is reading both topics from their first record, so a scenario that checks
     * "nothing was published" cannot pass just because the reader had not started yet.
     */
    private static void startReader(String bootstrapServers) {
        var consumer = new KafkaConsumer<String, byte[]>(Map.<String, Object>of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false),
                new StringDeserializer(), new ByteArrayDeserializer());
        // read every partition directly (no consumer group, no rebalance delay), from the first record
        var partitions = new ArrayList<TopicPartition>();
        for (String topic : List.of(ORDERS, DEAD_LETTERS)) {
            consumer.partitionsFor(topic).forEach(p -> partitions.add(new TopicPartition(topic, p.partition())));
        }
        consumer.assign(partitions);
        consumer.seekToBeginning(partitions);
        consumer.poll(Duration.ZERO); // resolves the starting positions before this method returns
        running = true;
        readerThread = new Thread(() -> {
            try {
                while (running) {
                    for (ConsumerRecord<String, byte[]> record : consumer.poll(Duration.ofMillis(100))) {
                        (DEAD_LETTERS.equals(record.topic()) ? deadLetterLog : ordersLog).add(record);
                    }
                }
            } finally {
                consumer.close();
            }
        }, "karate-kafka-reader");
        readerThread.setDaemon(true);
        readerThread.start();
    }

    private static void shutdown() {
        running = false;
        try {
            if (readerThread != null) {
                readerThread.join(5_000);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (producer != null) {
            producer.close(Duration.ofSeconds(5));
        }
    }

    private static KafkaProducer<String, byte[]> producer() {
        if (producer == null) {
            throw new IllegalStateException("Call KafkaSupport.init(bootstrapServers) first");
        }
        return producer;
    }

    /** Publish an Avro order straight onto the topic, as an upstream producer would. {@code currency} may be null. */
    public static void publish(String orderId, String customer, double amount, String currency) throws Exception {
        var builder = OrderEvent.newBuilder().setOrderId(orderId).setCustomer(customer).setAmount(amount);
        if (currency != null) {
            builder.setCurrency(currency);
        }
        byte[] value = avroSerializer.serialize(ORDERS, builder.build());
        producer().send(new ProducerRecord<>(ORDERS, orderId, value)).get();
    }

    /** Publish bytes that are not valid Avro (a "poison pill"). */
    public static void publishRaw(String key, String text) throws Exception {
        producer().send(new ProducerRecord<>(ORDERS, key, text.getBytes(StandardCharsets.UTF_8))).get();
    }

    /**
     * Avro events on a topic whose key is {@code key}. Waits up to {@code seconds} for at least one, then returns
     * what it found (possibly nothing), so a "nothing was published" check simply uses a short wait.
     */
    public static List<Map<String, Object>> readEvents(String topic, String key, int seconds) {
        long deadline = System.nanoTime() + Duration.ofSeconds(seconds).toNanos();
        List<Map<String, Object>> found = eventsWithKey(topic, key);
        while (found.isEmpty() && System.nanoTime() < deadline) {
            pause(50);
            found = eventsWithKey(topic, key);
        }
        return found;
    }

    private static List<Map<String, Object>> eventsWithKey(String topic, String key) {
        var found = new ArrayList<Map<String, Object>>();
        for (ConsumerRecord<String, byte[]> record : logFor(topic)) {
            if (!key.equals(record.key())) {
                continue;
            }
            try {
                var event = (OrderEvent) avroDeserializer.deserialize(topic, record.value());
                var map = new HashMap<String, Object>();
                map.put("orderId", event.getOrderId());
                map.put("customer", event.getCustomer());
                map.put("amount", event.getAmount());
                map.put("currency", event.getCurrency());
                map.put("partition", record.partition());
                found.add(map);
            } catch (RuntimeException notAvro) {
                // a poison pill with the same key is not an order event: ignore it here
            }
        }
        return found;
    }

    private static List<ConsumerRecord<String, byte[]>> logFor(String topic) {
        return switch (topic) {
            case ORDERS -> ordersLog;
            case DEAD_LETTERS -> deadLetterLog;
            default -> throw new IllegalArgumentException("KafkaSupport reads only " + ORDERS + " and " + DEAD_LETTERS);
        };
    }

    /** Records on the dead-letter topic that mention {@code text} (in the key or value). */
    public static List<Map<String, Object>> awaitDeadLetters(String text, int count, int seconds) {
        long deadline = System.nanoTime() + Duration.ofSeconds(seconds).toNanos();
        List<ConsumerRecord<String, byte[]>> matches = deadLettersMentioning(text);
        while (matches.size() < count && System.nanoTime() < deadline) {
            pause(50);
            matches = deadLettersMentioning(text);
        }
        var result = new ArrayList<Map<String, Object>>();
        for (var record : matches) {
            var header = record.headers().lastHeader("kafka_dlt-exception-fqcn");
            var map = new HashMap<String, Object>();
            map.put("key", record.key());
            map.put("exception", header == null ? null : new String(header.value(), StandardCharsets.UTF_8));
            result.add(map);
        }
        return result;
    }

    private static List<ConsumerRecord<String, byte[]>> deadLettersMentioning(String text) {
        try (Stream<ConsumerRecord<String, byte[]>> records = deadLetterLog.stream()) {
            return records.filter(r -> (r.key() != null && r.key().contains(text))
                            || (r.value() != null && new String(r.value(), StandardCharsets.UTF_8).contains(text)))
                    .toList();
        }
    }

    private static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Calls the (fake) linking service received for this order. Waits up to {@code seconds} until there are at least
     * {@code count}; returns what it has either way.
     */
    public static List<Map<String, Object>> awaitLinkingCalls(String orderId, int count, int seconds) {
        try {
            await().atMost(Duration.ofSeconds(seconds)).until(() -> LinkingStub.requestsFor(orderId).size() >= count);
        } catch (org.awaitility.core.ConditionTimeoutException ignored) {
            // report whatever arrived; the feature's own match decides pass or fail
        }
        // Let stragglers arrive (retries are 200 ms apart) so "exactly N calls" cannot pass just before call N+1.
        try {
            Thread.sleep(500);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        var calls = new ArrayList<Map<String, Object>>();
        for (LoggedRequest request : LinkingStub.requestsFor(orderId)) {
            try {
                var call = new HashMap<String, Object>();
                call.put("body", JSON.readValue(request.getBodyAsString(), new TypeReference<Map<String, Object>>() { }));
                call.put("idempotencyKey", request.getHeader("Idempotency-Key"));
                calls.add(call);
            } catch (Exception e) {
                throw new IllegalStateException("Unreadable linking request body", e);
            }
        }
        return calls;
    }
}
