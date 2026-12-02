package com.sunkafka.karate;

import com.sunkafka.model.OrderEvent;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * One producer and one consumer, created once and shared by every scenario (see {@link KafkaSupport}).
 *
 * <p>The consumer runs on a background thread ({@code karate-kafka-reader}) and copies every record on {@code orders}
 * and {@code orders.DLT} into an in-memory log, from the first record of each topic. The read methods look in that log.
 *
 * <p>If the reader stops because of an error, every read method throws instead of answering from the frozen log:
 * otherwise a "nothing was published" check could pass only because nobody was watching any more.
 */
final class KafkaSession implements AutoCloseable {

    /** The in-memory registry used when no real one is given. */
    static final String SCHEMA_REGISTRY = "mock://sun-kafka";
    static final String ORDERS = "orders";
    static final String DEAD_LETTERS = "orders.DLT";
    private static final Duration TOPIC_WAIT = Duration.ofSeconds(30);

    private final Producer<String, byte[]> producer;
    private final Consumer<String, byte[]> consumer;
    private final KafkaAvroSerializer avroSerializer = new KafkaAvroSerializer();
    private final KafkaAvroDeserializer avroDeserializer = new KafkaAvroDeserializer();
    private final List<ConsumerRecord<String, byte[]>> ordersLog = new CopyOnWriteArrayList<>();
    private final List<ConsumerRecord<String, byte[]>> deadLetterLog = new CopyOnWriteArrayList<>();
    private final Thread reader;
    private volatile boolean running = true;
    private volatile Throwable readerFailure;

    /** Real clients against a real (embedded) broker. {@code startTimeout} bounds the wait for topic metadata. */
    static KafkaSession start(String bootstrapServers, String schemaRegistryUrl, Duration startTimeout) {
        Producer<String, byte[]> producer = new KafkaProducer<>(Map.<String, Object>of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ProducerConfig.ACKS_CONFIG, "all"),
                new StringSerializer(), new ByteArraySerializer());
        Consumer<String, byte[]> consumer;
        try {
            consumer = new KafkaConsumer<>(Map.<String, Object>of(
                    ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                    ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                    ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, (int) startTimeout.toMillis()),
                    new StringDeserializer(), new ByteArrayDeserializer());
        } catch (RuntimeException e) {
            producer.close(Duration.ZERO);
            throw e;
        }
        return new KafkaSession(producer, consumer, schemaRegistryUrl);
    }

    /**
     * Starts the reader and returns once it is positioned at the first record of both topics, so a scenario that
     * checks "nothing was published" cannot pass just because the reader had not started yet. If anything fails, both
     * clients are closed and the exception is rethrown, so a half-started session is never left behind.
     */
    KafkaSession(Producer<String, byte[]> producer, Consumer<String, byte[]> consumer) {
        this(producer, consumer, SCHEMA_REGISTRY);
    }

    KafkaSession(Producer<String, byte[]> producer, Consumer<String, byte[]> consumer, String schemaRegistryUrl) {
        this(producer, consumer, schemaRegistryUrl, TOPIC_WAIT);
    }

    /** {@code topicWait}: how long to wait for the partitions of each topic to become visible before giving up. */
    KafkaSession(Producer<String, byte[]> producer, Consumer<String, byte[]> consumer, String schemaRegistryUrl, Duration topicWait) {
        this.producer = producer;
        this.consumer = consumer;
        try {
            avroSerializer.configure(Map.of("schema.registry.url", schemaRegistryUrl), false);
            avroDeserializer.configure(Map.of("schema.registry.url", schemaRegistryUrl, "specific.avro.reader", true), false);
            // read every partition directly (no consumer group, no rebalance delay), from the first record
            var partitions = new ArrayList<TopicPartition>();
            for (String topic : List.of(ORDERS, DEAD_LETTERS)) {
                partitions.addAll(partitionsOf(consumer, topic, topicWait));
            }
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            consumer.poll(Duration.ZERO); // resolves the starting positions before this constructor returns
        } catch (RuntimeException e) {
            closeClients();
            throw e;
        }
        this.reader = new Thread(this::readLoop, "karate-kafka-reader");
        this.reader.setDaemon(true);
        this.reader.start();
    }

    /**
     * The partitions of {@code topic}, waiting until the broker reports at least one. A topic that was created a moment ago
     * can still be unknown to the broker that answers the metadata request, and the answer is then an empty list, not an
     * error. Taking that empty answer would leave the reader blind to the whole topic for the rest of the run (every later
     * "was it dead-lettered?" check would see nothing), so an empty answer is retried and, if it never changes, reported.
     */
    private static List<TopicPartition> partitionsOf(Consumer<String, byte[]> consumer, String topic, Duration wait) {
        long deadline = System.nanoTime() + wait.toNanos();
        while (true) {
            List<PartitionInfo> infos = consumer.partitionsFor(topic);
            if (infos != null && !infos.isEmpty()) {
                var partitions = new ArrayList<TopicPartition>();
                infos.forEach(p -> partitions.add(new TopicPartition(topic, p.partition())));
                return partitions;
            }
            if (System.nanoTime() >= deadline) {
                throw new IllegalStateException("The broker reported no partitions for topic " + topic + " within " + wait
                        + ", so the reader cannot watch it");
            }
            pause(100);
        }
    }

    private void readLoop() {
        try {
            while (running) {
                for (ConsumerRecord<String, byte[]> record : consumer.poll(Duration.ofMillis(100))) {
                    (DEAD_LETTERS.equals(record.topic()) ? deadLetterLog : ordersLog).add(record);
                }
            }
        } catch (Throwable failure) {
            readerFailure = failure;
        } finally {
            try {
                consumer.close();
            } catch (RuntimeException ignored) {
                // closing a consumer that already failed can fail again; the first failure is the one that matters
            }
        }
    }

    private void failIfReaderStopped() {
        Throwable failure = readerFailure;
        if (failure != null) {
            throw new IllegalStateException("The Kafka reader stopped, so reads can no longer be trusted: " + failure, failure);
        }
    }

    /** Every record the reader has seen on {@code topic}, from the first one, with its position and headers as text. */
    List<KafkaSupport.RawRecord> rawRecords(String topic) {
        failIfReaderStopped();
        var result = new ArrayList<KafkaSupport.RawRecord>();
        for (ConsumerRecord<String, byte[]> record : logFor(topic)) {
            var headers = new HashMap<String, String>();
            record.headers().forEach(h -> headers.put(h.key(), new String(h.value(), StandardCharsets.UTF_8)));
            result.add(new KafkaSupport.RawRecord(record.topic(), record.partition(), record.offset(), record.key(), headers));
        }
        return result;
    }

    /** Waits until the logs have stopped growing for half a second (at most {@code max}), so a snapshot is complete. */
    void settle(Duration max) {
        long deadline = System.nanoTime() + max.toNanos();
        int size = -1;
        long stableSince = System.nanoTime();
        while (System.nanoTime() < deadline) {
            int now = ordersLog.size() + deadLetterLog.size();
            if (now != size) {
                size = now;
                stableSince = System.nanoTime();
            } else if (System.nanoTime() - stableSince > Duration.ofMillis(500).toNanos()) {
                return;
            }
            pause(50);
        }
    }

    void publish(String orderId, String customer, double amount, String currency) throws Exception {
        var builder = OrderEvent.newBuilder().setOrderId(orderId).setCustomer(customer).setAmount(amount);
        if (currency != null) {
            builder.setCurrency(currency);
        }
        byte[] value = avroSerializer.serialize(ORDERS, builder.build());
        producer.send(new ProducerRecord<>(ORDERS, orderId, value)).get();
    }

    void publishRaw(String key, String text) throws Exception {
        producer.send(new ProducerRecord<>(ORDERS, key, text.getBytes(StandardCharsets.UTF_8))).get();
    }

    /** Avro events on {@code topic} with this key; waits up to {@code timeout} for the first one. */
    List<Map<String, Object>> readEvents(String topic, String key, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        failIfReaderStopped();
        List<Map<String, Object>> found = eventsWithKey(topic, key);
        while (found.isEmpty() && System.nanoTime() < deadline) {
            pause(50);
            failIfReaderStopped();
            found = eventsWithKey(topic, key);
        }
        failIfReaderStopped();
        return found;
    }

    private List<Map<String, Object>> eventsWithKey(String topic, String key) {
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

    private List<ConsumerRecord<String, byte[]>> logFor(String topic) {
        return switch (topic) {
            case ORDERS -> ordersLog;
            case DEAD_LETTERS -> deadLetterLog;
            default -> throw new IllegalArgumentException("Only " + ORDERS + " and " + DEAD_LETTERS + " are read");
        };
    }

    /** Dead-letter records that mention {@code text} in the key or value; waits up to {@code timeout} for {@code count}. */
    List<KafkaSupport.DeadLetter> deadLetters(String text, int count, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        failIfReaderStopped();
        List<KafkaSupport.DeadLetter> matches = deadLettersMentioning(text);
        while (matches.size() < count && System.nanoTime() < deadline) {
            pause(50);
            failIfReaderStopped();
            matches = deadLettersMentioning(text);
        }
        failIfReaderStopped();
        return matches;
    }

    private List<KafkaSupport.DeadLetter> deadLettersMentioning(String text) {
        var matches = new ArrayList<KafkaSupport.DeadLetter>();
        for (ConsumerRecord<String, byte[]> record : deadLetterLog) {
            String value = record.value() == null ? null : new String(record.value(), StandardCharsets.UTF_8);
            if ((record.key() != null && record.key().contains(text)) || (value != null && value.contains(text))) {
                var headers = new HashMap<String, String>();
                record.headers().forEach(h -> headers.put(h.key(), new String(h.value(), StandardCharsets.UTF_8)));
                matches.add(new KafkaSupport.DeadLetter(record.key(), value, headers));
            }
        }
        return matches;
    }

    private static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void closeClients() {
        try {
            producer.close(Duration.ofSeconds(5));
        } catch (RuntimeException ignored) {
            // best effort
        }
        try {
            consumer.close(Duration.ofSeconds(5));
        } catch (RuntimeException ignored) {
            // best effort
        }
    }

    /** Stops the reader, then closes both clients. Safe to call more than once. */
    @Override
    public void close() {
        running = false;
        try {
            reader.join(5_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        try {
            producer.close(Duration.ofSeconds(5));
        } catch (RuntimeException ignored) {
            // best effort
        }
    }
}
