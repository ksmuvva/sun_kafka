package com.sunkafka.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.sunkafka.config.AppConfig;
import com.sunkafka.linking.LinkingPermanentException;
import com.sunkafka.model.OrderEvent;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The retry, dead-letter and thread behaviour of {@link ConsumerRunner} for valid Avro orders, which
 * {@link ConsumerRunnerOffsetsTest} does not reach (it uses records that are not Avro). Found by mutation testing: these
 * paths had no fast test at all. Synthetic: Kafka's {@code MockConsumer} and {@code MockProducer} stand in for a broker, and
 * the order handler is a scripted stand-in.
 */
class ConsumerRunnerBehaviourTest {

    private static final String TOPIC = "orders";
    private static final TopicPartition P0 = new TopicPartition(TOPIC, 0);
    private static final String REGISTRY = "mock://consumer-runner-behaviour-test";

    /** An order handler whose behaviour is scripted per call. */
    private static final class ScriptedHandler extends OrderConsumer {
        final List<String> calls = new CopyOnWriteArrayList<>();
        Consumer<Integer> onCall = n -> { };   // receives the 1-based call number; may throw

        ScriptedHandler() {
            super(null, null, null);
        }

        @Override
        public void onMessage(OrderEvent event, String topic, int partition, long offset) {
            calls.add(event.getOrderId() + "@" + topic + "-" + partition + "-" + offset);
            onCall.accept(calls.size());
        }
    }

    private MockConsumer<String, byte[]> consumer;
    private ConsumerRunnerOffsetsTest.FlakyProducer dlt;
    private ScriptedHandler handler;
    private ConsumerRunner runner;

    @BeforeEach
    void setUp() {
        consumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        consumer.assign(List.of(P0));
        consumer.updateBeginningOffsets(Map.of(P0, 0L));
        dlt = new ConsumerRunnerOffsetsTest.FlakyProducer();
        handler = new ScriptedHandler();
        runner = runner(2, Duration.ofMillis(100));
    }

    @AfterEach
    void tearDown() {
        Thread.interrupted(); // never leak an interrupt flag into another test
        runner.close();
    }

    private ConsumerRunner runner(int maxRetries, Duration backoff) {
        var config = AppConfig.builder().schemaRegistryUrl(REGISTRY).maxRetries(maxRetries).retryBackoff(backoff).build();
        var created = new ConsumerRunner(config, handler, consumer, dlt);
        created.failurePause(Duration.ofMillis(50));
        return created;
    }

    private static byte[] avro(String orderId) {
        try (var serializer = new KafkaAvroSerializer()) {
            serializer.configure(Map.of("schema.registry.url", REGISTRY), false);
            return serializer.serialize(TOPIC, OrderEvent.newBuilder().setOrderId(orderId).setCustomer("c").setAmount(1.0).build());
        }
    }

    private void deliver(long offset, String key, byte[] value) {
        consumer.seek(P0, offset);
        consumer.addRecord(new ConsumerRecord<>(TOPIC, 0, offset, key, value));
        runner.processBatch(consumer.poll(Duration.ZERO));
    }

    private static String header(org.apache.kafka.clients.producer.ProducerRecord<String, byte[]> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }

    private Long committed() {
        var offset = consumer.committed(Set.of(P0)).get(P0);
        return offset == null ? null : offset.offset();
    }

    @Test
    void aValidOrderIsHandledOnceAndCommittedWithoutBeingDeadLettered() {
        deliver(5, "k", avro("o-1"));

        assertThat(handler.calls).containsExactly("o-1@orders-0-5");
        assertThat(dlt.history()).isEmpty();
        assertThat(committed()).isEqualTo(6L);
    }

    @Test
    void aFailingOrderIsTriedOncePlusMaxRetriesTimesWithABackoffThenDeadLettered() {
        handler.onCall = n -> { throw new IllegalStateException("linking down"); };

        long begin = System.nanoTime();
        deliver(7, "key-7", avro("o-2"));
        long elapsedMillis = Duration.ofNanos(System.nanoTime() - begin).toMillis();

        assertThat(handler.calls).as("1 attempt + 2 retries").hasSize(3);
        assertThat(elapsedMillis).as("two waits of the 100 ms backoff").isGreaterThanOrEqualTo(200);
        assertThat(dlt.history()).hasSize(1);
        var sent = dlt.history().get(0);
        assertThat(sent.topic()).isEqualTo("orders.DLT");
        assertThat(sent.partition()).isEqualTo(0);
        assertThat(sent.key()).isEqualTo("key-7");
        assertThat(header(sent, "kafka_dlt-original-topic")).isEqualTo("orders");
        assertThat(header(sent, "kafka_dlt-original-partition")).isEqualTo("0");
        assertThat(header(sent, "kafka_dlt-original-offset")).isEqualTo("7");
        assertThat(header(sent, "kafka_dlt-exception-fqcn")).isEqualTo("java.lang.IllegalStateException");
        assertThat(header(sent, "kafka_dlt-exception-message")).isEqualTo("linking down");
        assertThat(sent.value()).as("the original bytes are kept").isEqualTo(avro("o-2"));
        assertThat(committed()).as("dead-lettered counts as handled").isEqualTo(8L);
    }

    @Test
    void anOrderThatFailsOnceAndThenSucceedsIsNotDeadLettered() {
        handler.onCall = n -> { if (n == 1) { throw new IllegalStateException("blip"); } };

        deliver(0, "k", avro("o-3"));

        assertThat(handler.calls).hasSize(2);
        assertThat(dlt.history()).isEmpty();
        assertThat(committed()).isEqualTo(1L);
    }

    @Test
    void anInvalidOrderIsNotRetried() {
        handler.onCall = n -> { throw new InvalidOrderException("amount must be positive"); };

        deliver(0, "k", avro("o-4"));

        assertThat(handler.calls).hasSize(1);
        assertThat(dlt.history()).hasSize(1);
        assertThat(header(dlt.history().get(0), "kafka_dlt-exception-fqcn")).isEqualTo(InvalidOrderException.class.getName());
    }

    @Test
    void aPermanentLinkingRejectionIsNotRetried() {
        handler.onCall = n -> { throw new LinkingPermanentException("400", null); };

        deliver(0, "k", avro("o-5"));

        assertThat(handler.calls).hasSize(1);
        assertThat(dlt.history()).hasSize(1);
        assertThat(header(dlt.history().get(0), "kafka_dlt-exception-fqcn")).isEqualTo(LinkingPermanentException.class.getName());
    }

    @Test
    void maxRetriesZeroMeansASingleAttempt() {
        runner = runner(0, Duration.ofMillis(100));
        handler.onCall = n -> { throw new IllegalStateException("x"); };

        deliver(0, "k", avro("o-6"));

        assertThat(handler.calls).hasSize(1);
        assertThat(dlt.history()).hasSize(1);
    }

    @Test
    void maxRetriesOneMeansTwoAttempts() {
        runner = runner(1, Duration.ofMillis(10));
        handler.onCall = n -> { throw new IllegalStateException("x"); };

        deliver(0, "k", avro("o-7"));

        assertThat(handler.calls).hasSize(2);
    }

    @Test
    void anEmptyMessageIsDeadLetteredWithoutCallingTheHandler() {
        deliver(3, "k", null);

        assertThat(handler.calls).isEmpty();
        assertThat(dlt.history()).hasSize(1);
        assertThat(header(dlt.history().get(0), "kafka_dlt-exception-message")).isEqualTo("empty message");
        assertThat(header(dlt.history().get(0), "kafka_dlt-exception-fqcn")).isEqualTo(IllegalArgumentException.class.getName());
        assertThat(committed()).isEqualTo(4L);
    }

    @Test
    void aMessageThatIsNotAvroNamesItsPositionAndReasonInTheHeaders() {
        deliver(9, "k", "plain text".getBytes(StandardCharsets.UTF_8));

        var sent = dlt.history().get(0);
        assertThat(header(sent, "kafka_dlt-original-topic")).isEqualTo("orders");
        assertThat(header(sent, "kafka_dlt-original-partition")).isEqualTo("0");
        assertThat(header(sent, "kafka_dlt-original-offset")).isEqualTo("9");
        assertThat(header(sent, "kafka_dlt-exception-fqcn")).isNotBlank();
        assertThat(header(sent, "kafka_dlt-exception-message")).isNotBlank();
    }

    @Test
    void afterAFailedBatchTheRunnerWaitsBeforeTheNextPollButNotAfterASuccessfulOne() {
        runner.failurePause(Duration.ofMillis(300));

        long begin = System.nanoTime();
        deliver(0, "k", avro("o-8"));
        long successMillis = Duration.ofNanos(System.nanoTime() - begin).toMillis();

        dlt.failAfter(0);
        begin = System.nanoTime();
        deliver(1, "k", "x".getBytes(StandardCharsets.UTF_8));
        long failureMillis = Duration.ofNanos(System.nanoTime() - begin).toMillis();

        assertThat(successMillis).as("no pause after a batch that was fully handled").isLessThan(250);
        assertThat(failureMillis).as("a pause after a batch that could not be fully handled").isGreaterThanOrEqualTo(300);
    }

    @Test
    void aValidOrderWhoseDeadLetterPublishFailsIsNotCommittedAndIsReadAgain() {
        handler.onCall = n -> { throw new InvalidOrderException("cannot be fixed by retrying"); };
        dlt.failAfter(0);

        deliver(4, "k", avro("o-11"));

        assertThat(handler.calls).hasSize(1);
        assertThat(dlt.history()).isEmpty();
        assertThat(committed()).as("neither processed nor dead-lettered, so it must not be committed").isNull();
        assertThat(consumer.position(P0)).as("it will be read again").isEqualTo(4L);
    }

    @Test
    void aDatabaseFailureIsNotTheOrdersFaultSoItIsNeitherDeadLetteredNorCommittedAndIsReadAgain() {
        handler.onCall = n -> { throw new com.sunkafka.persistence.PersistenceException("database down", new java.sql.SQLException("no connection")); };

        deliver(6, "k", avro("o-13"));

        assertThat(dlt.history()).as("a good order must not be dead-lettered because the database is down").isEmpty();
        assertThat(committed()).as("not handled, so not committed").isNull();
        assertThat(consumer.position(P0)).as("it will be read again").isEqualTo(6L);
    }

    @Test
    void anOrderWhoseDatabaseWorkFailsOnceIsHandledOnTheNextDelivery() {
        handler.onCall = n -> {
            if (n == 1) {
                throw new com.sunkafka.persistence.PersistenceException("database down", new java.sql.SQLException("no connection"));
            }
        };

        deliver(6, "k", avro("o-14"));
        deliver(6, "k", avro("o-14")); // Kafka redelivers from the rewound position

        assertThat(handler.calls).hasSize(2);
        assertThat(dlt.history()).isEmpty();
        assertThat(committed()).isEqualTo(7L);
    }

    @Test
    void aRetryableOrderWhoseDeadLetterPublishFailsAfterTheRetriesIsNotCommitted() {
        handler.onCall = n -> { throw new IllegalStateException("linking down"); };
        dlt.failAfter(0);

        deliver(2, "k", avro("o-12"));

        assertThat(handler.calls).hasSize(3);
        assertThat(committed()).isNull();
        assertThat(consumer.position(P0)).isEqualTo(2L);
    }

    @Test
    void anInterruptWhileDeadLetteringIsKeptAndTheRecordIsNotCommitted() {
        Thread.currentThread().interrupt(); // the send below is then interrupted

        deliver(0, "k", "x".getBytes(StandardCharsets.UTF_8));

        assertThat(Thread.currentThread().isInterrupted()).as("the interrupt is not swallowed").isTrue();
        assertThat(committed()).as("the record was not handled, so it is not committed").isNull();
        assertThat(consumer.position(P0)).as("and it will be read again").isEqualTo(0L);
    }

    // ----- the background thread

    private static Set<Thread> readerThreads() {
        Set<Thread> threads = new java.util.HashSet<>();
        Thread.getAllStackTraces().keySet().stream()
                .filter(t -> t.getName().equals("order-consumer") && t.isAlive()).forEach(threads::add);
        return threads;
    }

    private MockConsumer<String, byte[]> subscribingConsumer() {
        var c = new MockConsumer<String, byte[]>(OffsetResetStrategy.EARLIEST);
        c.updatePartitions(TOPIC, List.of(new PartitionInfo(TOPIC, 0, null, null, null)));
        c.updateBeginningOffsets(Map.of(P0, 0L));
        return c;
    }

    /**
     * A new thread is a daemon thread if the thread that creates it is one, so a test that checks "the reader must be a
     * daemon" has to create the runner from a thread that is certainly not one (some test runners run tests on daemons).
     */
    private ConsumerRunner runnerCreatedOnANonDaemonThread() {
        var created = new java.util.concurrent.atomic.AtomicReference<ConsumerRunner>();
        Thread creator = new Thread(() -> created.set(runner(2, Duration.ofMillis(50))));
        creator.setDaemon(false);
        creator.start();
        try {
            creator.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return created.get();
    }

    @Test
    void theRunnerSubscribesToTheTopicReadsOnItsOwnDaemonThreadAndShutsEverythingDown() {
        var c = subscribingConsumer();
        consumer = c;
        runner = runnerCreatedOnANonDaemonThread();
        // the application under test has its own thread of the same name, so find the one THIS runner starts
        Set<Thread> alreadyRunning = readerThreads();
        runner.start();

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(c.subscription()).containsExactly(TOPIC));
        c.rebalance(List.of(P0));
        c.seek(P0, 0);
        c.addRecord(new ConsumerRecord<>(TOPIC, 0, 0, "k", avro("o-9")));

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(handler.calls).containsExactly("o-9@orders-0-0"));
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(committed()).isEqualTo(1L));
        Set<Thread> started = readerThreads();
        started.removeAll(alreadyRunning);
        assertThat(started).as("this runner started exactly one reader thread").hasSize(1);
        Thread reader = started.iterator().next();
        assertThat(reader.isDaemon()).as("must not keep the JVM alive").isTrue();

        runner.close();

        assertThat(c.closed()).as("the consumer is closed before close() returns").isTrue();
        assertThat(dlt.closed()).as("the dead-letter producer is closed").isTrue();
        assertThat(reader.isAlive()).as("the reader thread has ended").isFalse();
    }

    @Test
    void aPollErrorDoesNotStopTheRunnerAndItReadsOnAfterAShortPause() {
        var c = subscribingConsumer();
        consumer = c;
        runner = runner(2, Duration.ofMillis(50));
        runner.start();
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(c.subscription()).containsExactly(TOPIC));
        runner.failurePause(Duration.ofMillis(400));
        c.rebalance(List.of(P0));
        c.setPollException(new KafkaException("broker hiccup"));
        c.seek(P0, 0);
        long begin = System.nanoTime();
        c.addRecord(new ConsumerRecord<>(TOPIC, 0, 0, "k", avro("o-10")));

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(handler.calls).containsExactly("o-10@orders-0-0"));
        assertThat(Duration.ofNanos(System.nanoTime() - begin).toMillis())
                .as("the runner waited before polling again after the error").isGreaterThanOrEqualTo(350);
    }

    @Test
    void closeKeepsTheInterruptIfTheCallerIsInterruptedWhileWaiting() {
        var c = subscribingConsumer();
        consumer = c;
        runner = runner(2, Duration.ofMillis(50));
        runner.start();
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(c.subscription()).containsExactly(TOPIC));

        Thread.currentThread().interrupt();
        runner.close();

        assertThat(Thread.currentThread().isInterrupted()).isTrue();
    }

    @Test
    void waitingWhileInterruptedKeepsTheInterrupt() {
        runner.failurePause(Duration.ofMillis(50));
        dlt.failAfter(0);
        // the dead-letter send fails (not interrupted) and the pause that follows is entered with the flag set by the test
        consumer.seek(P0, 0);
        consumer.addRecord(new ConsumerRecord<>(TOPIC, 0, 0, "k", "x".getBytes(StandardCharsets.UTF_8)));
        var records = consumer.poll(Duration.ZERO);
        Thread.currentThread().interrupt();

        runner.processBatch(records);

        assertThat(Thread.currentThread().isInterrupted()).isTrue();
    }

    @Test
    void theHandlerSeesRecordsInTheOrderTheyArrive() {
        List<Long> offsets = new ArrayList<>();
        handler.onCall = n -> offsets.add((long) n);
        consumer.seek(P0, 0);
        for (int i = 0; i < 3; i++) {
            consumer.addRecord(new ConsumerRecord<>(TOPIC, 0, i, "k", avro("o-" + i)));
        }

        runner.processBatch(consumer.poll(Duration.ZERO));

        assertThat(handler.calls).containsExactly("o-0@orders-0-0", "o-1@orders-0-1", "o-2@orders-0-2");
        assertThat(committed()).isEqualTo(3L);
    }
}
