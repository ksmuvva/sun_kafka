package com.sunkafka.karate;

import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.verification.LoggedRequest;
import com.sunkafka.support.LinkingStub;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The bridge between Karate feature files and Kafka. Karate has no built-in Kafka support, so features call these
 * static methods through Java interop: {@code * def Kafka = Java.type('com.sunkafka.karate.KafkaSupport')}.
 * Everything returns plain maps and lists, which Karate can match against directly.
 *
 * <p>Kafka clients are expensive to create, so {@link #init} creates them <b>once</b> (see {@link KafkaSession}): one
 * producer that every {@code publish} call reuses, and one consumer that reads in the background for the life of the
 * test run. No scenario creates a producer or consumer of its own.
 */
public final class KafkaSupport {

    /** A record from the dead-letter topic, with its headers as text. */
    public record DeadLetter(String key, String value, java.util.Map<String, String> headers) {
    }

    /** A record as read from Kafka: where it sits, its key and its headers (as text). */
    public record RawRecord(String topic, int partition, long offset, String key, java.util.Map<String, String> headers) {
    }

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Object LOCK = new Object();

    private static KafkaSession session;
    private static String startedWith;

    private KafkaSupport() {
    }

    /**
     * Creates the shared producer and starts the background reader. Calling it again with the same address does
     * nothing. If starting fails, nothing is left half-started and a later call can try again.
     */
    public static void init(String bootstrapServers) {
        init(bootstrapServers, KafkaSession.SCHEMA_REGISTRY);
    }

    /** Same, with the address of the Schema Registry the messages are checked against ({@code mock://...} or http). */
    public static void init(String bootstrapServers, String schemaRegistryUrl) {
        String target = bootstrapServers + " + " + schemaRegistryUrl;
        synchronized (LOCK) {
            if (session != null) {
                if (!target.equals(startedWith)) {
                    throw new IllegalStateException("KafkaSupport is already running against " + startedWith);
                }
                return;
            }
            session = KafkaSession.start(bootstrapServers, schemaRegistryUrl, Duration.ofSeconds(30));
            startedWith = target;
        }
    }

    /** Stops the background reader and closes the clients. The test environment calls this before the broker stops. */
    public static void close() {
        synchronized (LOCK) {
            if (session != null) {
                session.close();
                session = null;
                startedWith = null;
            }
        }
    }

    private static KafkaSession session() {
        KafkaSession current;
        synchronized (LOCK) {
            current = session;
        }
        if (current == null) {
            throw new IllegalStateException("Call KafkaSupport.init(bootstrapServers) first");
        }
        return current;
    }

    /** Publish an Avro order straight onto the topic, as an upstream producer would. {@code currency} may be null. */
    public static void publish(String orderId, String customer, double amount, String currency) throws Exception {
        session().publish(orderId, customer, amount, currency);
    }

    /** Publish bytes that are not valid Avro (a "poison pill"). */
    public static void publishRaw(String key, String text) throws Exception {
        session().publishRaw(key, text);
    }

    /**
     * Avro events on a topic whose key is {@code key}. Waits up to {@code seconds} for at least one, then returns
     * what it found (possibly nothing), so a "nothing was published" check simply uses a short wait.
     */
    public static List<Map<String, Object>> readEvents(String topic, String key, int seconds) {
        return session().readEvents(topic, key, Duration.ofSeconds(seconds));
    }

    /** Records on the dead-letter topic that mention {@code text} (in the key or value). */
    public static List<Map<String, Object>> awaitDeadLetters(String text, int count, int seconds) {
        var result = new ArrayList<Map<String, Object>>();
        for (var record : deadLetters(text, count, Duration.ofSeconds(seconds))) {
            var map = new HashMap<String, Object>();
            map.put("key", record.key());
            map.put("exception", record.headers().get("kafka_dlt-exception-fqcn"));
            result.add(map);
        }
        return result;
    }

    /** Every record on {@code orders} or {@code orders.DLT} that the shared reader has seen so far, from the first one. */
    public static List<RawRecord> rawRecords(String topic) {
        return session().rawRecords(topic);
    }

    /**
     * Writes one line per record the shared reader has seen on {@code orders} and {@code orders.DLT}:
     * {@code topic partition offset key}, sorted. The raw-state script writes the same format from Kafka's own command-line
     * consumer, so the two files can be compared with {@code diff}. Waits briefly for the reader to catch up first.
     */
    public static void writeView(java.nio.file.Path file) throws java.io.IOException {
        KafkaSession current;
        synchronized (LOCK) {
            current = session;
        }
        if (current == null) {
            return;
        }
        current.settle(java.time.Duration.ofSeconds(5));
        var lines = new ArrayList<String>();
        for (String topic : List.of("orders", "orders.DLT")) {
            for (var r : current.rawRecords(topic)) {
                lines.add(String.format("%s %d %d %s", r.topic(), r.partition(), r.offset(), r.key() == null ? "null" : r.key()));
            }
        }
        java.util.Collections.sort(lines);
        java.nio.file.Files.createDirectories(file.getParent());
        java.nio.file.Files.write(file, lines);
    }

    /** Dead-letter records that mention {@code text}, with their value and headers, for JUnit and Cucumber tests. */
    public static List<DeadLetter> deadLetters(String text, int count, Duration timeout) {
        return session().deadLetters(text, count, timeout);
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
