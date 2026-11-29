package com.sunkafka;

import com.sunkafka.consumer.OrderConsumer;
import com.sunkafka.persistence.ProcessedMessageStore;
import com.sunkafka.producer.OrderProducer;
import com.sunkafka.support.LinkingStub;
import com.sunkafka.support.TestEnvironment;
import org.junit.jupiter.api.BeforeEach;

/**
 * Shared setup for the end-to-end tests: the real application running against an embedded Kafka broker, an in-memory
 * Schema Registry and database, and a fake linking service. Everything is started once per JVM (no Docker needed).
 */
abstract class KafkaE2ETestBase {

    protected OrderProducer producer;
    protected OrderConsumer consumer;
    protected ProcessedMessageStore store;
    protected String brokers;
    protected int httpPort;

    @BeforeEach
    void resetState() {
        TestEnvironment env = TestEnvironment.get();
        producer = env.producer();
        consumer = env.consumer();
        store = env.store();
        brokers = env.brokers();
        httpPort = env.httpPort();
        consumer.reset();
        LinkingStub.reset();
    }
}
