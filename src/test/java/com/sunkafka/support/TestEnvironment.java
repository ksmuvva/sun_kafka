package com.sunkafka.support;

import com.sunkafka.Application;
import com.sunkafka.config.AppConfig;
import com.sunkafka.consumer.OrderConsumer;
import com.sunkafka.persistence.ProcessedMessageStore;
import com.sunkafka.producer.OrderProducer;
import java.time.Duration;
import java.util.UUID;

/**
 * One running copy of everything, shared by every test in the JVM (JUnit, Cucumber and Karate): an embedded Kafka
 * broker, an in-memory Schema Registry ({@code mock://}), an in-memory database, the fake linking service, and the
 * real application wired to all of them. It starts on first use and stops when the JVM exits.
 */
public final class TestEnvironment {

    /** Name of the in-memory Schema Registry; tests that need to look inside it use the same name. */
    public static final String SCHEMA_REGISTRY_SCOPE = "sun-kafka";
    public static final String SCHEMA_REGISTRY_URL = "mock://" + SCHEMA_REGISTRY_SCOPE;

    private static TestEnvironment instance;

    private final EmbeddedKafka kafka;
    private final Application app;

    private TestEnvironment() {
        this.kafka = EmbeddedKafka.start();
        this.app = Application.start(AppConfig.builder()
                .bootstrapServers(kafka.bootstrapServers())
                .schemaRegistryUrl(SCHEMA_REGISTRY_URL)
                .linkingBaseUrl(LinkingStub.baseUrl())
                // short timeouts so "linking service is slow" tests stay fast
                .linkingConnectTimeout(Duration.ofMillis(500))
                .linkingReadTimeout(Duration.ofMillis(500))
                // in-memory database; PostgreSQL mode is close enough for our simple schema
                .dbUrl("jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=PostgreSQL;DB_CLOSE_DELAY=-1")
                .dbUser("sa")
                .dbPassword("")
                .httpPort(0)
                .build());
        Runtime.getRuntime().addShutdownHook(new Thread(this::close, "test-environment-shutdown"));
    }

    public static synchronized TestEnvironment get() {
        if (instance == null) {
            instance = new TestEnvironment();
        }
        return instance;
    }

    public Application app() { return app; }
    public OrderProducer producer() { return app.producer(); }
    public OrderConsumer consumer() { return app.consumer(); }
    public ProcessedMessageStore store() { return app.store(); }
    public String brokers() { return kafka.bootstrapServers(); }
    public int httpPort() { return app.httpPort(); }

    private void close() {
        try {
            app.close();
        } finally {
            kafka.close();
        }
    }
}
