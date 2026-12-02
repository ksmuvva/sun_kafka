package com.sunkafka.support;

import com.sunkafka.Application;
import com.sunkafka.config.AppConfig;
import com.sunkafka.consumer.OrderConsumer;
import com.sunkafka.karate.KafkaSupport;
import com.sunkafka.persistence.ProcessedMessageStore;
import com.sunkafka.producer.OrderProducer;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import java.sql.SQLException;
import java.time.Duration;
import java.util.UUID;

/**
 * One running copy of everything, shared by every test in the JVM (JUnit, Cucumber and Karate): Kafka, a Schema
 * Registry, a database, the fake linking service, and the real application wired to all of them. It starts on first use
 * and stops when the test run ends (see {@link TestEnvironmentShutdown}).
 *
 * <p>By default Kafka is an embedded broker, the registry is in memory ({@code mock://}) and the database is H2, so
 * nothing needs installing. Set the {@code TEST_*} variables described in {@link ExternalServices} and the same tests
 * run against a real Kafka, Schema Registry and PostgreSQL instead (see {@link #external()}).
 */
public final class TestEnvironment {

    /** Name of the in-memory Schema Registry; tests that need to look inside it use the same name. */
    public static final String SCHEMA_REGISTRY_SCOPE = "sun-kafka";
    public static final String SCHEMA_REGISTRY_URL = "mock://" + SCHEMA_REGISTRY_SCOPE;

    private static TestEnvironment instance;

    private final EmbeddedKafka kafka;          // null when running against external services
    private final ExternalServices external;    // null when running embedded
    private final String brokers;
    private final String schemaRegistryUrl;
    private final SchemaRegistryClient schemaRegistry;
    private final Application app;

    private TestEnvironment() {
        this.external = ExternalServices.fromEnv(System::getenv);
        AppConfig.Builder config = AppConfig.builder()
                .linkingBaseUrl(LinkingStub.baseUrl())
                // short timeouts so "linking service is slow" tests stay fast
                .linkingConnectTimeout(Duration.ofMillis(500))
                .linkingReadTimeout(Duration.ofMillis(500))
                .httpPort(0);
        if (external == null) {
            this.kafka = EmbeddedKafka.start();
            this.brokers = kafka.bootstrapServers();
            this.schemaRegistryUrl = SCHEMA_REGISTRY_URL;
            this.schemaRegistry = MockSchemaRegistry.getClientForScope(SCHEMA_REGISTRY_SCOPE);
            // in-memory database; PostgreSQL mode is close enough for our simple schema
            config.dbUrl("jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=PostgreSQL;DB_CLOSE_DELAY=-1")
                    .dbUser("sa")
                    .dbPassword("");
        } else {
            this.kafka = null;
            this.brokers = external.kafkaBootstrap();
            this.schemaRegistryUrl = external.schemaRegistryUrl();
            this.schemaRegistry = new CachedSchemaRegistryClient(schemaRegistryUrl, 100);
            config.dbUrl(external.dbUrl()).dbUser(external.dbUser()).dbPassword(external.dbPassword());
        }
        this.app = Application.start(config.bootstrapServers(brokers).schemaRegistryUrl(schemaRegistryUrl).build());
        if (external != null && external.resetDatabase()) {
            emptyProcessedMessages();
        }
        KafkaSupport.init(brokers, schemaRegistryUrl);
    }

    public static synchronized TestEnvironment get() {
        if (instance == null) {
            instance = new TestEnvironment();
        }
        return instance;
    }

    /**
     * Stops everything, if it was started. Called by {@link TestEnvironmentShutdown} when the test run ends, not from a
     * JVM shutdown hook: a hook runs at the same moment as the coverage agent's exit dump and made Maven's test runner
     * report "Error occurred in starting fork" after all tests had passed.
     */
    static synchronized void shutdown() {
        if (instance != null) {
            TestEnvironment environment = instance;
            instance = null;
            try {
                // what this test run saw on the topics, for comparison with Kafka's own tools (scripts/real-state.sh)
                KafkaSupport.writeView(java.nio.file.Path.of("target", "raw-view", "ledger-view.txt"));
            } catch (java.io.IOException | RuntimeException e) {
                System.err.println("Could not write the ledger view: " + e);
            }
            environment.close();
        }
    }

    public Application app() { return app; }
    public OrderProducer producer() { return app.producer(); }
    public OrderConsumer consumer() { return app.consumer(); }
    public ProcessedMessageStore store() { return app.store(); }
    public String brokers() { return brokers; }
    public String schemaRegistryUrl() { return schemaRegistryUrl; }
    /** The Schema Registry the application writes to: the in-memory one, or a client for the real one. */
    public SchemaRegistryClient schemaRegistry() { return schemaRegistry; }
    public int httpPort() { return app.httpPort(); }
    /** True when the run uses real Kafka, Schema Registry and PostgreSQL instead of the embedded ones. */
    public boolean external() { return external != null; }

    private void emptyProcessedMessages() {
        try (var connection = app.database().dataSource().getConnection();
             var statement = connection.createStatement()) {
            statement.executeUpdate("DELETE FROM processed_message");
        } catch (SQLException e) {
            throw new IllegalStateException("TEST_DB_RESET=true but the processed_message table could not be emptied", e);
        }
    }

    /** One fixed order: the test helper's Kafka clients first, then the application, then the broker. */
    private void close() {
        try {
            KafkaSupport.close();
        } finally {
            try {
                app.close();
            } finally {
                if (kafka != null) {
                    kafka.close();
                }
            }
        }
    }
}
