package com.sunkafka;

import static com.sunkafka.support.OrderEvents.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.sunkafka.config.AppConfig;
import com.sunkafka.support.LinkingStub;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * Same round trip against a REAL Kafka broker and a REAL Schema Registry, each in a container.
 * Skipped automatically when Docker is unavailable (CI fails if that happens).
 */
@Testcontainers(disabledWithoutDocker = true)
class KafkaContainerTest {

    static final Network NETWORK = Network.newNetwork();

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"))
            .withNetwork(NETWORK)
            .withNetworkAliases("kafka");

    @Container
    static final GenericContainer<?> SCHEMA_REGISTRY =
            new GenericContainer<>(DockerImageName.parse("confluentinc/cp-schema-registry:7.6.1"))
                    .withNetwork(NETWORK)
                    .withExposedPorts(8081)
                    .withEnv("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
                    .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
                    .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "PLAINTEXT://kafka:9092")
                    .waitingFor(Wait.forHttp("/subjects").forStatusCode(200))
                    .dependsOn(KAFKA);

    static Application app;

    static String registryUrl() {
        return "http://" + SCHEMA_REGISTRY.getHost() + ":" + SCHEMA_REGISTRY.getMappedPort(8081);
    }

    @BeforeAll
    static void startApplication() {
        app = Application.start(AppConfig.builder()
                .bootstrapServers(KAFKA.getBootstrapServers())
                .schemaRegistryUrl(registryUrl())
                .consumerGroup("container-test-group")
                .linkingBaseUrl(LinkingStub.baseUrl())
                .linkingConnectTimeout(Duration.ofMillis(500))
                .linkingReadTimeout(Duration.ofMillis(500))
                .dbUrl("jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=PostgreSQL;DB_CLOSE_DELAY=-1")
                .dbUser("sa")
                .dbPassword("")
                .httpPort(0)
                .build());
    }

    @AfterAll
    static void stopApplication() {
        if (app != null) {
            app.close();
        }
    }

    @Test
    void avroRoundTripAgainstRealBrokerAndRegistry() throws Exception {
        LinkingStub.reset();
        var event = valid(uniqueId());

        app.producer().send(event).join();

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(app.consumer().getReceived()).contains(event));
        assertThat(LinkingStub.requestsFor(event.getOrderId())).hasSize(1);
        var registry = new CachedSchemaRegistryClient(registryUrl(), 10);
        assertThat(registry.getAllSubjects()).contains("orders-value");
    }
}
