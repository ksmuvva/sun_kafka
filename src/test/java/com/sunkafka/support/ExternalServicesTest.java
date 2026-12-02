package com.sunkafka.support;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import org.junit.jupiter.api.Test;

class ExternalServicesTest {

    private static ExternalServices parse(Map<String, String> env) {
        return ExternalServices.fromEnv(env::get);
    }

    @Test
    void nothingSetMeansEmbeddedMode() {
        assertThat(parse(Map.of())).isNull();
        assertThat(parse(Map.of("TEST_KAFKA_BOOTSTRAP", "  "))).isNull();
    }

    @Test
    void allThreeSetUsesTheDockerComposeDefaultsForTheDatabaseLogin() {
        var services = parse(Map.of(
                "TEST_KAFKA_BOOTSTRAP", "localhost:9092",
                "TEST_SCHEMA_REGISTRY_URL", "http://localhost:8081",
                "TEST_DB_URL", "jdbc:postgresql://localhost:5432/sunkafka"));

        assertThat(services.kafkaBootstrap()).isEqualTo("localhost:9092");
        assertThat(services.schemaRegistryUrl()).isEqualTo("http://localhost:8081");
        assertThat(services.dbUser()).isEqualTo("sunkafka");
        assertThat(services.dbPassword()).isEqualTo("sunkafka");
        assertThat(services.resetDatabase()).isFalse();
    }

    @Test
    void loginAndResetCanBeOverridden() {
        var services = parse(Map.of(
                "TEST_KAFKA_BOOTSTRAP", "k:9092",
                "TEST_SCHEMA_REGISTRY_URL", "http://r:8081",
                "TEST_DB_URL", "jdbc:postgresql://db/test",
                "TEST_DB_USER", "tester",
                "TEST_DB_PASSWORD", "secret",
                "TEST_DB_RESET", "TRUE"));

        assertThat(services.dbUser()).isEqualTo("tester");
        assertThat(services.dbPassword()).isEqualTo("secret");
        assertThat(services.resetDatabase()).isTrue();
    }

    @Test
    void aPartialSettingFailsLoudlyInsteadOfSilentlyRunningEmbedded() {
        assertThatThrownBy(() -> parse(Map.of("TEST_KAFKA_BOOTSTRAP", "localhost:9092")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("TEST_SCHEMA_REGISTRY_URL")
                .hasMessageContaining("TEST_DB_URL");
    }
}
