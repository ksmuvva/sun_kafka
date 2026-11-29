package com.sunkafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sunkafka.config.AppConfig;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Settings come from environment variables; a missing one falls back to the local-development default. */
class AppConfigTest {

    @Test
    void defaultsAreForLocalDevelopment() {
        var config = AppConfig.fromEnv(name -> null);

        assertThat(config.bootstrapServers()).isEqualTo("localhost:9092");
        assertThat(config.schemaRegistryUrl()).isEqualTo("http://localhost:8081");
        assertThat(config.topic()).isEqualTo("orders");
        assertThat(config.dltTopic()).isEqualTo("orders.DLT");
        assertThat(config.maxRetries()).isEqualTo(2);
        assertThat(config.retryBackoff()).isEqualTo(Duration.ofMillis(200));
        assertThat(config.httpPort()).isEqualTo(8080);
    }

    @Test
    void environmentVariablesOverrideTheDefaults() {
        var env = Map.ofEntries(
                Map.entry("KAFKA_BOOTSTRAP_SERVERS", "broker:9093"),
                Map.entry("SCHEMA_REGISTRY_URL", "http://registry:8081"),
                Map.entry("LINKING_BASE_URL", "http://linking:9000"),
                Map.entry("DB_URL", "jdbc:postgresql://db/app"),
                Map.entry("DB_USERNAME", "u"),
                Map.entry("DB_PASSWORD", "p"),
                Map.entry("HTTP_PORT", "9999"),
                Map.entry("MAX_RETRIES", "5"),
                Map.entry("RETRY_BACKOFF_MS", "50"),
                Map.entry("LINKING_CONNECT_TIMEOUT_MS", "300"),
                Map.entry("LINKING_READ_TIMEOUT_MS", "700"));

        var config = AppConfig.fromEnv(env::get);

        assertThat(config.bootstrapServers()).isEqualTo("broker:9093");
        assertThat(config.schemaRegistryUrl()).isEqualTo("http://registry:8081");
        assertThat(config.linkingBaseUrl()).isEqualTo("http://linking:9000");
        assertThat(config.dbUrl()).isEqualTo("jdbc:postgresql://db/app");
        assertThat(config.dbUser()).isEqualTo("u");
        assertThat(config.dbPassword()).isEqualTo("p");
        assertThat(config.httpPort()).isEqualTo(9999);
        assertThat(config.maxRetries()).isEqualTo(5);
        assertThat(config.retryBackoff()).isEqualTo(Duration.ofMillis(50));
        assertThat(config.linkingConnectTimeout()).isEqualTo(Duration.ofMillis(300));
        assertThat(config.linkingReadTimeout()).isEqualTo(Duration.ofMillis(700));
    }

    @Test
    void blankValuesCountAsMissing() {
        assertThat(AppConfig.fromEnv(name -> "  ").bootstrapServers()).isEqualTo("localhost:9092");
    }

    @Test
    void aNumberThatIsNotANumberIsRejectedWithTheNameOfTheSetting() {
        assertThatThrownBy(() -> AppConfig.fromEnv(name -> name.equals("MAX_RETRIES") ? "lots" : null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("MAX_RETRIES");
    }
}
