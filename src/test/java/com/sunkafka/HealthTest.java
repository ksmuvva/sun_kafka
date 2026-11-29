package com.sunkafka;

import static org.assertj.core.api.Assertions.assertThat;

import com.sunkafka.health.KafkaHealth;
import com.sunkafka.support.HttpTestClient;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/** Health and readiness: UP when Kafka and the database are reachable, DOWN when they are not. */
class HealthTest extends KafkaE2ETestBase {

    private HttpTestClient http() {
        return new HttpTestClient(httpPort);
    }

    @Test
    void healthIsUpAndReportsKafkaAndDatabase() {
        var response = http().get("/actuator/health");

        assertThat(response.status()).isEqualTo(200);
        var json = response.json();
        assertThat(json.get("status").asText()).isEqualTo("UP");
        assertThat(json.at("/components/kafka/status").asText()).isEqualTo("UP");
        assertThat(json.at("/components/db/status").asText()).isEqualTo("UP");
        assertThat(json.at("/components/kafka/details/nodes").asInt()).isEqualTo(1);
    }

    @Test
    void readinessIsUp() {
        var response = http().get("/actuator/health/readiness");

        assertThat(response.status()).isEqualTo(200);
        assertThat(response.json().get("status").asText()).isEqualTo("UP");
    }

    @Test
    void unknownHealthPathIsNotFound() {
        assertThat(http().get("/actuator/health/other").status()).isEqualTo(404);
    }

    @Test
    void kafkaCheckIsDownWhenTheBrokerCannotBeReached() {
        var result = new KafkaHealth("localhost:1", Duration.ofMillis(500)).check();

        assertThat(result.up()).isFalse();
        assertThat(result.details()).containsKey("error");
    }
}
