package com.sunkafka;

import static com.sunkafka.support.OrderEvents.uniqueId;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.sunkafka.support.HttpTestClient;
import com.sunkafka.support.LinkingStub;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/** The HTTP surface: POST /api/orders validates, publishes to Kafka, and the consumer links it. Real HTTP calls. */
class EndpointTest extends KafkaE2ETestBase {

    private static final String JSON = "application/json";

    private HttpTestClient http() {
        return new HttpTestClient(httpPort);
    }

    @Test
    void validOrderIsAcceptedAndFlowsThroughKafkaToTheLinkingService() {
        var id = uniqueId();

        var response = http().post("/api/orders", JSON,
                "{\"orderId\":\"" + id + "\",\"customer\":\"alice\",\"amount\":42.5}");

        assertThat(response.status()).isEqualTo(202);
        assertThat(response.json().get("orderId").asText()).isEqualTo(id);
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(consumer.getReceived()).anyMatch(e -> e.getOrderId().equals(id)));
        assertThat(LinkingStub.requestsFor(id)).hasSize(1);
    }

    @Test
    void missingOrderIdIsGenerated() {
        var response = http().post("/api/orders", JSON, "{\"customer\":\"alice\",\"amount\":10}");

        assertThat(response.status()).isEqualTo(202);
        assertThat(response.json().get("orderId").asText()).isNotEmpty();
    }

    @Test
    void invalidOrderIsRejectedWithTheReasonAndNothingIsPublished() {
        var id = uniqueId();

        var response = http().post("/api/orders", JSON,
                "{\"orderId\":\"" + id + "\",\"customer\":\"\",\"amount\":-3}");

        assertThat(response.status()).isEqualTo(400);
        assertThat(response.json().get("title").asText()).isEqualTo("Invalid order");
        assertThat(response.json().get("detail").asText())
                .contains("amount must be a positive number")
                .contains("customer must not be blank");
        assertThat(consumer.attemptsFor(id)).isZero();
        assertThat(LinkingStub.requestsFor(id)).isEmpty();
    }

    @Test
    void missingAmountIsRejected() {
        assertThat(http().post("/api/orders", JSON, "{\"customer\":\"alice\"}").status()).isEqualTo(400);
    }

    @Test
    void malformedJsonIsRejected() {
        var response = http().post("/api/orders", JSON, "{not json");

        assertThat(response.status()).isEqualTo(400);
        assertThat(response.json().get("detail").asText()).contains("Malformed JSON");
    }

    @Test
    void wrongContentTypeIsRejected() {
        assertThat(http().post("/api/orders", "text/plain", "hello").status()).isEqualTo(415);
    }

    @Test
    void onlyPostIsAllowedOnOrders() {
        assertThat(http().get("/api/orders").status()).isEqualTo(405);
    }

    @Test
    void unknownPathIsNotFound() {
        assertThat(http().get("/nothing-here").status()).isEqualTo(404);
    }
}
