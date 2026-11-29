package com.sunkafka.linking;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sunkafka.model.OrderEvent;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/**
 * Calls the linking service. The real API is not known yet (see docs/REQUIREMENTS.md, Q1), so the path, body and
 * the {@code Idempotency-Key} header here are assumptions; only this class needs to change when the contract arrives.
 */
public class LinkingClient {

    /** Request body sent to the linking service (assumed shape). */
    public record LinkRequest(String orderId, String customer, double amount, String currency) {
    }

    private static final ObjectMapper JSON = new ObjectMapper();

    private final HttpClient client;
    private final String baseUrl;
    private final Duration readTimeout;

    public LinkingClient(String baseUrl, Duration connectTimeout, Duration readTimeout) {
        this.baseUrl = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
        this.readTimeout = readTimeout;
        this.client = HttpClient.newBuilder().connectTimeout(connectTimeout).build();
    }

    /**
     * @param idempotencyKey identifies this Kafka record, so the linking service can ignore a repeated call
     * @throws LinkingTransientException for timeouts, connection errors, 5xx, 408 and 429 (worth retrying)
     * @throws LinkingPermanentException for other 4xx and unexpected redirects (retrying cannot help)
     */
    public void link(OrderEvent event, String idempotencyKey) {
        String body;
        try {
            body = JSON.writeValueAsString(new LinkRequest(event.getOrderId(), event.getCustomer(), event.getAmount(), event.getCurrency()));
        } catch (JsonProcessingException e) {
            throw new LinkingPermanentException("Could not build the linking request", e);
        }
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + "/links"))
                .timeout(readTimeout)
                .header("Content-Type", "application/json")
                .header("Idempotency-Key", idempotencyKey)
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        int status;
        try {
            status = client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
        } catch (IOException e) {
            // timeouts, refused connections, resets
            throw new LinkingTransientException("Linking service call failed: " + e, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LinkingTransientException("Interrupted while calling the linking service", e);
        }
        if (status >= 200 && status < 300) {
            return;
        }
        if (status == 408 || status == 429 || status >= 500) {
            throw new LinkingTransientException("Linking service answered HTTP " + status, null);
        }
        throw new LinkingPermanentException("Linking service rejected the request (HTTP " + status + ")", null);
    }
}
