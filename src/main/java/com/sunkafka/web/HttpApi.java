package com.sunkafka.web;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sunkafka.consumer.InvalidOrderException;
import com.sunkafka.health.HealthReport;
import com.sunkafka.model.OrderEvent;
import com.sunkafka.producer.OrderProducer;
import com.sunkafka.validation.OrderValidator;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The HTTP surface, on the JDK's built-in server:
 * <ul>
 *   <li>{@code POST /api/orders}: validate and publish an order (202, or 400/415/503 with a JSON explanation)</li>
 *   <li>{@code GET /actuator/health} and {@code /actuator/health/readiness}: Kafka and database status (200 or 503)</li>
 * </ul>
 */
public final class HttpApi implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(HttpApi.class);
    private static final int MAX_BODY_BYTES = 1_000_000;

    /** Request body. {@code orderId} and {@code currency} are optional. */
    public record OrderRequest(String orderId, String customer, Double amount, String currency) {
    }

    private final ObjectMapper json = new ObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    private final OrderValidator validator;
    private final OrderProducer producer;
    private final HealthReport health;
    private final HttpServer server;

    public HttpApi(int port, OrderValidator validator, OrderProducer producer, HealthReport health) {
        this.validator = validator;
        this.producer = producer;
        this.health = health;
        try {
            this.server = HttpServer.create(new InetSocketAddress(port), 0);
        } catch (IOException e) {
            throw new IllegalStateException("Cannot listen on port " + port, e);
        }
        server.createContext("/api/orders", this::orders);
        server.createContext("/actuator/health", this::health);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    }

    public void start() {
        server.start();
        log.info("HTTP API listening on port {}", port());
    }

    /** The port actually in use (useful when 0 was requested). */
    public int port() {
        return server.getAddress().getPort();
    }

    // ---------- POST /api/orders ----------
    private void orders(HttpExchange exchange) throws IOException {
        try {
            if (!"POST".equals(exchange.getRequestMethod())) {
                exchange.getResponseHeaders().add("Allow", "POST");
                problem(exchange, 405, "Method not allowed", "Use POST");
                return;
            }
            String contentType = exchange.getRequestHeaders().getFirst("Content-Type");
            if (contentType == null || !contentType.toLowerCase().startsWith("application/json")) {
                problem(exchange, 415, "Unsupported media type", "Content-Type must be application/json");
                return;
            }
            OrderRequest request;
            try {
                request = json.readValue(readBody(exchange), OrderRequest.class);
            } catch (JsonProcessingException e) {
                problem(exchange, 400, "Bad request", "Malformed JSON: " + e.getOriginalMessage());
                return;
            }
            if (request == null) {
                problem(exchange, 400, "Bad request", "The request body is empty");
                return;
            }
            OrderEvent event = OrderEvent.newBuilder()
                    .setOrderId(request.orderId() == null ? UUID.randomUUID().toString() : request.orderId())
                    .setCustomer(request.customer() == null ? "" : request.customer())
                    .setAmount(request.amount() == null ? Double.NaN : request.amount())
                    .setCurrency(request.currency() == null ? "USD" : request.currency())
                    .build();
            try {
                validator.validate(event);
            } catch (InvalidOrderException e) {
                problem(exchange, 400, "Invalid order", e.getMessage());
                return;
            }
            try {
                producer.send(event).get(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                problem(exchange, 503, "Interrupted", "Interrupted while publishing");
                return;
            } catch (Exception e) {
                problem(exchange, 503, "Kafka unavailable", "The order could not be published");
                return;
            }
            send(exchange, 202, Map.of("orderId", event.getOrderId()));
        } catch (RuntimeException e) {
            log.error("Unexpected error handling {}", exchange.getRequestURI(), e);
            problem(exchange, 500, "Internal error", "Unexpected error");
        }
    }

    // ---------- GET /actuator/health[/readiness] ----------
    private void health(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath();
        if (!"GET".equals(exchange.getRequestMethod())) {
            exchange.getResponseHeaders().add("Allow", "GET");
            problem(exchange, 405, "Method not allowed", "Use GET");
            return;
        }
        boolean full = path.equals("/actuator/health");
        boolean readiness = path.equals("/actuator/health/readiness");
        if (!full && !readiness) {
            problem(exchange, 404, "Not found", "Unknown health endpoint");
            return;
        }
        HealthReport.Report report = health.check();
        Map<String, Object> body = full ? report.json() : Map.of("status", report.up() ? "UP" : "DOWN");
        send(exchange, report.up() ? 200 : 503, body);
    }

    // ---------- helpers ----------
    private static byte[] readBody(HttpExchange exchange) throws IOException {
        try (InputStream in = exchange.getRequestBody()) {
            byte[] bytes = in.readNBytes(MAX_BODY_BYTES + 1);
            if (bytes.length > MAX_BODY_BYTES) {
                throw new IOException("Request body too large");
            }
            return bytes;
        }
    }

    private void problem(HttpExchange exchange, int status, String title, String detail) throws IOException {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("title", title);
        body.put("status", status);
        body.put("detail", detail);
        send(exchange, status, body);
    }

    private void send(HttpExchange exchange, int status, Object body) throws IOException {
        byte[] bytes = json.writeValueAsString(body).getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
