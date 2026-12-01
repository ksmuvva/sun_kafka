package com.sunkafka;

import com.sunkafka.config.AppConfig;
import com.sunkafka.consumer.ConsumerRunner;
import com.sunkafka.consumer.OrderConsumer;
import com.sunkafka.health.HealthReport;
import com.sunkafka.health.KafkaHealth;
import com.sunkafka.kafka.KafkaTopics;
import com.sunkafka.linking.LinkingClient;
import com.sunkafka.persistence.Database;
import com.sunkafka.persistence.ProcessedMessageStore;
import com.sunkafka.producer.OrderProducer;
import com.sunkafka.validation.OrderValidator;
import com.sunkafka.web.HttpApi;
import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Builds and starts every part of the service from one {@link AppConfig}: database, topics, producer, consumer
 * loop and HTTP API. There is no framework: each part is created here and passed to the next.
 */
public final class Application implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(Application.class);

    private final AppConfig config;
    private final Database database;
    private final ProcessedMessageStore store;
    private final OrderProducer producer;
    private final OrderConsumer consumer;
    private final ConsumerRunner consumerRunner;
    private final HealthReport health;
    private final HttpApi httpApi;

    private Application(AppConfig config) {
        this.config = config;
        this.database = new Database(config.dbUrl(), config.dbUser(), config.dbPassword());
        try {
            KafkaTopics.ensure(config);
            this.store = new ProcessedMessageStore(database.dataSource());
            this.producer = new OrderProducer(config);
            OrderValidator validator = new OrderValidator();
            LinkingClient linking = new LinkingClient(config.linkingBaseUrl(), config.linkingConnectTimeout(), config.linkingReadTimeout());
            this.consumer = new OrderConsumer(validator, linking, store);
            this.consumerRunner = new ConsumerRunner(config, consumer);
            this.health = new HealthReport(new KafkaHealth(config.bootstrapServers(), Duration.ofSeconds(2)), database);
            this.httpApi = new HttpApi(config.httpPort(), validator, producer, health);
        } catch (RuntimeException e) {
            database.close();
            throw e;
        }
    }

    public static Application start(AppConfig config) {
        Application app = new Application(config);
        app.consumerRunner.start();
        app.httpApi.start();
        log.info("Started: topic {}, group {}, HTTP port {}", config.topic(), config.consumerGroup(), app.httpPort());
        return app;
    }

    public AppConfig config() { return config; }
    public OrderProducer producer() { return producer; }
    public OrderConsumer consumer() { return consumer; }
    public ProcessedMessageStore store() { return store; }
    public Database database() { return database; }
    public int httpPort() { return httpApi.port(); }

    @Override
    public void close() {
        quietly(httpApi::close);
        quietly(consumerRunner::close);
        quietly(health::close);
        quietly(producer::close);
        quietly(database::close);
    }

    private static void quietly(Runnable action) {
        try {
            action.run();
        } catch (RuntimeException e) {
            log.warn("Error while shutting down", e);
        }
    }
}
