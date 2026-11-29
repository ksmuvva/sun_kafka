package com.sunkafka.kafka;

import com.sunkafka.config.AppConfig;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.errors.TopicExistsException;

/** Creates the orders topic and its dead-letter topic if they do not exist yet. */
public final class KafkaTopics {

    private KafkaTopics() {
    }

    public static void ensure(AppConfig config) {
        try (Admin admin = Admin.create(Map.<String, Object>of("bootstrap.servers", config.bootstrapServers()))) {
            for (NewTopic topic : List.of(
                    new NewTopic(config.topic(), config.topicPartitions(), (short) 1),
                    new NewTopic(config.dltTopic(), config.topicPartitions(), (short) 1))) {
                try {
                    admin.createTopics(List.of(topic)).all().get(30, TimeUnit.SECONDS);
                } catch (ExecutionException e) {
                    if (!(e.getCause() instanceof TopicExistsException)) {
                        throw new IllegalStateException("Could not create topic " + topic.name(), e.getCause());
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while creating topics", e);
        } catch (java.util.concurrent.TimeoutException e) {
            throw new IllegalStateException("Kafka did not answer within 30 seconds at " + config.bootstrapServers(), e);
        }
    }
}
