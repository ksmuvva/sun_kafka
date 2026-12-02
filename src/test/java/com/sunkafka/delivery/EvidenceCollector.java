package com.sunkafka.delivery;

import com.sunkafka.delivery.Evidence.DeadLetter;
import com.sunkafka.delivery.Evidence.LinkCall;
import com.sunkafka.delivery.Evidence.OnTopic;
import com.sunkafka.delivery.Evidence.ProcessedRow;
import com.sunkafka.karate.KafkaSupport;
import com.sunkafka.support.LinkingStub;
import com.sunkafka.support.TestEnvironment;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

/**
 * Reads the evidence from the systems themselves: the shared reader's view of the topics, the linking service's request
 * log, the PostgreSQL (or H2) table, and Kafka's own record of committed offsets and log ends.
 */
public final class EvidenceCollector {

    private EvidenceCollector() {
    }

    public static Evidence collect(TestEnvironment env, List<Expectation> expectations) {
        Set<String> ids = new HashSet<>();
        expectations.forEach(x -> ids.add(x.orderId()));

        List<OnTopic> produced = new ArrayList<>();
        for (var record : KafkaSupport.rawRecords("orders")) {
            if (ids.contains(record.key())) {
                produced.add(new OnTopic(record.key(), record.partition(), record.offset()));
            }
        }
        List<DeadLetter> deadLetters = new ArrayList<>();
        for (var record : KafkaSupport.rawRecords("orders.DLT")) {
            if (ids.contains(record.key())) {
                deadLetters.add(new DeadLetter(record.key(),
                        Integer.parseInt(record.headers().getOrDefault("kafka_dlt-original-partition", "-1")),
                        Long.parseLong(record.headers().getOrDefault("kafka_dlt-original-offset", "-1"))));
            }
        }
        List<LinkCall> calls = new ArrayList<>();
        long sequence = 0;
        for (var request : LinkingStub.allCallsInArrivalOrder()) {
            sequence++;
            String id = orderIdOf(request.getBodyAsString());
            if (id != null && ids.contains(id)) {
                calls.add(new LinkCall(id, request.getHeader("Idempotency-Key"), sequence));
            }
        }
        return new Evidence(produced, calls, deadLetters, processedRows(env, ids), committedOffsets(env), logEnds(env));
    }

    private static final com.fasterxml.jackson.databind.ObjectMapper JSON = new com.fasterxml.jackson.databind.ObjectMapper();

    private static String orderIdOf(String body) {
        try {
            var node = JSON.readTree(body).get("orderId");
            return node == null ? null : node.asText();
        } catch (java.io.IOException e) {
            return null;
        }
    }

    private static List<ProcessedRow> processedRows(TestEnvironment env, Set<String> ids) {
        List<ProcessedRow> rows = new ArrayList<>();
        try (var connection = env.app().database().dataSource().getConnection();
             var statement = connection.createStatement();
             var result = statement.executeQuery("SELECT message_key, order_id FROM processed_message")) {
            while (result.next()) {
                if (ids.contains(result.getString("order_id"))) {
                    rows.add(new ProcessedRow(result.getString("message_key"), result.getString("order_id")));
                }
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Could not read processed_message", e);
        }
        return rows;
    }

    private static Map<Integer, Long> committedOffsets(TestEnvironment env) {
        try (Admin admin = admin(env)) {
            Map<TopicPartition, OffsetAndMetadata> offsets = admin
                    .listConsumerGroupOffsets(env.app().config().consumerGroup()).partitionsToOffsetAndMetadata().get();
            Map<Integer, Long> committed = new HashMap<>();
            offsets.forEach((tp, offset) -> {
                if (tp.topic().equals(env.app().config().topic())) {
                    committed.put(tp.partition(), offset.offset());
                }
            });
            return committed;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while reading committed offsets", e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Could not read committed offsets", e);
        }
    }

    private static Map<Integer, Long> logEnds(TestEnvironment env) {
        String topic = env.app().config().topic();
        try (Admin admin = admin(env)) {
            var description = admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic);
            Map<TopicPartition, OffsetSpec> request = new HashMap<>();
            description.partitions().forEach(p -> request.put(new TopicPartition(topic, p.partition()), OffsetSpec.latest()));
            Map<Integer, Long> ends = new HashMap<>();
            admin.listOffsets(request).all().get().forEach((tp, info) -> ends.put(tp.partition(), info.offset()));
            return ends;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while reading log ends", e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Could not read log ends", e);
        }
    }

    private static Admin admin(TestEnvironment env) {
        return Admin.create(Map.<String, Object>of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, env.brokers()));
    }
}
