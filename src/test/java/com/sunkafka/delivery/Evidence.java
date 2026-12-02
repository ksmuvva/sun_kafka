package com.sunkafka.delivery;

import java.util.List;
import java.util.Map;

/**
 * Everything the delivery checker knows after a run, taken from the systems themselves (never from what the test thinks
 * it sent): what is on the {@code orders} topic, what the linking service received, what is on {@code orders.DLT},
 * what is in the {@code processed_message} table, and the consumer group's committed offsets against the log ends.
 */
public record Evidence(
        List<OnTopic> produced,
        List<LinkCall> linkCalls,
        List<DeadLetter> deadLetters,
        List<ProcessedRow> processed,
        Map<Integer, Long> committed,
        Map<Integer, Long> logEnd) {

    /** A record found on the {@code orders} topic. */
    public record OnTopic(String orderId, int partition, long offset) {
    }

    /**
     * A call the linking service received. {@code idempotencyKey} is topic-partition-offset of the Kafka record;
     * {@code sequence} is the call's position in the order the linking service received all calls (unique, so two calls that
     * arrive within the same millisecond are still ordered; a timestamp would not be).
     */
    public record LinkCall(String orderId, String idempotencyKey, long sequence) {
    }

    /** A record found on {@code orders.DLT}, with the position it came from. */
    public record DeadLetter(String orderId, int originalPartition, long originalOffset) {
    }

    /** A row of {@code processed_message}. */
    public record ProcessedRow(String messageKey, String orderId) {
    }
}
