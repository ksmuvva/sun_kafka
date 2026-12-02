package com.sunkafka.delivery;

/**
 * What the test says should happen to one order, written down before the run. {@code timesProduced} is how many times
 * the test sent it to Kafka (1 unless it deliberately sends duplicates).
 */
public record Expectation(String orderId, Outcome outcome, int timesProduced) {

    public enum Outcome {
        /** validated, linked and recorded as processed */
        PROCESSED,
        /** cannot be processed (bad order, permanent or exhausted failure, not Avro): must end on the dead-letter topic */
        DEAD_LETTERED
    }

    public static Expectation processed(String orderId) {
        return new Expectation(orderId, Outcome.PROCESSED, 1);
    }

    public static Expectation deadLettered(String orderId) {
        return new Expectation(orderId, Outcome.DEAD_LETTERED, 1);
    }
}
