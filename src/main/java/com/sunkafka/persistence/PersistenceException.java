package com.sunkafka.persistence;

/** A database call failed. Treated as temporary by the consumer, so the record is retried. */
public class PersistenceException extends RuntimeException {
    public PersistenceException(String message, Throwable cause) {
        super(message, cause);
    }
}
