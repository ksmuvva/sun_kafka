package com.sunkafka.persistence;

/** A database call failed. The consumer treats it as temporary: the record is read again later, never dead-lettered. */
public class PersistenceException extends RuntimeException {
    public PersistenceException(String message, Throwable cause) {
        super(message, cause);
    }
}
