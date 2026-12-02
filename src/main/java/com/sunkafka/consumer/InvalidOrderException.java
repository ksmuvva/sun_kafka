package com.sunkafka.consumer;

/** Business-validation failure: retrying cannot fix it, so it goes straight to the dead-letter topic. */
public class InvalidOrderException extends RuntimeException {
    public InvalidOrderException(String message) {
        super(message);
    }
}
