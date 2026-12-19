package com.techiedudekarthik.medallion;

/** Thrown when a message breaks a rule. The text becomes the quarantine reason. */
public class BadOrderException extends RuntimeException {
    public BadOrderException(String reason) {
        super(reason);
    }
}
