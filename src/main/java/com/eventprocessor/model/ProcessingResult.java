package com.eventprocessor.model;

/**
 * Result of processing an event.
 */
public record ProcessingResult(
        String eventId,
        Status status,
        String detail
) {
    public enum Status {
        SUCCESS,
        RETRY,
        DLQ,
        DUPLICATE
    }

    public static ProcessingResult success(String eventId) {
        return new ProcessingResult(eventId, Status.SUCCESS, "processed");
    }

    public static ProcessingResult retry(String eventId, String reason) {
        return new ProcessingResult(eventId, Status.RETRY, reason);
    }

    public static ProcessingResult dlq(String eventId, String reason) {
        return new ProcessingResult(eventId, Status.DLQ, reason);
    }

    public static ProcessingResult duplicate(String eventId) {
        return new ProcessingResult(eventId, Status.DUPLICATE, "already processed");
    }
}
