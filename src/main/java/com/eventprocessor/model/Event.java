package com.eventprocessor.model;

import java.time.Instant;
import java.util.UUID;

/**
 * Immutable event record flowing through the pipeline.
 */
public record Event(
        String id,
        String type,
        String payload,
        long timestampMs,
        int partition,
        long offset
) {
    public static Event create(String type, String payload, int partition) {
        return new Event(
                UUID.randomUUID().toString(),
                type, payload,
                Instant.now().toEpochMilli(),
                partition, -1
        );
    }

    public Event withOffset(long offset) {
        return new Event(id, type, payload, timestampMs, partition, offset);
    }
}
