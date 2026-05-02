package com.eventprocessor.queue;

import com.eventprocessor.model.Event;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Dead Letter Queue for events that failed all retry attempts.
 * Thread-safe via CopyOnWriteArrayList (low write frequency expected).
 */
public class DeadLetterQueue {

    private final CopyOnWriteArrayList<DLQEntry> entries = new CopyOnWriteArrayList<>();

    public void send(Event event, String reason) {
        entries.add(new DLQEntry(event, reason, System.currentTimeMillis()));
    }

    public List<DLQEntry> getEntries() {
        return new ArrayList<>(entries);
    }

    public int size() {
        return entries.size();
    }

    public void clear() {
        entries.clear();
    }

    public record DLQEntry(Event event, String reason, long sentAtMs) {}
}
