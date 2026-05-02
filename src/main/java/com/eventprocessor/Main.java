package com.eventprocessor;

import com.eventprocessor.cache.CacheService;
import com.eventprocessor.model.Event;
import com.eventprocessor.model.ProcessingResult;
import com.eventprocessor.processor.EventProcessor;
import com.eventprocessor.queue.DeadLetterQueue;
import com.eventprocessor.queue.MessageBroker;

import java.util.concurrent.atomic.AtomicInteger;

public class Main {

    public static void main(String[] args) {
        System.out.println("╔══════════════════════════════════════════════════╗");
        System.out.println("║   Real-Time Event Stream Processor              ║");
        System.out.println("╚══════════════════════════════════════════════════╝");

        int numPartitions = 4;
        int numEvents = 100_000;

        // --- Setup ---
        MessageBroker broker = new MessageBroker(numPartitions);
        CacheService cache = new CacheService();
        DeadLetterQueue dlq = new DeadLetterQueue();

        // Simulated processing logic: ~5% failure rate
        AtomicInteger failCounter = new AtomicInteger(0);
        EventProcessor processor = new EventProcessor(
                broker, cache, dlq,
                event -> {
                    int count = failCounter.incrementAndGet();
                    if (count % 20 == 0) {
                        throw new RuntimeException("Simulated transient failure");
                    }
                    return true;
                },
                "demo-group"
        );

        // --- Publish events ---
        System.out.printf("\n--- Publishing %,d events across %d partitions ---\n", numEvents, numPartitions);
        long pubStart = System.nanoTime();

        for (int i = 0; i < numEvents; i++) {
            Event event = Event.create("trade", "payload-" + i, i % numPartitions);
            broker.publishToPartition(event, i % numPartitions);
        }

        long pubElapsed = (System.nanoTime() - pubStart) / 1_000_000;
        System.out.printf("  Published in %d ms (%,.0f events/sec)\n",
                pubElapsed, numEvents / (pubElapsed / 1000.0));

        // --- Process events ---
        System.out.printf("\n--- Processing events ---\n");
        long procStart = System.nanoTime();

        long totalProcessed = processor.processAll();

        long procElapsed = (System.nanoTime() - procStart) / 1_000_000;
        System.out.printf("  Processed %,d events in %d ms (%,.0f events/sec)\n",
                totalProcessed, procElapsed, totalProcessed / (procElapsed / 1000.0));

        // --- Stats ---
        System.out.println("\n--- Final Stats ---");
        processor.printStats();

        // --- Deduplication test ---
        System.out.println("\n--- Deduplication Test ---");
        Event dupEvent = Event.create("trade", "duplicate-test", 0);
        broker.publishToPartition(dupEvent, 0);
        broker.publishToPartition(dupEvent, 0); // same event ID

        // Process the duplicates
        var results = processor.processBatch(0);
        long dups = results.stream().filter(r -> r.status() == ProcessingResult.Status.DUPLICATE).count();
        System.out.printf("  Submitted 2 copies of same event; duplicates caught: %d\n", dups);

        // --- DLQ inspection ---
        System.out.println("\n--- DLQ Entries (first 5) ---");
        var dlqEntries = dlq.getEntries();
        dlqEntries.stream().limit(5).forEach(e ->
                System.out.printf("  EventID=%s Reason=%s\n", e.event().id(), e.reason()));

        System.out.println("\nDone.");
    }
}
