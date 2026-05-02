package com.eventprocessor.processor;

import com.eventprocessor.cache.CacheService;
import com.eventprocessor.circuitbreaker.CircuitBreaker;
import com.eventprocessor.model.Event;
import com.eventprocessor.model.ProcessingResult;
import com.eventprocessor.queue.DeadLetterQueue;
import com.eventprocessor.queue.MessageBroker;
import com.eventprocessor.retry.RetryHandler;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

/**
 * Core event processor that reads from the broker, deduplicates via cache,
 * applies business logic through a circuit breaker with retry, and routes
 * failures to the DLQ.
 */
public class EventProcessor {

    private static final long DEDUP_TTL_MS = 60_000; // 1 minute dedup window
    private static final int BATCH_SIZE = 100;

    private final MessageBroker broker;
    private final CacheService cache;
    private final CircuitBreaker circuitBreaker;
    private final RetryHandler retryHandler;
    private final DeadLetterQueue dlq;
    private final Function<Event, Boolean> processingLogic;
    private final String consumerGroup;

    private final AtomicLong processedCount = new AtomicLong(0);
    private final AtomicLong duplicateCount = new AtomicLong(0);
    private final AtomicLong failedCount = new AtomicLong(0);
    private final AtomicLong circuitBrokenCount = new AtomicLong(0);

    public EventProcessor(
            MessageBroker broker,
            CacheService cache,
            DeadLetterQueue dlq,
            Function<Event, Boolean> processingLogic,
            String consumerGroup
    ) {
        this.broker = broker;
        this.cache = cache;
        this.dlq = dlq;
        this.processingLogic = processingLogic;
        this.consumerGroup = consumerGroup;

        this.circuitBreaker = new CircuitBreaker(5, Duration.ofSeconds(10), 3);
        this.retryHandler = new RetryHandler(3, 100, 2000);
    }

    /**
     * Process a single batch from one partition.
     */
    public List<ProcessingResult> processBatch(int partition) {
        List<Event> events = broker.pollBatch(partition, BATCH_SIZE);
        return events.stream().map(this::processEvent).toList();
    }

    /**
     * Process a single event through the full pipeline.
     */
    public ProcessingResult processEvent(Event event) {
        // 1. Deduplication check
        if (!cache.setIfAbsent("dedup:" + event.id(), "1", DEDUP_TTL_MS)) {
            duplicateCount.incrementAndGet();
            return ProcessingResult.duplicate(event.id());
        }

        // 2. Circuit breaker check
        if (!circuitBreaker.allowRequest()) {
            circuitBrokenCount.incrementAndGet();
            dlq.send(event, "circuit breaker open");
            return ProcessingResult.dlq(event.id(), "circuit breaker open");
        }

        // 3. Process with retry
        boolean success = retryHandler.executeWithRetry(() -> {
            try {
                return processingLogic.apply(event);
            } catch (Exception e) {
                return false;
            }
        });

        if (success) {
            circuitBreaker.recordSuccess();
            processedCount.incrementAndGet();

            // Cache enrichment result
            cache.put("processed:" + event.id(), event.payload(), DEDUP_TTL_MS * 5);

            // Commit offset
            broker.commitOffset(consumerGroup, event.partition(), event.offset());

            return ProcessingResult.success(event.id());
        } else {
            circuitBreaker.recordFailure();
            failedCount.incrementAndGet();
            dlq.send(event, "max retries exceeded");
            return ProcessingResult.dlq(event.id(), "max retries exceeded");
        }
    }

    /**
     * Process all available events across all partitions.
     */
    public long processAll() {
        long total = 0;
        for (int p = 0; p < broker.getNumPartitions(); p++) {
            List<ProcessingResult> results;
            do {
                results = processBatch(p);
                total += results.size();
            } while (!results.isEmpty());
        }
        return total;
    }

    // --- Metrics ---

    public long getProcessedCount() { return processedCount.get(); }
    public long getDuplicateCount() { return duplicateCount.get(); }
    public long getFailedCount() { return failedCount.get(); }
    public long getCircuitBrokenCount() { return circuitBrokenCount.get(); }
    public CircuitBreaker.State getCircuitBreakerState() { return circuitBreaker.getState(); }

    public void printStats() {
        System.out.printf("  Processed:      %d%n", processedCount.get());
        System.out.printf("  Duplicates:     %d%n", duplicateCount.get());
        System.out.printf("  Failed (DLQ):   %d%n", failedCount.get());
        System.out.printf("  Circuit-broken: %d%n", circuitBrokenCount.get());
        System.out.printf("  DLQ size:       %d%n", dlq.size());
        System.out.printf("  CB state:       %s%n", circuitBreaker.getState());
    }
}
