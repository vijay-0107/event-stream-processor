package com.eventprocessor;

import com.eventprocessor.cache.CacheService;
import com.eventprocessor.circuitbreaker.CircuitBreaker;
import com.eventprocessor.model.Event;
import com.eventprocessor.model.ProcessingResult;
import com.eventprocessor.processor.EventProcessor;
import com.eventprocessor.queue.DeadLetterQueue;
import com.eventprocessor.queue.MessageBroker;
import com.eventprocessor.retry.RetryHandler;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class EventStreamProcessorTest {

    private MessageBroker broker;
    private CacheService cache;
    private DeadLetterQueue dlq;

    @BeforeEach
    void setUp() {
        broker = new MessageBroker(4);
        cache = new CacheService();
        dlq = new DeadLetterQueue();
    }

    // ---- Circuit Breaker ----

    @Test
    void circuitBreaker_startsInClosedState() {
        var cb = new CircuitBreaker(3, Duration.ofSeconds(5), 2);
        assertEquals(CircuitBreaker.State.CLOSED, cb.getState());
        assertTrue(cb.allowRequest());
    }

    @Test
    void circuitBreaker_opensAfterThreshold() {
        var cb = new CircuitBreaker(3, Duration.ofSeconds(5), 2);
        cb.recordFailure();
        cb.recordFailure();
        assertEquals(CircuitBreaker.State.CLOSED, cb.getState());
        cb.recordFailure(); // 3rd failure → threshold
        assertEquals(CircuitBreaker.State.OPEN, cb.getState());
        assertFalse(cb.allowRequest());
    }

    @Test
    void circuitBreaker_resetsOnSuccess() {
        var cb = new CircuitBreaker(3, Duration.ofMillis(1), 1);
        // Trip open
        cb.recordFailure();
        cb.recordFailure();
        cb.recordFailure();
        assertEquals(CircuitBreaker.State.OPEN, cb.getState());

        // Wait for timeout
        try { Thread.sleep(10); } catch (InterruptedException ignored) {}

        // Should transition to HALF_OPEN
        assertTrue(cb.allowRequest());
        assertEquals(CircuitBreaker.State.HALF_OPEN, cb.getState());

        // Success in half-open → closed
        cb.recordSuccess();
        assertEquals(CircuitBreaker.State.CLOSED, cb.getState());
    }

    // ---- Retry Handler ----

    @Test
    void retryHandler_succeedsOnFirstAttempt() {
        var rh = new RetryHandler(3, 10, 100);
        boolean result = rh.executeWithRetry(() -> true);
        assertTrue(result);
    }

    @Test
    void retryHandler_retriesAndSucceeds() {
        var rh = new RetryHandler(3, 1, 10);
        AtomicInteger attempts = new AtomicInteger(0);
        boolean result = rh.executeWithRetry(() -> attempts.incrementAndGet() >= 3);
        assertTrue(result);
        assertEquals(3, attempts.get());
    }

    @Test
    void retryHandler_failsAfterMaxRetries() {
        var rh = new RetryHandler(2, 1, 10);
        boolean result = rh.executeWithRetry(() -> false);
        assertFalse(result);
    }

    @Test
    void retryHandler_exponentialBackoff() {
        var rh = new RetryHandler(3, 100, 5000);
        long d0 = rh.computeDelay(0); // ~100 + jitter
        long d1 = rh.computeDelay(1); // ~200 + jitter
        long d2 = rh.computeDelay(2); // ~400 + jitter
        // Base delays should be increasing (jitter may cause some variance)
        assertTrue(d0 >= 100, "delay at attempt 0 >= 100");
        assertTrue(d1 >= 200, "delay at attempt 1 >= 200");
    }

    // ---- Cache Service ----

    @Test
    void cache_setIfAbsent_newKey() {
        assertTrue(cache.setIfAbsent("key1", "val1", 10000));
        assertEquals("val1", cache.get("key1"));
    }

    @Test
    void cache_setIfAbsent_existingKey() {
        cache.setIfAbsent("key1", "val1", 10000);
        assertFalse(cache.setIfAbsent("key1", "val2", 10000));
        assertEquals("val1", cache.get("key1")); // original value retained
    }

    @Test
    void cache_expiration() throws InterruptedException {
        cache.setIfAbsent("key1", "val1", 50);
        assertEquals("val1", cache.get("key1"));
        Thread.sleep(60);
        assertNull(cache.get("key1")); // expired
    }

    @Test
    void cache_evictExpired() throws InterruptedException {
        cache.put("a", "1", 30);
        cache.put("b", "2", 30);
        cache.put("c", "3", 100000);
        Thread.sleep(40);
        int evicted = cache.evictExpired();
        assertEquals(2, evicted);
    }

    // ---- Message Broker ----

    @Test
    void broker_publishAndPoll() {
        Event e = Event.create("test", "payload", 0);
        broker.publishToPartition(e, 0);

        Event polled = broker.poll(0);
        assertNotNull(polled);
        assertEquals(e.id(), polled.id());
        assertEquals(0, polled.offset());
    }

    @Test
    void broker_partitionRouting() {
        for (int i = 0; i < 100; i++) {
            Event e = Event.create("test", "p" + i, i % 4);
            broker.publishToPartition(e, i % 4);
        }
        assertEquals(100, broker.getTotalPublished());
        assertEquals(25, broker.getPartitionSize(0));
        assertEquals(25, broker.getPartitionSize(1));
    }

    @Test
    void broker_batchPoll() {
        for (int i = 0; i < 50; i++) {
            broker.publishToPartition(Event.create("test", "p" + i, 0), 0);
        }
        var batch = broker.pollBatch(0, 20);
        assertEquals(20, batch.size());
        assertEquals(30, broker.getPartitionSize(0));
    }

    @Test
    void broker_offsetCommit() {
        broker.commitOffset("group1", 0, 42);
        assertEquals(42, broker.getCommittedOffset("group1", 0));
        assertEquals(-1, broker.getCommittedOffset("group2", 0));
    }

    // ---- Dead Letter Queue ----

    @Test
    void dlq_sendAndRetrieve() {
        Event e = Event.create("test", "bad", 0);
        dlq.send(e, "processing failed");
        assertEquals(1, dlq.size());
        assertEquals("processing failed", dlq.getEntries().get(0).reason());
    }

    // ---- Event Processor (Integration) ----

    @Test
    void processor_happyPath() {
        EventProcessor processor = new EventProcessor(
                broker, cache, dlq, event -> true, "test-group");

        // Publish 10 events
        for (int i = 0; i < 10; i++) {
            broker.publishToPartition(Event.create("trade", "p" + i, 0), 0);
        }

        long processed = processor.processAll();
        assertEquals(10, processed);
        assertEquals(10, processor.getProcessedCount());
        assertEquals(0, dlq.size());
    }

    @Test
    void processor_deduplication() {
        EventProcessor processor = new EventProcessor(
                broker, cache, dlq, event -> true, "test-group");

        Event e = Event.create("trade", "test", 0);
        broker.publishToPartition(e, 0);
        broker.publishToPartition(e, 0); // duplicate

        processor.processAll();
        assertEquals(1, processor.getProcessedCount());
        assertEquals(1, processor.getDuplicateCount());
    }

    @Test
    void processor_retriesAndDLQ() {
        // Always fail → should end up in DLQ after retries
        EventProcessor processor = new EventProcessor(
                broker, cache, dlq, event -> false, "test-group");

        broker.publishToPartition(Event.create("trade", "fail", 0), 0);
        processor.processAll();

        assertEquals(0, processor.getProcessedCount());
        assertEquals(1, processor.getFailedCount());
        assertEquals(1, dlq.size());
    }

    @Test
    void processor_transientFailureRecovery() {
        AtomicInteger callCount = new AtomicInteger(0);
        // Fail first 2 attempts, succeed on 3rd
        EventProcessor processor = new EventProcessor(
                broker, cache, dlq,
                event -> callCount.incrementAndGet() >= 3,
                "test-group"
        );

        broker.publishToPartition(Event.create("trade", "retry-test", 0), 0);
        processor.processAll();

        assertEquals(1, processor.getProcessedCount());
        assertTrue(callCount.get() >= 3);
    }

    @Test
    void processor_throughput() {
        int eventCount = 10_000;
        EventProcessor processor = new EventProcessor(
                broker, cache, dlq, event -> true, "perf-group");

        for (int i = 0; i < eventCount; i++) {
            broker.publishToPartition(Event.create("trade", "p" + i, i % 4), i % 4);
        }

        long start = System.nanoTime();
        processor.processAll();
        long elapsed = (System.nanoTime() - start) / 1_000_000;

        assertEquals(eventCount, processor.getProcessedCount());
        System.out.printf("  Throughput test: %d events in %d ms (%,.0f events/sec)%n",
                eventCount, elapsed, eventCount / (elapsed / 1000.0));
    }
}
