package com.eventprocessor.circuitbreaker;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Thread-safe circuit breaker implementing the Closed → Open → Half-Open pattern.
 *
 * <ul>
 *   <li>CLOSED: requests pass through; failures counted</li>
 *   <li>OPEN: requests rejected immediately; after timeout, transitions to HALF_OPEN</li>
 *   <li>HALF_OPEN: limited probe requests; on success → CLOSED, on failure → OPEN</li>
 * </ul>
 */
public class CircuitBreaker {

    public enum State { CLOSED, OPEN, HALF_OPEN }

    private final int failureThreshold;
    private final Duration openTimeout;
    private final int halfOpenMaxProbes;

    private final AtomicReference<State> state = new AtomicReference<>(State.CLOSED);
    private final AtomicInteger failureCount = new AtomicInteger(0);
    private final AtomicInteger successCount = new AtomicInteger(0);
    private final AtomicInteger halfOpenProbes = new AtomicInteger(0);
    private volatile Instant openedAt = Instant.MIN;

    public CircuitBreaker(int failureThreshold, Duration openTimeout, int halfOpenMaxProbes) {
        this.failureThreshold = failureThreshold;
        this.openTimeout = openTimeout;
        this.halfOpenMaxProbes = halfOpenMaxProbes;
    }

    /**
     * Check if a request is allowed to proceed.
     */
    public boolean allowRequest() {
        State current = state.get();
        switch (current) {
            case CLOSED:
                return true;
            case OPEN:
                if (Instant.now().isAfter(openedAt.plus(openTimeout))) {
                    if (state.compareAndSet(State.OPEN, State.HALF_OPEN)) {
                        halfOpenProbes.set(0);
                    }
                    return true;
                }
                return false;
            case HALF_OPEN:
                return halfOpenProbes.incrementAndGet() <= halfOpenMaxProbes;
            default:
                return false;
        }
    }

    /**
     * Record a successful request.
     */
    public void recordSuccess() {
        State current = state.get();
        if (current == State.HALF_OPEN) {
            int s = successCount.incrementAndGet();
            if (s >= halfOpenMaxProbes) {
                reset();
            }
        } else if (current == State.CLOSED) {
            failureCount.set(0); // reset on success
        }
    }

    /**
     * Record a failed request.
     */
    public void recordFailure() {
        State current = state.get();
        if (current == State.HALF_OPEN) {
            tripOpen();
        } else if (current == State.CLOSED) {
            if (failureCount.incrementAndGet() >= failureThreshold) {
                tripOpen();
            }
        }
    }

    public State getState() {
        return state.get();
    }

    public int getFailureCount() {
        return failureCount.get();
    }

    private void tripOpen() {
        state.set(State.OPEN);
        openedAt = Instant.now();
        failureCount.set(0);
        successCount.set(0);
    }

    private void reset() {
        state.set(State.CLOSED);
        failureCount.set(0);
        successCount.set(0);
        halfOpenProbes.set(0);
    }
}
