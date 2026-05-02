package com.eventprocessor.retry;

import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Supplier;

/**
 * Retry handler with exponential backoff and jitter.
 * Failed attempts after max retries send the item to the DLQ callback.
 */
public class RetryHandler {

    private final int maxRetries;
    private final long baseDelayMs;
    private final long maxDelayMs;

    public RetryHandler(int maxRetries, long baseDelayMs, long maxDelayMs) {
        this.maxRetries = maxRetries;
        this.baseDelayMs = baseDelayMs;
        this.maxDelayMs = maxDelayMs;
    }

    /**
     * Execute an action with retries. Returns true if eventually successful.
     */
    public boolean executeWithRetry(Supplier<Boolean> action) {
        for (int attempt = 0; attempt <= maxRetries; attempt++) {
            try {
                if (action.get()) {
                    return true;
                }
            } catch (Exception e) {
                // Fall through to retry
            }

            if (attempt < maxRetries) {
                long delay = computeDelay(attempt);
                try {
                    Thread.sleep(delay);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
        }
        return false;
    }

    /**
     * Compute delay with exponential backoff + jitter.
     * delay = min(maxDelay, baseDelay * 2^attempt) + random jitter
     */
    public long computeDelay(int attempt) {
        long exponential = baseDelayMs * (1L << attempt);
        long capped = Math.min(exponential, maxDelayMs);
        long jitter = ThreadLocalRandom.current().nextLong(0, capped / 2 + 1);
        return capped + jitter;
    }

    public int getMaxRetries() {
        return maxRetries;
    }
}
