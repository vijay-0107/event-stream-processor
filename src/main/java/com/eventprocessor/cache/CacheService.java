package com.eventprocessor.cache;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory cache simulating Redis operations for deduplication and enrichment.
 * Uses ConcurrentHashMap for thread safety.
 */
public class CacheService {

    private final ConcurrentHashMap<String, CacheEntry> store = new ConcurrentHashMap<>();

    /**
     * SET with TTL — returns true if key was newly set (like SETNX).
     */
    public boolean setIfAbsent(String key, String value, long ttlMs) {
        long expiresAt = System.currentTimeMillis() + ttlMs;
        CacheEntry entry = new CacheEntry(value, expiresAt);
        CacheEntry existing = store.putIfAbsent(key, entry);

        if (existing != null) {
            // Check if expired
            if (existing.isExpired()) {
                store.replace(key, existing, entry);
                return true;
            }
            return false; // Key exists and is not expired
        }
        return true; // Newly inserted
    }

    /**
     * GET — returns null if key doesn't exist or is expired.
     */
    public String get(String key) {
        CacheEntry entry = store.get(key);
        if (entry == null || entry.isExpired()) {
            if (entry != null && entry.isExpired()) {
                store.remove(key, entry);
            }
            return null;
        }
        return entry.value();
    }

    /**
     * PUT — unconditional set.
     */
    public void put(String key, String value, long ttlMs) {
        long expiresAt = System.currentTimeMillis() + ttlMs;
        store.put(key, new CacheEntry(value, expiresAt));
    }

    public int size() {
        return store.size();
    }

    /**
     * Evict expired entries (background cleanup).
     */
    public int evictExpired() {
        int evicted = 0;
        var iterator = store.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<String, CacheEntry> e = iterator.next();
            if (e.getValue().isExpired()) {
                iterator.remove();
                evicted++;
            }
        }
        return evicted;
    }

    private record CacheEntry(String value, long expiresAtMs) {
        boolean isExpired() {
            return System.currentTimeMillis() > expiresAtMs;
        }
    }
}
