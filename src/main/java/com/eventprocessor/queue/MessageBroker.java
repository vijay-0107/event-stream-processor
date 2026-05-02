package com.eventprocessor.queue;

import com.eventprocessor.model.Event;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicLong;

/**
 * In-memory message broker simulating Kafka partitioned topics.
 * Supports multiple partitions, consumer groups, and offset tracking.
 */
public class MessageBroker {

    private final int numPartitions;
    private final List<BlockingQueue<Event>> partitions;
    private final ConcurrentHashMap<String, long[]> consumerOffsets; // group -> offsets per partition
    private final AtomicLong[] partitionOffsets;

    public MessageBroker(int numPartitions) {
        this.numPartitions = numPartitions;
        this.partitions = new ArrayList<>(numPartitions);
        this.partitionOffsets = new AtomicLong[numPartitions];
        this.consumerOffsets = new ConcurrentHashMap<>();

        for (int i = 0; i < numPartitions; i++) {
            partitions.add(new LinkedBlockingQueue<>());
            partitionOffsets[i] = new AtomicLong(0);
        }
    }

    /**
     * Publish an event to the appropriate partition.
     */
    public void publish(Event event) {
        int partition = Math.abs(event.id().hashCode()) % numPartitions;
        long offset = partitionOffsets[partition].getAndIncrement();
        Event withOffset = event.withOffset(offset);
        partitions.get(partition).offer(withOffset);
    }

    /**
     * Publish to a specific partition.
     */
    public void publishToPartition(Event event, int partition) {
        if (partition < 0 || partition >= numPartitions) {
            throw new IllegalArgumentException("Invalid partition: " + partition);
        }
        long offset = partitionOffsets[partition].getAndIncrement();
        Event withOffset = event.withOffset(offset);
        partitions.get(partition).offer(withOffset);
    }

    /**
     * Poll events from a specific partition (non-blocking).
     */
    public Event poll(int partition) {
        if (partition < 0 || partition >= numPartitions) return null;
        return partitions.get(partition).poll();
    }

    /**
     * Poll with a batch size.
     */
    public List<Event> pollBatch(int partition, int maxBatchSize) {
        List<Event> batch = new ArrayList<>(maxBatchSize);
        BlockingQueue<Event> q = partitions.get(partition);
        q.drainTo(batch, maxBatchSize);
        return batch;
    }

    /**
     * Commit offset for a consumer group.
     */
    public void commitOffset(String group, int partition, long offset) {
        long[] offsets = consumerOffsets.computeIfAbsent(group, k -> new long[numPartitions]);
        offsets[partition] = offset;
    }

    /**
     * Get committed offset for a consumer group.
     */
    public long getCommittedOffset(String group, int partition) {
        long[] offsets = consumerOffsets.get(group);
        if (offsets == null) return -1;
        return offsets[partition];
    }

    public int getNumPartitions() {
        return numPartitions;
    }

    public long getPartitionSize(int partition) {
        return partitions.get(partition).size();
    }

    public long getTotalPublished() {
        long total = 0;
        for (AtomicLong offset : partitionOffsets) {
            total += offset.get();
        }
        return total;
    }
}
