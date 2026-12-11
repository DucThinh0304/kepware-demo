package com.fpt.kepware.service;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.ToIntFunction;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Bounded queue drained by one background thread, built for no-data-loss delivery.
 *
 * <ul>
 *   <li>A batch is sent when it reaches {@code maxWeight} (e.g. rows) or {@code maxItems} (e.g. MQTT
 *       messages), or {@code flushIntervalMs} after its first item, whichever comes first.</li>
 *   <li>A full queue makes {@link #add} wait (back-pressure); nothing is ever dropped.</li>
 *   <li>A sink exception means "not stored": the same batch is retried with backoff, in order,
 *       until it succeeds or the writer is closed. The sink must handle unretryable data itself.</li>
 * </ul>
 */
public final class BatchWriter<T> implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(BatchWriter.class);
    private static final long SHUTDOWN_WAIT_MS = 10_000;
    private static final long OFFER_POLL_MS = 100;

    private final BlockingQueue<T> queue;
    private final int maxWeight;
    private final int maxItems;
    private final long flushIntervalNanos;
    private final ToIntFunction<T> weight;
    private final Consumer<List<T>> sink;
    private final long initialBackoffMs;
    private final long maxBackoffMs;
    private final AtomicLong failedAttempts = new AtomicLong();
    private final Thread worker;
    private volatile boolean running = true;

    public BatchWriter(String name, int maxWeight, int maxItems, long flushIntervalMs, int queueCapacity,
                       ToIntFunction<T> weight, Consumer<List<T>> sink) {
        this(name, maxWeight, maxItems, flushIntervalMs, queueCapacity, weight, sink, 500, 30_000);
    }

    public BatchWriter(String name, int maxWeight, int maxItems, long flushIntervalMs, int queueCapacity,
                       ToIntFunction<T> weight, Consumer<List<T>> sink, long initialBackoffMs, long maxBackoffMs) {
        if (maxWeight < 1 || maxItems < 1 || flushIntervalMs < 1 || queueCapacity < maxItems) {
            throw new IllegalArgumentException("Invalid batch config: max-size=" + maxWeight
                    + ", max-messages=" + maxItems + ", flush-interval-ms=" + flushIntervalMs
                    + ", queue-capacity=" + queueCapacity
                    + " (need all >= 1 and queue-capacity >= max-messages)");
        }
        this.queue = new ArrayBlockingQueue<>(queueCapacity);
        this.maxWeight = maxWeight;
        this.maxItems = maxItems;
        this.flushIntervalNanos = TimeUnit.MILLISECONDS.toNanos(flushIntervalMs);
        this.weight = weight;
        this.sink = sink;
        this.initialBackoffMs = initialBackoffMs;
        this.maxBackoffMs = maxBackoffMs;
        this.worker = Thread.ofPlatform().name(name).daemon(true).start(this::run);
    }

    /**
     * Queues an item, waiting while the queue is full.
     *
     * @return false if the writer is closing and the item was NOT accepted (caller must not ack it)
     */
    public boolean add(T item) {
        try {
            while (running) {
                if (queue.offer(item, OFFER_POLL_MS, TimeUnit.MILLISECONDS)) {
                    return true;
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return false;
    }

    public int queuedCount() {
        return queue.size();
    }

    public long failedAttempts() {
        return failedAttempts.get();
    }

    private void run() {
        List<T> batch = new ArrayList<>(maxItems);
        while (running) {
            try {
                T first = queue.poll(flushIntervalNanos, TimeUnit.NANOSECONDS);
                if (first == null) {
                    continue;
                }
                batch.add(first);
                int batchWeight = weight.applyAsInt(first);
                long deadline = System.nanoTime() + flushIntervalNanos;
                while (batch.size() < maxItems && batchWeight < maxWeight && running) {
                    long remaining = deadline - System.nanoTime();
                    if (remaining <= 0) {
                        break;
                    }
                    T next = queue.poll(remaining, TimeUnit.NANOSECONDS);
                    if (next == null) {
                        break;
                    }
                    batch.add(next);
                    batchWeight += weight.applyAsInt(next);
                }
            } catch (InterruptedException e) {
                running = false;
            }
            flushWithRetry(batch);
        }
    }

    /** Retries while running; once closing, gives up after one failed attempt (items stay un-acked). */
    private void flushWithRetry(List<T> batch) {
        if (batch.isEmpty()) {
            return;
        }
        long backoffMs = initialBackoffMs;
        try {
            while (true) {
                try {
                    sink.accept(List.copyOf(batch));
                    return;
                } catch (Exception e) {
                    failedAttempts.incrementAndGet();
                    if (!running) {
                        log.warn("Writer closing: {} item(s) not stored, left unacknowledged for redelivery: {}",
                                batch.size(), e.getMessage());
                        return;
                    }
                    log.warn("Batch of {} item(s) not stored, retrying in {} ms: {}",
                            batch.size(), backoffMs, e.getMessage());
                    try {
                        Thread.sleep(backoffMs);
                    } catch (InterruptedException ie) {
                        running = false;
                    }
                    backoffMs = Math.min(backoffMs * 2, maxBackoffMs);
                }
            }
        } finally {
            batch.clear();
        }
    }

    /**
     * Stops the worker (interrupting any retry wait), then gives everything still queued one attempt.
     * Items that fail here are not acknowledged, so the source redelivers them.
     */
    @Override
    public void close() {
        running = false;
        worker.interrupt();
        try {
            worker.join(SHUTDOWN_WAIT_MS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        List<T> rest = new ArrayList<>(maxItems);
        while (queue.drainTo(rest, maxItems) > 0) {
            flushWithRetry(rest);
        }
    }
}
