package com.fpt.kepware.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import org.junit.jupiter.api.Test;

class BatchWriterTest {

    private final List<List<Integer>> batches = new CopyOnWriteArrayList<>();

    /** Items are ints; weight = the int itself (stands in for "rows in this MQTT message"). */
    private static BatchWriter<Integer> writer(int maxWeight, int maxItems, long intervalMs, int capacity,
                                               Consumer<List<Integer>> sink) {
        return new BatchWriter<>("t", maxWeight, maxItems, intervalMs, capacity, i -> i, sink, 20, 50);
    }

    @Test
    void sendsAsSoonAsMaxItemsReachedWithoutWaitingForInterval() throws Exception {
        CountDownLatch sent = new CountDownLatch(1);
        try (BatchWriter<Integer> w = writer(1000, 3, 60_000, 10, b -> { batches.add(b); sent.countDown(); })) {
            w.add(1);
            w.add(1);
            w.add(1);
            assertThat(sent.await(2, TimeUnit.SECONDS)).isTrue(); // far below the 60 s interval
            assertThat(batches).containsExactly(List.of(1, 1, 1));
        }
    }

    @Test
    void sendsAsSoonAsMaxWeightReached() throws Exception {
        CountDownLatch sent = new CountDownLatch(1);
        try (BatchWriter<Integer> w = writer(10, 100, 60_000, 200, b -> { batches.add(b); sent.countDown(); })) {
            w.add(6);
            w.add(5); // 11 rows >= 10
            assertThat(sent.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(batches).containsExactly(List.of(6, 5));
        }
    }

    @Test
    void quietPeriodStillSendsPartialBatchAfterInterval() throws Exception {
        CountDownLatch sent = new CountDownLatch(1);
        try (BatchWriter<Integer> w = writer(1000, 100, 100, 200, b -> { batches.add(b); sent.countDown(); })) {
            w.add(1);
            assertThat(sent.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(batches).containsExactly(List.of(1));
        }
    }

    @Test
    void failedBatchIsRetriedInOrderUntilItSucceeds() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        CountDownLatch stored = new CountDownLatch(2);
        try (BatchWriter<Integer> w = writer(1000, 1, 1, 10, b -> {
            if (b.equals(List.of(1)) && attempts.incrementAndGet() <= 3) {
                throw new IllegalStateException("InfluxDB down");
            }
            batches.add(b);
            stored.countDown();
        })) {
            w.add(1);
            w.add(2);
            assertThat(stored.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(batches).containsExactly(List.of(1), List.of(2)); // 2 never overtakes the failing 1
            assertThat(w.failedAttempts()).isEqualTo(3);
        }
    }

    @Test
    void fullQueueMakesCallerWaitInsteadOfDropping() throws Exception {
        CountDownLatch sinkEntered = new CountDownLatch(1);
        CountDownLatch releaseSink = new CountDownLatch(1);
        BatchWriter<Integer> w = writer(1000, 1, 1, 1, b -> {
            batches.add(b);
            sinkEntered.countDown();
            try {
                releaseSink.await(); // simulates a slow InfluxDB
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        w.add(1);
        assertThat(sinkEntered.await(2, TimeUnit.SECONDS)).isTrue();
        w.add(2); // fills the queue (capacity 1)

        Thread producer = Thread.ofPlatform().start(() -> w.add(3));
        producer.join(300);
        assertThat(producer.isAlive()).isTrue(); // blocked, not dropped

        releaseSink.countDown();
        producer.join(2000);
        assertThat(producer.isAlive()).isFalse();
        w.close();
        assertThat(batches).containsExactly(List.of(1), List.of(2), List.of(3));
    }

    @Test
    void closeStopsRetryingAndLeavesFailedItemsUnstored() {
        BatchWriter<Integer> w = writer(1000, 1, 1, 10, b -> {
            throw new IllegalStateException("InfluxDB down");
        });
        w.add(1);
        w.close(); // returns promptly instead of retrying forever
        assertThat(w.add(2)).isFalse(); // closed writer refuses new items -> caller does not ack them
        assertThat(batches).isEmpty();
    }

    @Test
    void closeFlushesItemsStillWaitingForTheInterval() {
        BatchWriter<Integer> w = writer(1000, 100, 60_000, 200, batches::add);
        w.add(1);
        w.add(2);
        w.close();
        assertThat(batches.stream().flatMap(List::stream).toList()).containsExactly(1, 2);
    }

    @Test
    void rejectsQueueSmallerThanBatch() {
        assertThatThrownBy(() -> writer(100, 50, 1000, 10, b -> { }))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("queue-capacity");
    }
}
