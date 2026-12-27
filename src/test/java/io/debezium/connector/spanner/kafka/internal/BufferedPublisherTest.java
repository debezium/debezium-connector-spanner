/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.spanner.kafka.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.Mockito.mock;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Predicate;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

import com.google.common.collect.Ordering;

import io.debezium.connector.spanner.kafka.internal.model.RebalanceState;
import io.debezium.connector.spanner.metrics.MetricsEventPublisher;
import io.debezium.connector.spanner.task.TaskSyncContext;
import io.debezium.connector.spanner.task.TaskSyncContextHolder;
import io.debezium.doc.FixFor;

class BufferedPublisherTest {

    @Test
    void testBufferedPublisher_1() throws InterruptedException {
        Predicate<Integer> publishImmediately = p -> p % 10 == 0;

        Consumer<Integer> onPublish = v -> {
        };

        runAndCheck(publishImmediately, onPublish);
    }

    @Test
    void testBufferedPublisher_2() throws InterruptedException {
        Predicate<Integer> publishImmediately = p -> p % 10 == 0;

        Consumer<Integer> onPublish = v -> {
        };

        runAndCheck(publishImmediately, onPublish);
    }

    @Test
    void testBufferedPublisher_3() throws InterruptedException {
        Predicate<Integer> publishImmediately = p -> p % 100 == 0;

        Consumer<Integer> onPublish = v -> {
            try {
                Thread.sleep(20);
            }
            catch (InterruptedException e) {
                e.printStackTrace();
            }
        };

        runAndCheck(publishImmediately, onPublish);
    }

    @Test
    @FixFor("debezium/dbz#3393")
    void shouldNotPublishBufferedValueAfterNewerImmediateValue() throws InterruptedException {
        List<Integer> result = new CopyOnWriteArrayList<>();
        CountDownLatch bufferedValueTaken = new CountDownLatch(1);
        CountDownLatch releaseBufferedValue = new CountDownLatch(1);

        // Values >= 100 are published immediately, the buffered value 1 is held by the
        // publisher's thread after it has been taken from the buffer and before it is published.
        BufferedPublisher<Integer> pub = new BufferedPublisher<>("test-task-1", "pub-1", newEpochStartedContextHolder(), 5,
                v -> v >= 100,
                v -> {
                    if (v == 1) {
                        bufferedValueTaken.countDown();
                        try {
                            releaseBufferedValue.await();
                        }
                        catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    result.add(v);
                });

        pub.start();
        try {
            pub.buffer(1);
            assertThat(bufferedValueTaken.await(30, TimeUnit.SECONDS)).isTrue();

            Thread immediate = new Thread(() -> pub.buffer(100), "immediate-publisher");
            immediate.start();

            // Either the immediate value is published right away (the bug), or its thread waits
            // until the publisher's thread has finished publishing the buffered value.
            Awaitility.await().atMost(Duration.ofSeconds(30))
                    .until(() -> immediate.getState() == Thread.State.BLOCKED || immediate.getState() == Thread.State.TERMINATED);

            releaseBufferedValue.countDown();
            immediate.join(TimeUnit.SECONDS.toMillis(30));
            assertThat(immediate.isAlive()).isFalse();
        }
        finally {
            releaseBufferedValue.countDown();
            pub.close();
        }

        assertThat(result).containsExactly(1, 100);
    }

    @Test
    @FixFor("debezium/dbz#3393")
    void shouldCloseWhilePublishingIsBlocked() throws InterruptedException {
        CountDownLatch publishing = new CountDownLatch(1);
        CountDownLatch neverReleased = new CountDownLatch(1);

        // Like TaskSyncPublisher.publishSyncEvent, the publisher blocks and swallows the interrupt.
        BufferedPublisher<Integer> pub = new BufferedPublisher<>("test-task-1", "pub-1", newEpochStartedContextHolder(), 5,
                v -> v >= 100,
                v -> {
                    publishing.countDown();
                    try {
                        neverReleased.await();
                    }
                    catch (InterruptedException e) {
                        // swallowed on purpose
                    }
                });

        pub.start();
        pub.buffer(1);
        assertThat(publishing.await(30, TimeUnit.SECONDS)).isTrue();

        assertTimeoutPreemptively(Duration.ofSeconds(30), pub::close);
    }

    private static TaskSyncContextHolder newEpochStartedContextHolder() {
        TaskSyncContextHolder taskSyncContextHolder = new TaskSyncContextHolder(mock(MetricsEventPublisher.class));
        taskSyncContextHolder.init(TaskSyncContext.builder().taskUid("test-task-1")
                .rebalanceState(RebalanceState.NEW_EPOCH_STARTED)
                .build());
        return taskSyncContextHolder;
    }

    private void runAndCheck(Predicate<Integer> publishImmediately, Consumer<Integer> onPublish) throws InterruptedException {
        List<Integer> result = new CopyOnWriteArrayList<>();

        MetricsEventPublisher metricsEventPublisher = mock(MetricsEventPublisher.class);
        TaskSyncContextHolder taskSyncContextHolder = new TaskSyncContextHolder(metricsEventPublisher);
        taskSyncContextHolder.init(TaskSyncContext.builder().taskUid("test-task-1")
                .rebalanceState(RebalanceState.NEW_EPOCH_STARTED)
                .build());

        BufferedPublisher<Integer> pub = new BufferedPublisher<>("test-task-1", "pub-1", taskSyncContextHolder, 5,
                publishImmediately,
                onPublish
                        // .andThen(System.out::println)
                        .andThen(result::add));

        pub.start();

        int total = 1001;
        List<Integer> required = new ArrayList<>();
        for (int i = 0; i < total; i++) {
            pub.buffer(i);
            Thread.sleep(1);
            if (publishImmediately.test(i)) {
                required.add(i);
            }
        }
        pub.close();

        // System.out.println("published: " + result.size());
        assertThat(result)
                .containsAll(required) // no missed required elements
                .hasSizeGreaterThan(required.size()) // not only required elements
                .hasSizeLessThan(total) // some of not required haven't been published
                .hasSameSizeAs(new HashSet<>(result)); // no duplicates
        assertThat(Ordering.natural().isOrdered(result)).isTrue(); // correctly ordered
    }
}
