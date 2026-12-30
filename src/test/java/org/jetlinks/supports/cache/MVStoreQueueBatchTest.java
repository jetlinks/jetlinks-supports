package org.jetlinks.supports.cache;

import org.jetlinks.core.cache.FileQueue;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import reactor.core.publisher.Sinks;
import reactor.test.StepVerifier;

import java.util.AbstractList;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

@RunWith(Parameterized.class)
public class MVStoreQueueBatchTest {

    @Parameterized.Parameters(name = "shards={0}")
    public static Object[] shards() {
        return new Object[]{1, 3};
    }

    @Parameterized.Parameter
    public int shards;

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private FileQueue.Builder<Integer> builder() {
        return FileQueue.<Integer>builder()
            .path(folder.getRoot().toPath())
            .name("queue")
            .option("concurrency", shards);
    }

    @Test
    public void addAllDoesNotReplayAnAcceptedPrefix() {
        FileQueue<Integer> queue = builder().build();
        AtomicInteger attempts = new AtomicInteger();
        IllegalArgumentException failure = new IllegalArgumentException();
        try {
            List<Integer> source = new AbstractList<>() {
                @Override
                public Integer get(int index) {
                    if (index == 1 && attempts.incrementAndGet() == 1) {
                        throw failure;
                    }
                    return index + 1;
                }

                @Override
                public int size() {
                    return 3;
                }
            };
            assertSame(failure, assertThrows(IllegalArgumentException.class, () -> queue.addAll(source)));
            assertEquals(1, attempts.get());
        } finally {
            queue.close();
        }
        assertRemaining(List.of(1));
    }

    @Test
    public void fifoKeepsTheUnacceptedItem() {
        checkRejectedItem(false);
    }

    @Test(timeout = 5000)
    public void nestedFailureDoesNotTryToReopenUnderTheOuterReadLock() {
        FileQueue<Integer> queue = builder().build();
        try {
            queue.add(1);
            assertThrows(IllegalStateException.class, () -> queue.poll(1, new ArrayList<Integer>() {
                @Override
                public boolean add(Integer value) {
                    queue.addAll(new AbstractList<Integer>() {
                        @Override
                        public Integer get(int index) {
                            queue.close();
                            return 2;
                        }

                        @Override
                        public int size() {
                            return 1;
                        }
                    });
                    return true;
                }
            }));
        } finally {
            queue.close();
        }
        assertRemaining(List.of(1));
    }

    @Test
    public void rejectedTransferDoesNotRemoveOrRedeliverTheItem() {
        FileQueue<Integer> queue = builder().build();
        AtomicInteger attempts = new AtomicInteger();
        try {
            queue.add(1);
            assertEquals(0, queue.poll(1, new ArrayList<Integer>() {
                @Override
                public boolean add(Integer value) {
                    attempts.incrementAndGet();
                    assertThrows(IllegalStateException.class, queue::poll);
                    return false;
                }
            }));
            assertEquals(1, attempts.get());
        } finally {
            queue.close();
        }
        assertRemaining(List.of(1));
    }

    @Test
    public void lifoKeepsTheUnacceptedItem() {
        checkRejectedItem(true);
    }

    private void checkRejectedItem(boolean reverse) {
        FileQueue<Integer> queue = builder().build();
        List<Integer> target = new ArrayList<>() {
            @Override
            public boolean add(Integer value) {
                if (value == 2) {
                    queue.close();
                }
                return super.add(value);
            }
        };
        try {
            queue.addAll(List.of(1, 2, 3));
            assertThrows(IllegalStateException.class, () -> {
                if (reverse) {
                    queue.pollLast(3, target);
                } else {
                    queue.poll(3, target);
                }
            });
            assertEquals(reverse ? List.of(3) : List.of(1), target);
        } finally {
            queue.close();
        }
        assertRemaining(reverse ? List.of(1, 2) : List.of(2, 3));
    }

    private void assertRemaining(List<Integer> expected) {
        FileQueue<Integer> reopened = builder().build();
        try {
            List<Integer> actual = new ArrayList<>();
            assertEquals(expected.size(), reopened.poll(10, actual));
            assertEquals(expected, actual);
            assertTrue(reopened.isEmpty());
        } finally {
            reopened.close();
        }
    }

    @Test
    public void reactorCanDrainAfterTermination() {
        Sinks.Many<Integer> sink = builder().buildFluxProcessor(true);
        StepVerifier.create(sink.asFlux())
            .then(() -> assertEquals(Sinks.EmitResult.OK, sink.tryEmitNext(1)))
            .expectNext(1)
            .then(() -> assertEquals(Sinks.EmitResult.OK, sink.tryEmitComplete()))
            .verifyComplete();
    }

    @Test
    public void emptyReactorQueueCanTerminateWithAnError() {
        Sinks.Many<Integer> sink = builder().buildFluxProcessor(false);
        IllegalStateException failure = new IllegalStateException();
        StepVerifier.create(sink.asFlux())
            .then(() -> assertEquals(Sinks.EmitResult.OK, sink.tryEmitError(failure)))
            .expectErrorMatches(error -> error == failure)
            .verify();
    }

    @Test
    public void completionWaitsForOutstandingDemand() {
        Sinks.Many<Integer> sink = builder().buildFluxProcessor(false);
        StepVerifier.create(sink.asFlux(), 0)
            .then(() -> assertEquals(Sinks.EmitResult.OK, sink.tryEmitNext(1)))
            .then(() -> assertEquals(Sinks.EmitResult.OK, sink.tryEmitComplete()))
            .thenRequest(1)
            .expectNext(1)
            .verifyComplete();
        assertRemaining(List.of());
    }

    @Test
    public void cancelWithClearingDiscardsUndeliveredItems() {
        Sinks.Many<Integer> sink = builder().buildFluxProcessor(true);
        StepVerifier.create(sink.asFlux(), 0)
            .then(() -> assertEquals(Sinks.EmitResult.OK, sink.tryEmitNext(1)))
            .thenCancel()
            .verify();
        assertRemaining(List.of());
    }

    @Test
    public void cancelWithoutClearingKeepsUndeliveredItems() {
        Sinks.Many<Integer> sink = builder().buildFluxProcessor(false);
        StepVerifier.create(sink.asFlux(), 0)
            .then(() -> assertEquals(Sinks.EmitResult.OK, sink.tryEmitNext(1)))
            .thenCancel()
            .verify();
        assertRemaining(List.of(1));
    }

    @Test
    public void reactorCanCancelAfterDelivery() {
        Sinks.Many<Integer> sink = builder().buildFluxProcessor(true);
        StepVerifier.create(sink.asFlux())
            .then(() -> assertEquals(Sinks.EmitResult.OK, sink.tryEmitNext(1)))
            .expectNext(1)
            .thenCancel()
            .verify();
    }
}
