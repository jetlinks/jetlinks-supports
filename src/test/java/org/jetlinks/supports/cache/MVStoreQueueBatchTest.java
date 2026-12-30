package org.jetlinks.supports.cache;

import org.h2.mvstore.MVStoreException;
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
    public void storageFailureAfterAcceptanceCanRedeliverTheItem() {
        var queue = (AbstractMVStoreQueue<Integer>) builder().build();
        List<Integer> received = new ArrayList<>() {
            @Override
            public boolean add(Integer value) {
                super.add(value);
                queue.store.closeImmediately();
                return true;
            }
        };
        try {
            queue.add(1);
            queue.store.commit();
            assertThrows(MVStoreException.class, () -> queue.poll(1, received));
            assertEquals(List.of(1), received);
        } finally {
            queue.close();
        }
        assertRemaining(List.of(1));
    }

    @Test
    public void completionWaitsForDemandThroughBothBuilderPaths() {
        for (boolean fluent : new boolean[]{true, false}) {
            FileQueue.Builder<Integer> spi = FileQueue.builder();
            var configured = spi.path(folder.getRoot().toPath()).name("queue").option("concurrency", shards);
            Sinks.Many<Integer> sink = (fluent ? configured : spi).buildFluxProcessor(false);
            StepVerifier.create(sink.asFlux(), 0)
                .then(() -> assertEquals(Sinks.EmitResult.OK, sink.tryEmitNext(1)))
                .then(() -> assertEquals(Sinks.EmitResult.OK, sink.tryEmitComplete()))
                .thenRequest(1)
                .expectNext(1)
                .verifyComplete();
            assertRemaining(List.of());
        }
    }

    @Test
    public void cancellationHonorsRetentionWithAndWithoutDiscard() {
        for (boolean clear : new boolean[]{false, true}) {
            for (boolean discard : new boolean[]{false, true}) {
                Sinks.Many<Integer> sink = builder().buildFluxProcessor(clear);
                List<Integer> discarded = new ArrayList<>();
                var flux = sink.asFlux();
                StepVerifier.create(discard ? flux.doOnDiscard(Integer.class, discarded::add) : flux, 0)
                    .then(() -> assertEquals(Sinks.EmitResult.OK, sink.tryEmitNext(1)))
                    .thenCancel()
                    .verify();
                assertEquals(clear && discard ? List.of(1) : List.of(), discarded);
                assertRemaining(clear ? List.of() : List.of(1));
            }
        }
    }
}
