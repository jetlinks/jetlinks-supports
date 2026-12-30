package org.jetlinks.supports.cache;

import org.jetlinks.core.cache.FileQueue;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class MVStoreQueueCloseTest {
    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private FileQueue<Integer> open(int shards) {
        Path dir = folder.getRoot().toPath();
        String name = "queue-" + shards;
        return shards == 1
            ? new MVStoreQueue<>(dir, name, Map.of())
            : new ConcurrencyMVStoreQueue<>(dir, name, Map.of(), shards);
    }

    @Test
    public void closeWaitsForOrdinaryQueue() throws Exception {
        checkClose(1);
    }

    @Test
    public void closeWaitsForShardedQueue() throws Exception {
        checkClose(3);
    }

    @Test(timeout = 5000)
    public void rejectCloseFromBatchCallbackWithoutDeadlock() {
        for (int shards : new int[]{1, 3}) {
            FileQueue<Integer> queue = open(shards);
            try {
                queue.add(1);
                assertEquals(1, queue.poll(1, new ArrayList<Integer>() {
                    @Override
                    public boolean add(Integer value) {
                        assertThrows(IllegalStateException.class, queue::close);
                        return super.add(value);
                    }
                }));
                assertTrue(queue.add(2));
            } finally {
                queue.close();
            }
        }
    }

    @Test
    public void waitingCloseDoesNotBlockAReentrantAdd() throws Exception {
        FileQueue<Integer> queue = open(1);
        queue.add(1);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        FutureTask<Integer> poll = new FutureTask<>(() -> queue.poll(1, new ArrayList<Integer>() {
            @Override
            public boolean add(Integer value) {
                entered.countDown();
                try {
                    assertTrue(resume.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
                queue.add(3);
                return super.add(value);
            }
        }));
        start(poll);
        assertTrue(entered.await(5, TimeUnit.SECONDS));
        FutureTask<Void> close = new FutureTask<>(queue::close, null);
        FutureTask<Void> write = new FutureTask<>(() -> assertThrows(IllegalStateException.class, () -> queue.add(2)), null);
        try {
            awaitBlocked(start(close));
            awaitBlocked(start(write));
        } finally {
            resume.countDown();
        }
        assertEquals(1, (int) poll.get(5, TimeUnit.SECONDS));
        close.get(5, TimeUnit.SECONDS);
        write.get(5, TimeUnit.SECONDS);
        FileQueue<Integer> reopened = open(1);
        try {
            assertEquals(Integer.valueOf(3), reopened.poll());
            assertTrue(reopened.isEmpty());
        } finally {
            reopened.close();
        }
    }

    private static Thread start(Runnable task) {
        Thread thread = new Thread(task);
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    private static void awaitBlocked(Thread thread) {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (thread.getState() != Thread.State.WAITING && System.nanoTime() < end) {
            Thread.yield();
        }
        assertEquals(Thread.State.WAITING, thread.getState());
    }

    private void checkClose(int shards) throws Exception {
        FileQueue<Integer> queue = open(shards);
        queue.addAll(List.of(1, 2, 3));
        CountDownLatch first = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        CountDownLatch closing = new CountDownLatch(1);
        List<Integer> taken = new ArrayList<>() {
            @Override
            public boolean add(Integer value) {
                if (isEmpty()) {
                    first.countDown();
                    try {
                        assertTrue(resume.await(5, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        throw new AssertionError(e);
                    }
                }
                return super.add(value);
            }
        };
        var workers = Executors.newFixedThreadPool(2);
        try {
            var poll = workers.submit(() -> queue.poll(2, taken));
            assertTrue(first.await(5, TimeUnit.SECONDS));
            var close = workers.submit(() -> {
                closing.countDown();
                queue.close();
            });
            assertTrue(closing.await(5, TimeUnit.SECONDS));
            assertThrows(TimeoutException.class, () -> close.get(200, TimeUnit.MILLISECONDS));
            resume.countDown();
            assertEquals(2, (int) poll.get(5, TimeUnit.SECONDS));
            close.get(5, TimeUnit.SECONDS);
            assertEquals(List.of(1, 2), taken);
            assertThrows(IllegalStateException.class, () -> queue.add(4));
            queue.flush();
            queue.close();
        } finally {
            resume.countDown();
            workers.shutdownNow();
            workers.awaitTermination(5, TimeUnit.SECONDS);
            queue.close();
        }

        FileQueue<Integer> reopened = open(shards);
        try {
            assertEquals(Integer.valueOf(3), reopened.poll());
            assertTrue(reopened.isEmpty());
        } finally {
            reopened.close();
        }
    }
}
