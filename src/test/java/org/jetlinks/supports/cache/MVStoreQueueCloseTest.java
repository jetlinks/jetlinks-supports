package org.jetlinks.supports.cache;

import org.jetlinks.core.cache.FileQueue;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.nio.file.Path;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class MVStoreQueueCloseTest {
    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private AbstractMVStoreQueue<Integer> open(int shards) {
        return open(shards, "queue-" + shards);
    }

    private AbstractMVStoreQueue<Integer> open(int shards, String name) {
        Path dir = folder.getRoot().toPath();
        return shards == 1
            ? new MVStoreQueue<>(dir, name, Map.of())
            : new ConcurrencyMVStoreQueue<>(dir, name, Map.of(), shards);
    }

    @Test
    public void autoReopenAppendsAfterTheLastPersistedKey() {
        for (int shards : new int[]{1, 3}) {
            var queue = open(shards);
            try {
                queue.add(1);
                queue.store.commit();
                queue.store.closeImmediately();

                var other = open(shards);
                try {
                    other.addAll(List.of(2, 3));
                } finally {
                    other.close();
                }

                assertTrue(queue.add(4));
                List<Integer> values = new ArrayList<>();
                queue.poll(5, values);
                assertEquals(List.of(1, 2, 3, 4), values);
            } finally {
                queue.close();
            }
        }
    }

    @Test
    public void flushPersistsBothRemovalAndAppendBeforeAbruptClose() {
        for (int shards : new int[]{1, 3}) {
            var queue = open(shards);
            try {
                queue.store.setAutoCommitDelay(0);
                queue.addAll(List.of(1, 2, 3));
                queue.store.commit();
                assertEquals(Integer.valueOf(1), queue.poll());
                queue.add(4);
                queue.flush();
            } finally {
                queue.store.closeImmediately();
            }

            var reopened = open(shards);
            try {
                List<Integer> values = new ArrayList<>();
                reopened.poll(4, values);
                assertEquals(List.of(2, 3, 4), values);
            } finally {
                reopened.close();
            }
        }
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
        var poll = transfer(queue, queue, entered, resume);
        assertTrue(entered.await(5, TimeUnit.SECONDS));
        FutureTask<Void> close = new FutureTask<>(queue::close, null);
        FutureTask<Void> write = new FutureTask<>(() -> assertThrows(IllegalStateException.class, () -> queue.add(2)), null);
        try {
            awaitBlocked(start(close));
            start(write);
            write.get(5, TimeUnit.SECONDS);
        } finally {
            resume.countDown();
        }
        assertEquals(1, (int) poll.get(5, TimeUnit.SECONDS));
        close.get(5, TimeUnit.SECONDS);
        FileQueue<Integer> reopened = open(1);
        try {
            assertEquals(Integer.valueOf(1), reopened.poll());
            assertTrue(reopened.isEmpty());
        } finally {
            reopened.close();
        }
    }

    @Test
    public void oppositeBatchCallbacksCannotWaitForEachOthersLocks() throws Exception {
        for (int shards : new int[]{1, 3}) {
            FileQueue<Integer> a = open(shards, "left-" + shards);
            FileQueue<Integer> b = open(shards, "right-" + shards);
            a.add(1);
            b.add(2);
            var entered = new CountDownLatch(2);
            var checked = new CountDownLatch(2);
            var ab = checkCallback(a, b, entered, checked);
            var ba = checkCallback(b, a, entered, checked);
            assertEquals(0, (int) ab.get(5, TimeUnit.SECONDS));
            assertEquals(0, (int) ba.get(5, TimeUnit.SECONDS));
            try {
                assertEquals(Integer.valueOf(1), a.poll());
                assertEquals(Integer.valueOf(2), b.poll());
                assertTrue(a.add(3));
                assertTrue(b.add(4));
            } finally {
                a.close();
                b.close();
            }
        }
    }

    private static FutureTask<Integer> checkCallback(FileQueue<Integer> from, FileQueue<Integer> to,
                                                     CountDownLatch entered, CountDownLatch checked) {
        var task = new FutureTask<>(() -> from.poll(1, new ArrayList<Integer>() {
            @Override
            public boolean add(Integer value) {
                awaitBoth(entered);
                assertThrows(IllegalStateException.class, to::poll);
                assertThrows(IllegalStateException.class, () -> to.pollLast(1, new ArrayList<>()));
                assertThrows(IllegalStateException.class, to::clear);
                assertThrows(IllegalStateException.class, to::close);
                awaitBoth(checked);
                return false;
            }
        }));
        start(task);
        return task;
    }

    @Test
    public void nestedWritesFailWithoutBlockingOrReplayingTheOuterBatch() throws Exception {
        FileQueue<Integer> a = open(1, "a");
        FileQueue<Integer> b = open(1, "b");
        var entered = new CountDownLatch(2);
        var checked = new CountDownLatch(2);
        var ab = checkWrite(a, b, entered, checked);
        var ba = checkWrite(b, a, entered, checked);
        assertTrue(ab.get(5, TimeUnit.SECONDS));
        assertTrue(ba.get(5, TimeUnit.SECONDS));
        for (var queue : List.of(a, b)) {
            try {
                assertEquals(Integer.valueOf(1), queue.poll());
                assertTrue(queue.isEmpty());
            } finally {
                queue.close();
            }
        }
    }

    private static FutureTask<Boolean> checkWrite(FileQueue<Integer> from, FileQueue<Integer> to,
                                                  CountDownLatch entered, CountDownLatch checked) {
        var task = new FutureTask<>(() -> from.addAll(new AbstractList<Integer>() {
            @Override
            public Integer get(int index) {
                awaitBoth(entered);
                assertThrows(IllegalStateException.class, () -> to.add(2));
                assertThrows(IllegalStateException.class, () -> to.addAll(List.of(3)));
                awaitBoth(checked);
                return 1;
            }

            @Override
            public int size() {
                return 1;
            }
        }));
        start(task);
        return task;
    }

    private static void awaitBoth(CountDownLatch latch) {
        latch.countDown();
        try {
            assertTrue(latch.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    @Test
    public void closingQueuesRejectOppositeTransfersAndRetainBothItems() throws Exception {
        for (int shards : new int[]{1, 3}) {
            FileQueue<Integer> a = open(shards, "a-" + shards);
            FileQueue<Integer> b = open(shards, "b-" + shards);
            a.add(1);
            b.add(2);
            CountDownLatch entered = new CountDownLatch(2);
            CountDownLatch resume = new CountDownLatch(1);
            var ab = transfer(a, b, entered, resume);
            var ba = transfer(b, a, entered, resume);
            var closeA = new FutureTask<Void>(a::close, null);
            var closeB = new FutureTask<Void>(b::close, null);
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                awaitBlocked(start(closeA));
                awaitBlocked(start(closeB));
            } finally {
                resume.countDown();
            }
            for (var transfer : List.of(ab, ba)) {
                ExecutionException failure = assertThrows(ExecutionException.class, () -> transfer.get(5, TimeUnit.SECONDS));
                assertTrue(failure.getCause() instanceof IllegalStateException);
            }
            closeA.get(5, TimeUnit.SECONDS);
            closeB.get(5, TimeUnit.SECONDS);
            for (String name : List.of("a", "b")) {
                FileQueue<Integer> reopened = open(shards, name + "-" + shards);
                try {
                    assertEquals(Integer.valueOf(name.equals("a") ? 1 : 2), reopened.poll());
                    assertTrue(reopened.isEmpty());
                } finally {
                    reopened.close();
                }
            }
        }
    }

    private static FutureTask<Integer> transfer(FileQueue<Integer> from, FileQueue<Integer> to,
                                                CountDownLatch entered, CountDownLatch resume) {
        var task = new FutureTask<>(() -> from.poll(1, new ArrayList<Integer>() {
            @Override
            public boolean add(Integer value) {
                entered.countDown();
                try {
                    assertTrue(resume.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
                return to.add(value);
            }
        }));
        start(task);
        return task;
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
