package org.jetlinks.supports.cache;

import org.h2.mvstore.MVStore;
import org.jetlinks.core.cache.FileQueue;

import java.time.Duration;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Supplier;

/**
 * 普通队列与分片队列共用的文件生命周期。先持有读锁，再获取单个队列的读写操作锁。
 */
abstract class AbstractMVStoreQueue<T> implements FileQueue<T> {

    private static final ThreadLocal<Boolean> IN_BATCH = new ThreadLocal<>();
    private final ReentrantReadWriteLock loadLock = new ReentrantReadWriteLock();
    private volatile boolean closing;
    final String name;
    MVStore store;

    AbstractMVStoreQueue(String name) {
        this.name = name;
    }

    abstract MVStore openStore();

    abstract int sizeInStore();

    abstract void clearInStore();

    final <R> R operationInStore(Supplier<R> operation) {
        return operationInStore(operation, () -> {
            throw new IllegalStateException("file queue " + name + " is closed");
        });
    }

    final <R> R operationInStore(Supplier<R> operation, Supplier<R> afterClose) {
        // A shard is always accessed under its owner's lifecycle lock.
        if (store == null) {
            return operation.get();
        }
        for (;;) {
            if (!enter()) {
                return afterClose.get();
            }
            try {
                if (!store.isClosed()) {
                    return operation.get();
                }
            } finally {
                loadLock.readLock().unlock();
            }

            // Recover before starting an operation. A failed callback may already have transferred a prefix.
            lockExclusive(false);
            try {
                if (!closing && store.isClosed()) {
                    store = openStore();
                }
            } finally {
                loadLock.writeLock().unlock();
            }
        }
    }

    final <R> R inBatch(Lock lock, Supplier<R> operation) {
        // Acquire the outer operation's lock normally. Only nested calls must avoid waiting.
        acquire(lock);
        boolean outer = IN_BATCH.get() == null;
        if (outer) {
            IN_BATCH.set(true);
        }
        try {
            return operation.get();
        } finally {
            if (outer) {
                IN_BATCH.remove();
            }
            lock.unlock();
        }
    }

    private boolean tryAcquire(Lock lock) {
        if (lock.tryLock()) {
            return true;
        }
        if (IN_BATCH.get() != null) {
            throw new IllegalStateException("Cannot wait for file queue " + name + " from a batch callback");
        }
        return false;
    }

    final void acquire(Lock lock) {
        if (!tryAcquire(lock)) {
            lock.lock();
        }
    }

    private void lockExclusive(boolean close) {
        checkNotInOperation();
        boolean acquired = tryAcquire(loadLock.writeLock());
        if (close) {
            closing = true;
        }
        if (!acquired) {
            loadLock.writeLock().lock();
        }
    }

    private boolean enter() {
        if (closing && loadLock.getReadHoldCount() == 0) {
            return false;
        }
        // A queued close must not block a transfer from another queue whose close is also waiting.
        // tryLock bypasses queued writers. Recheck admission under the lock in case close just started.
        acquire(loadLock.readLock());
        if (closing && loadLock.getReadHoldCount() == 1) {
            loadLock.readLock().unlock();
            return false;
        }
        return true;
    }

    // A batch still owns its current item while the destination decides whether to accept it.
    final void checkNotInOperation() {
        if (loadLock.getReadHoldCount() != 0) {
            throw new IllegalStateException("Cannot consume, clear, close or reopen a file queue from its own operation");
        }
    }

    @Override
    public void clear() {
        lockExclusive(false);
        try {
            if (!closing) {
                if (store != null && store.isClosed()) {
                    store = openStore();
                }
                clearInStore();
            }
        } finally {
            loadLock.writeLock().unlock();
        }
    }

    @Override
    public int size() {
        return operationInStore(this::sizeInStore, () -> 0);
    }

    @Override
    public void close() {
        lockExclusive(true);
        try {
            if (store != null && !store.isClosed()) {
                store.close(sizeInStore() < 1_000_000 ? -1 : 20_000);
            }
        } finally {
            loadLock.writeLock().unlock();
        }
    }

    @Override
    public void flush() {
        if (!enter()) {
            return;
        }
        try {
            if (store != null && !store.isClosed()) {
                store.compactFile((int) Duration.ofSeconds(30).toMillis());
            }
        } finally {
            loadLock.readLock().unlock();
        }
    }
}
