package org.jetlinks.supports.cache;

import org.h2.mvstore.MVStore;
import org.jetlinks.core.cache.FileQueue;

import java.time.Duration;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Supplier;

/**
 * 普通队列与分片队列共用的文件生命周期。先持有读锁，再获取单个队列的读写操作锁。
 */
abstract class AbstractMVStoreQueue<T> implements FileQueue<T> {

    private final ReentrantReadWriteLock loadLock = new ReentrantReadWriteLock();
    private boolean closed;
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
            loadLock.readLock().lock();
            try {
                if (closed) {
                    return afterClose.get();
                }
                if (!store.isClosed()) {
                    return operation.get();
                }
            } finally {
                loadLock.readLock().unlock();
            }

            // Recover before starting an operation. A failed callback may already have transferred a prefix.
            checkNotInOperation();
            loadLock.writeLock().lock();
            try {
                if (!closed && store.isClosed()) {
                    store = openStore();
                }
            } finally {
                loadLock.writeLock().unlock();
            }
        }
    }

    // A batch still owns its current item while the destination decides whether to accept it.
    final void checkNotInOperation() {
        if (loadLock.getReadHoldCount() != 0) {
            throw new IllegalStateException("Cannot consume, clear, close or reopen a file queue from its own operation");
        }
    }

    @Override
    public void clear() {
        checkNotInOperation();
        loadLock.writeLock().lock();
        try {
            if (!closed) {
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
        checkNotInOperation();
        loadLock.writeLock().lock();
        try {
            if (closed || store == null) {
                return;
            }
            closed = true;
            if (!store.isClosed()) {
                store.close(sizeInStore() < 1_000_000 ? -1 : 20_000);
            }
        } finally {
            loadLock.writeLock().unlock();
        }
    }

    @Override
    public void flush() {
        loadLock.readLock().lock();
        try {
            if (!closed && store != null && !store.isClosed()) {
                store.compactFile((int) Duration.ofSeconds(30).toMillis());
            }
        } finally {
            loadLock.readLock().unlock();
        }
    }
}
