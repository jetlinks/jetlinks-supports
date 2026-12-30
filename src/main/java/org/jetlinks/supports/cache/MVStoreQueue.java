package org.jetlinks.supports.cache;

import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.h2.mvstore.*;
import org.h2.mvstore.type.DataType;
import org.jetlinks.core.cache.FileQueue;
import org.jetlinks.core.cache.FileQueueProxy;
import org.jetlinks.core.config.ConfigKey;
import org.jetlinks.core.utils.ConverterUtils;
import org.jetlinks.supports.utils.MVStoreUtils;
import org.springframework.util.Assert;
import reactor.core.publisher.Sinks;

import javax.annotation.Nonnull;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 基于 <a href="http://www.h2database.com/html/mvstore.html">h2database mvstore</a>实现的本地队列,可使用此队列进行数据本地持久化
 *
 * @param <T> Type
 */
@Slf4j
class MVStoreQueue<T> extends AbstractMVStoreQueue<T> {

    @SuppressWarnings("all")
    private final static AtomicLongFieldUpdater<MVStoreQueue> INDEX =
        AtomicLongFieldUpdater.newUpdater(MVStoreQueue.class, "index");

    private MVMap<Long, T> mvMap;

    private volatile long index = 0;

    private final Path storageFile;

    private final Map<String, Object> options;

    private final ReentrantLock pollLock = new ReentrantLock();
    private final ReentrantLock writeLock = new ReentrantLock();

    @SneakyThrows
    MVStoreQueue(Path filePath,
                 String name,
                 Map<String, Object> options) {
        super(name);
        Files.createDirectories(filePath);
        this.storageFile = filePath.resolve(name);
        this.options = options;
        store = openStore();
    }

    MVStoreQueue(MVMap<Long, T> mvMap) {
        super(mvMap.getName());
        this.storageFile = null;
        this.options = null;
        this.mvMap = mvMap;
        if (!mvMap.isEmpty()) {
            INDEX.set(this, mvMap.lastKey());
        }
    }

    @Override
    MVStore openStore() {
        return MVStoreUtils.open(
            storageFile.toFile(),
            name,
            builder -> applyStoreOptions(builder, options, 16, 32 * 1024)
                .backgroundExceptionHandler(((t, e) -> log.warn("{} UncaughtException", name, e))),
            store -> {
                Object type = options.get("valueType");
                MVMap.Builder<Long, T> mapBuilder = new MVMap.Builder<>();
                if (type instanceof DataType) {
                    mapBuilder.valueType(((DataType<T>) type));
                }
                mvMap = MVStoreUtils.openMap(store, "queue", mapBuilder);
                if (!mvMap.isEmpty() && index == 0) {
                    INDEX.set(this, mvMap.lastKey());
                }
                return store;
            });
    }

    static MVStore.Builder applyStoreOptions(MVStore.Builder builder,
                                            Map<String, Object> options,
                                            int defaultCacheSize,
                                            int defaultAutoCommitBufferSize) {
        builder.cacheSize(storeIntOption(options, "cacheSize", "jetlinks.filequeue.cache-size", defaultCacheSize));
        builder.autoCommitBufferSize(storeIntOption(
            options,
            "autoCommitBufferSize",
            "jetlinks.filequeue.auto-commit-buffer-size",
            defaultAutoCommitBufferSize));
        if (storeBooleanOption(options, "compress", "jetlinks.filequeue.compress", true)) {
            builder.compress();
        }
        return builder;
    }

    private static int storeIntOption(Map<String, Object> options,
                                      String key,
                                      String property,
                                      int defaultValue) {
        Object value = storeOption(options, key, property);
        return value == null ? defaultValue : ConverterUtils.convert(value, Integer.class);
    }

    private static boolean storeBooleanOption(Map<String, Object> options,
                                              String key,
                                              String property,
                                              boolean defaultValue) {
        Object value = storeOption(options, key, property);
        return value == null ? defaultValue : ConverterUtils.convert(value, Boolean.class);
    }

    private static Object storeOption(Map<String, Object> options, String key, String property) {
        Object value = options == null ? null : options.get(key);
        if (value != null) {
            return value;
        }
        String fromProperty = System.getProperty(property);
        return fromProperty == null || fromProperty.isEmpty() ? null : fromProperty;
    }

    @Override
    public T removeFirst() {
        return poll();
    }

    @Override
    public T removeLast() {
        return pollOne(false);
    }

    @Override
    int sizeInStore() {
        return mvMap.size();
    }

    @Override
    public boolean isEmpty() {
        return operationInStore(() -> mvMap.isEmpty(), () -> true);
    }

    @Override
    public boolean contains(Object o) {
        return operationInStore(() -> mvMap.containsValue(o), () -> false);
    }

    @Override
    @Nonnull
    public Iterator<T> iterator() {
        Cursor<Long, T> cursor = operationInStore(() -> mvMap.cursor(null, null, false));

        return new Iterator<T>() {
            @Override
            public boolean hasNext() {
                return cursor.hasNext();
            }

            @Override
            public T next() {
                T next = cursor.getValue();
                cursor.next();
                return next;
            }

            @Override
            public void remove() {
                checkNotInOperation();
                operationInStore(() -> mvMap.remove(cursor.getKey()));
            }
        };
    }

    @Override
    @Nonnull
    public Object[] toArray() {
        return toArray(new Object[0]);
    }

    @Override
    @Nonnull
    public <T1> T1[] toArray(@Nonnull T1[] a) {
        return stream().toArray((i) -> a);
    }

    @Override
    public boolean add(T t) {
        return operationInStore(() -> {
            if (t == null) {
                return false;
            }
            writeLock.lock();
            try {
                doAdd(t);
                return true;
            } finally {
                writeLock.unlock();
            }
        });
    }

    private void doAdd(T value) {
        mvMap.put(INDEX.incrementAndGet(this), value);
    }

    @Override
    public boolean remove(Object o) {
        throw new UnsupportedOperationException("remove unsupported");
    }

    @Override
    public boolean containsAll(@Nonnull Collection<?> c) {
        return operationInStore(() -> mvMap.values().containsAll(c), c::isEmpty);
    }

    @Override
    public boolean addAll(@Nonnull Collection<? extends T> c) {
        return operationInStore(() -> {
            writeLock.lock();
            try {
                for (T value : c) {
                    doAdd(value);
                }
                return true;
            } finally {
                writeLock.unlock();
            }
        });
    }

    @Override
    public boolean removeAll(@Nonnull Collection<?> c) {
        throw new UnsupportedOperationException("removeAll unsupported");
    }

    @Override
    public boolean retainAll(@Nonnull Collection<?> c) {
        throw new UnsupportedOperationException("retainAll unsupported");
    }

    @Override
    void clearInStore() {
        mvMap.clear();
        INDEX.set(this, 0);
    }

    @Override
    public boolean offer(T t) {
        return add(t);
    }

    @Override
    public T remove() {
        T data = poll();
        if (data == null) {
            throw new NoSuchElementException("No such element in file " + storageFile);
        }
        return data;
    }

    @Override
    public T poll() {
        return pollOne(true);
    }

    private T pollOne(boolean fifo) {
        checkNotInOperation();
        return operationInStore(() -> {
            pollLock.lock();
            try {
                Long key = fifo ? mvMap.firstKey() : mvMap.lastKey();
                return key == null ? null : mvMap.remove(key);
            } finally {
                pollLock.unlock();
            }
        }, () -> null);
    }

    @Override
    public int poll(int size, Collection<? super T> container) {
        return pollBatch(size, container, true).count();
    }

    @Override
    public int pollLast(int size, Collection<? super T> container) {
        return pollBatch(size, container, false).count();
    }

    record BatchResult(int count, boolean rejected) {
        static final BatchResult EMPTY = new BatchResult(0, false);
    }

    BatchResult pollBatch(int size, Collection<? super T> container, boolean fifo) {
        if (size <= 0) {
            return BatchResult.EMPTY;
        }
        checkNotInOperation();
        return operationInStore(() -> {
            pollLock.lock();
            try {
                int n = 0;
                while (n < size) {
                    Long key = fifo ? mvMap.firstKey() : mvMap.lastKey();
                    if (key == null) {
                        break;
                    }
                    T value = mvMap.get(key);
                    if (value == null) {
                        break;
                    }
                    // Keep the entry until the caller accepts it. Never replay a partially delivered batch.
                    if (!container.add(value)) {
                        return new BatchResult(n, true);
                    }
                    mvMap.remove(key);
                    n++;
                }
                return n == 0 ? BatchResult.EMPTY : new BatchResult(n, false);
            } finally {
                pollLock.unlock();
            }
        }, () -> BatchResult.EMPTY);
    }

    @Override
    public T element() {
        if (mvMap.isClosed()) {
            return null;
        }
        T data = peek();
        if (data == null) {
            throw new NoSuchElementException("No such element in file " + storageFile);
        }
        return data;
    }

    @Override
    public T peek() {
        return operationInStore(() -> mvMap.get(mvMap.firstKey()), () -> null);
    }


    static class Builder<T> implements FileQueue.Builder<T> {
        private String name;
        private Path path;

        private final Map<String, Object> options = new HashMap<>();

        @Override
        public FileQueue.Builder<T> name(String name) {
            this.name = name;
            return this;
        }

        @Override
        public FileQueue.Builder<T> path(Path path) {
            this.path = path;
            return this;
        }

        @Override
        public FileQueue.Builder<T> options(Map<String, Object> options) {
            this.options.putAll(options);
            return this;
        }

        @Override
        public FileQueue.Builder<T> option(String key, Object value) {
            this.options.put(key, value);
            return this;
        }

        @Override
        public <V> FileQueue.Builder<T> option(ConfigKey<V> key, V value) {
            this.options.put(key.getName(), value);
            return this;
        }

        @Override
        public Sinks.Many<T> buildFluxProcessor(boolean clearWhenDispose) {
            // Reactor signals termination before draining outstanding demand. Cancellation calls clear().
            var queue = new FileQueueProxy<T>(build()) {
                private volatile boolean terminating;

                @Override
                public void close() {
                    terminating = true;
                    if (isEmpty()) {
                        super.close();
                    }
                }

                @Override
                public T poll() {
                    T value = super.poll();
                    if (terminating && isEmpty()) {
                        super.close();
                    }
                    return value;
                }

                @Override
                public void clear() {
                    try {
                        if (clearWhenDispose) {
                            super.clear();
                        }
                    } finally {
                        super.close();
                    }
                }
            };
            return Sinks.unsafe().many().unicast().onBackpressureBuffer(queue, queue::close);
        }

        @Override
        public FileQueue<T> build() {
            Assert.hasText(name, "name must not be empty");
            Assert.notNull(path, "path must not be null");
            Assert.notNull(path, "codec must not be null");
            int concurrency = ConverterUtils
                .convert(options.getOrDefault("concurrency", 1), Integer.class);
            if (concurrency > 1) {
                return new ConcurrencyMVStoreQueue<>(path, name, options, ConverterUtils.convert(options.get("concurrency"), Integer.class));
            }
            return new MVStoreQueue<>(path, name, options);

        }
    }
}
