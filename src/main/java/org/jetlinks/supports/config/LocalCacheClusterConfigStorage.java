package org.jetlinks.supports.config;

import com.google.common.collect.Maps;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.jetlinks.core.Value;
import org.jetlinks.core.Values;
import org.jetlinks.core.cluster.ClusterCache;
import org.jetlinks.core.config.ConfigKey;
import org.jetlinks.core.config.ConfigStorage;
import org.jetlinks.core.device.DeviceConfigKey;
import org.jetlinks.core.utils.Reactors;
import org.jetlinks.core.utils.RecyclerUtils;
import org.jetlinks.supports.cluster.SnapshotClusterCache;
import org.jetlinks.supports.cluster.RevisionedClusterCache;
import org.springframework.util.CollectionUtils;
import reactor.core.publisher.BaseSubscriber;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;
import reactor.core.publisher.Sinks;
import reactor.util.context.Context;
import reactor.util.context.ContextView;

import javax.annotation.Nonnull;
import javax.management.openmbean.CompositeData;
import javax.management.openmbean.CompositeDataSupport;
import javax.management.openmbean.CompositeType;
import javax.management.openmbean.OpenDataException;
import javax.management.openmbean.OpenType;
import javax.management.openmbean.SimpleType;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.function.ToIntFunction;

@Slf4j
public class LocalCacheClusterConfigStorage implements ConfigStorage {
    private static final Set<String> sharedKey = ConcurrentHashMap.newKeySet();

    public static final Value NULL = Value.simple(null);

    private static final Values EMPTY_VALUES = Values.of(Collections.emptyMap());

    private static final Mono<Values> EMPTY_VALUES_MONO = Mono.just(EMPTY_VALUES);

    private static final String[] ENTRY_FIELDS = {"key", "keyTruncated", "state", "version"};
    private static final CompositeType ENTRY_TYPE = createEntryType();

    @SneakyThrows(OpenDataException.class)
    private static CompositeType createEntryType() {
        return new CompositeType(
            "LocalConfigEntry", "Local config cache entry", ENTRY_FIELDS, ENTRY_FIELDS,
            new OpenType<?>[]{SimpleType.STRING, SimpleType.BOOLEAN, SimpleType.STRING, SimpleType.LONG});
    }

    private final Map<String, Cache> caches;
    final String id;
    private final EventBusStorageManager manager;

    private final ClusterCache<String, Object> clusterCache;

    private final long expires;
    private final Consumer<LocalCacheClusterConfigStorage> doOnClear;

    Throwable lastError;

    LocalCacheClusterConfigStorage(String id,
                                   EventBusStorageManager manager,
                                   ClusterCache<String, Object> clusterCache,
                                   long expires,
                                   Consumer<LocalCacheClusterConfigStorage> doOnClear,
                                   Map<String, Cache> cacheContainer) {
        this.id = id;
        this.manager = manager;
        this.clusterCache = clusterCache;
        this.expires = expires;
        this.doOnClear = doOnClear;
        this.caches = cacheContainer;
    }

    LocalCacheClusterConfigStorage(String id, EventBusStorageManager manager,
                                   ClusterCache<String, Object> clusterCache,
                                   long expires,
                                   Consumer<LocalCacheClusterConfigStorage> doOnClear) {
        this(id, manager, clusterCache, expires, doOnClear, new ConcurrentHashMap<>());
    }


    boolean isEmpty() {
        return caches.isEmpty();
    }

    int localEntryCount() {
        return caches.size();
    }

    // Read fields directly: getCached/getCachedValue renew idle TTL and are unsuitable for inspection.
    @SneakyThrows(OpenDataException.class)
    CompositeData[] inspect(int limit) {
        List<CompositeData> result = new ArrayList<>(Math.min(limit, caches.size()));
        for (Map.Entry<String, Cache> entry : caches.entrySet()) {
            Cache cache = entry.getValue();
            Value value = cache.cached;
            String key = entry.getKey();
            String state = cache.isExpired() ? "expired" : cache.loading != null ? "loading"
                : cache.ref == null ? "unloaded" : value == null ? "empty" : value == NULL ? "negative" : "value";
            result.add(new CompositeDataSupport(ENTRY_TYPE, ENTRY_FIELDS, new Object[]{
                key.length() <= 512 ? key : key.substring(0, 512), key.length() > 512, state, (long) cache.version
            }));
            if (result.size() == limit) {
                break;
            }
        }
        return result.toArray(new CompositeData[0]);
    }

    void cleanup() {
        if (expires > 0) {
            caches.forEach((k, v) -> {
                if (v.isExpired()) {
                    caches.remove(k, v);
                }
            });
        }
    }

    void error(Throwable err) {
        this.lastError = err;
    }

    private Cache createCache(String key) {
        return new Cache(key);
    }

    private Cache getOrCreateCache(String key) {
        Cache cache = caches.get(key);
        if (cache != null) {
            return cache;
        }
        return caches.computeIfAbsent(key, this::createCache);
    }

    @Override
    public Mono<Value> getConfig(String key) {
        return getConfig(key, null);
    }

    @Override
    public Mono<Value> getConfig(String key, Mono<Object> loader) {
        Cache cache = caches.get(key);
        if (cache != null) {
            Mono<Value> hit = loader == null ? cache.getRef() : cache.getLoadedRef();
            if (hit != null) {
                return hit;
            }
        }
        return Mono.deferContextual(ctx -> getOrCreateCache(key).reload(loader, ctx));
    }

    public boolean supportsRevisions() {
        return clusterCache instanceof RevisionedClusterCache && clusterCache.supportsAtomicUpdates();
    }

    public Mono<Map<String, String>> readRevisions(Collection<String> fields) {
        return ((RevisionedClusterCache<String, Object>) clusterCache).readRevisions(fields);
    }

    public Mono<Boolean> compareAndSetWithRevision(String key, Object expected, Object value,
                                                   int partition, int capacity) {
        return compareAndSetWithRevision(key, expected, Map.of(key, value), ignored -> partition, capacity);
    }

    public Mono<Boolean> compareAndSetWithRevision(String key, Object expected, Map<String, Object> updates,
                                                   ToIntFunction<String> partition, int capacity) {
        if (!(clusterCache instanceof RevisionedClusterCache<String, Object> revisions)) {
            return compareAndSet(key, expected, updates);
        }
        return Mono.defer(() -> {
            CacheNotify event = CacheNotify.expires(id, List.copyOf(updates.keySet()));
            return revisions.compareAndSetWithRevision(key, expected, updates, partition, capacity)
                .flatMap(changed -> afterCompare(changed, event))
                .doOnError(error -> clearLocalCache(event))
                .doOnCancel(() -> clearLocalCache(event));
        });
    }

    /** 仅丢弃本机匹配的条目，不向其他节点重复广播。 */
    public void invalidateLocal(java.util.function.Predicate<String> keys) {
        caches.keySet().removeIf(keys);
    }

    /** 已知变化键时直接移除，不遍历无关条目。 */
    public void invalidateLocal(Collection<String> keys) {
        keys.forEach(caches::remove);
    }

    @Override
    public Mono<Values> getConfigs(Collection<String> keys) {
        Mono<Values> cachedValues = getCachedValues(keys);
        if (cachedValues != null) {
            return cachedValues;
        }
        return Mono.defer(() -> readBatch(keys));
    }

    private Mono<Values> readBatch(Collection<String> keys) {
        if (manager != null && manager.isDisposed()) {
            return Mono.error(new IllegalStateException("Config storage manager closed"));
        }
        int remaining = keys.size();
        Map<String, Object> loaded = Maps.newHashMapWithExpectedSize(remaining);
        Map<String, PendingRead> missing = null;
        for (String key : keys) {
            Cache local = getOrCreateCache(key);
            int version = local.version;
            Value cached = local.getCached();
            if (cached != null) {
                //命中一级缓存
                Object value = cached.get();
                if (value != null) {
                    loaded.put(key, value);
                }
            } else {
                if (missing == null) {
                    missing = Maps.newHashMapWithExpectedSize(remaining);
                }
                missing.put(key, new PendingRead(local, version));
            }
            remaining--;
        }
        if (missing == null) {
            return loaded.isEmpty()
                ? EMPTY_VALUES_MONO
                : Mono.just(Values.of(loaded));
        }
        return loadMissing(missing, loaded);
    }

    private Mono<Values> loadMissing(Map<String, PendingRead> missing, Map<String, Object> loaded) {
        // loaded 归本次订阅独占。收齐后再回填，取消或失败不能发布残缺批次。
        Mono<Map<String, Object>> batch = clusterCache.get(missing.keySet())
            .collect(() -> loaded, (values, entry) -> {
                if (missing.containsKey(entry.getKey()) && entry.getValue() != null) {
                    values.put(entry.getKey(), entry.getValue());
                }
            });
        if (manager != null) {
            // 关闭以错误终止等待者，同时必须取消仍在读取的批次。
            batch = Mono.firstWithSignal(Mono.<Map<String, Object>>create(manager::onClose), batch);
        }
        return batch.map(values -> {
            for (PendingRead read : missing.values()) {
                read.complete(values);
            }
            return values.isEmpty() ? EMPTY_VALUES : Values.of(values);
        }).onErrorStop();
    }

    private Value getCached(String key) {
        Cache cache = caches.get(key);
        return cache == null ? null : cache.getCached();
    }

    private Mono<Values> getCachedValues(Collection<String> keys) {
        int count = keys.size();
        if (count != 2 && count != 3) {
            return null;
        }
        Iterator<String> iterator = keys.iterator();
        String firstKey = iterator.next();
        Value first = getCached(firstKey);
        if (first == null) {
            return null;
        }
        String secondKey = iterator.next();
        Value second = getCached(secondKey);
        if (second == null) {
            return null;
        }
        Object firstValue = first.get();
        Object secondValue = second.get();
        if (count == 2) {
            return firstValue == null && secondValue == null
                ? EMPTY_VALUES_MONO
                : Mono.just(Values.of(firstKey, firstValue, secondKey, secondValue));
        }
        String thirdKey = iterator.next();
        Value third = getCached(thirdKey);
        if (third == null) {
            return null;
        }
        Object thirdValue = third.get();
        return firstValue == null && secondValue == null && thirdValue == null
            ? EMPTY_VALUES_MONO
            : Mono.just(Values.of(firstKey, firstValue, secondKey, secondValue, thirdKey, thirdValue));
    }

    @Override
    public Mono<Boolean> compareAndSet(Map<String, Object> expected, Map<String, Object> updates, long notBefore, long deadline) {
        return Mono.defer(() -> {
            var keys = new java.util.HashSet<>(expected.keySet());
            keys.addAll(updates.keySet());
            CacheNotify event = CacheNotify.expires(id, new ArrayList<>(keys));
            return clusterCache.compareAndSet(expected, updates, notBefore, deadline)
                .flatMap(changed -> afterCompare(changed, event))
                .doOnError(error -> clearLocalCache(event))
                .doOnCancel(() -> clearLocalCache(event));
        });
    }

    @Override
    public boolean supportsAtomicUpdates() {
        return clusterCache.supportsAtomicUpdates();
    }

    @Override
    public Mono<Boolean> clearExcept(String key, Object expected, Collection<String> retainedKeys) {
        return clusterCache.clearExcept(key, expected, retainedKeys)
            .flatMap(changed -> afterCompare(changed, CacheNotify.expiresAll(id)));
    }

    @Override
    public Mono<Boolean> compareAndSet(String key, Object expected, Map<String, Object> updates) {
        return Mono.defer(() -> write(updates, () -> clusterCache.compareAndSet(key, expected, updates), key, expected));
    }

    private Mono<Boolean> afterCompare(boolean changed, CacheNotify event) {
        if (changed) {
            return notify(event).thenReturn(true);
        }
        // 比较失败说明本地值可能已过期，只清理本节点。
        clearLocalCache(event);
        return Reactors.ALWAYS_FALSE;
    }

    @Override
    public Mono<Boolean> setConfigs(Map<String, Object> values) {
        if (CollectionUtils.isEmpty(values)) {
            return Reactors.ALWAYS_TRUE;
        }
        return Mono.defer(() -> write(values, () -> clusterCache.putAll(values)));
    }

    @Override
    public Mono<Boolean> setConfig(String key, Object value) {
        if (key == null) {
            return Reactors.ALWAYS_FALSE;
        }
        if (value == null) {
            return remove(key);
        }
        return Mono.defer(() -> write(Collections.singletonMap(key, value), () -> clusterCache.put(key, value)));
    }

    private Mono<Boolean> write(Map<String, Object> values, Supplier<Mono<Boolean>> operation) {
        return write(values, operation, null, null);
    }

    private Mono<Boolean> write(Map<String, Object> values, Supplier<Mono<Boolean>> operation,
                                String compareKey, Object expected) {
        // 通知在写入确认后才发布，不能持有调用方可变的 keySet 视图。
        CacheNotify changed = CacheNotify.expires(id, new ArrayList<>(values.keySet()));
        return Mono.defer(() -> writeAndRetain(values, operation, compareKey, expected))
            .flatMap(retained -> (retained ? manager.doNotify(changed) : notify(changed)).thenReturn(true))
            .switchIfEmpty(Mono.defer(() -> afterCompare(false, changed)))
            .doOnError(error -> clearLocalCache(changed))
            .doOnCancel(() -> clearLocalCache(changed));
    }

    // 比较冲突时无结果。写入成功时返回是否保留本机副本，普通 HSET 覆盖已有值也算成功。
    private Mono<Boolean> writeAndRetain(Map<String, Object> values, Supplier<Mono<Boolean>> operation,
                                         String compareKey, Object expected) {
        if (values.size() == 1 && clusterCache instanceof SnapshotClusterCache<String, Object> snapshots) {
            Map.Entry<String, Object> entry = values.entrySet().iterator().next();
            Cache cache = caches.get(entry.getKey());
            if (cache != null && entry.getValue() != null
                && (compareKey == null || compareKey.equals(cache.key)) && cache.beginWrite()) {
                int version = cache.version;
                Mono<Optional<Object>> snapshot = compareKey == null
                    ? snapshots.putAndGetSnapshot(cache.key, entry.getValue()).map(Optional::of).defaultIfEmpty(Optional.empty())
                    : snapshots.compareAndSetAndGetSnapshot(cache.key, expected, entry.getValue());
                return snapshot
                    .map(value -> value.isPresent() && caches.get(cache.key) == cache
                        && cache.setValue(null, version, value.get(), false))
                    .doOnNext(ignored -> cache.writing = false);
            }
        }
        if (compareKey != null) {
            return operation.get().filter(Boolean::booleanValue).map(ignored -> false);
        }

        // 只交接写入前已存在的加载。迟到的确认不能取消失效后新建的任务。
        Map<String, Cache.Loader> active = null;
        for (String key : values.keySet()) {
            Cache cache = caches.get(key);
            Cache.Loader loader = cache == null ? null : cache.loading;
            if (loader != null) {
                if (active == null) {
                    active = new HashMap<>();
                }
                active.put(key, loader);
            }
        }
        Mono<Boolean> result = operation.get().thenReturn(false);
        if (active == null) {
            return result;
        }
        Map<String, Cache.Loader> pending = active;
        return result.doOnNext(ignored -> pending.forEach((key, loader) -> loader.written(values.get(key))));
    }

    @Override
    public Mono<Boolean> remove(String key) {
        return clusterCache
            .remove(key)
            .then(notifyRemoveKey(key))
            .then(Reactors.ALWAYS_TRUE);
    }

    @Override
    public Mono<Value> getAndRemove(String key) {
        return clusterCache
            .getAndRemove(key)
            // 业务加载器可能只填充了本地缓存，二级没有值时也要失效。
            .switchIfEmpty(Mono.fromRunnable(() -> caches.remove(key)))
            .flatMap(res -> notify(CacheNotify.expires(id, Collections.singleton(key))).thenReturn(res))
            .map(Value::simple);
    }

    @Override
    public Mono<Boolean> remove(Collection<String> key) {
        return clusterCache
            .remove(key)
            .then(notify(CacheNotify.expires(id, key)))
            .then(Reactors.ALWAYS_TRUE);
    }

    @Override
    public Mono<Boolean> clear() {
        return clusterCache
            .clear()
            .then(notify(CacheNotify.clear(id)))
            .then(Reactors.ALWAYS_TRUE);
    }

    void clearLocalCache(CacheNotify notify) {
        if (CollectionUtils.isEmpty(notify.getKeys())) {
            caches.clear();
        } else {
            // 旧读者由原加载任务完成。通知之后的读者必须使用新条目。
            invalidateLocal(notify.getKeys());
        }
        if (notify.isClear()) {
            if (doOnClear != null) {
                doOnClear.accept(this);
            }
        }
    }

    Mono<Void> notify(CacheNotify notify) {
        return Mono.defer(() -> {
            clearLocalCache(notify);
            return manager.doNotify(notify);
        });
    }

    Mono<Void> notifyRemoveKey(String key) {
        return notify(CacheNotify.expires(id, Collections.singleton(key)));
    }

    Map<String, Object> getAll() {
        return Collections.unmodifiableMap(
            Maps.transformValues(caches, Cache::getCachedValue)
        );
    }

    @Override
    public Mono<Void> refresh() {
        return notify(CacheNotify.expiresAll(id));
    }

    @Override
    public Mono<Void> refresh(Collection<String> keys) {
        return notify(CacheNotify.expires(id, keys));
    }

    static {

        addSharedKey(DeviceConfigKey.productId);
        addSharedKey(DeviceConfigKey.protocol);
        addSharedKey(DeviceConfigKey.connectionServerId);
        addSharedKey("state");
        addSharedKey("productName");

    }

    public static void addSharedKey(ConfigKey<?>... key) {
        for (ConfigKey<?> configKey : key) {
            sharedKey.add(configKey.getKey());
        }
    }

    public static void addSharedKey(String... key) {
        sharedKey.addAll(Arrays.asList(key));
    }

    private static Value cacheValue(String key, Object value) {
        if (value == null) {
            return NULL;
        }
        Value result = Value.simple(value);
        // 共享键可由外部扩展。避免把相等但可变的配置合并到同一个引用。
        if (sharedKey.contains(key) && (value instanceof String || value instanceof Byte
            || value instanceof Short || value instanceof Integer || value instanceof Long || value instanceof Boolean)) {
            return RecyclerUtils.intern(result);
        }
        return result;
    }

    @RequiredArgsConstructor
    private static final class PendingRead {
        private final Cache cache;
        private final int version;

        void complete(Map<String, Object> values) {
            // 缺失结果也要校验请求发出时的版本，不能覆盖后到的新值或复活已删除的数据。
            if (!cache.setValue(null, version, values.get(cache.key), false) && cache.ref != null) {
                Value current = cache.cached;
                if (current == NULL) {
                    values.remove(cache.key);
                } else if (current != null) {
                    values.put(cache.key, current.get());
                }
            }
        }
    }

    public class Cache {
        final String key;
        long t;
        volatile int version;
        volatile Value cached;

        // 调试和追踪代理可能包装 getRef() 的结果。只有存储查空时才需要再调用业务加载器。
        private boolean storageMiss;
        volatile Mono<Value> ref;
        volatile Loader loading;
        private volatile boolean writing;

        private synchronized boolean beginWrite() {
            if (ref == null) {
                return false;
            }
            if (writing) {
                // 重叠写无法从确认顺序推断实际落库顺序，两次写都不能保留此条目。
                caches.remove(key, this);
                return false;
            }
            if (isExpired()) {
                return false;
            }
            writing = true;
            return true;
        }

        @Override
        public String toString() {
            return key + ":" + version + "(" + cached + ")";
        }

        public Cache(String key) {
            this.key = key;
            updateTime();
        }

        boolean isExpired() {
            return expires > 0 && System.currentTimeMillis() - t > expires;
        }

        // 带业务加载器时必须同时观察值与空结果来源，避免并发写入时混用两个版本。
        private synchronized Mono<Value> getLoadedRef() {
            return storageMiss ? null : getRef();
        }

        Mono<Value> getRef() {
            Mono<Value> current = ref;
            if (current == null || isExpired()) {
                return null;
            }
            updateTime();
            return current;
        }

        public Value getCached() {
            if (isExpired()) {
                return null;
            }
            updateTime();
            return cached;
        }

        public Object getCachedValue() {
            updateTime();
            Value cached = this.cached;
            return cached == null ? null : cached.get();
        }

        void updateTime() {
            if (expires > 0) {
                t = System.currentTimeMillis();
            }
        }

        boolean setValue(int expectedVersion, Object value) {
            return setValue(null, expectedVersion, value, true);
        }

        // 只在单个条目内交接加载任务。读者等待的结果归属于该任务，不能分两次读取、取消。
        private boolean setValue(Loader source, int expectedVersion, Object value, boolean replace) {
            if (version != expectedVersion) {
                return false;
            }
            Value next = cacheValue(key, value);
            Loader previous;
            synchronized (this) {
                if (version != expectedVersion || (!replace && loading != source)) {
                    return false;
                }
                previous = loading;
                updateTime();
                cached = next;
                storageMiss = next == NULL && (source == null || !source.hasLoader);
                ref = next == NULL ? Mono.empty() : Mono.just(next);
                version++;
                if (previous != null) {
                    loading = null;
                }
            }
            // 取消和通知都可能同步重入 getConfig，必须先发布新值并退出临界区。
            if (source != null) {
                source.complete(next);
            } else if (previous != null) {
                previous.cancelWith(next);
            }
            return true;
        }

        Mono<Value> reload(Mono<Object> fallback, ContextView context) {
            Loader next;
            boolean loadOnly;
            synchronized (this) {
                if (loading != null) {
                    loading.readers++;
                    // 已在普通读上等待的业务读，只有确实未命中才重新竞争一次加载。
                    return fallback != null && !loading.hasLoader
                        ? loading.waiting.switchIfEmpty(Mono.defer(() -> getConfig(key, fallback)))
                        : loading.waiting;
                }
                Mono<Value> hit = getRef();
                loadOnly = hit != null && storageMiss && fallback != null;
                if (hit != null && !loadOnly) {
                    return hit;
                }
                next = new Loader(version, Context.of(context), fallback != null);
                loading = next;
                ref = null;
            }
            // 一次回源由条目持有，不能把首个调用方的取消直接传给其他读者。
            if (manager != null) {
                manager.track(next);
            }
            if (!next.isDisposed()) {
                Mono<Object> source = loadOnly ? fallback : Mono.defer(() -> clusterCache.get(key));
                if (!loadOnly && fallback != null) {
                    source = source.switchIfEmpty(fallback);
                }
                // 传递路由等请求上下文，禁止单个读者的 onErrorContinue 把共享异常转成负缓存。
                source.onErrorStop().subscribe(next);
            }
            return next.waiting;
        }

        @RequiredArgsConstructor
        private class Loader extends BaseSubscriber<Object> {
            private final int loadingVersion;
            private final Context context;
            private final boolean hasLoader;
            // 只有在 Cache 锁内摘下当前 Loader 的一方能在锁外发射，多个读者共享这一次终止。
            private final Sinks.One<Value> result = Sinks.unsafe().one();
            private final Mono<Value> waiting = result.asMono().doOnCancel(this::leave);
            private int readers = 1;

            @Override
            public Context currentContext() {
                return context;
            }

            private void leave() {
                synchronized (Cache.this) {
                    if (loading != this || --readers != 0) {
                        return;
                    }
                    loading = null;
                    version++;
                }
                dispose();
            }

            @Override
            public void dispose() {
                // 关闭可早于 onSubscribe，此时 BaseSubscriber 不会调用 hookOnCancel 或 hookFinally。
                boolean closed;
                synchronized (Cache.this) {
                    closed = loading == this;
                    if (closed) {
                        loading = null;
                        version++;
                    }
                }
                try {
                    cancel();
                } finally {
                    if (manager != null) {
                        manager.untrack(this);
                    }
                    if (closed) {
                        result.tryEmitError(new IllegalStateException("Config storage manager closed"));
                    }
                }
            }

            @Override
            protected void hookFinally(@Nonnull SignalType type) {
                if (manager != null && type != SignalType.CANCEL) {
                    manager.untrack(this);
                }
            }

            void written(Object value) {
                if (caches.get(key) == Cache.this && loading == this) {
                    setValue(loadingVersion, value);
                }
            }

            void cancelWith(Value value) {
                try {
                    dispose();
                } finally {
                    complete(value);
                }
            }

            void complete(Value value) {
                if (value == null || value == NULL) {
                    result.tryEmitEmpty();
                } else {
                    result.tryEmitValue(value);
                }
            }

            @Override
            protected void hookOnNext(@Nonnull Object value) {
                setValue(this, loadingVersion, value, false);
            }

            @Override
            protected void hookOnComplete() {
                if (loading == this) {
                    setValue(this, loadingVersion, null, false);
                }
            }

            @Override
            protected void hookOnError(@Nonnull Throwable error) {
                Value fallback;
                synchronized (Cache.this) {
                    if (loading != this) {
                        return;
                    }
                    LocalCacheClusterConfigStorage.this.error(error);
                    fallback = cached;
                    ref = null;
                    version++;
                    loading = null;
                }
                if (fallback == null || fallback == NULL) {
                    result.tryEmitError(error);
                } else {
                    log.warn("load cache [{} {}] failed, use cached value, ver:{}", id, key, loadingVersion, error);
                    complete(fallback);
                }
            }
        }
    }

    @Override
    public String toString() {

        return caches.toString();
    }
}
