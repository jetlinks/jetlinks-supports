package org.jetlinks.supports.config;

import com.google.common.collect.Maps;
import lombok.AllArgsConstructor;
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
import org.reactivestreams.Subscription;
import org.springframework.util.CollectionUtils;
import org.springframework.util.ConcurrentReferenceHashMap;
import reactor.core.CoreSubscriber;
import reactor.core.Scannable;
import reactor.core.publisher.*;
import reactor.util.context.Context;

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
import java.util.function.Function;

@Slf4j
public class LocalCacheClusterConfigStorage implements ConfigStorage {
    private static final Map<Value, Value> shared = new ConcurrentReferenceHashMap<>(1024);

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
        return getConfig(key, Mono.empty());
    }

    @Override
    public Mono<Value> getConfig(String key, Mono<Object> loader) {
        return getOrCreateCache(key)
            .getRef(loader);
    }

    @Override
    public Mono<Values> getConfigs(Collection<String> keys) {
        Mono<Values> cachedValues = getCachedValues(keys);
        if (cachedValues != null) {
            return cachedValues;
        }
        int remaining = keys.size();
        Map<String, Object> loaded = null;
        //获取二级缓存中加载的配置
        Map<String, Cache> cacheLoaded = null;
        for (String key : keys) {
            Cache local = getOrCreateCache(key);
            Value cached = local.getCached();
            if (cached != null) {
                //命中一级缓存
                Object value = cached.get();
                if (value != null) {
                    if (loaded == null) {
                        loaded = Maps.newHashMapWithExpectedSize(keys.size());
                    }
                    loaded.put(key, value);
                }
            } else {
                if (cacheLoaded == null) {
                    cacheLoaded = Maps.newHashMapWithExpectedSize(remaining);
                }
                cacheLoaded.put(key, local);
            }
            remaining--;
        }
        //全部来自一级缓存则直接返回
        if (cacheLoaded == null) {
            return loaded == null
                ? EMPTY_VALUES_MONO
                : Mono.just(Values.of(loaded));
        }
        if (loaded == null) {
            loaded = Maps.newHashMapWithExpectedSize(cacheLoaded.size());
        }

        //需要从二级缓存中加载的配置
        Set<String> needLoadKeys = cacheLoaded.keySet();

        return new MultiCacheLoaderMono(
            clusterCache.get(needLoadKeys),
            cacheLoaded,
            loaded
        );

    }

    private Mono<Values> getCachedValues(Collection<String> keys) {
        int count = keys.size();
        if (count != 2 && count != 3) {
            return null;
        }
        Iterator<String> iterator = keys.iterator();
        String firstKey = iterator.next();
        Value first = getOrCreateCache(firstKey).getCached();
        if (first == null) {
            return null;
        }
        String secondKey = iterator.next();
        Value second = getOrCreateCache(secondKey).getCached();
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
        Value third = getOrCreateCache(thirdKey).getCached();
        if (third == null) {
            return null;
        }
        Object thirdValue = third.get();
        return firstValue == null && secondValue == null && thirdValue == null
            ? EMPTY_VALUES_MONO
            : Mono.just(Values.of(firstKey, firstValue, secondKey, secondValue, thirdKey, thirdValue));
    }

    @Override
    public boolean supportsAtomicUpdates() {
        return clusterCache.supportsAtomicUpdates();
    }

    @Override
    public Mono<Boolean> clearExcept(String key, Object expected, Collection<String> retainedKeys) {
        return clusterCache.clearExcept(key, expected, retainedKeys).flatMap(cleared -> {
            caches.clear();
            return cleared ? notify(CacheNotify.expiresAll(id)).thenReturn(true) : Mono.just(false);
        });
    }

    @Override
    public Mono<Boolean> compareAndSet(String key, Object expected, Map<String, Object> updates) {
        return clusterCache.compareAndSet(key, expected, updates)
            .flatMap(changed -> {
                updates.keySet().forEach(caches::remove);
                return changed
                    ? notify(CacheNotify.expires(id, updates.keySet())).thenReturn(true)
                    : Mono.just(false);
            });
    }

    @Override
    public Mono<Boolean> setConfigs(Map<String, Object> values) {
        if (CollectionUtils.isEmpty(values)) {
            return Reactors.ALWAYS_TRUE;
        }
        values.forEach(this::trySetLocalValue);

        return clusterCache
            .putAll(values)
            .then(notify(CacheNotify.expires(id, values.keySet())))
            .then(Reactors.ALWAYS_TRUE);
    }

    @Override
    public Mono<Boolean> setConfig(String key, Object value) {
        if (key == null) {
            return Reactors.ALWAYS_FALSE;
        }
        if (value == null) {
            return remove(key);
        }
        trySetLocalValue(key, value);
        return clusterCache
            .put(key, value)
            .then(notifyRemoveKey(key))
            .then(Reactors.ALWAYS_TRUE);
    }

    private void trySetLocalValue(String key, Object value) {
        if (value == null) {
            return;
        }
        Cache cache = caches.get(key);
        if (cache != null) {
            cache.setValue(cache.version, value);
        }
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
            for (String key : notify.getKeys()) {
                Cache cache = caches.get(key);
                if (cache == null) {
                    continue;
                }
                // 缓存正在加载中?
                if (cache.loading == null) {
                    caches.remove(key, cache);
                }
            }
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

    private static Value tryShare(String key, Value val) {
        if (!sharedKey.contains(key)) {
            return val;
        }
        return shared.computeIfAbsent(val, Function.identity());
    }

    @AllArgsConstructor
    class MultiCacheLoaderMono extends Mono<Values> {
        private final Flux<? extends Map.Entry<String, Object>> source;
        private final Map<String, Cache> keys;
        private final Map<String, Object> container;

        @Override
        public void subscribe(@Nonnull CoreSubscriber<? super Values> actual) {
            source.subscribe(
                new MultiCacheLoader(keys, container, actual)
            );
        }

    }

    @AllArgsConstructor
    class MultiCacheLoader extends BaseSubscriber<Map.Entry<String, Object>> implements Scannable {
        private final Map<String, Cache> keys;
        private final Map<String, Object> container;
        private final CoreSubscriber<? super Values> actual;

        @Override
        protected void hookOnSubscribe(@Nonnull Subscription subscription) {
            actual.onSubscribe(this);
        }

        @Override
        @Nonnull
        public Context currentContext() {
            return actual.currentContext();
        }

        @Override
        protected void hookOnNext(Map.Entry<String, Object> entry) {
            String key = entry.getKey();
            Object value = entry.getValue();
            //加载到一级缓存中
            Cache cache = keys.remove(key);
            if (cache == null) {
                cache = getOrCreateCache(key);
            }
            cache.setValue(cache.version, value);
            Object val = cache.getCachedValue();
            //最新值为null?可能是并发读写.版本不一致,还未成功加载值,直接使用获取到的值.
            if (val == null) {
                val = value;
            }
            //设置最新的值,防止并发更新导致不一致
            if (val != null) {
                container.put(key, val);
            }
            request(1);
        }

        @Override
        protected void hookOnError(@Nonnull Throwable throwable) {
            actual.onError(throwable);
        }

        @Override
        protected void hookOnComplete() {
            //还有配置没加载出来,说明这些配置不存在，则全部设置为null
            if (!keys.isEmpty()) {
                for (Map.Entry<String, Cache> entry : keys.entrySet()) {
                    String needLoadKey = entry.getKey();
                    Cache cache = entry.getValue();
                    cache.setValue(cache.version, null);
                    //设置最新的值,防止并发更新导致不一致
                    Object val = cache.getCachedValue();
                    if (val != null) {
                        container.put(needLoadKey, val);
                    }
                }
            }
            actual.onNext(container.isEmpty() ? EMPTY_VALUES : Values.of(container));
            actual.onComplete();
        }

        @Override
        public Object scanUnsafe(@Nonnull Attr key) {
            if (key == Attr.RUN_STYLE) {
                return Attr.RunStyle.SYNC;
            }
            if (key == Attr.ACTUAL) {
                return actual;
            }
            return null;
        }
    }

    public class Cache {
        final String key;
        long t;
        volatile int version;
        volatile Value cached;

        volatile Mono<Value> ref;
        volatile Loader loading;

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

        Mono<Value> getRef(Mono<Object> loader) {
            Mono<Value> current = ref;
            if (current == null || isExpired()) {
                return reload(loader);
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
            return setValue(null, expectedVersion, value);
        }

        // 只在单个条目内交接加载任务。读者等待的结果归属于该任务，不能分两次读取、取消。
        private boolean setValue(Loader source, int expectedVersion, Object value) {
            Value next = value == null ? NULL : tryShare(key, Value.simple(value));
            Loader previous;
            synchronized (this) {
                if (version != expectedVersion || (source != null && loading != source)) {
                    return false;
                }
                previous = loading;
                updateTime();
                cached = next;
                ref = next == NULL ? Mono.empty() : Mono.just(next);
                version++;
                loading = null;
            }
            // 取消和通知都可能同步重入 getConfig，必须先发布新值并退出临界区。
            if (source != null) {
                source.complete(next);
            } else if (previous != null) {
                previous.cancelWith(next);
            }
            return true;
        }

        Mono<Value> reload(Mono<Object> fallback) {
            Loader next;
            synchronized (this) {
                if (loading != null) {
                    return loading.result.asMono();
                }
                // 等待进入临界区时，写入或另一轮回源可能已经完成。
                if (ref != null && !isExpired()) {
                    updateTime();
                    return ref;
                }
                next = new Loader(version);
                loading = next;
                ref = next.result.asMono();
            }
            Mono.defer(() -> clusterCache.get(key))
                .switchIfEmpty(fallback)
                .subscribe(next);
            return next.result.asMono();
        }

        void clear(Value fallback) {
            Loader previous;
            Value value;
            synchronized (this) {
                previous = loading;
                value = cached == null ? fallback : cached;
                ref = null;
                version++;
                loading = null;
            }
            if (previous != null) {
                previous.cancelWith(value);
            }
        }

        @RequiredArgsConstructor
        private class Loader extends BaseSubscriber<Object> {
            private final int loadingVersion;
            private final Sinks.One<Value> result = Sinks.one();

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
                setValue(this, loadingVersion, value);
            }

            @Override
            protected void hookOnComplete() {
                if (loading == this) {
                    setValue(this, loadingVersion, null);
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
                if (fallback == null) {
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
