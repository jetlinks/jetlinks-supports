package org.jetlinks.supports.config;

import com.google.common.collect.Collections2;
import lombok.Getter;
import lombok.Setter;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.jetlinks.core.cluster.ClusterManager;
import org.jetlinks.core.config.ConfigStorage;
import org.jetlinks.core.config.ConfigStorageManager;
import org.jetlinks.core.event.EventBus;
import org.jetlinks.core.event.Subscription;
import org.jetlinks.core.lang.SharedPathString;
import org.jetlinks.core.trace.MonoTracer;
import org.jetlinks.core.utils.CompositeMap;
import org.jetlinks.core.utils.TopicUtils;
import org.springframework.util.StringUtils;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.MonoSink;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import javax.management.MBeanServer;
import javax.management.ObjectName;
import javax.management.StandardMBean;
import javax.management.openmbean.CompositeData;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.lang.management.ManagementFactory;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.function.*;
import java.util.stream.Collectors;

@Slf4j
public class EventBusStorageManager implements ConfigStorageManager, ConfigStorageCacheNotifier, Disposable {

    static final String NOTIFY_TOPIC = "/_sys/cluster_cache";
    private final AtomicBoolean CLUSTER_SUBSCRIBER = new AtomicBoolean();
    final ConcurrentMap<String, LocalCacheClusterConfigStorage> cache;

    private final Disposable.Composite disposable = Disposables.composite();
    // 映射失效后旧读者仍可在途，不能只遍历当前 cache 关闭加载。
    private final Set<Disposable> loads = ConcurrentHashMap.newKeySet();

    void track(Disposable load) {
        loads.add(load);
        if (disposable.isDisposed()) {
            load.dispose();
        }
        if (load.isDisposed()) {
            loads.remove(load);
        }
    }

    void untrack(Disposable load) {
        loads.remove(load);
    }

    @Override
    public boolean isDisposed() {
        return disposable.isDisposed();
    }

    // 批读由调用方订阅，只登记关闭信号。正常完成或调用方取消时立即解除登记。
    void onClose(MonoSink<?> sink) {
        Disposable close = () -> sink.error(new IllegalStateException("Config storage manager closed"));
        track(close);
        sink.onDispose(() -> untrack(close));
    }

    private ObjectName registeredName;

    private final Set<Consumer<CacheNotify>> cacheNotifyListeners = ConcurrentHashMap.newKeySet();

    private final EventBus eventBus;
    private final Function<String, LocalCacheClusterConfigStorage> storageBuilder;

    @Setter
    private Function<String, StorageFilter> filterFactory;

    private SharedPathString[] notifyTopics = {SharedPathString.of(NOTIFY_TOPIC)};

    public EventBusStorageManager(ClusterManager clusterManager,
                                  EventBus eventBus) {

        this(clusterManager, eventBus, -1);
    }

    public void setNamespace(String namespace) {
        notifyTopics = TopicUtils
            .expand(NOTIFY_TOPIC + "/" + namespace)
            .stream()
            .map(SharedPathString::of)
            .toArray(SharedPathString[]::new);
    }

    @SuppressWarnings("all")
    public EventBusStorageManager(ClusterManager clusterManager,
                                  EventBus eventBus,
                                  long ttl) {
        this.cache = new ConcurrentHashMap<>();
        this.eventBus = eventBus;
        Consumer<LocalCacheClusterConfigStorage> removeHandler = store -> {
            this.cache.remove(store.id, store);
        };
        storageBuilder = id -> {
            return new LocalCacheClusterConfigStorage(
                id,
                this,
                clusterManager.createCache(id),
                ttl,
                removeHandler);
        };
        if (ttl > 0) {
            Scheduler scheduler = Schedulers
                .newSingle("configs-storage-cleaner");
            disposable.add(scheduler);
            //间隔60秒 清理一次过期数据
            disposable.add(scheduler.schedulePeriodically(
                this::cleanup,
                120,
                60,
                TimeUnit.SECONDS));
        }
    }

    @SuppressWarnings("all")
    public EventBusStorageManager(ClusterManager clusterManager,
                                  EventBus eventBus,
                                  Supplier<ConcurrentMap<String, Object>> cacheSupplier) {
        this.eventBus = eventBus;
        this.cache = (ConcurrentMap) cacheSupplier.get();
        Consumer<LocalCacheClusterConfigStorage> removeHandler = store -> {
            this.cache.remove(store.id, store);
        };
        storageBuilder = id -> new LocalCacheClusterConfigStorage(
            id,
            this,
            clusterManager.createCache(id),
            -1,
            removeHandler,
            (Map) cacheSupplier.get());
    }

    private Disposable subscribeCluster() {
        SharedPathString pathString = SharedPathString.of("/_sys/storage-manager/notify");
        return eventBus
            .subscribe(
                Subscription
                    .builder()
                    .subscriberId("event-bus-storage-listener")
                    .topics(notifyTopics)
                    .justBroker()
                    .build(),
                (topicPayload -> {
                    CacheNotify notify = topicPayload.decode(CacheNotify.class);
                    return Mono
                        .<Void>fromRunnable(() -> handleNotify(notify))
                        .as(MonoTracer.create(pathString.append(notify.getName())));
                })
            );
    }

    private void handleNotify(CacheNotify cacheNotify) {
        try {
            LocalCacheClusterConfigStorage storage = cache.get(cacheNotify.getName());
            if (storage != null) {
                log.trace("clear local cache :{}", cacheNotify);
                storage.clearLocalCache(cacheNotify);
            } else {
                log.trace("ignore clear local cache :{}", cacheNotify);
            }
        } catch (Throwable error) {
            log.warn("clear local cache error", error);
        }
        notifyListeners(cacheNotify);
    }

    Mono<Void> doNotify(CacheNotify notify) {
        return Mono.defer(() -> {
            notifyListeners(notify);
            if (notifyTopics.length == 1) {
                return eventBus
                    .publish(notifyTopics[0], notify)
                    .then();
            }

            return Flux
                .fromArray(notifyTopics)
                .flatMap(t -> eventBus.publish(t, notify), notifyTopics.length)
                .then();
        });
    }

    @Override
    public Disposable listenCacheNotify(Consumer<CacheNotify> listener) {
        cacheNotifyListeners.add(Objects.requireNonNull(listener, "listener"));
        return () -> cacheNotifyListeners.remove(listener);
    }

    private void notifyListeners(CacheNotify notify) {
        for (Consumer<CacheNotify> listener : cacheNotifyListeners) {
            try {
                listener.accept(notify);
            } catch (Throwable error) {
                log.warn("handle config cache notify error", error);
            }
        }
    }

    public void refreshAll() {
        for (Map.Entry<String, LocalCacheClusterConfigStorage> entry : cache.entrySet()) {
            CacheNotify notify = CacheNotify.expiresAll(entry.getKey());
            entry.getValue().clearLocalCache(notify);
            notifyListeners(notify);
        }
    }

    @Override
    public synchronized void dispose() {
        disposable.dispose();
        loads.forEach(Disposable::dispose);
        cache.clear();
        cacheNotifyListeners.clear();
        if (registeredName != null) {
            try {
                ManagementFactory.getPlatformMBeanServer().unregisterMBean(registeredName);
            } catch (Exception error) {
                log.warn("unregister config storage MBean error", error);
            }
            registeredName = null;
        }
    }

    void cleanup() {
        cache
            .forEach((key, value) -> {
                value.cleanup();
                if (value.isEmpty()) {
                    cache.remove(key, value);
                }
            });
    }

    @Override
    @SneakyThrows
    public Mono<ConfigStorage> getStorage(String id) {
        if (!isDisposed() && CLUSTER_SUBSCRIBER.compareAndSet(false, true)) {
            disposable.add(subscribeCluster());
        }
        return Mono.fromSupplier(() -> {
            if (isDisposed()) {
                throw new IllegalStateException("Config storage manager closed");
            }
            return cache.computeIfAbsent(id, storageBuilder);
        });
    }

    class ConfigStorageManagerMbeanImpl implements ConfigStorageManagerMbean {

        @Override
        public long countLocalEntries() {
            long count = 0;
            for (LocalCacheClusterConfigStorage storage : cache.values()) {
                count += storage.localEntryCount();
            }
            return count;
        }

        @Override
        public CompositeData[] inspect(String storageId, int maxKeys) {
            LocalCacheClusterConfigStorage storage = cache.get(storageId);
            return storage == null ? new CompositeData[0] : storage.inspect(Math.max(1, Math.min(128, maxKeys)));
        }

        @Override
        public long getCacheSize() {
            return cache.size();
        }

        @Override
        public void cleanup() {
            EventBusStorageManager.this.cleanup();
        }

        @Override
        public void clean() {
            cache.clear();
        }

        @Override
        public List<ConfigStorageInfo> search(String expr, int maxSize) {
            StorageFilter filter = filterFactory == null ? null : (StringUtils.hasText(expr) ? filterFactory.apply(expr) : null);
            maxSize = Math.max(1, maxSize);
            if (filter == null) {
                return cache
                    .entrySet()
                    .stream()
                    .limit(maxSize)
                    .map(e -> {
                        ConfigStorageInfo info = new ConfigStorageInfo();
                        info.setId(e.getKey());
                        info.setValues(e.getValue().getAll());
                        return info;
                    })
                    .collect(Collectors.toList());
            }
            return Flux
                .fromIterable(cache.entrySet())
                .flatMap(e -> e
                             .getValue()
                             .getConfigs(
                                 Collections2.filter(filter.getKeys(), id -> !id.equals("id"))
                             )
                             .thenReturn(e),
                         32)
                .publishOn(Schedulers.boundedElastic())
                .filterWhen(e -> filter
                                .test(
                                    new CompositeMap<>(
                                        Collections.singletonMap("id", e.getKey()),
                                        e.getValue().getAll()
                                    )),
                            32)
                .take(maxSize)
                .map(e -> {
                    ConfigStorageInfo info = new ConfigStorageInfo();
                    info.setId(e.getKey());
                    Throwable err = e.getValue().lastError;
                    if (err != null) {
                        StringWriter writer = new StringWriter();
                        err.printStackTrace(new PrintWriter(writer));
                        info.lastError = writer.toString();
                    }
                    info.setValues(e.getValue().getAll());
                    return info;
                })
                .collectList()
                .block(Duration.ofSeconds(30));
        }
    }

    @Getter
    @Setter
    public static class ConfigStorageInfo {
        private String id;
        private String lastError;
        private Map<String, Object> values;
    }

    public interface ConfigStorageManagerMbean {

        /**
         * Explicit O(Storage count) operation; sums local Map sizes without visiting keys.
         * Weakly consistent, including negative, loading and not-yet-cleaned expired entries.
         */
        long countLocalEntries();

        /**
         * Returns at most 128 local entry states, with maxKeys clamped to 1..128.
         * Keys are limited to 512 characters; configuration values are not returned.
         * Never creates entries, loads values or renews TTL; concurrent states are weakly consistent.
         */
        CompositeData[] inspect(String storageId, int maxKeys);

        long getCacheSize();

        void cleanup();

        void clean();

        List<ConfigStorageInfo> search(String expr, int maxSize);
    }

    public interface StorageFilter {

        Set<String> getKeys();

        Mono<Boolean> test(Map<String, Object> data);

    }

    public synchronized void registerMbean() {
        if (registeredName != null || disposable.isDisposed()) {
            return;
        }
        try {
            MBeanServer mBeanServer = ManagementFactory.getPlatformMBeanServer();
            ObjectName objectName = new ObjectName("org.jetlinks:type=ConfigStorage,name=LocalCacheClusterConfigStorage");
            mBeanServer.registerMBean(
                new StandardMBean(new ConfigStorageManagerMbeanImpl(), ConfigStorageManagerMbean.class), objectName);
            registeredName = objectName;
        } catch (Throwable error) {
            log.warn("register config storage MBean error", error);
        }
    }
}
