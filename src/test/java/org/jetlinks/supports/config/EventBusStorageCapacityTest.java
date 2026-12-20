package org.jetlinks.supports.config;

import org.jetlinks.core.cluster.ClusterCache;
import org.jetlinks.core.cluster.ClusterManager;
import org.jetlinks.supports.event.InternalEventBus;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

public class EventBusStorageCapacityTest {

    private ClusterManager clusterManager;
    private ClusterCache<String, Object> backend;
    private final Map<String, Object> values = new ConcurrentHashMap<>();
    private EventBusStorageManager manager;

    @Before
    @SuppressWarnings("unchecked")
    public void setUp() {
        clusterManager = mock(ClusterManager.class);
        backend = mock(ClusterCache.class);
        when(clusterManager.<String, Object>createCache(anyString())).thenReturn(backend);
        when(backend.get(anyString())).thenAnswer(call -> Mono.defer(() -> Mono.justOrEmpty(values.get(call.getArgument(0)))));
        when(backend.get(anyCollection())).thenAnswer(call -> Flux.defer(() -> Flux
            .fromIterable(call.<java.util.Collection<String>>getArgument(0))
            .filter(values::containsKey)
            .map(key -> Map.entry(key, values.get(key)))));
        when(backend.put(anyString(), any())).thenAnswer(call -> Mono.fromSupplier(() -> {
            values.put(call.getArgument(0), call.getArgument(1));
            return true;
        }));
    }

    @After
    public void tearDown() {
        if (manager != null) {
            manager.dispose();
        }
        verify(backend, never()).clear();
        verify(backend, never()).remove(anyString());
        verify(backend, never()).remove(anyCollection());
    }

    @Test
    public void boundsStorageCountWithoutTtlOrDeletingBackendData() {
        manager = new EventBusStorageManager(clusterManager, new InternalEventBus(), -1, 4);
        values.put("value", "saved");
        for (int i = 0; i < 64; i++) {
            manager.getStorage("id-" + i).block().getConfig("value").block();
        }

        manager.cleanup(0.70);

        assertTrue(manager.cache.size() <= 4);
        assertEquals("saved", values.get("value"));
        assertEquals(4, manager.new ConfigStorageManagerMbeanImpl().getCacheMaximumSize());
    }

    @Test
    public void keepsHotNegativeFieldsUntilInvalidated() {
        manager = new EventBusStorageManager(clusterManager, new InternalEventBus(), -1, 10);
        java.util.List<String> keys = Arrays.asList("deviceId", "credType", "credConf");
        assertTrue(manager.getStorage("missing").block().getConfigs(keys).block().getAllValues().isEmpty());
        for (int i = 0; i < 100; i++) {
            assertTrue(manager.getStorage("missing").block().getConfigs(keys).block().getAllValues().isEmpty());
        }
        verify(backend, times(1)).get(anyCollection());
        manager.getStorage("missing").block().setConfig("deviceId", "device-1").block();
        assertEquals("device-1", manager.getStorage("missing").block().getConfigs(keys).block()
            .getValue("deviceId").get().asString());
        verify(backend, times(2)).get(anyCollection());
    }

    @Test
    public void shrinksAgainstActualOccupancyAndRecoversWithHysteresis() {
        manager = new EventBusStorageManager(clusterManager, new InternalEventBus(), -1, 100);
        populate(8);

        manager.cleanup(0.80);
        assertEquals(6, manager.new ConfigStorageManagerMbeanImpl().getCacheMaximumSize());
        assertEquals(6, manager.cache.size());
        manager.cleanup(0.70);
        assertEquals(6, manager.new ConfigStorageManagerMbeanImpl().getCacheMaximumSize());
        manager.cleanup(0.64);
        assertEquals(7, manager.new ConfigStorageManagerMbeanImpl().getCacheMaximumSize());
        for (int i = 0; i < 40; i++) {
            manager.cleanup(0.20);
        }
        assertEquals(100, manager.new ConfigStorageManagerMbeanImpl().getCacheMaximumSize());
    }

    @Test
    public void retainedEvictedStorageReloadsAndItsWritesInvalidateReplacement() {
        manager = new EventBusStorageManager(clusterManager, new InternalEventBus(), -1, 100);
        values.put("value", "before");
        Map<String, LocalCacheClusterConfigStorage> storages = populate(8);
        manager.cleanup(0.90);
        Map.Entry<String, LocalCacheClusterConfigStorage> evicted = storages.entrySet().stream()
            .filter(entry -> !manager.cache.containsKey(entry.getKey())).findFirst().get();
        LocalCacheClusterConfigStorage old = evicted.getValue();
        assertEquals(0, old.localEntryCount());
        values.put("value", "remote-update");
        assertEquals("remote-update", old.getConfig("value").block().asString());
        values.put("value", "next-update");
        assertEquals("next-update", old.getConfigs(Arrays.asList("value", "missing")).block()
            .getValue("value").get().asString());
        assertEquals(0, old.localEntryCount());

        manager.cleanup(0.20);
        LocalCacheClusterConfigStorage current = (LocalCacheClusterConfigStorage) manager.getStorage(evicted.getKey()).block();
        assertNotSame(old, current);
        assertEquals("next-update", current.getConfig("value").block().asString());
        old.setConfig("value", "written-through-old-reference").block();
        assertEquals("written-through-old-reference", current.getConfig("value").block().asString());
    }

    @Test
    public void zeroCapacityKeepsReadsAndFallbacksWorkingWithoutRetainingFields() {
        manager = new EventBusStorageManager(clusterManager, new InternalEventBus(), -1, 0);
        LocalCacheClusterConfigStorage storage = (LocalCacheClusterConfigStorage) manager.getStorage("uncached").block();
        manager.cleanup(0.70);
        assertEquals("fallback", storage.getConfig("missing", Mono.just("fallback")).block().asString());
        assertNull(storage.getConfig("missing").block());
        assertEquals(0, storage.localEntryCount());
        assertEquals(0, manager.cache.size());
        manager.cleanup(0.10);
        manager.cleanup(0.90);
        assertEquals(0, manager.new ConfigStorageManagerMbeanImpl().getCacheMaximumSize());
    }

    @Test
    public void emptyCleanupAndManualCleanAlsoDetachRetainedStorages() {
        manager = new EventBusStorageManager(clusterManager, new InternalEventBus(), -1, 10);
        LocalCacheClusterConfigStorage empty = (LocalCacheClusterConfigStorage) manager.getStorage("empty").block();
        manager.cleanup(0.70);
        values.put("value", "first");
        assertEquals("first", empty.getConfig("value").block().asString());
        values.put("value", "second");
        assertEquals("second", empty.getConfig("value").block().asString());
        assertEquals(0, empty.localEntryCount());

        LocalCacheClusterConfigStorage loaded = (LocalCacheClusterConfigStorage) manager.getStorage("loaded").block();
        loaded.getConfig("value").block();
        manager.new ConfigStorageManagerMbeanImpl().clean();
        values.put("value", "third");
        assertEquals("third", loaded.getConfig("value").block().asString());
        assertEquals(0, loaded.localEntryCount());
    }

    @Test
    public void preservesCustomMapSupplier() {
        ConcurrentHashMap<String, Object> supplied = new ConcurrentHashMap<>();
        java.util.concurrent.atomic.AtomicInteger calls = new java.util.concurrent.atomic.AtomicInteger();
        manager = new EventBusStorageManager(clusterManager, new InternalEventBus(),
            () -> calls.getAndIncrement() == 0 ? supplied : new ConcurrentHashMap<>());
        manager.getStorage("custom").block().getConfig("missing").block();
        manager.cleanup(0.99);
        assertSame(manager.cache, supplied);
        assertEquals(1, manager.cache.size());
        assertEquals(-1, manager.new ConfigStorageManagerMbeanImpl().getCacheMaximumSize());
    }

    private Map<String, LocalCacheClusterConfigStorage> populate(int count) {
        Map<String, LocalCacheClusterConfigStorage> result = new LinkedHashMap<>();
        for (int i = 0; i < count; i++) {
            String id = "id-" + i;
            LocalCacheClusterConfigStorage storage = (LocalCacheClusterConfigStorage) manager.getStorage(id).block();
            storage.getConfig("value").block();
            result.put(id, storage);
        }
        return result;
    }
}
