package org.jetlinks.supports.config;

import lombok.extern.slf4j.Slf4j;
import org.jetlinks.core.Value;
import org.jetlinks.core.Values;
import org.jetlinks.core.cluster.ClusterCache;
import org.jetlinks.core.utils.RecyclerUtils;
import org.jetlinks.supports.cluster.SnapshotClusterCache;
import org.jetlinks.supports.event.InternalEventBus;
import org.junit.Test;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;
import reactor.test.util.RaceTestUtils;

import java.time.Duration;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

@Slf4j
public class LocalCacheClusterConfigStorageTest {

    @Test
    public void testTwoAndThreeKeyCachedValues() {
        Map<String, Object> backend = new HashMap<>();
        backend.put("id", "device-1");
        backend.put("name", "demo");
        ClusterCache<String, Object> clusterCache = createClusterCache(backend);
        LocalCacheClusterConfigStorage storage = createStorage(clusterCache);

        List<String> twoKeys = Arrays.asList("id", "name");
        List<String> threeKeys = Arrays.asList("id", "name", "missing");
        storage.getConfigs(threeKeys).block();

        Values two = storage.getConfigs(twoKeys).block();
        Values three = storage.getConfigs(threeKeys).block();
        assertNotNull(two);
        assertNotNull(three);
        assertEquals(backend, two.getAllValues());
        assertEquals(backend, three.getAllValues());
        assertEquals(2, two.size());
        assertEquals(2, three.size());
        assertEquals("demo", three.getString("name", (String) null));
        assertFalse(three.getValue("missing").isPresent());
        verify(clusterCache, times(1)).get(anyCollection());

        storage.clearLocalCache(CacheNotify.expires("test", Collections.singleton("name")));
        assertEquals(backend, storage.getConfigs(threeKeys).block().getAllValues());
        verify(clusterCache, times(2)).get(anyCollection());
    }

    @Test
    public void sharedReadBypassesLocalHitsAndDoesNotFillTheCache() {
        Map<String, Object> backend = new HashMap<>();
        backend.put("id", "old");
        var storage = createStorage(createClusterCache(backend));
        storage.getConfigs(List.of("id", "missing")).block();

        backend.put("id", "new");
        backend.put("missing", "created");
        backend.put("cold", "first");
        backend.put("empty", null);
        var shared = storage.getSharedConfigs(List.of("id", "missing", "cold", "empty"));
        assertEquals(Map.of("id", "new", "missing", "created", "cold", "first"), shared.block().getAllValues());

        backend.put("cold", "second");
        assertEquals(Map.of("id", "old", "cold", "second"),
                     storage.getConfigs(List.of("id", "missing", "cold")).block().getAllValues());
    }

    @Test
    public void invalidateLocalDropsOnlyMatchingEntriesWithoutBroadcast() {
        Map<String, Object> backend = new HashMap<>(Map.of("a1", "old", "b", "keep"));
        var manager = mock(EventBusStorageManager.class);
        var storage = new LocalCacheClusterConfigStorage("test", manager, createClusterCache(backend), -1, null);
        var keys = List.of("a1", "a2", "b");
        storage.getConfigs(keys).block();

        backend.putAll(Map.of("a1", "new", "a2", "created", "b", "remote"));
        storage.invalidateLocal(key -> key.startsWith("a"));
        assertEquals(Map.of("a1", "new", "a2", "created", "b", "keep"),
                     storage.getConfigs(keys).block().getAllValues());

        backend.remove("a1");
        storage.invalidateLocal(List.of("b"));
        assertEquals(Map.of("a1", "new", "a2", "created", "b", "remote"),
                     storage.getConfigs(keys).block().getAllValues());
        verify(manager, never()).doNotify(any());
    }

    @Test
    public void testDuplicateKeysOnCachedRead() {
        Map<String, Object> backend = Collections.singletonMap("id", "device-1");
        ClusterCache<String, Object> clusterCache = createClusterCache(backend);
        LocalCacheClusterConfigStorage storage = createStorage(clusterCache);
        List<String> duplicateKeys = Arrays.asList("id", "id", "id");
        storage.getConfigs(duplicateKeys).block();

        Values values = storage.getConfigs(duplicateKeys).block();
        assertNotNull(values);
        assertEquals(1, values.size());
        assertEquals(backend, values.getAllValues());
        verify(clusterCache, times(1)).get(anyCollection());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testGetConfigsPositiveHitDoesNotReload() {
        Map<String, Object> backend = new HashMap<>();
        backend.put("id", "device-1");
        backend.put("name", "demo");
        ClusterCache<String, Object> clusterCache = createClusterCache(backend);
        LocalCacheClusterConfigStorage storage = createStorage(clusterCache);
        List<String> keys = Arrays.asList("id", "name");

        Values first = storage.getConfigs(keys).block();
        Values second = storage.getConfigs(keys).block();

        assertNotNull(first);
        assertNotNull(second);
        assertEquals(backend, first.getAllValues());
        assertEquals(backend, second.getAllValues());
        verify(clusterCache, times(1)).get(anyCollection());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testGetConfigsNegativeHitDoesNotReload() {
        ClusterCache<String, Object> clusterCache = createClusterCache(Collections.emptyMap());
        LocalCacheClusterConfigStorage storage = createStorage(clusterCache);
        List<String> keys = Arrays.asList("missing-1", "missing-2");

        Values first = storage.getConfigs(keys).block();
        Values second = storage.getConfigs(keys).block();

        assertNotNull(first);
        assertNotNull(second);
        assertTrue(first.isEmpty());
        assertTrue(second.isEmpty());
        assertTrue(first.getAllValues().isEmpty());
        assertTrue(second.getAllValues().isEmpty());
        verify(clusterCache, times(1)).get(anyCollection());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testGetConfigsMixedHitDoesNotExposeNegativeCache() {
        Map<String, Object> backend = new HashMap<>();
        backend.put("id", "device-1");
        backend.put("name", "demo");
        ClusterCache<String, Object> clusterCache = createClusterCache(backend);
        LocalCacheClusterConfigStorage storage = createStorage(clusterCache);
        List<String> keys = Arrays.asList("id", "missing-1", "name", "missing-2");

        Values first = storage.getConfigs(keys).block();
        Values second = storage.getConfigs(keys).block();

        assertNotNull(first);
        assertNotNull(second);
        assertEquals(backend, first.getAllValues());
        assertEquals(backend, second.getAllValues());
        assertFalse(first.getAllValues().containsKey("missing-1"));
        assertFalse(second.getAllValues().containsKey("missing-2"));
        verify(clusterCache, times(1)).get(anyCollection());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testGetConfigsReloadsOnlyExpiredKey() {
        Map<String, Object> backend = new HashMap<>();
        backend.put("id", "device-1");
        backend.put("name", "demo");
        backend.put("productId", "product-1");
        List<List<String>> requests = new ArrayList<>();
        ClusterCache<String, Object> clusterCache = createClusterCache(backend, requests);
        LocalCacheClusterConfigStorage storage = createStorage(clusterCache);
        List<String> keys = Arrays.asList("id", "name", "productId");

        assertEquals(backend, storage.getConfigs(keys).block().getAllValues());
        storage.clearLocalCache(CacheNotify.expires("test", Collections.singleton("name")));
        assertEquals(backend, storage.getConfigs(keys).block().getAllValues());

        verify(clusterCache, times(2)).get(anyCollection());
        assertEquals(keys.size(), requests.get(0).size());
        assertTrue(requests.get(0).containsAll(keys));
        assertEquals(Collections.singletonList("name"), requests.get(1));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void invalidationDetachesAnInFlightReadWithoutStrandingItsReaders() {
        ClusterCache<String, Object> remote = mock(ClusterCache.class);
        Sinks.One<Object> first = Sinks.one();
        when(remote.get("key")).thenReturn(first.asMono(), Mono.just("new"));
        LocalCacheClusterConfigStorage storage = createStorage(remote);

        CompletableFuture<Value> before = storage.getConfig("key").toFuture();
        storage.clearLocalCache(CacheNotify.expires("test", Collections.singleton("key")));
        CompletableFuture<Value> after = storage.getConfig("key").toFuture();
        first.tryEmitValue("old");

        assertEquals("old", before.getNow(null).get());
        assertEquals("new", after.getNow(null).get());
        assertEquals("new", storage.getConfig("key").block(Duration.ofSeconds(2)).get());
        verify(remote, times(2)).get("key");
    }

    @Test
    @SuppressWarnings("unchecked")
    public void lateBatchCannotOverwriteNewerPositiveOrNegativeResults() {
        ClusterCache<String, Object> remote = mock(ClusterCache.class);
        LocalCacheClusterConfigStorage storage = createStorage(remote);
        Sinks.One<Void> response = Sinks.one();
        List<String> keys = Arrays.asList("changed", "removed", "added", "same");
        when(remote.get(anyCollection())).thenReturn(response.asMono().thenMany(Flux.just(
            new AbstractMap.SimpleImmutableEntry<String, Object>("changed", "old"),
            new AbstractMap.SimpleImmutableEntry<String, Object>("removed", "deleted"),
            new AbstractMap.SimpleImmutableEntry<String, Object>("same", "unchanged"))));
        when(remote.get("changed")).thenReturn(Mono.just("new"));
        when(remote.get("removed")).thenReturn(Mono.empty());
        when(remote.get("added")).thenReturn(Mono.just("added"));

        CompletableFuture<Values> batch = storage.getConfigs(keys).toFuture();
        assertEquals("new", storage.getConfig("changed").block(Duration.ofSeconds(2)).get());
        assertNull(storage.getConfig("removed").block(Duration.ofSeconds(2)));
        assertEquals("added", storage.getConfig("added").block(Duration.ofSeconds(2)).get());
        response.tryEmitEmpty();

        Map<String, Object> expected = new HashMap<>();
        expected.put("changed", "new");
        expected.put("added", "added");
        expected.put("same", "unchanged");
        assertEquals(expected, batch.getNow(null).getAllValues());
        assertEquals(expected, storage.getConfigs(keys).block(Duration.ofSeconds(2)).getAllValues());
        verify(remote).get(anyCollection());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void batchCreatesMissingEntriesOnlyOnSubscription() {
        ClusterCache<String, Object> remote = mock(ClusterCache.class);
        var storage = createStorage(remote);
        storage.getConfigs(List.of("a", "b"));
        storage.getConfigs(List.of("a", "b", "c"));
        storage.getConfigs(IntStream.range(0, 1000).mapToObj(Integer::toString).toList());
        assertEquals(0, storage.localEntryCount());
        verifyNoInteractions(remote);

        when(remote.get("a")).thenReturn(Mono.just("old"), Mono.just("new"));
        when(remote.get(anyCollection())).thenReturn(Flux.just(Map.entry("b", (Object) "B")));
        storage.getConfig("a").block(Duration.ofSeconds(2));
        var read = storage.getConfigs(List.of("a", "b"));
        assertEquals(1, storage.localEntryCount());
        var first = read.block(Duration.ofSeconds(2));
        storage.clearLocalCache(CacheNotify.expires("test", List.of("a")));
        storage.getConfig("a").block(Duration.ofSeconds(2));
        assertEquals(Map.of("a", "new", "b", "B"), read.block(Duration.ofSeconds(2)).getAllValues());
        assertEquals(Map.of("a", "old", "b", "B"), first.getAllValues());
        verify(remote).get(anyCollection());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void emptyRemovalInvalidatesOnlyTheLocalKeyOnCompletion() {
        ClusterCache<String, Object> remote = mock(ClusterCache.class);
        var storage = createStorage(remote);
        when(remote.get(anyString())).thenReturn(Mono.empty());
        when(remote.getAndRemove("a")).thenReturn(Mono.never(), Mono.error(new IllegalStateException("failed")),
                                                  Mono.empty(), Mono.just("stored"));
        storage.getConfig("a", Mono.just("old")).block(Duration.ofSeconds(2));
        storage.getConfig("b", Mono.just("keep")).block(Duration.ofSeconds(2));
        storage.getAndRemove("a").toFuture().cancel(false);
        assertTrue(storage.getAndRemove("a").toFuture().isCompletedExceptionally());
        assertEquals("old", storage.getConfig("a").block(Duration.ofSeconds(2)).get());
        assertNull(storage.getAndRemove("a").block(Duration.ofSeconds(2)));
        assertEquals("fresh", storage.getConfig("a", Mono.just("fresh")).block(Duration.ofSeconds(2)).get());
        assertEquals("keep", storage.getConfig("b").block(Duration.ofSeconds(2)).get());
        assertEquals("stored", storage.getAndRemove("a").block(Duration.ofSeconds(2)).get());
        assertNull(storage.getConfig("a").block(Duration.ofSeconds(2)));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void resubscribedBatchNeverReattachesInvalidatedEntries() {
        ClusterCache<String, Object> remote = mock(ClusterCache.class);
        LocalCacheClusterConfigStorage storage = createStorage(remote);
        when(remote.get(anyCollection())).thenReturn(Flux.just(
            new AbstractMap.SimpleImmutableEntry<>("key", (Object) "old")));
        when(remote.get("key")).thenReturn(Mono.just("new"));
        Mono<Values> batch = storage.getConfigs(Collections.singleton("key"));
        Values first = batch.block(Duration.ofSeconds(2));
        storage.clearLocalCache(CacheNotify.expires("test", Collections.singleton("key")));
        assertEquals("new", storage.getConfig("key").block(Duration.ofSeconds(2)).get());
        batch.block(Duration.ofSeconds(2));
        assertEquals("new", storage.getConfig("key").block(Duration.ofSeconds(2)).get());
        assertEquals("old", first.getAllValues().get("key"));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void mutableValuesAreNeverInternedEvenForSharedKeys() {
        ClusterCache<String, Object> remote = mock(ClusterCache.class);
        LocalCacheClusterConfigStorage storage = createStorage(remote);
        Map<String, String> a = new HashMap<>();
        Map<String, String> b = new HashMap<>();
        when(remote.get("state")).thenReturn(Mono.just(a));
        when(remote.get("protocol")).thenReturn(Mono.just(b));

        assertSame(a, storage.getConfig("state").block(Duration.ofSeconds(2)).get());
        assertSame(b, storage.getConfig("protocol").block(Duration.ofSeconds(2)).get());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void cancelledOrFailedBatchDoesNotPublishPartialResults() {
        ClusterCache<String, Object> remote = mock(ClusterCache.class);
        LocalCacheClusterConfigStorage storage = createStorage(remote);
        List<String> keys = Arrays.asList("a", "b");
        Flux<Map.Entry<String, Object>> partial = Flux.just(new AbstractMap.SimpleImmutableEntry<>("a", "old"));
        IllegalStateException failure = new IllegalStateException("interrupted");
        when(remote.get(anyCollection())).thenReturn(
            partial.concatWith(Flux.never()), partial.concatWith(Flux.error(failure)));
        when(remote.get("a")).thenReturn(Mono.just("new"));

        Disposable pending = storage.getConfigs(keys).subscribe();
        pending.dispose();
        StepVerifier.create(storage.getConfigs(keys))
                    .expectErrorMatches(error -> error == failure)
                    .verify(Duration.ofSeconds(2));
        assertEquals("new", storage.getConfig("a").block(Duration.ofSeconds(2)).get());
        verify(remote).get("a");
    }

    @Test
    @SuppressWarnings("unchecked")
    public void wrappedStorageMissStillLoadsBusinessValue() {
        ClusterCache<String, Object> remote = mock(ClusterCache.class);
        when(remote.get(anyCollection())).thenReturn(Flux.empty());
        var entries = new ConcurrentHashMap<String, LocalCacheClusterConfigStorage.Cache>();
        var storage = new LocalCacheClusterConfigStorage("test", null, remote, -1, null, entries);
        // 模拟 Reactor 调试代理在返回边界对发布器的包装。
        entries.put("key", storage.new Cache("key") {
            @Override Mono<Value> getRef() {
                var ref = super.getRef();
                return ref == null ? null : ref.hide();
            }
        });
        storage.getConfigs("key", "other").block(Duration.ofSeconds(2));
        assertEquals("value", storage.getConfig("key", Mono.just("value")).block(Duration.ofSeconds(2)).get());
        assertEquals("value", storage.getConfig("key").block(Duration.ofSeconds(2)).get());
        verify(remote, never()).get("key");
    }

    @Test
    @SuppressWarnings("unchecked")
    public void plainMissStillAllowsOneSharedBusinessLoad() {
        ClusterCache<String, Object> remote = mock(ClusterCache.class);
        LocalCacheClusterConfigStorage storage = createStorage(remote);
        Sinks.One<Object> plain = Sinks.one();
        Sinks.One<Object> business = Sinks.one();
        when(remote.get("key")).thenReturn(plain.asMono());
        when(remote.get(anyCollection())).thenReturn(Flux.empty());
        var first = storage.getConfig("key").toFuture();
        var joined = storage.getConfig("key", business.asMono()).toFuture();
        plain.tryEmitEmpty();
        assertTrue(first.isDone());
        assertNull(first.getNow(null));
        assertEquals(1, business.currentSubscriberCount());
        var second = storage.getConfig("key", business.asMono()).toFuture();
        assertEquals(1, business.currentSubscriberCount());
        business.tryEmitValue("found");
        assertEquals("found", joined.getNow(null).get());
        assertEquals("found", second.getNow(null).get());
        verify(remote, times(1)).get("key");

        storage.getConfigs(Arrays.asList("missing", "other")).block(Duration.ofSeconds(2));
        AtomicInteger loads = new AtomicInteger();
        Mono<Object> empty = Mono.defer(() -> {
            loads.incrementAndGet();
            return Mono.empty();
        });
        assertNull(storage.getConfig("missing", empty).block(Duration.ofSeconds(2)));
        assertNull(storage.getConfig("missing", empty).block(Duration.ofSeconds(2)));
        assertEquals(1, loads.get());
        verify(remote, never()).get("missing");
    }

    @Test
    @SuppressWarnings("unchecked")
    public void callerCannotSkipLoaderErrorsAndCacheAnEmptyResult() {
        ClusterCache<String, Object> remote = mock(ClusterCache.class);
        when(remote.get("key")).thenReturn(Mono.empty());
        LocalCacheClusterConfigStorage storage = createStorage(remote);
        Mono<Object> broken = Mono.just("value").map(value -> { throw new IllegalArgumentException("broken"); });
        StepVerifier.create(storage.getConfig("key", broken).onErrorContinue((error, value) -> fail()))
            .expectErrorMessage("broken").verify(Duration.ofSeconds(2));
        assertEquals("retry", storage.getConfig("key", Mono.just("retry")).block(Duration.ofSeconds(2)).get());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void lastCancelledReaderReleasesSourceAndAReusedMonoCanReload() {
        ClusterCache<String, Object> remote = mock(ClusterCache.class);
        LocalCacheClusterConfigStorage storage = createStorage(remote);
        Sinks.One<Object> response = Sinks.one();
        AtomicInteger attempts = new AtomicInteger();
        when(remote.get("key")).thenReturn(Mono.empty());
        Mono<Value> read = storage.getConfig("key", Mono.deferContextual(ctx -> {
            assertEquals("A", ctx.get("route"));
            return attempts.incrementAndGet() == 1 ? response.asMono() : Mono.just("retry");
        })).contextWrite(ctx -> ctx.put("route", "A"));
        assertEquals(0, attempts.get());
        assertEquals(0, storage.localEntryCount());
        CompletableFuture<Value> first = read.toFuture();
        CompletableFuture<Value> second = read.toFuture();
        assertEquals(1, attempts.get());
        first.cancel(false);
        assertEquals(1, response.currentSubscriberCount());
        second.cancel(false);
        assertEquals(0, response.currentSubscriberCount());
        assertEquals("retry", read.block(Duration.ofSeconds(2)).get());
        response.tryEmitValue("late");
        assertEquals("retry", storage.getConfig("key").block(Duration.ofSeconds(2)).get());
        assertEquals(2, attempts.get());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void failedOrCancelledWriteCannotPublishUnconfirmedValues() {
        ClusterCache<String, Object> remote = mock(ClusterCache.class);
        LocalCacheClusterConfigStorage storage = createStorage(remote);
        when(remote.get("key")).thenReturn(Mono.just("old"));
        when(remote.put("key", "new")).thenReturn(Mono.error(new IllegalStateException("failed")));
        when(remote.putAll(anyMap())).thenReturn(Mono.never());
        assertEquals("old", storage.getConfig("key").block(Duration.ofSeconds(2)).get());

        Mono<Boolean> single = storage.setConfig("key", "new");
        Mono<Boolean> batch = storage.setConfigs(Collections.singletonMap("key", "new"));
        verify(remote, never()).put(anyString(), any());
        verify(remote, never()).putAll(anyMap());
        assertEquals("old", storage.getConfig("key").block(Duration.ofSeconds(2)).get());
        StepVerifier.create(single).expectErrorMessage("failed").verify(Duration.ofSeconds(2));
        assertEquals("old", storage.getConfig("key").block(Duration.ofSeconds(2)).get());
        StepVerifier.create(batch).thenCancel().verify(Duration.ofSeconds(2));
        assertEquals("old", storage.getConfig("key").block(Duration.ofSeconds(2)).get());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void onlyTheConfirmedWriteCanReleaseWaitingReaders() {
        ClusterCache<String, Object> remote = mock(ClusterCache.class);
        LocalCacheClusterConfigStorage storage = createStorage(remote);
        Sinks.One<Object> response = Sinks.one();
        Sinks.One<Boolean> ack = Sinks.one();
        when(remote.get("key")).thenReturn(response.asMono());
        when(remote.putAll(anyMap())).thenReturn(ack.asMono());
        CompletableFuture<Value> reader = storage.getConfig("key").toFuture();
        Mono<Boolean> write = storage.setConfigs(Collections.singletonMap("key", "saved"));
        assertFalse(reader.isDone());
        CompletableFuture<Boolean> completion = write.toFuture();
        assertFalse(reader.isDone());
        assertEquals(1, response.currentSubscriberCount());
        ack.tryEmitValue(true);
        assertEquals("saved", reader.getNow(null).get());
        assertTrue(completion.getNow(false));
        assertEquals(0, response.currentSubscriberCount());
    }

    @Test
    public void batchReadDoesNotCancelPendingBusinessFallback() {
        for (boolean batchFirst : new boolean[] {false, true}) {
            for (boolean missing : new boolean[] {false, true}) {
                checkBatchFallback(batchFirst, missing);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private void checkBatchFallback(boolean batchFirst, boolean missing) {
        ClusterCache<String, Object> remote = mock(ClusterCache.class);
        LocalCacheClusterConfigStorage storage = createStorage(remote);
        Sinks.Empty<Void> batch = Sinks.empty();
        Sinks.One<Object> single = Sinks.one();
        Flux<Map.Entry<String, Object>> rows = missing
            ? Flux.empty() : Flux.just(new AbstractMap.SimpleImmutableEntry<>("key", "old"));
        when(remote.get(anyCollection())).thenReturn(batch.asMono().thenMany(rows));
        when(remote.get("key")).thenReturn(Mono.empty());
        CompletableFuture<Value> reader = batchFirst ? null : storage.getConfig("key", single.asMono()).toFuture();
        CompletableFuture<Values> group = storage.getConfigs(Collections.singleton("key")).toFuture();
        if (batchFirst) {
            reader = storage.getConfig("key", single.asMono()).toFuture();
        }
        batch.tryEmitEmpty();
        assertTrue(group.isDone());
        assertFalse(reader.isDone());
        assertEquals(1, single.currentSubscriberCount());
        single.tryEmitValue("fresh");
        assertEquals("fresh", reader.getNow(null).get());
        assertEquals("fresh", storage.getConfig("key").block(Duration.ofSeconds(2)).get());
    }

    @Test
    public void onlyConfirmedWarmWritesRetainSnapshots() {
        SnapshotClusterCache<String, Object> remote = mock(SnapshotClusterCache.class);
        when(remote.get("key")).thenReturn(Mono.just("old"), Mono.just("stored"));
        Sinks.One<Object> ack = Sinks.one();
        when(remote.putAndGetSnapshot("key", "new")).thenReturn(ack.asMono());
        var storage = createStorage(remote);
        assertEquals("old", storage.getConfig("key").block().get());
        var result = storage.setConfigs(Map.of("key", "new")).toFuture();
        assertEquals("old", storage.getConfig("key").block().get());
        ack.tryEmitValue("snapshot");
        assertEquals(Boolean.TRUE, result.getNow(null));
        assertEquals("snapshot", storage.getConfig("key").block().get());
        verify(remote, times(1)).get("key");

        when(remote.putAndGetSnapshot("key", "stored")).thenReturn(Mono.empty());
        assertTrue(storage.setConfig("key", "stored").block());
        assertEquals("stored", storage.getConfig("key").block().get());
        verify(remote, times(2)).get("key");
    }

    @Test
    public void conditionalWritesKeepOnlyConfirmedSnapshotsAndDoNotPublishConflicts() {
        SnapshotClusterCache<String, Object> remote = mock(SnapshotClusterCache.class);
        EventBusStorageManager manager = mock(EventBusStorageManager.class);
        when(manager.doNotify(any())).thenReturn(Mono.empty());
        var storage = new LocalCacheClusterConfigStorage("test", manager, remote, -1, null);
        when(remote.get("k")).thenReturn(Mono.just("old"), Mono.just("other"), Mono.just("stored"));
        when(remote.compareAndSetAndGetSnapshot("k", "old", "new"))
            .thenReturn(Mono.just(Optional.of("copy")), Mono.empty());
        when(remote.compareAndSetAndGetSnapshot("k", "other", "new"))
            .thenReturn(Mono.just(Optional.empty()));

        assertEquals("old", storage.getConfig("k").block().get());
        var write = storage.compareAndSet("k", "old", Map.of("k", "new"));
        assertTrue(write.block());
        assertEquals("copy", storage.getConfig("k").block().get());
        assertFalse(write.block());
        assertEquals("other", storage.getConfig("k").block().get());
        verify(manager).doNotify(any());

        assertTrue(storage.compareAndSet("k", "other", Map.of("k", "new")).block());
        assertEquals("stored", storage.getConfig("k").block().get());
        verify(manager, times(2)).doNotify(any());
        verify(remote, times(3)).get("k");
    }

    @Test
    public void cancelledOrInvalidatedConditionalWritesCannotRestoreOldValues() {
        SnapshotClusterCache<String, Object> remote = mock(SnapshotClusterCache.class);
        var storage = createStorage(remote);
        AtomicReference<String> stored = new AtomicReference<>("a");
        when(remote.get("k")).thenAnswer(ignored -> Mono.just(stored.get()));
        Sinks.One<Optional<Object>> ack = Sinks.one();
        when(remote.compareAndSetAndGetSnapshot("k", "a", "mine"))
            .thenReturn(ack.asMono(), Mono.never(), Mono.error(new IllegalStateException()));
        var write = storage.compareAndSet("k", "a", Map.of("k", "mine"));
        assertEquals("a", storage.getConfig("k").block().get());
        var pending = write.toFuture();
        stored.set("b");
        storage.clearLocalCache(CacheNotify.expires("test", List.of("k")));
        assertEquals("b", storage.getConfig("k").block().get());
        ack.tryEmitValue(Optional.of("mine"));
        assertEquals(Boolean.TRUE, pending.getNow(null));
        assertEquals("b", storage.getConfig("k").block().get());

        stored.set("c");
        assertTrue(write.toFuture().cancel(false));
        assertEquals("c", storage.getConfig("k").block().get());
        stored.set("d");
        write.as(StepVerifier::create).expectError(IllegalStateException.class).verify(Duration.ofSeconds(2));
        assertEquals("d", storage.getConfig("k").block().get());
    }

    @Test
    public void lateAcknowledgementCannotReviveAnInvalidatedEntry() {
        SnapshotClusterCache<String, Object> remote = mock(SnapshotClusterCache.class);
        when(remote.get("k")).thenReturn(Mono.just("old"), Mono.just("other"));
        Sinks.One<Object> ack = Sinks.one();
        when(remote.putAndGetSnapshot("k", "mine")).thenReturn(ack.asMono());
        var storage = createStorage(remote);
        assertEquals("old", storage.getConfig("k").block().get());
        var write = storage.setConfig("k", "mine").toFuture();
        storage.clearLocalCache(CacheNotify.expires("test", List.of("k")));
        assertEquals("other", storage.getConfig("k").block().get());
        ack.tryEmitValue("mine");
        assertEquals(Boolean.TRUE, write.getNow(null));
        assertEquals("other", storage.getConfig("k").block().get());
    }

    @Test
    public void overlappingWritesReloadTheStoredWinnerRegardlessOfAcknowledgementOrder() {
        for (boolean reverse : List.of(false, true)) {
            SnapshotClusterCache<String, Object> remote = mock(SnapshotClusterCache.class);
            when(remote.get("k")).thenReturn(Mono.just("old"), Mono.just("two"));
            var storage = createStorage(remote);
            assertEquals("old", storage.getConfig("k").block().get());
            Sinks.One<Object> one = Sinks.one();
            Sinks.One<Boolean> two = Sinks.one();
            when(remote.putAndGetSnapshot("k", "one")).thenReturn(one.asMono());
            when(remote.put("k", "two")).thenReturn(two.asMono());
            var first = storage.setConfig("k", "one").toFuture();
            var second = storage.setConfig("k", "two").toFuture();
            if (reverse) two.tryEmitValue(false);
            one.tryEmitValue("one");
            if (!reverse) two.tryEmitValue(false);
            assertEquals(Boolean.TRUE, first.getNow(null));
            assertEquals(Boolean.TRUE, second.getNow(null));
            assertEquals("two", storage.getConfig("k").block().get());
            verify(remote, times(2)).get("k");
        }
    }

    @Test
    public void overlappingWriteCompletesFallbackStartedOnCachedMiss() {
        SnapshotClusterCache<String, Object> remote = mock(SnapshotClusterCache.class);
        when(remote.get("k")).thenReturn(Mono.empty(), Mono.just("two"));
        Sinks.One<Object> firstAck = Sinks.one();
        when(remote.putAndGetSnapshot("k", "one")).thenReturn(firstAck.asMono());
        when(remote.put("k", "two")).thenReturn(Mono.just(false));
        var storage = createStorage(remote);
        assertNull(storage.getConfig("k").block());

        var first = storage.setConfig("k", "one").toFuture();
        Sinks.One<Object> fallback = Sinks.one();
        var reader = storage.getConfig("k", fallback.asMono()).toFuture();
        assertEquals(1, fallback.currentSubscriberCount());
        assertTrue(storage.setConfig("k", "two").block());
        assertEquals(0, fallback.currentSubscriberCount());
        assertEquals("two", reader.getNow(null).get());

        firstAck.tryEmitValue("one");
        assertEquals(Boolean.TRUE, first.getNow(null));
        assertEquals("two", storage.getConfig("k").block().get());
    }

    @Test
    public void cancelledFailedOrUnpublishedSnapshotsAreInvalidated() {
        SnapshotClusterCache<String, Object> remote = mock(SnapshotClusterCache.class);
        when(remote.get("k")).thenReturn(Mono.just("a"), Mono.just("b"), Mono.just("c"), Mono.just("d"));
        var pending = Sinks.one();
        when(remote.putAndGetSnapshot("k", "new"))
            .thenReturn(pending.asMono(), Mono.error(new IllegalArgumentException()), Mono.just("new"));
        EventBusStorageManager manager = mock(EventBusStorageManager.class);
        when(manager.doNotify(any())).thenReturn(Mono.error(new IllegalStateException()));
        var storage = new LocalCacheClusterConfigStorage("test", manager, remote, -1, null);
        Mono<Boolean> change = storage.setConfig("k", "new");
        assertEquals("a", storage.getConfig("k").block().get());
        var write = change.toFuture();
        assertEquals(1, pending.currentSubscriberCount());
        assertTrue(write.cancel(false));
        assertEquals(0, pending.currentSubscriberCount());
        assertEquals("b", storage.getConfig("k").block().get());
        change.as(StepVerifier::create).expectError(IllegalArgumentException.class).verify(Duration.ofSeconds(2));
        assertEquals("c", storage.getConfig("k").block().get());
        change.as(StepVerifier::create).expectError(IllegalStateException.class).verify(Duration.ofSeconds(2));
        assertEquals("d", storage.getConfig("k").block().get());
        verify(manager, times(1)).doNotify(any());
    }

    private static LocalCacheClusterConfigStorage createStorage(ClusterCache<String, Object> clusterCache) {
        EventBusStorageManager manager = mock(EventBusStorageManager.class);
        when(manager.doNotify(any())).thenReturn(Mono.empty());
        return new LocalCacheClusterConfigStorage(
            "test",
            manager,
            clusterCache,
            -1,
            null,
            new ConcurrentHashMap<>()
        );
    }

    @SuppressWarnings("unchecked")
    private static ClusterCache<String, Object> createClusterCache(Map<String, Object> backend) {
        return createClusterCache(backend, null);
    }

    @SuppressWarnings("unchecked")
    private static ClusterCache<String, Object> createClusterCache(Map<String, Object> backend,
                                                                    List<List<String>> requests) {
        ClusterCache<String, Object> clusterCache = mock(ClusterCache.class);
        when(clusterCache.get(anyCollection())).thenAnswer(invocation -> {
            Collection<String> requested = invocation.getArgument(0);
            List<String> snapshot = new ArrayList<>(requested);
            if (requests != null) {
                requests.add(snapshot);
            }
            return Flux
                .fromIterable(snapshot)
                .filter(backend::containsKey)
                .map(key -> new AbstractMap.SimpleImmutableEntry<>(key, backend.get(key)));
        });
        return clusterCache;
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testGetConfigsConfusion() {
        ClusterCache<String, Object> clusterCache = mock(ClusterCache.class);
        EventBusStorageManager manager = mock(EventBusStorageManager.class);
        when(manager.doNotify(any())).thenReturn(Mono.empty());
        when(clusterCache.putAll(anyMap())).thenReturn(Mono.just(true));

        LocalCacheClusterConfigStorage storage = new LocalCacheClusterConfigStorage(
            "test",
            manager,
            clusterCache,
            -1,
            null,
            new ConcurrentHashMap<>()
        );

        Map<String, Object> data = new HashMap<>();
        data.put("id", "id-value");
        data.put("name", "name-value");

        // Simulate clusterCache returns entries
        when(clusterCache.get(anyCollection())).thenAnswer(invocation -> {
            return Flux.fromIterable(data.entrySet());
        });

        // First call to load into local cache
        storage.getConfigs(Arrays.asList("id", "name"))
               .as(StepVerifier::create)
               .expectNextMatches(values -> {
                   assertEquals("id-value", values.getValue("id").map(Value::asString).orElse(null));
                   assertEquals("name-value", values.getValue("name").map(Value::asString).orElse(null));
                   return true;
               })
               .verifyComplete();

        // 验证并发更新情况
        Flux.range(0, 1000)
            .parallel()
            .runOn(Schedulers.parallel())
            .flatMap(i -> {
                Map<String, Object> currentData = new HashMap<>();
                String idVal = "id-" + i;
                String nameVal = "name-" + i;
                currentData.put("id", idVal);
                currentData.put("name", nameVal);

                // 模拟另一个线程在后台并发更新
                return storage.setConfigs(currentData)
                              .then(storage.getConfigs(Arrays.asList("id", "name")))
                              .doOnNext(values -> {
                                  String id = values.getValue("id").map(Value::asString).orElse("");
                                  String name = values.getValue("name").map(Value::asString).orElse("");
                                  // 如果获取到的 ID 包含 "name-"，说明发生了混淆
                                  if (id.startsWith("name-") || name.startsWith("id-")) {
                                      throw new RuntimeException("Confusion detected! id=" + id + ", name=" + name);
                                  }
                              });
            })
            .sequential()
            .as(StepVerifier::create)
            .expectNextCount(1000)
            .verifyComplete();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testSharedValueConfusion() {
        // Test if tryShare causes confusion
        LocalCacheClusterConfigStorage.addSharedKey("sharedKey1", "sharedKey2");

        ClusterCache<String, Object> clusterCache = mock(ClusterCache.class);
        EventBusStorageManager manager = mock(EventBusStorageManager.class);
        when(manager.doNotify(any())).thenReturn(Mono.empty());
        when(clusterCache.put(anyString(), any())).thenReturn(Mono.just(true));
        when(clusterCache.get(anyString())).thenReturn(Mono.empty());

        LocalCacheClusterConfigStorage storage = new LocalCacheClusterConfigStorage(
            "test", manager, clusterCache, -1, null
        );

        // Both keys have same value
        storage.setConfig("sharedKey1", "same-value").block();
        storage.setConfig("sharedKey2", "same-value").block();

        // 模拟从 clusterCache 加载回相同的值
        when(clusterCache.get("sharedKey1")).thenReturn(Mono.just("same-value"));
        when(clusterCache.get("sharedKey2")).thenReturn(Mono.just("same-value"));

        Value v1 = storage.getConfig("sharedKey1").block();
        Value v2 = storage.getConfig("sharedKey2").block();

        assertNotNull(v1);
        assertNotNull(v2);
        if (RecyclerUtils.INTERN_ENABLED) {
            assertSame(v1, v2);
        } else {
            assertNotSame(v1, v2);
        }
        assertEquals("same-value", v1.asString());
        assertEquals("same-value", v2.asString());

        // Now change one
        storage.setConfig("sharedKey1", "new-value").block();
        when(clusterCache.get("sharedKey1")).thenReturn(Mono.just("new-value"));

        v1 = storage.getConfig("sharedKey1").block();
        v2 = storage.getConfig("sharedKey2").block();

        assertEquals("new-value", v1.asString());
        assertEquals("same-value", v2.asString());
        assertNotSame(v1, v2);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void writeCompletesSharedReadersAndPublishesBeforeCancellation() {
        ClusterCache<String, Object> remote = mock(ClusterCache.class);
        LocalCacheClusterConfigStorage storage = createStorage(remote);
        Sinks.One<Object> response = Sinks.one();
        AtomicReference<Value> duringCancel = new AtomicReference<>();
        when(remote.get("key")).thenReturn(response.asMono().doOnCancel(() ->
            duringCancel.set(storage.getConfig("key").toFuture().getNow(null))));
        when(remote.put("key", "updated")).thenReturn(Mono.just(true));

        CompletableFuture<Value> first = storage.getConfig("key").toFuture();
        CompletableFuture<Value> second = storage.getConfig("key").toFuture();
        CompletableFuture<Value> cancelled = storage.getConfig("key").toFuture();
        cancelled.cancel(false);
        assertFalse(first.isDone());
        assertFalse(second.isDone());

        storage.setConfig("key", "updated").block(Duration.ofSeconds(2));
        response.tryEmitValue("stale");

        assertNotNull(duringCancel.get());
        assertEquals("updated", duringCancel.get().get());
        assertSame(duringCancel.get(), first.getNow(null));
        assertSame(duringCancel.get(), second.getNow(null));
        assertTrue(cancelled.isCancelled());
        verify(remote, times(1)).get("key");
    }

    @Test
    @SuppressWarnings("unchecked")
    public void racingReadAndCacheFillAlwaysTerminate() {
        ClusterCache<String, Object> remote = mock(ClusterCache.class);
        Map<String, LocalCacheClusterConfigStorage.Cache> entries = new ConcurrentHashMap<>();
        LocalCacheClusterConfigStorage storage = new LocalCacheClusterConfigStorage(
            "test", mock(EventBusStorageManager.class), remote, -1, null, entries);
        AtomicReference<Sinks.One<Object>> response = new AtomicReference<>();
        when(remote.get("key")).thenAnswer(ignore -> response.get().asMono());
        for (int i = 0; i < 1000; i++) {
            LocalCacheClusterConfigStorage.Cache entry = storage.new Cache("key");
            entries.put("key", entry);
            response.set(Sinks.one());
            AtomicReference<CompletableFuture<Value>> read = new AtomicReference<>();
            RaceTestUtils.race(() -> read.set(storage.getConfig("key").toFuture()),
                               () -> entry.setValue(0, "updated"));
            // 写入和回源均已结束。被替换的加载即使收不到回源响应，也必须通知所有读者。
            response.get().tryEmitValue("updated");
            assertTrue("reader stranded in round " + i, read.get().isDone());
            assertEquals("updated", read.get().join().get());
            assertNull(entry.loading);
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void synchronousLoadFailureDoesNotStrandTheNextRead() {
        ClusterCache<String, Object> remote = mock(ClusterCache.class);
        LocalCacheClusterConfigStorage storage = createStorage(remote);
        IllegalStateException failure = new IllegalStateException("load failed");
        when(remote.get("key")).thenThrow(failure).thenReturn(Mono.just("retry"));

        StepVerifier.create(storage.getConfig("key"))
                    .expectErrorMatches(error -> error == failure)
                    .verify(Duration.ofSeconds(2));
        StepVerifier.create(storage.getConfig("key"))
                    .expectNextMatches(value -> "retry".equals(value.get()))
                    .expectComplete()
                    .verify(Duration.ofSeconds(2));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testAwaitLeakOnError() {
        ClusterCache<String, Object> clusterCache = mock(ClusterCache.class);
        EventBusStorageManager manager = mock(EventBusStorageManager.class);
        when(manager.doNotify(any())).thenReturn(Mono.empty());

        LocalCacheClusterConfigStorage storage = new LocalCacheClusterConfigStorage(
            "test",
            manager,
            clusterCache,
            -1,
            null,
            new ConcurrentHashMap<>()
        );

        // 模拟加载出错
        when(clusterCache.get(anyString())).thenReturn(Mono.error(new RuntimeException("test error")));

        Mono<Value> result = storage.getConfig("test_key");

        StepVerifier.create(result)
                    .expectError(RuntimeException.class)
                    .verify(Duration.ofMillis(500));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testConcurrentGetSameKey() {
        ClusterCache<String, Object> clusterCache = mock(ClusterCache.class);
        when(clusterCache.get(anyString())).thenReturn(Mono.empty());
        when(clusterCache.get(anyCollection())).thenAnswer(inv -> Flux.empty());
        EventBusStorageManager manager = mock(EventBusStorageManager.class);
        when(manager.doNotify(any())).thenReturn(Mono.empty());

        LocalCacheClusterConfigStorage storage = new LocalCacheClusterConfigStorage(
            "test", manager, clusterCache, -1, null
        );

        String key = "test_key";
        String value = "test_value";

        // 模拟慢加载
        when(clusterCache.get(key)).thenReturn((Mono) Mono.just(value).delayElement(Duration.ofMillis(200)));

        // 并发 100 个请求同一个 key
        Flux.range(0, 100)
            .flatMap(i -> storage.getConfig(key).subscribeOn(Schedulers.parallel()))
            .as(StepVerifier::create)
            .expectNextCount(100)
            .verifyComplete();

        // 验证 clusterCache.get 只被调用了一次
        verify(clusterCache, times(1)).get(key);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testConcurrentClearWhileLoading() {
        ClusterCache<String, Object> clusterCache = mock(ClusterCache.class);
        when(clusterCache.get(anyString())).thenReturn(Mono.empty());
        when(clusterCache.get(anyCollection())).thenAnswer(inv -> Flux.empty());
        when(clusterCache.clear()).thenReturn((Mono) Mono.just(true));
        EventBusStorageManager manager = mock(EventBusStorageManager.class);
        when(manager.doNotify(any())).thenReturn(Mono.empty());

        LocalCacheClusterConfigStorage storage = new LocalCacheClusterConfigStorage(
            "test", manager, clusterCache, -1, null
        );

        String key = "test_key";
        // 模拟一个永远不完成的加载，或者极慢的加载
        Sinks.One<Object> sink = Sinks.one();
        when(clusterCache.get(key)).thenReturn((Mono) sink.asMono());

        // 启动加载
        Mono<Value> result = storage.getConfig(key);
        result.subscribe();

        // 此时正在 loading
        storage.clear().block();

        // 即使 clear 了，之前的 await 应该也能通过某种方式结束，或者至少不导致内存泄漏
        // 在目前的实现中，clear 会清理 caches map。
        // 如果 clear 后加载完成了，会发生什么？
        sink.emitValue("value", Sinks.EmitFailureHandler.FAIL_FAST);

        // 验证再次获取能拿到新值（如果 clusterCache 有值的话）
        when(clusterCache.get(key)).thenReturn(Mono.just("new_value"));
        storage.getConfig(key)
               .map(Value::asString)
               .as(StepVerifier::create)
               .expectNext("new_value")
               .verifyComplete();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testExpirationStress() throws InterruptedException {
        ClusterCache<String, Object> clusterCache = mock(ClusterCache.class);
        when(clusterCache.get(anyString())).thenReturn(Mono.empty());
        when(clusterCache.get(anyCollection())).thenAnswer(inv -> Flux.empty());
        EventBusStorageManager manager = mock(EventBusStorageManager.class);
        when(manager.doNotify(any())).thenReturn(Mono.empty());

        // 设置极短的过期时间
        long expires = 10;
        LocalCacheClusterConfigStorage storage = new LocalCacheClusterConfigStorage(
            "test", manager, clusterCache, expires, null
        );

        when(clusterCache.get(anyString())).thenAnswer(inv -> Mono.just("value-" + inv.getArgument(0)));

        AtomicInteger errorCount = new AtomicInteger();
        // 压力测试：并发获取和过期清理
        Flux.range(0, 1000)
            .parallel()
            .runOn(Schedulers.parallel())
            .flatMap(i -> {
                String key = "key-" + (i % 10);
                return storage.getConfig(key)
                              .doOnNext(v -> {
                                  if (!v.asString().equals("value-" + key)) {
                                      errorCount.incrementAndGet();
                                  }
                              })
                              .then(Mono.fromRunnable(storage::cleanup));
            })
            .sequential()
            .collectList()
            .block();

        assertEquals(0, errorCount.get());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testMixedConcurrentOps() {
        ClusterCache<String, Object> clusterCache = mock(ClusterCache.class);
        when(clusterCache.get(anyString())).thenReturn(Mono.empty());
        // 使用 answer 确保返回类型一致
        when(clusterCache.get(anyCollection())).thenAnswer(inv -> Flux.empty());
        when(clusterCache.clear()).thenReturn((Mono) Mono.just(true));
        EventBusStorageManager manager = mock(EventBusStorageManager.class);
        when(manager.doNotify(any())).thenReturn(Mono.empty());
        when(clusterCache.put(anyString(), any())).thenReturn((Mono) Mono.just(true));
        when(clusterCache.putAll(anyMap())).thenReturn((Mono) Mono.just(true));
        when(clusterCache.remove(anyString())).thenReturn((Mono) Mono.just(true));
        when(clusterCache.remove(anyCollection())).thenReturn((Mono) Mono.just(true));

        LocalCacheClusterConfigStorage storage = new LocalCacheClusterConfigStorage(
            "test", manager, clusterCache, -1, null
        );

        AtomicInteger errorCount = new AtomicInteger();
        // 模拟各种混合并发操作
        IntStream.range(0, 5000)
                 .parallel()
                 .forEach(i -> {
                     String key = "key-" + (i % 50);
                     double rand = Math.random();
                     Mono<?> op;
                     if (rand < 0.4) {
                         // 这里不能用 when(clusterCache.get(key)).thenReturn(...) 因为并发下 Mockito 会乱
                         // 已经在上面通用设置了
                         op = storage.getConfig(key);
                     } else if (rand < 0.7) {
                         op = storage.setConfig(key, "v-" + i);
                     } else if (rand < 0.9) {
                         op = storage.remove(key);
                     } else {
                         op = storage.getConfigs(Arrays.asList("key-1", "key-2", "key-3"));
                     }
                     op.doOnError(err -> {
                         log.error("Error in concurrent op: {}", err.getMessage(), err);
                         errorCount.incrementAndGet();
                     }).subscribe();
                 });

        assertEquals(0, errorCount.get());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testLateResponseOverride() {
        ClusterCache<String, Object> clusterCache = mock(ClusterCache.class);
        EventBusStorageManager manager = mock(EventBusStorageManager.class);
        when(manager.doNotify(any())).thenReturn(Mono.empty());
        when(clusterCache.put(anyString(), any())).thenReturn(Mono.just(true));

        LocalCacheClusterConfigStorage storage = new LocalCacheClusterConfigStorage(
            "test", manager, clusterCache, -1, null
        );

        String key = "late-key";
        Sinks.One<Object> lateSink = Sinks.one();
        AtomicReference<Object> valueRef = new AtomicReference<>();

        // 模拟第一次读取，响应滞后
        when(clusterCache.get(key)).thenAnswer(inv -> {
            Object val = valueRef.get();
            return val == null ? lateSink.asMono() : Mono.just(val);
        });
        when(clusterCache.put(eq(key), any())).thenAnswer(inv -> {
            valueRef.set(inv.getArgument(1));
            return Mono.just(true);
        });

        // 触发读取
        storage.getConfig(key).subscribe();

        // 模拟第二次更新，直接写入新值 "new-value"
        storage.setConfig(key, "new-value").block();

        Schedulers
            .parallel()
            .schedule(() -> {

                // 模拟滞后的响应返回了 "old-value"
                lateSink.emitValue("old-value", Sinks.EmitFailureHandler.FAIL_FAST);

            }, 1, TimeUnit.SECONDS);
        // 验证当前本地缓存已经是 "new-value"
        assertEquals("new-value", storage.getConfig(key).block().asString());

        // 再次获取，看是否被覆盖成了 "old-value"
        Value finalValue = storage.getConfig(key).block();
        assertEquals("new-value", finalValue.asString());
    }

}
