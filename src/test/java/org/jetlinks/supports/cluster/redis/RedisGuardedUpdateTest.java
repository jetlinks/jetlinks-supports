package org.jetlinks.supports.cluster.redis;

import org.junit.Test;
import org.springframework.data.redis.connection.RedisClusterConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.data.redis.serializer.RedisSerializationContext;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.Assert.*;
import static org.junit.Assume.assumeTrue;

/** Run explicitly against each supported Redis topology; no production keys are touched. */
public class RedisGuardedUpdateTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(15);

    private LettuceConnectionFactory connection() {
        String host = System.getProperty("guarded.redis.host", "127.0.0.1");
        int port = Integer.getInteger("guarded.redis.port", 6379);
        LettuceConnectionFactory factory = Boolean.getBoolean("guarded.redis.cluster")
            ? new LettuceConnectionFactory(new RedisClusterConfiguration(List.of(host + ":" + port)))
            : new LettuceConnectionFactory(host, port);
        factory.afterPropertiesSet();
        factory.start();
        return factory;
    }

    @Test
    public void atomicallyChecksAllFieldsAndNeverPartiallyWritesOnConflictOrDeadline() {
        assumeTrue(Boolean.getBoolean("guarded.redis.integration"));
        LettuceConnectionFactory factory = connection();
        String key = "guarded-test:{" + UUID.randomUUID() + "}";
        RedisClusterCache<String, Object> cache = cache(key, factory);
        try {
            Map<String, Object> absent = new HashMap<>();
            absent.put("owner", null); absent.put("session", null);
            long now = System.currentTimeMillis();
            assertTrue(cache.compareAndSet(absent, Map.of("owner", "a", "session", "one"),
                0, now + 60_000).block(TIMEOUT));
            assertFalse(cache.compareAndSet(Map.of("owner", "a", "session", "wrong"),
                Map.of("owner", "b", "session", "two"), 0, 0).block(TIMEOUT));
            assertFalse(cache.compareAndSet(Map.of("owner", "a", "session", "one"),
                Map.of("owner", "late"), 0, now - 60_000).block(TIMEOUT));
            assertFalse(cache.compareAndSet(Map.of("owner", "a", "session", "one"),
                Map.of("owner", "early"), now + 60_000, 0).block(TIMEOUT));
            assertEquals("a", cache.get("owner").block(TIMEOUT));
            assertEquals("one", cache.get("session").block(TIMEOUT));
            Map<String, Object> remove = new HashMap<>(); remove.put("owner", null); remove.put("session", null);
            assertTrue(cache.compareAndSet(Map.of("owner", "a", "session", "one"), remove, 0, 0).block(TIMEOUT));
            assertNull(cache.get("owner").block(TIMEOUT));
            assertNull(cache.get("session").block(TIMEOUT));
        } finally { cache.clear().block(TIMEOUT); factory.destroy(); }
    }

    @Test
    public void concurrentWritersHaveOneWinnerPerObservedGenerationAcrossSlots() {
        assumeTrue(Boolean.getBoolean("guarded.redis.integration"));
        LettuceConnectionFactory factory = connection();
        try {
            for (int slot = 0; slot < 6; slot++) {
                // {a}, {b}, {c} hash into the three ranges in a standard three-primary cluster.
                String key = "guarded-race:" + UUID.randomUUID() + ":{" + "abc".charAt(slot % 3) + "}";
                RedisClusterCache<String, Object> first = cache(key, factory), second = cache(key, factory);
                try {
                    assertTrue(first.compareAndSet(java.util.Collections.singletonMap("generation", null),
                        Map.of("generation", "old"), 0, 0).block(TIMEOUT));
                    List<Boolean> results = Flux.merge(
                        Mono.defer(() -> first.compareAndSet(Map.of("generation", "old"), Map.of("generation", "a"), 0, System.currentTimeMillis() + 60_000)),
                        Mono.defer(() -> second.compareAndSet(Map.of("generation", "old"), Map.of("generation", "b"), 0, System.currentTimeMillis() + 60_000)))
                        .collectList().block(TIMEOUT);
                    assertEquals(1, results.stream().filter(Boolean::booleanValue).count());
                    Object winner = first.get("generation").block(TIMEOUT);
                    assertTrue("a".equals(winner) || "b".equals(winner));
                    assertFalse(second.compareAndSet(Map.of("generation", "old"), Map.of("generation", "stale"), 0, 0).block(TIMEOUT));
                    assertEquals(winner, first.get("generation").block(TIMEOUT));
                } finally { first.clear().block(TIMEOUT); }
            }
        } finally { factory.destroy(); }
    }

    private RedisClusterCache<String, Object> cache(String key, LettuceConnectionFactory factory) {
        return new RedisClusterCache<>(key, new ReactiveRedisTemplate<>(factory, RedisSerializationContext.java()));
    }
}
