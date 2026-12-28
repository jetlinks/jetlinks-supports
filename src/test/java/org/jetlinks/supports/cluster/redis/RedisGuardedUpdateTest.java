package org.jetlinks.supports.cluster.redis;

import org.junit.Test;
import org.springframework.data.redis.connection.RedisClusterConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.data.redis.serializer.RedisSerializationContext;
import org.springframework.data.redis.serializer.RedisSerializer;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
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

    @Test
    public void revisionFollowsOnlySuccessfulWritesAndStaysOutsideUserData() {
        assumeTrue(Boolean.getBoolean("guarded.redis.integration"));
        var factory = connection();
        try {
            var json = RedisSerializationContext.<Object, Object>newSerializationContext(RedisSerializer.string())
                .value(RedisSerializer.json()).hashValue(RedisSerializer.json()).build();
            for (var codec : List.of(RedisSerializationContext.java(), json)) {
                String key = "guarded-revision:{" + UUID.randomUUID() + "}:温度";
                var first = new RedisClusterCache<String, Object>(key, new ReactiveRedisTemplate<>(factory, codec));
                var second = new RedisClusterCache<String, Object>(key, new ReactiveRedisTemplate<>(factory, codec));
                try {
                    first.putAll(Map.of("@revisions", "legacy", "@revisions/0", "legacy-part")).block(TIMEOUT);
                    var fields = List.of("epoch", "0", "0/1", "0/0");
                    String epoch = first.readRevisions(fields).block(TIMEOUT).get("epoch");
                    assertNotNull(epoch);
                    assertEquals(Map.of("epoch", epoch), second.readRevisions(fields).block(TIMEOUT));

                    var writes = Flux.merge(first.compareAndSetWithRevision("甲", null, "一", 0, 2),
                                            second.compareAndSetWithRevision("乙", null, "二", 0, 2));
                    assertEquals(List.of(true, true), writes.collectList().block(TIMEOUT));
                    var changes = second.readRevisions(fields).block(TIMEOUT);
                    assertEquals("2", changes.get("0"));
                    assertEquals(Set.of("甲", "乙"), Set.of(changes.get("0/1"), changes.get("0/0")));

                    var race = Flux.merge(first.compareAndSetWithRevision("丙", null, "A", 0, 2),
                                          second.compareAndSetWithRevision("丙", null, "B", 0, 2));
                    assertEquals(List.of(false, true), race.sort().collectList().block(TIMEOUT));
                    assertEquals(Map.of("epoch", epoch, "0", "3", "0/1", "丙", "0/0", changes.get("0/0")),
                                 first.readRevisions(fields).block(TIMEOUT));
                    Object winner = second.get("丙").block(TIMEOUT);
                    assertTrue(Set.of("A", "B").contains(winner));
                    assertTrue(first.compareAndSetWithRevision("甲", "一", "更新", 0, 2).block(TIMEOUT));
                    assertEquals(Map.of("epoch", epoch, "0", "4", "0/1", "丙", "0/0", "甲"),
                                 second.readRevisions(fields).block(TIMEOUT));

                    var expected = Map.of("@revisions", "legacy", "@revisions/0", "legacy-part",
                                          "甲", "更新", "乙", "二", "丙", winner);
                    assertEquals(expected.keySet(), Set.copyOf(second.keys().collectList().block(TIMEOUT)));
                    assertEquals(Set.copyOf(expected.values()), Set.copyOf(second.values().collectList().block(TIMEOUT)));
                    assertEquals(expected, second.entries().collectMap(Map.Entry::getKey, Map.Entry::getValue).block(TIMEOUT));
                    // size 沿用 HLEN 统计实际字段，额外包含代次、分区序号和两个变化槽。
                    assertEquals(expected.size() + fields.size(), second.size().block(TIMEOUT).intValue());

                    var pair = Map.<String, Object>of("甲", "关闭", "时间", 12);
                    var pairFields = List.of("0", "0/1", "1", "1/1");
                    assertFalse(first.compareAndSetWithRevision("甲", "过期", pair,
                        id -> id.equals("甲") ? 0 : 1, 2).block(TIMEOUT));
                    assertEquals(Map.of("0", "4", "0/1", "丙"), second.readRevisions(pairFields).block(TIMEOUT));
                    assertEquals("更新", second.get("甲").block(TIMEOUT));
                    assertNull(second.get("时间").block(TIMEOUT));
                    assertTrue(first.compareAndSetWithRevision("甲", "更新", pair,
                        id -> id.equals("甲") ? 0 : 1, 2).block(TIMEOUT));
                    assertEquals(Map.of("0", "5", "0/1", "甲", "1", "1", "1/1", "时间"),
                                 second.readRevisions(pairFields).block(TIMEOUT));
                    assertEquals("关闭", second.get("甲").block(TIMEOUT));
                    assertEquals(12, second.get("时间").block(TIMEOUT));

                    first.clear().block(TIMEOUT);
                    var reset = second.readRevisions(fields).block(TIMEOUT);
                    assertEquals(Set.of("epoch"), reset.keySet());
                    assertNotEquals(epoch, reset.get("epoch"));
                } finally { first.clear().block(TIMEOUT); }
            }
        } finally { factory.destroy(); }
    }

    private RedisClusterCache<String, Object> cache(String key, LettuceConnectionFactory factory) {
        return new RedisClusterCache<>(key, new ReactiveRedisTemplate<>(factory, RedisSerializationContext.java()));
    }
}
