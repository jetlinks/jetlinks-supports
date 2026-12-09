package org.jetlinks.supports.cluster.redis;

import org.jetlinks.core.cluster.ClusterCache;
import org.jetlinks.core.utils.Reactors;
import org.springframework.data.redis.core.ReactiveHashOperations;
import org.springframework.data.redis.core.ReactiveRedisOperations;
import org.springframework.util.CollectionUtils;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.*;
import java.util.stream.Collectors;

public class RedisClusterCache<K, V> implements ClusterCache<K, V> {

    private static final java.nio.ByteBuffer COMPARE_AND_SET = java.nio.ByteBuffer.wrap((
        "local old=redis.call('HGET',KEYS[1],ARGV[1]); "
            + "if (ARGV[2]=='0' and old) or (ARGV[2]=='1' and old~=ARGV[3]) then return 0 end; "
            + "for i=4,#ARGV,2 do redis.call('HSET',KEYS[1],ARGV[i],ARGV[i+1]) end; return 1"
    ).getBytes(java.nio.charset.StandardCharsets.UTF_8)).asReadOnlyBuffer();
    private static final java.nio.ByteBuffer CLEAR_EXCEPT = java.nio.ByteBuffer.wrap((
        "local keep={}; for i=1,#ARGV do keep[ARGV[i]]=true end; "
            + "for _,field in ipairs(redis.call('HKEYS',KEYS[1])) do "
            + "if not keep[field] then redis.call('HDEL',KEYS[1],field) end end; return 1"
    ).getBytes(java.nio.charset.StandardCharsets.UTF_8)).asReadOnlyBuffer();
    private static final java.nio.ByteBuffer CONDITIONAL_CLEAR_EXCEPT = java.nio.ByteBuffer.wrap((
        "local old=redis.call('HGET',KEYS[1],ARGV[1]); "
            + "if (ARGV[2]=='0' and old) or (ARGV[2]=='1' and old~=ARGV[3]) then return 0 end; "
            + "local keep={}; for i=4,#ARGV do keep[ARGV[i]]=true end; "
            + "for _,field in ipairs(redis.call('HKEYS',KEYS[1])) do "
            + "if not keep[field] then redis.call('HDEL',KEYS[1],field) end end; return 1"
    ).getBytes(java.nio.charset.StandardCharsets.UTF_8)).asReadOnlyBuffer();

    private final ReactiveHashOperations<Object, K, V> hash;

    private ReactiveRedisOperations<Object, Object> redis;

    private final String redisKey;

    public RedisClusterCache(String redisKey, ReactiveRedisOperations<Object, Object> redis) {
        this(redisKey, redis.opsForHash());
        this.redis = redis;
    }

    private RedisClusterCache(String redisKey, ReactiveHashOperations<Object, K, V> hash) {
        this.hash = hash;
        this.redisKey = redisKey;
    }

    @Override
    public Mono<V> get(K key) {
        return hash.get(redisKey, key);
    }

    @Override
    public Flux<Map.Entry<K, V>> get(Collection<K> key) {
        return hash
            .multiGet(redisKey, key)
            .flatMapIterable(list -> {
                Object[] keyArr = key.toArray();
                List<Map.Entry<K, V>> entries = new ArrayList<>(keyArr.length);
                for (int i = 0; i < list.size(); i++) {
                    entries.add(new RedisSimpleEntry((K) keyArr[i], list.get(i)));
                }
                return entries;
            });
    }

    @Override
    public Mono<Boolean> put(K key, V value) {
        return hash.put(redisKey, key, value);
    }

    @Override
    public Mono<Boolean> putIfAbsent(K key, V value) {
        return hash.putIfAbsent(redisKey, key, value);
    }

    @Override
    public boolean supportsAtomicStateLifecycle() {
        return redis != null;
    }

    @Override
    @SuppressWarnings("unchecked")
    public Mono<Void> clearExcept(Collection<K> retainedKeys) {
        return Mono.defer(() -> {
            if (redis == null) return ClusterCache.super.clearExcept(retainedKeys);
            var context = redis.getSerializationContext();
            var field = (org.springframework.data.redis.serializer.RedisSerializationContext.SerializationPair<Object>) context.getHashKeySerializationPair();
            List<java.nio.ByteBuffer> args = new ArrayList<>();
            args.add(context.getKeySerializationPair().write(redisKey));
            retainedKeys.forEach(key -> args.add(field.write(key)));
            return redis.execute(connection -> connection.scriptingCommands().<Long>eval(
                CLEAR_EXCEPT.duplicate(), org.springframework.data.redis.connection.ReturnType.INTEGER,
                1, args.toArray(new java.nio.ByteBuffer[0]))).then();
        });
    }

    @Override
    @SuppressWarnings("unchecked")
    public Mono<Boolean> clearExcept(K key, V expected, Collection<K> retainedKeys) {
        return Mono.defer(() -> {
            if (redis == null) return ClusterCache.super.clearExcept(key, expected, retainedKeys);
            var context = redis.getSerializationContext();
            var field = (org.springframework.data.redis.serializer.RedisSerializationContext.SerializationPair<Object>) context.getHashKeySerializationPair();
            var value = (org.springframework.data.redis.serializer.RedisSerializationContext.SerializationPair<Object>) context.getHashValueSerializationPair();
            List<java.nio.ByteBuffer> args = new ArrayList<>();
            args.add(context.getKeySerializationPair().write(redisKey));
            args.add(field.write(key));
            args.add(java.nio.ByteBuffer.wrap(new byte[]{expected == null ? (byte) '0' : (byte) '1'}));
            args.add(expected == null ? java.nio.ByteBuffer.allocate(0) : value.write(expected));
            retainedKeys.forEach(retained -> args.add(field.write(retained)));
            return redis.execute(connection -> connection.scriptingCommands().<Long>eval(
                CONDITIONAL_CLEAR_EXCEPT.duplicate(), org.springframework.data.redis.connection.ReturnType.INTEGER,
                1, args.toArray(new java.nio.ByteBuffer[0]))).next().map(result -> result == 1L);
        });
    }

    @Override
    @SuppressWarnings("unchecked")
    public Mono<Boolean> compareAndSet(K key, V expected, Map<? extends K, ? extends V> updates) {
        return Mono.defer(() -> {
            if (redis == null) return ClusterCache.super.compareAndSet(key, expected, updates);
            if (!updates.containsKey(key)) throw new IllegalArgumentException("comparison key missing from update");
            var context = redis.getSerializationContext();
            var field = (org.springframework.data.redis.serializer.RedisSerializationContext.SerializationPair<Object>) context.getHashKeySerializationPair();
            var value = (org.springframework.data.redis.serializer.RedisSerializationContext.SerializationPair<Object>) context.getHashValueSerializationPair();
            List<java.nio.ByteBuffer> args = new ArrayList<>();
            args.add(context.getKeySerializationPair().write(redisKey));
            args.add(field.write(key));
            args.add(java.nio.ByteBuffer.wrap(new byte[]{expected == null ? (byte) '0' : (byte) '1'}));
            args.add(expected == null ? java.nio.ByteBuffer.allocate(0) : value.write(expected));
            updates.forEach((k, v) -> {
                args.add(field.write(k));
                args.add(value.write(Objects.requireNonNull(v, "atomic update value")));
            });
            return redis.execute(connection -> connection.scriptingCommands().<Long>eval(
                COMPARE_AND_SET.duplicate(), org.springframework.data.redis.connection.ReturnType.INTEGER,
                1, args.toArray(new java.nio.ByteBuffer[0])))
                .next().map(result -> result == 1L);
        });
    }

    @Override
    public Mono<V> getAndRemove(K key) {
        // TODO: 2020/8/24 使用script实现?
        return hash.get(redisKey, key)
                   .flatMap(v -> remove(key).thenReturn(v));
    }

    @Override
    public Mono<Boolean> remove(K key) {
        return hash.remove(redisKey, key)
                   .thenReturn(true);
    }

    @Override
    public Mono<Boolean> remove(Collection<K> key) {
        return hash.remove(redisKey, key.toArray())
                   .thenReturn(true);
    }

    @Override
    public Mono<Boolean> containsKey(K key) {
        return hash.hasKey(redisKey, key);
    }


    @Override
    public Flux<K> keys() {

        return hash.keys(redisKey);
    }

    @Override
    public Flux<V> values() {

        return hash.values(redisKey);
    }

    @Override
    public Mono<Boolean> putAll(Map<? extends K, ? extends V> multi) {
        if (CollectionUtils.isEmpty(multi)) {
            return Reactors.ALWAYS_TRUE;
        }
        List<K> remove = multi.entrySet()
                              .stream()
                              .filter(e -> e.getValue() == null)
                              .map(Map.Entry::getKey)
                              .collect(Collectors.toList());
        if (remove.size() > 0) {
            Map<K, V> newTarget = new HashMap<>(multi);
            remove.forEach(newTarget::remove);
            return hash
                .remove(redisKey, remove.toArray())
                .then(newTarget.isEmpty() ?
                          Reactors.ALWAYS_TRUE :
                          hash.putAll(redisKey, newTarget));
        }
        return hash.putAll(redisKey, multi);
    }

    @Override
    public Mono<Integer> size() {
        return hash.size(redisKey)
                   .map(Number::intValue);
    }

    @Override
    public Flux<Map.Entry<K, V>> entries() {
        return hash.scan(redisKey)
                   .map(RedisHashEntry::new);
    }

    @Override
    public Mono<Void> clear() {
        return hash
            .delete(redisKey)
            .then();
    }

    class RedisSimpleEntry implements Map.Entry<K, V> {
        K key;
        V value;

        RedisSimpleEntry(K key, V value) {
            this.key = key;
            this.value = value;
        }

        @Override
        public K getKey() {
            return key;
        }

        @Override
        public V getValue() {
            return value;
        }

        @Override
        public V setValue(V value) {
            V old = getValue();
            if (value == null) {
                remove(getKey()).subscribe();
            } else {
                put(getKey(), this.value = value).subscribe();
            }
            return old;
        }
    }

    class RedisHashEntry implements Map.Entry<K, V> {
        Map.Entry<K, V> entry;
        V value;

        RedisHashEntry(Map.Entry<K, V> entry) {
            this.entry = entry;
            this.value = entry.getValue();
        }

        @Override
        public K getKey() {
            return entry.getKey();
        }

        @Override
        public V getValue() {
            return value;
        }

        @Override
        public V setValue(V value) {
            V old = getValue();
            put(getKey(), this.value = value).subscribe();
            return old;
        }
    }
}
