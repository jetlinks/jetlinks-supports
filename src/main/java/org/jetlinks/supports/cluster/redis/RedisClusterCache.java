package org.jetlinks.supports.cluster.redis;

import org.jetlinks.core.utils.Reactors;
import org.jetlinks.supports.cluster.SnapshotClusterCache;
import org.springframework.data.redis.core.ReactiveHashOperations;
import org.springframework.data.redis.core.ReactiveRedisOperations;
import org.springframework.util.CollectionUtils;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.*;
import java.util.stream.Collectors;

public class RedisClusterCache<K, V> implements SnapshotClusterCache<K, V> {

    private static final java.nio.ByteBuffer COMPARE_AND_SET = java.nio.ByteBuffer.wrap((
        "local old=redis.call('HGET',KEYS[1],ARGV[1]); "
            + "if (ARGV[2]=='0' and old) or (ARGV[2]=='1' and old~=ARGV[3]) then return 0 end; "
            + "for i=4,#ARGV,3 do if ARGV[i+1]=='0' then redis.call('HDEL',KEYS[1],ARGV[i]) else redis.call('HSET',KEYS[1],ARGV[i],ARGV[i+2]) end end; return 1"
    ).getBytes(java.nio.charset.StandardCharsets.UTF_8)).asReadOnlyBuffer();
    private static final java.nio.ByteBuffer CONDITIONAL_CLEAR_EXCEPT = java.nio.ByteBuffer.wrap((
        "local old=redis.call('HGET',KEYS[1],ARGV[1]); "
            + "if (ARGV[2]=='0' and old) or (ARGV[2]=='1' and old~=ARGV[3]) then return 0 end; "
            + "local keep={}; for i=4,#ARGV do keep[ARGV[i]]=true end; "
            + "for _,field in ipairs(redis.call('HKEYS',KEYS[1])) do "
            + "if not keep[field] then redis.call('HDEL',KEYS[1],field) end end; return 1"
    ).getBytes(java.nio.charset.StandardCharsets.UTF_8)).asReadOnlyBuffer();

    private static final java.nio.ByteBuffer GUARDED_UPDATE = java.nio.ByteBuffer.wrap((
        // Redis 3.2-6.x must replicate write effects instead of replaying TIME on replicas.
        "redis.replicate_commands(); local deadline=tonumber(ARGV[1]); local earliest=tonumber(ARGV[2]); "
        + "if deadline>0 or earliest>0 then local t=redis.call('TIME'); local now=tonumber(t[1])*1000+math.floor(tonumber(t[2])/1000); if now<earliest or (deadline>0 and now>=deadline) then return 0 end end; "
        + "local n=tonumber(ARGV[3]); local i=4; for c=1,n do local old=redis.call('HGET',KEYS[1],ARGV[i]); "
        + "if (ARGV[i+1]=='0' and old) or (ARGV[i+1]=='1' and old~=ARGV[i+2]) then return 0 end; i=i+3 end; "
        + "for j=i,#ARGV,3 do if ARGV[j+1]=='0' then redis.call('HDEL',KEYS[1],ARGV[j]) else redis.call('HSET',KEYS[1],ARGV[j],ARGV[j+2]) end end; return 1"
    ).getBytes(java.nio.charset.StandardCharsets.UTF_8)).asReadOnlyBuffer();

    @Override
    @SuppressWarnings("unchecked")
    public Mono<Boolean> compareAndSet(Map<? extends K, ? extends V> expected, Map<? extends K, ? extends V> updates, long notBefore, long deadline) {
        return Mono.defer(() -> {
            if (expected.isEmpty()) throw new IllegalArgumentException("guard conditions are missing");
            var context = redis.getSerializationContext();
            var field = (org.springframework.data.redis.serializer.RedisSerializationContext.SerializationPair<Object>) context.getHashKeySerializationPair();
            var value = context.<V>getHashValueSerializationPair();
            List<java.nio.ByteBuffer> args = new ArrayList<>();
            args.add(context.getKeySerializationPair().write(redisKey));
            args.add(java.nio.ByteBuffer.wrap(Long.toString(deadline).getBytes(java.nio.charset.StandardCharsets.US_ASCII)));
            args.add(java.nio.ByteBuffer.wrap(Long.toString(notBefore).getBytes(java.nio.charset.StandardCharsets.US_ASCII)));
            args.add(java.nio.ByteBuffer.wrap(Integer.toString(expected.size()).getBytes(java.nio.charset.StandardCharsets.US_ASCII)));
            java.util.function.BiConsumer<K,V> add = (key, val) -> {
                args.add(field.write(key));
                args.add(java.nio.ByteBuffer.wrap(new byte[]{val == null ? (byte)'0' : (byte)'1'}));
                args.add(val == null ? java.nio.ByteBuffer.allocate(0) : value.write(val));
            };
            expected.forEach(add); updates.forEach(add);
            return redis.execute(connection -> connection.scriptingCommands().<Long>eval(
                GUARDED_UPDATE.duplicate(), org.springframework.data.redis.connection.ReturnType.INTEGER,
                1, args.toArray(new java.nio.ByteBuffer[0]))).next().map(result -> result == 1L);
        });
    }

    private final ReactiveHashOperations<Object, K, V> hash;

    private final ReactiveRedisOperations<Object, Object> redis;

    private final String redisKey;

    public RedisClusterCache(String redisKey, ReactiveRedisOperations<Object, Object> redis) {
        this.redisKey = redisKey;
        this.redis = redis;
        this.hash = redis.opsForHash();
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
    public Mono<V> putAndGetSnapshot(K key, V value) {
        return Mono.defer(() -> {
            var context = redis.getSerializationContext();
            var codec = context.<V>getHashValueSerializationPair();
            var bytes = codec.write(value);
            // 使用实际写入的字节，避免确认期间调用方修改原对象。覆盖已有字段返回 false 也算成功。
            return redis.execute(connection -> connection.hashCommands().hSet(
                    context.getKeySerializationPair().write(redisKey),
                    context.getHashKeySerializationPair().write(key), bytes.duplicate()))
                .next()
                .flatMap(ignored -> Mono.fromCallable(() -> codec.read(bytes))
                    // 写入已完成，解码失败只放弃本机复用，仍需发送失效通知。
                    .onErrorComplete());
        });
    }

    @Override
    public Mono<Boolean> putIfAbsent(K key, V value) {
        return hash.putIfAbsent(redisKey, key, value);
    }

    @Override
    public boolean supportsAtomicUpdates() {
        return redis != null;
    }

    @Override
    @SuppressWarnings("unchecked")
    public Mono<Boolean> clearExcept(K key, V expected, Collection<K> retainedKeys) {
        return Mono.defer(() -> {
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
    public Mono<Boolean> compareAndSet(K key, V expected, Map<? extends K, ? extends V> updates) {
        return compareAndSet(key, expected, updates, false).hasElement();
    }

    @Override
    public Mono<Optional<V>> compareAndSetAndGetSnapshot(K key, V expected, V value) {
        return compareAndSet(key, expected, Collections.singletonMap(key, value), true);
    }

    @SuppressWarnings("unchecked")
    private Mono<Optional<V>> compareAndSet(K key, V expected, Map<? extends K, ? extends V> updates,
                                             boolean snapshot) {
        return Mono.defer(() -> {
            if (!updates.containsKey(key)) throw new IllegalArgumentException("comparison key missing from update");
            var context = redis.getSerializationContext();
            var field = (org.springframework.data.redis.serializer.RedisSerializationContext.SerializationPair<Object>) context.getHashKeySerializationPair();
            var value = context.<V>getHashValueSerializationPair();
            List<java.nio.ByteBuffer> args = new ArrayList<>();
            args.add(context.getKeySerializationPair().write(redisKey));
            args.add(field.write(key));
            args.add(java.nio.ByteBuffer.wrap(new byte[]{expected == null ? (byte) '0' : (byte) '1'}));
            args.add(expected == null ? java.nio.ByteBuffer.allocate(0) : value.write(expected));
            updates.forEach((k, v) -> {
                args.add(field.write(k));
                args.add(java.nio.ByteBuffer.wrap(new byte[]{v == null ? (byte) '0' : (byte) '1'}));
                args.add(v == null ? java.nio.ByteBuffer.allocate(0) : value.write(v));
            });
            // 单字段快照取自传给脚本的同一份字节，不能在确认后重新序列化调用方对象。
            var written = snapshot ? args.get(args.size() - 1).duplicate() : null;
            return redis.execute(connection -> connection.scriptingCommands().<Long>eval(
                COMPARE_AND_SET.duplicate(), org.springframework.data.redis.connection.ReturnType.INTEGER,
                1, args.toArray(new java.nio.ByteBuffer[0])))
                .next()
                .filter(result -> result == 1L)
                .flatMap(ignored -> written == null
                    ? Mono.just(Optional.<V>empty())
                    : Mono.fromCallable(() -> Optional.ofNullable(value.read(written)))
                          .onErrorReturn(Optional.empty()));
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
