package org.jetlinks.supports.cluster.redis;

import org.jetlinks.core.utils.Reactors;
import org.jetlinks.supports.cluster.SnapshotClusterCache;
import org.jetlinks.supports.cluster.RevisionedClusterCache;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.data.redis.serializer.RedisElementReader;
import org.springframework.data.redis.serializer.RedisElementWriter;
import org.springframework.data.redis.core.ReactiveHashOperations;
import org.springframework.data.redis.core.ReactiveRedisOperations;
import org.springframework.util.CollectionUtils;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.function.ToIntFunction;
import java.util.stream.Collectors;

public class RedisClusterCache<K, V> implements SnapshotClusterCache<K, V>, RevisionedClusterCache<K, V> {

    private static final String CHECK_VALUE =
        "local old=redis.call('HGET',KEYS[1],ARGV[1]); "
            + "if (ARGV[2]=='0' and old) or (ARGV[2]=='1' and old~=ARGV[3]) then return 0 end; ";

    private static final RedisScript<Long> COMPARE_AND_SET = RedisScript.of(
        CHECK_VALUE + "for i=4,#ARGV,3 do if ARGV[i+1]=='0' then redis.call('HDEL',KEYS[1],ARGV[i]) else redis.call('HSET',KEYS[1],ARGV[i],ARGV[i+2]) end end; return 1", Long.class);
    private static final RedisScript<Long> CONDITIONAL_CLEAR_EXCEPT = RedisScript.of(
        CHECK_VALUE
            + "local keep={}; for i=4,#ARGV do keep[ARGV[i]]=true end; "
            + "for _,field in ipairs(redis.call('HKEYS',KEYS[1])) do "
            + "if not keep[field] then redis.call('HDEL',KEYS[1],field) end end; return 1", Long.class);

    private static final RedisScript<Long> GUARDED_UPDATE = RedisScript.of(
        // Redis 3.2-6.x must replicate write effects instead of replaying TIME on replicas.
        "redis.replicate_commands(); local deadline=tonumber(ARGV[1]); local earliest=tonumber(ARGV[2]); "
        + "if deadline>0 or earliest>0 then local t=redis.call('TIME'); local now=tonumber(t[1])*1000+math.floor(tonumber(t[2])/1000); if now<earliest or (deadline>0 and now>=deadline) then return 0 end end; "
        + "local n=tonumber(ARGV[3]); local i=4; for c=1,n do local old=redis.call('HGET',KEYS[1],ARGV[i]); "
        + "if (ARGV[i+1]=='0' and old) or (ARGV[i+1]=='1' and old~=ARGV[i+2]) then return 0 end; i=i+3 end; "
        + "for j=i,#ARGV,3 do if ARGV[j+1]=='0' then redis.call('HDEL',KEYS[1],ARGV[j]) else redis.call('HSET',KEYS[1],ARGV[j],ARGV[j+2]) end end; return 1", Long.class);

    // 只操作 KEYS[1]，在集群中也与业务键同槽。HMSET 兼容不支持多字段 HSET 的 Redis。
    private static final RedisScript<Long> RECORD_CHANGE = RedisScript.of(
        CHECK_VALUE
            + "local capacity=tonumber(ARGV[4]); for i=5,#ARGV,3 do "
            + "local part=ARGV[i+2]; local seq=redis.call('HINCRBY',KEYS[1],part,1); "
            + "local slot=part..'/'..(seq%capacity); "
            + "redis.call('HMSET',KEYS[1],ARGV[i],ARGV[i+1],slot,ARGV[i]); end; return 1", Long.class);

    // 独立二进制前缀。普通配置沿用原编解码器，槽值直接复用已序列化的业务字段。
    private static final String REVISION_PREFIX = "\000jl:rev:";
    private static final ByteBuffer PREFIX = utf8(REVISION_PREFIX).asReadOnlyBuffer();

    private static ByteBuffer utf8(String value) {
        return ByteBuffer.wrap(value.getBytes(StandardCharsets.UTF_8));
    }

    private static boolean businessField(ByteBuffer field) {
        return field.remaining() < PREFIX.remaining() || !field.slice(field.position(), PREFIX.remaining()).equals(PREFIX);
    }

    private Flux<Long> execute(RedisScript<Long> script, List<ByteBuffer> args) {
        // 参数已经用 hashKey/hashValue 编码。只让 Spring 序列化 Redis 主键并处理 NOSCRIPT。
        return redis.execute(script, List.of(redisKey), args,
                             (RedisElementWriter<ByteBuffer>) ByteBuffer::duplicate,
                             (RedisElementReader<Long>) ByteBuffer::getLong);
    }

    private ByteBuffer rawKey() {
        return redis.getSerializationContext().getKeySerializationPair().write(redisKey);
    }

    @Override
    public Mono<Boolean> compareAndSetWithRevision(K key, V expected, Map<K, V> updates,
                                                   ToIntFunction<K> partition, int capacity) {
        return Mono.defer(() -> {
            if (capacity <= 0 || !updates.containsKey(key)) {
                return Mono.error(new IllegalArgumentException("Invalid revision update"));
            }
            var ctx = redis.getSerializationContext();
            var codec = ctx.<V>getHashValueSerializationPair();
            var fields = ctx.<K>getHashKeySerializationPair();
            List<ByteBuffer> args = new ArrayList<>(4 + 3 * updates.size());
            args.add(fields.write(key));
            args.add(utf8(expected == null ? "0" : "1"));
            args.add(expected == null ? ByteBuffer.allocate(0) : codec.write(expected));
            args.add(utf8(Integer.toString(capacity)));
            updates.forEach((id, value) -> {
                int part = partition.applyAsInt(id);
                if (!(id instanceof String) || value == null || part < 0) {
                    throw new IllegalArgumentException("Invalid revision update");
                }
                ByteBuffer field = fields.write(id);
                if (!businessField(field)) throw new IllegalArgumentException("Reserved field");
                args.add(field);
                args.add(codec.write(value));
                args.add(utf8(REVISION_PREFIX + part));
            });
            return execute(RECORD_CHANGE, args).single().map(result -> result == 1L);
        });
    }

    @Override
    public Mono<Map<String, String>> readRevisions(Collection<String> fields) {
        if (fields.isEmpty()) return Mono.just(Map.of());
        var names = List.copyOf(fields);
        return readFields(names).flatMap(result -> {
            if (!names.contains(EPOCH) || result.containsKey(EPOCH)) return Mono.just(result);
            // 存储重建或旧格式首次升级，竞争者必须重新读取胜出的代次及其对应的游标。
            return redis.execute(c -> c.hashCommands().hSetNX(rawKey(), utf8(REVISION_PREFIX + EPOCH),
                                                             utf8(UUID.randomUUID().toString())))
                        .then(readFields(names));
        });
    }

    private Mono<Map<String, String>> readFields(List<String> names) {
        return redis.execute(c -> c.hashCommands().hMGet(rawKey(), names.stream()
            .map(name -> utf8(REVISION_PREFIX + name)).collect(Collectors.toList())))
            .single().map(values -> {
                Map<String, String> result = new HashMap<>();
                var keys = redis.getSerializationContext().getHashKeySerializationPair();
                for (int i = 0; i < names.size(); i++) {
                    ByteBuffer bytes = values.get(i);
                    if (bytes == null) continue;
                    String field = names.get(i);
                    result.put(field, field.contains("/") ? (String) keys.read(bytes)
                        : StandardCharsets.UTF_8.decode(bytes).toString());
                }
                return result;
            });
    }

    @Override
    @SuppressWarnings("unchecked")
    public Mono<Boolean> compareAndSet(Map<? extends K, ? extends V> expected, Map<? extends K, ? extends V> updates, long notBefore, long deadline) {
        return Mono.defer(() -> {
            if (expected.isEmpty()) throw new IllegalArgumentException("guard conditions are missing");
            var context = redis.getSerializationContext();
            var field = (org.springframework.data.redis.serializer.RedisSerializationContext.SerializationPair<Object>) context.getHashKeySerializationPair();
            var value = context.<V>getHashValueSerializationPair();
            List<ByteBuffer> args = new ArrayList<>();
            args.add(ByteBuffer.wrap(Long.toString(deadline).getBytes(StandardCharsets.US_ASCII)));
            args.add(ByteBuffer.wrap(Long.toString(notBefore).getBytes(StandardCharsets.US_ASCII)));
            args.add(ByteBuffer.wrap(Integer.toString(expected.size()).getBytes(StandardCharsets.US_ASCII)));
            java.util.function.BiConsumer<K,V> add = (key, val) -> {
                args.add(field.write(key));
                args.add(ByteBuffer.wrap(new byte[]{val == null ? (byte)'0' : (byte)'1'}));
                args.add(val == null ? ByteBuffer.allocate(0) : value.write(val));
            };
            expected.forEach(add); updates.forEach(add);
            return execute(GUARDED_UPDATE, args).next().map(result -> result == 1L);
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
            List<ByteBuffer> args = new ArrayList<>();
            args.add(field.write(key));
            args.add(ByteBuffer.wrap(new byte[]{expected == null ? (byte) '0' : (byte) '1'}));
            args.add(expected == null ? ByteBuffer.allocate(0) : value.write(expected));
            retainedKeys.forEach(retained -> args.add(field.write(retained)));
            return execute(CONDITIONAL_CLEAR_EXCEPT, args).next().map(result -> result == 1L);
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
            List<ByteBuffer> args = new ArrayList<>();
            args.add(field.write(key));
            args.add(ByteBuffer.wrap(new byte[]{expected == null ? (byte) '0' : (byte) '1'}));
            args.add(expected == null ? ByteBuffer.allocate(0) : value.write(expected));
            updates.forEach((k, v) -> {
                args.add(field.write(k));
                args.add(ByteBuffer.wrap(new byte[]{v == null ? (byte) '0' : (byte) '1'}));
                args.add(v == null ? ByteBuffer.allocate(0) : value.write(v));
            });
            // 单字段快照取自传给脚本的同一份字节，不能在确认后重新序列化调用方对象。
            var written = snapshot ? args.get(args.size() - 1).duplicate() : null;
            return execute(COMPARE_AND_SET, args)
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

        return redis.execute(c -> c.hashCommands().hKeys(rawKey()))
            .filter(RedisClusterCache::businessField)
            .map(redis.getSerializationContext().<K>getHashKeySerializationPair()::read);
    }

    @Override
    public Flux<V> values() {

        return businessEntries().map(e -> redis.getSerializationContext().<V>getHashValueSerializationPair()
                                                   .read(e.getValue()));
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

    /** 与 HLEN 一致，包含共享修订字段；用户键枚举排除内部字段。 */
    @Override
    public Mono<Integer> size() {
        return hash.size(redisKey)
                   .map(Number::intValue);
    }

    @Override
    public Flux<Map.Entry<K, V>> entries() {
        var ctx = redis.getSerializationContext();
        return businessEntries().map(e -> new RedisSimpleEntry(
            ctx.<K>getHashKeySerializationPair().read(e.getKey()),
            ctx.<V>getHashValueSerializationPair().read(e.getValue())));
    }

    private Flux<Map.Entry<ByteBuffer, ByteBuffer>> businessEntries() {
        return redis.execute(c -> c.hashCommands().hScan(rawKey()))
            .filter(e -> businessField(e.getKey()));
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

}
