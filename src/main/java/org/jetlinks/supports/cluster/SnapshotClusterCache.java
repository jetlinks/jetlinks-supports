package org.jetlinks.supports.cluster;

import org.jetlinks.core.cluster.ClusterCache;
import reactor.core.publisher.Mono;

import java.util.Collections;
import java.util.Optional;

/**
 * 可从本次写入的数据获取独立副本的集群缓存。
 */
public interface SnapshotClusterCache<K, V> extends ClusterCache<K, V> {

    /**
     * 写入确认后返回存储值的独立副本。无法提供副本时完成为空，写入失败时传播错误。
     */
    Mono<V> putAndGetSnapshot(K key, V value);

    /**
     * 比较失败时不发出结果。成功时发出独立副本，无法生成副本时发出 Optional.empty()。
     */
    default Mono<Optional<V>> compareAndSetAndGetSnapshot(K key, V expected, V value) {
        return compareAndSet(key, expected, Collections.singletonMap(key, value))
            .filter(Boolean::booleanValue)
            .map(ignored -> Optional.empty());
    }
}
