package org.jetlinks.supports.cluster;

import org.jetlinks.core.cluster.ClusterCache;
import reactor.core.publisher.Mono;

/**
 * 可从本次写入的数据获取独立副本的集群缓存。
 */
public interface SnapshotClusterCache<K, V> extends ClusterCache<K, V> {

    /**
     * 写入确认后返回存储值的独立副本。无法提供副本时完成为空，写入失败时传播错误。
     */
    Mono<V> putAndGetSnapshot(K key, V value);
}
