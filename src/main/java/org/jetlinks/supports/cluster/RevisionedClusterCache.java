package org.jetlinks.supports.cluster;

import org.jetlinks.core.cluster.ClusterCache;
import reactor.core.publisher.Mono;

import java.util.Collection;
import java.util.Map;
import java.util.function.ToIntFunction;

/** 字符串业务键的可选原子变更记录。记录与业务数据共用存储生命周期。 */
public interface RevisionedClusterCache<K, V> extends ClusterCache<K, V> {

    String EPOCH = "epoch";

    /** 只有业务键比较成功才递增分区序号，并将业务键写入序号对应的环形槽。 */
    default Mono<Boolean> compareAndSetWithRevision(K key, V expected, V value, int partition, int capacity) {
        return compareAndSetWithRevision(key, expected, Map.of(key, value), ignored -> partition, capacity);
    }

    /** 一次比较后写入同一快照涉及的所有字段，各字段的变化与快照一起生效。 */
    Mono<Boolean> compareAndSetWithRevision(K key, V expected, Map<K, V> updates,
                                            ToIntFunction<K> partition, int capacity);

    /** 同一快照批读 epoch、分区序号（分区号）及变化键（分区号/槽号）。缺失字段省略。 */
    Mono<Map<String, String>> readRevisions(Collection<String> fields);
}
