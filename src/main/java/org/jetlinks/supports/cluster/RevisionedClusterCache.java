package org.jetlinks.supports.cluster;

import org.jetlinks.core.cluster.ClusterCache;
import reactor.core.publisher.Mono;

import java.util.Collection;
import java.util.Map;

/** 字符串业务键的可选原子变更记录。记录与业务数据共用存储生命周期。 */
public interface RevisionedClusterCache<K, V> extends ClusterCache<K, V> {

    String EPOCH = "epoch";

    /** 只有业务键比较成功才递增分区序号，并将业务键写入序号对应的环形槽。 */
    Mono<Boolean> compareAndSetWithRevision(K key, V expected, V value, int partition, int capacity);

    /** 同一快照批读 epoch、分区序号（分区号）及变化键（分区号/槽号）。缺失字段省略。 */
    Mono<Map<String, String>> readRevisions(Collection<String> fields);
}
