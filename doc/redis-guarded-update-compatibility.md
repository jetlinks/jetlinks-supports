# 带期限条件更新：Redis 兼容与故障边界

`RedisClusterCache.compareAndSet(expected, updates, notBefore, deadline)` 使用一个 Redis Hash key。Lua 一次检查全部字段和服务端时间，再执行 HSET/HDEL；比较失败、未到开始时间、达到截止时间均不写入。旧 CAS 接口保持原实现。

## 版本与复制

脚本在读取 TIME 前调用 `redis.replicate_commands()`，复制实际写入结果，避免副本或 AOF 重放时重新求值时间。该 API 自 Redis 3.2 提供；本次明确验证的最低版本为 4.0.14，不将 API 存在视作所有旧版本已验收。

未加入该调用时，Redis 4.0.14 实测拒绝 TIME 后的写入，报 `Write commands not allowed after non deterministic commands`；修复后多字段条件更新和期限测试通过。

| 部署/版本 | 验证范围 |
| --- | --- |
| 单机 4.0.14、5.0.4、6.0.20、6.2.0、7.4.12、7.4.1 | 使用实际 Java RedisClusterCache/Lettuce 客户端，验证空字段、全部字段匹配、开始/截止条件、删除、并发唯一胜者和旧代际拒绝 |
| Redis 7.4.12 Cluster，3 主 3 从 | 多槽 key 经实际集群客户端执行；受控主从切换后仍从原种子地址建立客户端并执行 |
| Redis 4.0 主从 | TIME 条件写入通过 WAIT 确认复制，副本值一致；提升副本后基于已有值继续条件更新 |
| Redis 4.0 异步复制反例 | 主从断开后，主节点成功确认的新值未到副本；提升该副本仍保留旧值，明确证明原子脚本不能防止未复制写入丢失 |

Cluster 脚本只有 KEYS[1]，没有跨 key、跨槽原子操作。集群验证覆盖实际槽路由和切换后的连接，不等于已验证迁槽中全部 ASK/MOVED 时序、客户端存活连接自动恢复、Sentinel、所有服务商实现或长稳。

## 原子性不等于故障切换后的持久性

Redis Cluster/主从默认异步复制。脚本成功表示执行主节点上的条件和写入原子完成，不表示任意后续选主一定保留该结果。`WAIT` 可降低丢失概率，但不等于共识，也不能简单接在当前连接池 Publisher 后就保证对同一连接的写入生效。本实现未偷偷改变部署一致性或写入延时策略。

如果业务要求在任意主节点崩溃、分区和回滚下仍严格保证唯一 owner，必须由存储部署提供对应持久性/一致性保证，并在故障恢复时重新核验归属；当前测试不能作为该强保证的承诺。超时、连接断开可能是写入已完成而响应丢失，调用者须重读条件事实，不应无条件重放旧发布。

## 复验

先使用项目正常 Maven 配置编译测试并运行 `ConditionalDeviceSessionTest`，然后执行：

```text
python src/test/scripts/redis-guarded-matrix.py --java <JDK/bin/java>
```

脚本使用编译结果与 Surefire 记录的 classpath，创建带任务标签的独立临时容器、测试专用 key，输出到 `target/redis-guarded-matrix` 并在 finally 清理本次容器。需要 Docker、Python 3 和可用镜像；Cluster 使用本机 17320–17325 及 27320–27325，启动前检查端口空闲，不使用现有业务 Redis。镜像标签可能变化，结果应以日志中的实际 redis_version 为准。
