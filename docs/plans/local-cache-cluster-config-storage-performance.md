# LocalCacheClusterConfigStorage 稳态读取优化

## 原子更新与变化键

`RedisClusterCache` 复用 Spring Data 的脚本执行器。脚本已加载时执行 EVALSHA，缺失时由执行器回退 EVAL。主键由模板编码，字段和比较值沿用 hashKey、hashValue 编码器。多键条件更新的时间窗口、比较失败行为及快照字节保持不变。

`RevisionedClusterCache.compareAndSetWithRevision` 比较一个业务键，可在同一次原子操作中更新一个或多个字段。更新集合必须包含比较键。比较成功后，每个字段均按自身分区分配序号，并在环形槽记录变化键。比较失败时数据和分区序号均不变。Redis 只访问一个哈希，使用 HINCRBY 和兼容旧版本的 HMSET。槽直接复用已编码的字段。调用方应固定同一存储的分区算法和容量，并只对字符串键、非空值启用这项能力。普通读取和更新不产生修订。

内部字段保留二进制前缀 `\0jl:rev:`。键、值和条目枚举在解码前跳过内部字段，`size()` 保留 HLEN 的物理字段统计。旧普通字段不改写。读取 epoch 时按需创建存储代次，清空哈希后代次随之重建。游标和槽必须在同一个批读快照内核对。只在业务键比较成功时广播业务键，内部字段不进入失效事件。

`RedisGuardedUpdateTest` 在 Redis 3.2、5、6、7、8 和 Redis 7 三主节点集群验证同槽写入、竞争、历史回绕、旧键兼容、JDK 与 JSON 序列化。详见 [#71](https://github.com/jetlinks/jetlinks-supports/pull/71)。

## 本地失效

`LocalCacheClusterConfigStorage.invalidateLocal(Collection)` 用于已知键，直接删除本地副本。`invalidateLocal(Predicate)` 用于无法取得完整变化键时的本机清理，需要遍历本地键，不重复广播。

`LocalCacheClusterConfigStorageTest` 覆盖本地值过期、共享查空、选择性失效和无额外广播。配置存储、事件通知及 Redis 回归均通过，详见 [#71](https://github.com/jetlinks/jetlinks-supports/pull/71)。

## 空结果与业务加载

`LocalCacheClusterConfigStorage` 将空结果的来源保存在缓存条目中。普通读取或批量读取发现二级存储无值，后续带业务加载器的读取仍可补查一次。业务加载器确认空结果后，同一条目的后续读取直接复用。调试和追踪代理对 `Mono` 的包装不影响这个判断。没有改变存储格式、过期和失效通知协议。

`LocalCacheClusterConfigStorageTest` 覆盖返回值包装、批量查空后补查、并发共享与异常恢复。配置缓存、事件通知及 Redis 回归通过，使用 ReactorDebugAgent 的独立复现也确认包装后可正常加载。

## 已命中单键写入后的本机复用

`cluster/SnapshotClusterCache` 是 Supports 内的可选能力。Redis 实现用已有的 hash 编解码器从同一次 HSET 的字节生成独立副本，覆盖已有字段的 false 返回值也是写入确认。解码失败仍发失效通知，下次读取回源。其他存储无需实现此能力。

`config/LocalCacheClusterConfigStorage` 仅对已有未过期条目、没有在途加载的单字段写入启用。写入确认时检查条目身份与版本，重叠写放弃复用，旧确认不会重新挂回已失效的条目。`Cache.beginWrite` 遇到正在回源的条目时保留该条目，普通写确认后将结果交给写入前已在等待的读者。已有值在写入期间过期时仍先处理重叠写，避免迟到的确认重新缓存旧值。已命中单字段的 CAS 也复用写入字节，比较失败只清除本机缓存，不发布变更。仅写入的冷键不创建新条目，删除、多键写、负缓存及 TTL 规则沿用既有实现。读取方更新可变对象前须自行复制。写入失败、取消或通知失败会清除本机条目。

`config/EventBusStorageManager` 保留本机监听和既有集群通知协议。`event/InternalEventBus` 对对象、消息流和延迟发布统一在共享订阅选择前排除仅接收远端事件的订阅。默认订阅、本机与远端双来源订阅、未声明来源的共享订阅仍可接收本机消息。对端处理失效通知后再读会回源。原通知机制不提供断网补偿，不能保证消息丢失或 Redis 已执行而客户端取消时其他节点立即可见。

[PR #69](https://github.com/jetlinks/jetlinks-supports/pull/69) 基于 `1.3` 的 `cbe7108` 验证。配置、事件及 Redis 选测 60 项通过，已有 `RedisClusterManagerTest.testNotify` 标注忽略。真实 Redis 乱序确认测试覆盖单键写和单字段批写，100 轮共 200 个等待读者均收到后一次写入值。双 JVM 新版互联及新旧混跑各完成 500 次交替写、20,000 次并发写、双字段恢复和删除，通知收齐后两端与 Redis 一致。在单字段 CAS 的双节点对照中，204,608 次已解除告警时间更新的脚本外 HGET 从 203,244 次降至 0，脚本内部仍逐次比较，条件写次数不变。此前双节点告警对照每版计量 100,800 次重复触发，HGET 从 100,288 次降至 0，HSET 均为 100,800 次。各负载的落库吞吐、延迟和验证边界见 PR。

## 共享回源的订阅与终止

单键 `Cache.Loader` 使用 `Sinks.unsafe().one()`。`Cache` 锁负责决定谁能发送唯一的终止信号。回源、写入交接、清理、失败与关闭先在锁内移除本轮 `loading`，只有成功移除者可在锁外通知读者。最后一名读者取消时仅释放上游。新增结果发送路径必须遵守同一约束。

普通单读、批读只确认二级缓存是否命中。业务读加入普通读时，未命中后再按键合并业务加载。仅当业务加载器也返回空时才复用业务负结果。共享回源保留路由等上下文，通过 `onErrorStop` 隔离下游跳过错误的策略。

`EventBusStorageManager.onClose` 复用现有在途任务集合。批读由原调用方订阅，冷加载与关闭信号竞争，失败、取消或完成后释放登记。关闭后不再获取新存储，未完成的单读和批读都收到错误，上游订阅归零。命中路径不登记关闭回调。

单键未命中时，`LocalCacheClusterConfigStorage.Cache.reload` 在订阅时重新定位条目，使用首个读者的 Reactor Context 加载。共享范围仍由存储和键决定。受身份、租户或事务影响的值应由上层正确分区或旁路。命中已有值不登记任务、不加锁。

- 同一轮回源只有一个 `Loader`。单个读者退出不影响其他读者，最后一个退出时先交还条目，再取消上游。后续订阅可发起新一轮加载。失效只移除条目，旧读者仍归原任务。`EventBusStorageManager` 单独跟踪在途任务，关闭时也能终止已脱离条目的任务，覆盖关闭早于 `onSubscribe` 的情况。
- `setConfig` 和 `setConfigs` 在订阅时才发起写入。正常完成后，只有写入前登记且仍属于原条目的任务可以交接新值。Redis HSET 更新已有字段可返回 false，仍属于写入成功。失败或取消只失效本地缓存，不发布未确认值。原子比较更新和失效事件格式保持不变。
- 批读回填同时检查版本和当前加载任务。无论正值或缺失结果、批读先启动或后启动，都不能替代正在执行的单键回源。

2026-12-15 存储测试 42 项通过，含首个读者在回调中关闭管理器后另一个读者按需接收同一结果的回归。统一 Testcontainers PostgreSQL 16 与 Redis 联合验证共 120 项通过。读与回填竞争 100 万轮无未终止读者。另测 15 万轮回源、回填、关闭与取消竞争，未取消的读者结果一致，无重复终止、等待残留、上下文丢失或上游订阅残留。取消与异常并发时，已取消的订阅可能收到迟到错误并触发 `onErrorDropped`。改动前后均能复现，排除取消竞争后两版各 6 万轮均未触发。

单键 Sink 精简前后使用 JDK 21、JMH 1.35、两版交替各两个独立 JVM，二级缓存同步返回。带加载器且二级命中时，线程分配从 816 降至 784 B/次，吞吐从 4.922 升至 5.235 百万次/秒。二级未命中并执行立即返回的加载器时，吞吐从 4.879 升至 5.218 百万次/秒。单键 L1 命中仍为 0 B/次。此处未计入网络和业务 I/O。

精简 Sink 之前的并发修复以启用管理器的上次修订为基线。JDK 21、JMH 1.35、每版两个独立 JVM，二级缓存同步返回，不含网络。单键、三键命中分别从 35.04、11.09 变为 35.66、11.02 百万次/秒，同一线程分配驱动测得 0、56 B/次，前后相同。普通单键冷读从 5.47 变为 5.94 百万次/秒。带加载器的单键冷读从 5.67 降至 4.96 百万次/秒，分配从 688 增至 816 B/次。三键全冷读从 2.40 降至 1.85 百万次/秒，分配从 1304 增至 1752 B/次，包含批读关闭登记及取消传播成本。

## 在途失效与批量回填

`LocalCacheClusterConfigStorage.getAndRemove` 在二级存储正常返回空时仅移除本地对应键，保留空结果。返回值时沿用原有失效通知，异常与取消不触发删除。`getConfigs` 的两键和三键快速检查只读已有条目。其余读取在订阅时定位条目，命中值和回源结果写入同一份订阅私有 Map。

1000 个冷键仅构造请求时新增条目从 1000 降至 0。JDK 21、JMH 1.35，真实管理器与同步模拟二级缓存，每版两个 JVM 交替执行。三键全命中、两中一缺、全缺的线程分配分别从 40、1480、1696 变为 40、1368、1704 B/次。吞吐均值分别从 10.047、1.902、1.671 变为 10.090、2.016、1.737 百万次/秒。运行波动较大，不据此推算线上加速幅度。

`LocalCacheClusterConfigStorage.afterCompare` 统一原子更新与条件清理后的失效。比较失败只清本节点，成功沿用 `notify` 清理一次并广播，调用失败不执行失效。移除只由测试调用的 `Cache.clear(Value)`，避免为同一个加载任务保留额外的终止路径。

存储测试 44 项通过，覆盖空删除、正常删除、异常、取消、重复订阅、部分命中、关闭及版本保护。单独启用 `RedisDeviceStateSnapshotTest` 在统一 Redis 测试容器中通过。真实 Redis 探针验证按键和全量清理各一次成功、一次条件不匹配，4 次操作共 2 次广播，保留键正确，非法更新未清理本地条目。

`LocalCacheClusterConfigStorage.clearLocalCache` 在按键失效时移除映射。在途读者仍由原任务完成，失效后发起的新读不再加入旧任务。旧响应只能更新已脱离映射的条目。批量读取用 `PendingRead` 固定未命中的条目和版本，`loadMissing` 按订阅收集结果，完成后才处理正值和缺失值。版本已改变时采用条目当前的正值或负缓存，取消和失败不发布残缺批次。命中路径无锁，Redis 协议和 TTL 规则未变。

原有共享键通过 `RecyclerUtils.intern` 复用包装了字符串、布尔值或整数的不可变配置值，移除独立的共享表。未注册的键和可变值不参与复用。关闭 `jetlinks.recycler.intern.enabled` 后不依赖引用相同。版本不符的回填在共享查找前退出，锁内再次确认版本和任务身份。没有活动任务时省去对 `loading` 的空写入。

2026-12-15 在 [#68](https://github.com/jetlinks/jetlinks-supports/pull/68) 的 `a6427094e` 上验证工作树改动。原版在按键失效、迟到批量正负结果和重新订阅三项新增回归上均失败。修改后存储、监控与管理器 33 项、下游双节点 3 项、关系注册表及 PostgreSQL 探针 11 项通过。关闭复用后 22 项缓存测试通过。双线程 100 万轮无未完成读者。

JDK 21、JMH 1.35、两次独立 JVM，比较 #68 原版与工作树。60 秒闲置过期下单键、三键命中分别从 35.54、10.74 变为 35.65、10.72 百万次/秒，普通和共享键回填从 42.06、42.64 变为 44.32、43.79 百万次/秒。三键全冷读取从 2.39 变为 2.37 百万次/秒。在同一线程分配计数驱动中，单键和三键命中保持 0 和 40 B/次，三键全冷读因版本记录及逐订阅收集从 1064 增至 1272 B/次。冷读以本地立即返回的二级缓存为边界。

未设置过期、7 读线程和 1 写线程交替回填不同值时，同键写吞吐均值从 2.36 变为 2.41 百万次/秒，跨键从 86.27 变为 86.08。固定每轮 100 万次写入的同键对照，修复前基线 `5db94f2`、#68、工作树均值分别为 2.93、2.66、2.65 百万次/秒。仅一个线程进入写锁，读者不获取该锁。同一条目上持续读写的成本仍在，运行间波动较大，不能据此声称写侧已恢复到最初基线或推算生产吞吐。

## 单键加载与并发写入

`jetlinks-supports/src/main/java/org/jetlinks/supports/config/LocalCacheClusterConfigStorage.java` 的单键读取会共享一次回源。旧实现分开读取等待结果与回源任务。写线程先读到空的等待结果，读线程随后创建任务并开始等待，写线程再取消新任务时就遗漏了读者。即便 Redis 已返回、缓存已有值，先前订阅的 `Mono` 也可能一直没有终止信号。

`Cache.Loader` 持有本次加载的 `Sinks.One`。创建任务、确认版本和交接结果仅在单个缓存条目内同步。写入先发布新值，再到锁外取消被替换的任务并完成其读者。迟到响应不能接管下一轮加载。失败时沿用旧值回退或传递错误，下一次读取可以重新加载。命中已有值不加锁。配置接口、Redis 协议、集群失效通知及 TTL 规则保持不变。

2026-12-15 验证结果如下。

- `LocalCacheClusterConfigStorageTest` 覆盖并发回填、共享读者、取消回调重入与同步失败恢复。原实现运行这组测试出现 3 项失败，修复后存储相关的 28 项全部通过。
- 同一双线程驱动在原版 20 万轮中发现 46 个未完成的读者。修复后 5 组各 20 万轮均为 0，其中一组显式从本地 Maven 快照加载。该数据用于验证竞态，不代表生产发生率。
- 统一 Testcontainers Redis 与两节点 RPC 探针每轮执行 1 万组并发读写。原版第 5 轮超过 30 秒，修复版连续 12 轮完成。两端均与 Redis 的实际落库值一致，随后有序写入也在两端可见。并发写入的最大编号不代表最后一次落库。
- 在 1.3 分支的隔离工作树直接运行 `mvn -o -Dtest=LocalCacheClusterConfigStorageTest,ConfigStorageMonitorTest,EventBusStorageManagerTest test`，28 项全部通过。与 EventBus 的联合回归 61 项通过。

## 配置存储被动观测

本次仅扩展 `EventBusStorageManager.ConfigStorageManagerMbean` 的数量统计与本地条目查看。
实施范围是现有 MBean、`LocalCacheClusterConfigStorage` 的只读辅助方法及对应测试；
读取、批量加载、写入、fallback、失效、TTL 和 Redis 操作均沿用 PR 基线
`a16007977666324f0a63f51234bd40eefe7b2d8f`。

- `CacheSize` 属性保持原义：当前 manager 中的 Storage 数。
- `countLocalEntries()` 是显式按需操作，遍历 Storage 并累加各自 Map 的大小，
  成本为 O(Storage 数)，不遍历 Key。数量包含负缓存、加载中及尚未清理的过期条目，
  并发变更时为弱一致结果，不代表有效配置数或内存字节数。
- `inspect(storageId, maxKeys)` 最多返回 128 条本地条目的 Key、状态和版本；
  Key 最多 512 字符并标记截断，不返回配置值。查询未知 Storage 返回空数组。
  状态也是弱一致观察，不用于判断整个加载流程是否健康。
- 查询不创建 Storage 或 Key、不调用缓存读取方法、不续期、不回源，也不清理缓存。
  不增加定时扫描、统计快照状态机、热路径计数、采样或响应式包装。
- MBean 注册资源在 manager 关闭时注销；原有清理、搜索等操作保持原行为。
  旧 `search` 可能续期或回源，不能作为被动观测入口。

验证：清理旧构建产物后执行
`mvn -o clean -Dtest=LocalCacheClusterConfigStorageTest,EventBusStorageManagerTest,ConfigStorageMonitorTest test`，
原有 19 项与新增被动观测 7 项共 26 项通过，零失败、错误或跳过，包含真实 Redis 场景。
新增测试覆盖数量口径、不遍历 Key、查询不创建条目/不续期/不回源、输出边界、JMX 调用与注销。
对照基线，原有 Storage 代码仅增加独立只读辅助方法；Cache、单键/批量 Loader、Redis 实现及
原有测试/基准源码保持一致。此前扩大加载实现所得的性能数据不作为当前实现的验收依据。
交付入口：[jetlinks-supports #48](https://github.com/jetlinks/jetlinks-supports/pull/48)。

## 双、三键全 L1 命中复核

目标：在已完成的通用 L1 快路径基础上，隔离验证设备常用的双、三键读取是否值得专门构造 `Values`。仅在全部键已有缓存值时进入快路径；缺键、失效、重复键和负缓存必须维持原有语义，不调整缓存加载、失效或版本逻辑。使用相同 JMH 夹具比较原实现和候选的 1/8 线程吞吐及分配，辅以定向回归。若完整链路没有明确增益，不引入新的常驻状态或操作符。

同一 `bede1d8` 基线的两个隔离工作树，JDK 21.0.10、JMH 2 forks、2 × 1 s 预热、3 × 1 s 测量、GC profiler；原始结果为 `/private/tmp/supports-config-{base,candidate}-t{1,8}.json`。候选生产文件及语义测试与已有主工作区未提交改动逐字相同，主工作区没有参与构建。

| 热 L1 键数 | 1 线程 ns/op 基线 → 候选 | 8 线程 ns/op 基线 → 候选 | B/op 基线 → 候选 |
| --- | ---: | ---: | ---: |
| 2 | 21.40 → 7.81 | 27.42 → 10.48 | 176 → 48 |
| 3 | 27.91 → 11.22 | 37.70 → 16.39 | 208 → 56 |
| 8（对照） | 75.15 → 67.64 | 80.93 → 87.80 | 416 → 416 |

双、三键单独读取得到稳定且明显的分配与耗时收益；8 键分配不变，耗时置信区间重叠，不能判定提升或回退。定向 `LocalCacheClusterConfigStorageTest` 15 项与 `EventBusStorageManagerTest` 4 项均通过；沙箱内 Mockito agent 无法自附加，测试在允许 JVM attach 的环境中运行通过。

设备消息 `DeviceMessageConnector.refactorHeader` 读取 8 个自身配置键和 1 个继承键，**不会走双、三键快路径**。因此不能把此微基准收益写成设备上报全链路收益，也不为该候选额外跑无针对性的完整链路。此前通用 L1 快路径已在 #42 实现并完成生产 Storage A/B，见下节；若以设备上报 QPS 为目标，当前双、三键候选应作为独立配置读取优化评估，而不是这条链路的下一步性能改造。

## 目标与范围

- owning module：`jetlinks-supports`
- 优化入口：`src/main/java/org/jetlinks/supports/config/LocalCacheClusterConfigStorage.java`
- 目标：降低 `getConfigs` 一级缓存命中路径的 CPU 与瞬时分配，不修改 Core SPI、
  Redis 二级缓存协议、集群失效通知和缓存版本语义。
- 不引入跨消息 Header/配置快照缓存，也不使用额外 Reactor 操作符包装同步读取。

## 实现

1. `getOrCreateCache` 先执行无分配的 `Map.get`，仅在首次创建时进入
   `computeIfAbsent`。
2. `getConfigs` 延迟创建结果 Map，只保存非 null 配置，直接构造 `Values`，移除
   `Maps.filterValues` 视图及其迭代器。
3. 全负缓存或空结果复用不可变 `Values` 与 `Mono`。
4. 二级缓存未命中完成时同样复用空 `Values`；正、负、混合命中仍写入原有
   `Cache`，后续读取不重复访问 L2。

负缓存继续表现为“配置不存在”，不会通过 `Values.getValue` 或
`Values.getAllValues` 暴露 null 值。并发加载、版本比较和
`CacheNotify` 集群失效路径未修改。

## 验证

基准提交为 `3ead6e2`。JMH 使用 JDK 21、2 forks、3 次 1 秒预热、5 次 1 秒测量和
GC profiler；结果文件由以下测试基准生成：

`src/test/java/org/jetlinks/supports/config/LocalCacheClusterConfigStorageBenchmark.java`

| 场景 | 耗时（ns/op）基准 → 优化 | 耗时变化 | 分配（B/op）基准 → 优化 | 分配变化 |
| --- | ---: | ---: | ---: | ---: |
| 8 个正缓存命中 | 200.831 → 142.605 | -28.99% | 656.026 → 416.020 | -36.58% |
| 8 个正负混合命中 | 203.033 → 120.901 | -40.45% | 656.028 → 352.017 | -46.34% |
| 1 个负缓存命中 | 44.049 → 6.059 | -86.24% | 264.009 → 0 | -100% |
| 7 个 L1 命中、1 个 L2 加载 | 6870.716 → 6752.521 | -1.72% | 3608.189 → 3456.186 | -4.21% |
| 8 个 L2 加载 | 7537.341 → 7590.114 | +0.70%（噪声） | 5128.205 → 5080.228 | -0.94% |

Components 设备消息真实链路使用同一代码、数据集和 classpath，仅替换从
`3ead6e2` 构建的 Supports jar 与优化 jar。环境为 4C8G、8 个入口 worker、4 个
Reactor worker、14,000 msg/s、真实 `EventBusStorageManager -> Redis`，设备链路
包含 5000 个组织、200 个用户、每用户 500 个组织和 10000 个设备。

- `route-only`：3 组交替 A/B，每组 30 秒预热、60 秒测量。配对中位数 CPU
  下降 1.55%；分配下降 18.20%。三组结果均为 840,000 输入、3,360,000 投递，
  queue `0 -> 0`，零 drop/error/重复/乱序，checksum 一致。
- `full-platform`：120 秒预热、60 秒测量的补充 A/B。CPU
  `223,667 -> 221,488 ns/input`（-0.97%），分配
  `15,853 -> 13,808 B/input`（-12.90%），processing p50
  `0.289 -> 0.260 ms`；840,000 输入、18,480,000 投递和 1,680,000 durable
  writes 全部正确，queue `0 -> 0`，三个 buffer 完全排空。单组 CPU/延迟仅作为
  完整链路佐证，稳定收益以分配和 route-only 三组 A/B 为主。

定向测试：

```bash
mvn -o -Dtest=LocalCacheClusterConfigStorageTest,EventBusStorageManagerTest test
```

共 15 个测试通过，覆盖正缓存、负缓存、正负混合、部分失效、Redis 与集群通知。
全量 `mvn -o test` 运行到 38 个测试时仅
`DetailErrorMapperTest.testRoundTripConversion` 失败；在未修改的 `3ead6e2`
独立 worktree 中可稳定复现，确认与本次缓存优化无关。
