# Locus 存储全生命周期说明

## 文档目的

这篇文档用于说明 Locus 在 durable queue 重构之后的完整文件生命周期。

它覆盖以下内容：

- 文件如何进入系统并写入存储
- 文件如何被直接读取或被调度处理
- 文件处理成功、失败、超时后的流转方式
- 文件何时进入删除阶段，以及删除如何完成
- `queue.log`、SQLite、内存缓存、物理文件各自承担什么职责
- SQLite 损坏、投影丢失、进程异常中断时系统如何恢复

## 核心状态层

当前 Locus 可以理解为由四层状态共同组成：

1. 物理文件层
   - 文件真实内容保存在各个挂载的 storage volume 上。
   - 这是文件字节内容的最终载体。

2. durable queue 日志层
   - 每个租户有自己的 `queue.log`。
   - 它以追加方式记录队列状态迁移事件。
   - 这是队列状态机的持久事实来源。

3. SQLite 投影层
   - `metadata.db`：保存文件当前投影状态
   - `quotas.db`：保存租户和逻辑目录的配额投影状态
   - 它们是本地可查询、可恢复的投影，不再是唯一真相来源。

4. 进程内内存层
   - 热路径读写、调度、配额判断优先依赖内存缓存和索引。
   - SQLite 主要承担持久化投影和重启恢复的职责。

## Metadata Residency Model

Locus keeps only scheduler-critical metadata states resident in process memory:

- `Pending`
- `Processing`
- retryable `Failed`

Cold states remain in each tenant's SQLite `metadata.db` and are read in bounded pages by cleanup and management workflows:

- `Completed`
- `DeleteRequested`
- `DeleteSucceeded`
- `PermanentlyFailed`
- `DeadLettered`

This keeps memory proportional to the active processing working set instead of the full historical metadata table. Cleanup paths use SQLite indexes and batch sizes to trade a small amount of background database work for a bounded process memory footprint.

`Pending` and `Processing` scheduling still uses in-memory queues and indexes. Completed-file cleanup, permanently-failed cleanup, physical-path existence checks for cold rows, and broad management listings use SQLite-backed queries.

### 连接重开、持久化重试与恢复边界

每个租户只在首次成功初始化时加载热状态。VACUUM 或事务恢复引起的连接重开不会重新加载旧的 SQLite 行，也不会把较新的 `Processing` 状态退回 `Pending`。首次加载或加载失败重试时，已经发生的内存更新优先；未接纳的旧行不再加入调度索引。

后台持久化与直接投影写入共享每文件操作顺序。较新的操作提交后，跨批次重排的旧 upsert/delete 会被跳过，防止状态回退或已删除记录复活。顺序信息只保留到该文件的未结清操作全部处理完毕；失败或取消的投影批次会释放跟踪并回滚仍由本批次持有的内存状态。

同一投影批次再次读取、更新或删除一个文件时，会检查该文件是否已有较新的并发操作；批次暂存值不能覆盖新租约。回滚以本批次最后一次操作是否仍持有该文件状态为依据，SQLite 中的旧冷记录不阻止热状态恢复。批次接纳并发状态后，回滚基线也随之更新。SQL 提交后的 checkpoint、统计或日志异常只影响诊断，不会重排已提交操作或回滚内存。

orphan 扫描使用路径快照减少查询，但恢复前仍查询当前元数据。同路径记录已经存在时保留其状态、租约和配额；真正缺失的记录通过可选 `IQueueProjectionRecoveryStore.TryAddRecoveredFileAsync` 条件创建，同时检查热缓存、未结清操作和 SQLite。默认投影存储提供此能力。自定义 `IQueueProjectionStore` 无需新增必实现成员，但如果不实现原子创建能力，orphan 恢复会延后并记录日志。创建未成功时回滚本次已完成的配额补偿；补偿回滚失败会分别记录错误，需要后续配额核对。

源文件指纹检查中的 `IOException`（文件已缺失除外）或权限异常表示暂时无法验证，进入现有清理失败与退避流程，保留任务和 `ImportOperationId`。达到重试上限后的隔离检查也遵循此规则，暂时无法验证时保留 `MovePending`。只有已确认源缺失或指纹不匹配时才结束旧任务；取消不计为普通失败。既有 `Keep`/`Failed` 保留期、数据库结构与 journal 格式不变。

## 正式架构图

```mermaid
flowchart LR
    Client["调用方 / Worker"] --> Pool["StoragePool / IStoragePool"]
    Pool --> Tenant["租户校验"]
    Pool --> Projection["投影查询"]
    Projection --> Cache["进程内 active-data cache"]
    Cache -. "首次访问或重启后预热" .-> Sqlite["每租户 SQLite 投影<br/>metadata.db / quotas.db"]
    Pool --> Volume["Storage Volume<br/>物理文件内容"]
    Pool --> Journal["每租户 queue.log"]
    Journal --> Projector["QueueEventProjectionService"]
    Projector --> Sqlite
    Projector --> Cache
```

### 架构职责定义

- `Storage Volume` 保存文件真实字节内容，是文件内容的最终载体。
- `queue.log` 保存队列状态迁移事件，是队列状态机的持久事实来源。
- SQLite 保存可查询、可重建的本地投影，不负责承载文件二进制内容。
- watcher 源文件的 Delete/Move/Keep 后处理保存在独立的 `source-cleanup.db` 活动任务表中；任务成功后立即删除，不形成无限增长的导入历史。
- 进程内内存缓存承担热路径查询与调度加速，当前进程内优先命中它。

## 队列事件类型

当前 `queue.log` 中会记录这些事件：

- `Accepted`
- `ProcessingStarted`
- `ProcessingFailed`
- `ProcessingTimedOut`
- `ProcessingCompleted`
- `DeleteRequested`
- `DeleteSucceeded`
- `DeadLettered`

这些事件会被 `QueueEventProjectionService` 持续回放，并投影到 metadata / quota / snapshot。

## 全局流程图

```mermaid
flowchart TD
    A["文件进入系统"] --> B{"入口"}
    B -->|"API / SDK"| C["StoragePool.WriteFileAsync"]
    B -->|"FileWatcher 导入"| FW["FileWatcher"] --> C

    C --> D["校验租户 + 预占租户配额 + 预占目录配额"]
    D --> E["选择 volume + 生成 fileKey + 写入物理文件"]
    E --> F{"是否启用 queue journal"}

    F -->|"是"| G["写入 Accepted 到 queue.log"]
    F -->|"否"| H["直接应用 accepted 投影"]

    G --> I["写入 metadata 投影"]
    H --> I
    I --> J["文件状态进入 Pending"]

    J --> K["FileScheduler 租约获取待处理文件"]
    K --> L["写入 ProcessingStarted"]
    L --> M{"处理结果"}

    M -->|"失败"| N["写入 ProcessingFailed"]
    M -->|"超时"| O["Cleanup 写入 ProcessingTimedOut"]
    M -->|"成功"| P["写入 ProcessingCompleted + DeleteRequested"]

    P --> Q["后台 cleanup 删除物理文件"]
    Q --> R["写入 DeleteSucceeded"]
    R --> S["Projector 回放并移除投影 metadata"]

    T["按 fileKey 直接读取"] --> U["查询 metadata 投影"]
    U --> V["从 volume 读取物理文件"]
```

## 一、文件写入流程

### 入口

文件进入系统主要有两种方式：

1. 调用方直接通过 `StoragePool.WriteFileAsync(...)` 写入
2. `FileWatcher` 扫描到目录中的文件后自动导入，最终也会调用 `StoragePool.WriteFileAsync(...)`

### 详细步骤

1. 校验租户
   - 系统先确认租户存在且处于启用状态。
   - 禁用租户不会进入后续写入流程。

2. 预占配额
   - 先预占租户级配额
   - 再规范化逻辑目录路径
   - 然后预占目录级配额

3. 选择存储卷
   - 从健康的 volume 中选择一个可写卷
   - 生成 `fileKey`
   - 如果传入了原始文件名，则保留文件扩展名

4. 写入物理文件
   - 文件内容首先真正写入 volume 上的物理路径
   - 这一步先于 metadata 持久化

5. 构造初始 metadata
   - 新文件会生成一条 `Pending` 状态的 metadata
   - 里面包含：
     - `TenantId`
     - `FileKey`
     - `VolumeId`
     - `PhysicalPath`
     - `DirectoryPath`
     - `FileSize`
     - `CreatedAt`
     - `RetryCount`
     - `OriginalFileName`
     - `FileExtension`

6. 写入 durable accepted 语义
   - 如果启用了 queue journal：
     - 会先往 `queue.log` 里追加 `Accepted`
   - 如果没有启用 journal 且显式允许 legacy 模式：
     - 会直接应用 accepted 配额投影

7. 写入投影
   - metadata 会进入投影存储
   - 当前实现是“先更新内存，再异步写 SQLite”

### 关键保证

- 物理文件一定先于 metadata 投影写入
- durable journal 模式下，系统会尽量保证“物理文件写入成功”和“Accepted 事件写入成功”同时成立
- 如果物理文件写入成功了，但 `Accepted` 没能完成，系统会尽量删除刚写入的物理文件并回滚预占配额
- 如果 SQLite 暂时不可用，物理文件仍然是安全的，后续可以通过 orphan recovery 补回 metadata

### FileWatcher 源文件后处理

`FileWatcher` 在写入 Locus 之前先在 `source-cleanup.db` 原子预留一个 `Importing` 记录。预留成功后才执行
Locus 写入；写入完成后把同一记录转换为带源路径、指纹和 `fileKey` 的 Delete/Move cleanup job，或 Keep
终态抑制记录。`MaxActiveJobs` 只统计仍在处理中的记录（`Importing`/`Pending`/`Retrying`/`MovePending`）；
Keep/Failed 这类终态抑制记录按 `TerminalJobRetentionPeriod` 单独裁剪，不占用导入容量。达到上限时该文件
本轮不会写入 Locus，而是等待后续扫描重试。Delete/Move 不在扫描线程中执行，因此某个源文件删除失败不会
阻塞同一 watcher 目录中尚未导入的其他文件，只会占用一个 cleanup 容量槽位。cleanup worker 从数据库独立
领取任务并按 watcher 的后处理重试配置退避重试。

worker 只有在 `SourceCleanup.Enabled`、持久化的 `FileWatcherOptions.Enabled` 都为 true，且至少存在一个
启用的 watcher 配置时才处理任务、裁剪终态记录或优化数据库。重试耗尽后，若源文件仍与记录的指纹一致，则移动到配置的
`<SourceCleanupFailureDirectory>/<WatcherId>/`；如果路径已被生产者复用为不同内容，旧任务会被丢弃，
不会移动新文件。成功完成的 Delete/Move job 会被立即删除。Keep 和无失败隔离目录的 Failed job 只在
`TerminalJobRetentionPeriod` 内抑制同路径同指纹文件，并由 worker 按 `TerminalPruneBatchSize` 分批删除；
到期后若源文件仍存在，后续扫描可能再次导入。`EnableDatabaseOptimization` 启用时，worker 至少间隔
`DatabaseOptimizationInterval` 执行一次 SQLite `VACUUM`，回收裁剪后空闲页。

`ImportReservationTimeout` 用于恢复进程中断留下的 `Importing` 预留。由于预留发生在 Locus 写入之前，超时
不能证明导入已经完成，因此 watcher 在下次扫描到同一路径时只会重置该预留并重试，绝不会据此删除或移动
源文件；对于源文件已经消失、watcher 再也扫描不到的预留行，worker 会在超过 `TerminalJobRetentionPeriod`
后把对应 `Importing` 记录裁剪掉，避免僵尸记录长期占用容量。底层存储池支持幂等写入时，相同 import
operation id 会避免“写入已完成但状态切换前崩溃”造成重复文件。如果 `SourceCleanup.Enabled=false`，
Watcher 不创建 durable cleanup job 或 SQLite 数据库，而是继续在扫描线程执行原有的后处理动作。

这条链路与下面的 Locus 业务处理重试不同：`RetryPolicy` 只处理已写入 Locus 后由消费者领取的文件，
不会控制 watcher 源文件的删除或移动。

## 二、直接读取流程

这里说的“读取”，指的是按 `fileKey` 直接获取文件内容，不是队列式调度消费。

### 读取链路正式图

```mermaid
sequenceDiagram
    participant Caller as 调用方
    participant StoragePool
    participant ProjectionStore
    participant Cache as 内存 metadata cache
    participant SQLite as SQLite 投影
    participant Volume as Storage Volume

    Caller->>StoragePool: ReadFileAsync(tenant, fileKey)
    StoragePool->>ProjectionStore: GetProjectedFileAsync(tenantId, fileKey)
    ProjectionStore->>Cache: 查询 metadata

    alt 当前租户缓存已预热
        Cache-->>ProjectionStore: FileMetadata
    else 首次访问租户或进程重启后
        Cache->>SQLite: 加载 active projection rows
        SQLite-->>Cache: 返回 active metadata
        Cache-->>ProjectionStore: FileMetadata
    end

    ProjectionStore-->>StoragePool: FileMetadata
    StoragePool->>Volume: ReadAsync(physicalPath)
    Volume-->>StoragePool: Stream
    StoragePool-->>Caller: Stream
```

### 正式结论

- 直接读取文件内容时，不会从 SQLite 读取文件字节。
- 读取动作先根据 `(tenantId, fileKey)` 查询 metadata 投影，再按 `PhysicalPath` 去 volume 打开物理文件。
- 在当前进程内，metadata 查询优先命中内存缓存。
- SQLite 的职责是投影持久化与重启恢复，而不是文件内容存储。

### 步骤

1. 校验租户状态
2. 根据 `(tenantId, fileKey)` 查询当前 metadata 投影
3. 校验 metadata 所属租户
4. 根据 `VolumeId` 找到已挂载的 volume
5. 使用 `volume.ReadAsync(...)` 打开物理文件流

### 特点

- 直接读取不会往 `queue.log` 追加事件
- 它依赖 metadata 投影来定位文件的物理路径
- 它本质上是“投影查定位，物理文件读内容”

## 三、队列式读取 / 处理流程

这条链路用于“消费者线程从池子里取文件进行处理”，不是直接返回文件内容，而是先拿到一个处理租约。

### 获取待处理文件

1. `FileScheduler` 从投影中原子获取一个 `Pending` 文件
2. 该文件被标记为 `Processing`
3. 系统追加 `ProcessingStarted` 到 `queue.log`
4. 返回 `FileLocation`

`FileLocation` 中包含：

- `TenantId`
- `FileKey`
- `VolumeId`
- `PhysicalPath`
- `DirectoryPath`
- `ProcessingStartTime`
- `Lease`

调用方随后根据这个位置自行读取物理文件内容。

### 处理成功

1. 调用方处理完文件
2. 调用 `MarkAsCompletedAsync(lease)`
3. 系统写入：
   - `ProcessingCompleted`
   - `DeleteRequested`
4. 文件进入“已完成，等待删除”的阶段
5. 真正删除物理文件不在工作线程里进行，而交给后台 cleanup

### 处理失败

1. 调用 `MarkAsFailedAsync(lease, error)`
2. 系统写入 `ProcessingFailed`
3. `RetryCount` 增加
4. 如果未超过最大重试次数：
   - 状态重新回到 `Pending`
   - 设置 `AvailableForProcessingAt`
   - 等待延迟后重试
5. 如果达到最大重试次数：
   - 状态进入 `PermanentlyFailed`

### 处理超时

1. 后台 cleanup 发现某个文件长时间停留在 `Processing`
2. 系统写入 `ProcessingTimedOut`
3. 文件被重置回 `Pending`
4. 这不是普通失败，不会伪造成一次 `ProcessingFailed`

## 四、完成后的删除流程

当前实现中，文件“处理完成”并不等于“立刻从磁盘删除”。

删除是一个独立的、可恢复的阶段。

### 步骤

1. 工作线程处理成功
2. 写入 `ProcessingCompleted`
3. 写入 `DeleteRequested`
4. 后台 cleanup 在后续周期中选中这批可删除文件
5. 实际删除物理文件
6. 删除成功后写入 `DeleteSucceeded`
7. projector 回放 `DeleteSucceeded`
8. 回放逻辑完成：
   - 扣减目录配额
   - 扣减租户配额
   - 移除 metadata 投影

### 意义

这种两阶段删除设计有几个好处：

- 不把物理删除放在处理热路径中
- 删除过程具备 durable event 记录
- 删除失败或中断时，可以继续恢复和补偿

## 五、永久失败文件清理流程

对于已经进入 `PermanentlyFailed` 的文件，后台 cleanup 也会在保留期之后进行最终清理。

在 journal 模式下，这条链路也会走 durable delete 流程。

### 步骤

1. cleanup 选出达到保留时间的 `PermanentlyFailed` 文件
2. 删除物理文件
3. 写入：
   - `DeleteRequested`
   - `DeleteSucceeded`
4. 通过投影侧移除 metadata，并更新 quota

也就是说，永久失败文件的最终删除，不再是一个完全绕开队列语义的特殊路径。

## 六、QueueEventProjectionService 的作用

`QueueEventProjectionService` 是 durable queue 架构里非常关键的一层。

### 它负责的事

- 从 `queue.log` 读取每个租户的事件批次
- 逐条回放到 metadata 投影
- 根据 accepted / delete 事件更新 quota 投影
- 保存 projector cursor
- 自动保存 projection snapshot
- 在 projector 追平日志尾部且达到阈值时执行 journal compaction

### 这意味着什么

`queue.log` 并不是只在写入时记一笔，而是会持续驱动整个队列状态机的恢复和投影构建。
在当前默认配置下，compaction 处于开启状态，因此日志不会无限增长；当某个租户的
projector 已经追到日志尾部，且已处理字节数达到 `MinBytesBeforeCompaction` 阈值后，
前面已经完成投影的日志段会被裁剪。

## 七、SQLite 现在还有什么作用

SQLite 现在依然非常重要，但它的角色已经从“唯一真相数据库”转成了“核心投影数据库”。

## `metadata.db`

`metadata.db` 负责保存文件当前投影状态，例如：

- `Pending`
- `Processing`
- `Completed`
- `DeleteRequested`
- `DeleteSucceeded`
- `PermanentlyFailed`
- `DeadLettered`

它用于：

- direct read 时定位 `PhysicalPath`
- scheduler 取下一个待处理文件
- 状态迁移更新
- cleanup 查询
- 启动恢复和重建

## `quotas.db`

`quotas.db` 保存：

- 逻辑目录级配额当前计数
- 目录级限制
- 租户级配额当前计数
- 全局 quota 配置

### 结论

SQLite 的作用依然很大，但它不再是系统中唯一不可替代的真相来源。

可以这样理解：

- 文件内容真相：物理文件
- 队列状态真相：`queue.log`
- 当前查询和调度视图：SQLite 投影

## 八、metadata / quota 为什么还能重建

因为 Locus 当前设计把“内容”和“状态迁移”分开保存了：

- 内容存在 volume 上
- 状态迁移存在 `queue.log`
- 当前可查询形态存在 SQLite 投影

所以只要物理文件和 durable queue 还在，投影层就不是不可恢复的。

## 九、orphan file 恢复

所谓 orphan file，指的是：

- 物理文件真实存在
- 但是 metadata 投影丢失了

这种情况常见于：

- 物理文件写完后，进程在 metadata 异步落盘前崩溃
- SQLite 暂时不可写
- metadata write-behind 队列尚未 flush 就退出

### 恢复机制

`OrphanFileRecoveryService` 会周期性执行恢复。

它内部调用 `StorageCleanupService.RecoverAllOrphanedFilesAsync(...)`，流程如下：

1. 按租户、按 volume 扫描物理文件
2. 检查该物理路径是否已经在 metadata 投影中存在
3. 如果不存在，则根据路径重建 metadata
4. 重新应用 accepted 配额投影
5. 把文件重新以 `Pending` 状态放回队列

### 关键点

- orphan file 不会被直接删除
- 它会被恢复成一个可重新处理的正常文件

## 十、orphaned metadata 清理

和 orphan file 相反，还有另一种不一致：

- metadata 还在
- 物理文件已经没了

这种 stale metadata 会由后台 cleanup 清理掉。

### 步骤

1. `OrphanedMetadataCleanupService` 按 `OrphanMetadataCleanupInterval` 调用 scheduler 的 orphaned metadata cleanup
2. 系统确认物理文件确实不存在
3. 移除 metadata 投影
4. 扣减对应的 tenant / directory quota

这条路径用于补齐“物理文件已经消失，但投影还没清掉”的异常状态。

### 为什么单独调度

该扫描需要遍历租户的整张元数据表，在大租户上单轮可能耗时数十分钟以上。它原先位于 `BackgroundCleanupService` 的主循环内、排在完成文件物理删除之后，因此会长时间阻塞删除步骤，表现为“日志停在 orphaned metadata 扫描、卷持续增长”。

现在它作为独立后台服务运行，并带有两个约束：

- `MaxOrphanMetadataScanPerRun`：单轮扫描条数上限（默认 200000，`0` 表示不限）。达到上限即结束本轮，下一轮从保存的游标继续，不会重复扫描表头。
- 扫描顺序使用 keyset（按 `created_at, file_key` 续读）而非 `OFFSET`：每页成本恒定，且并发删除不会让后续记录被跳过。

支撑该查询的索引 `idx_files_tenant_created_at_file_key` 会在打开数据库时通过 `CREATE INDEX IF NOT EXISTS` 自动补建，升级不需要删除或重建已有数据库。

### metadata.db 的 schema 兼容矩阵

`MetadataRepository` 没有 schema 版本号，也没有迁移脚本；它在**每次打开租户数据库时**按固定顺序执行幂等 DDL：

1. `FilesTableDdl`：`CREATE TABLE IF NOT EXISTS files (...)`，建表或保持原表不动
2. `EnsureColumnExists`：补齐后续版本新增的 `completed_at`、`delete_succeeded_at`、`dead_lettered_at`
3. `FilesIndexDdl`：`CREATE INDEX IF NOT EXISTS ...`，补齐缺失索引

第 2 步必须排在第 3 步之前：索引里包含这些后加的列，顺序颠倒会在旧库上报 `no such column: completed_at`，导致连接初始化失败。

| 部署/升级场景 | 行为 |
| --- | --- |
| 全新部署（无 `metadata.db`） | 第 1 步建表，第 3 步建全部索引，一次完成 |
| 从上一版本升级（表结构已完整，缺新索引） | 第 1、2 步无操作，第 3 步只补新索引 |
| 从较早版本升级（缺后加列） | 第 2 步补列，第 3 步补索引，行数据不动 |
| 回滚到旧版本 | 多出的索引不参与旧版本的任何查询，无副作用 |

补充说明：

- 新索引只引用 `file_key`、`tenant_id`、`created_at`，这三列自最初建表就存在，因此任何历史版本的库都能成功建立该索引。
- 建索引是事务性的，进程在构建中途退出会回滚，下次打开重试；`SQLITE_BUSY/LOCKED/IOERR` 走既有的有限次退避重试，不会被判定为损坏，也不会触发备份重建。
- 大库首次打开会在持有租户数据库锁的情况下补建索引，补列本身是瞬时操作（实测 50 万行 0.01 秒）。补建耗时取决于缺多少个索引：只补本次新增的一个，193 万行实测约 6 秒；从较早版本升级需要补齐多个索引时，50 万行实测 2.77 秒，193 万行约 10 秒。需要预留与索引大小相当的磁盘空间。
- 只读挂载的 `metadata.db` 无法补建索引，会抛出只读异常（`SQLITE_READONLY (8)`）。这与既有行为一致：同一路径下补列同样无法在只读库上完成。升级前需要让元数据目录可写一次。

## 十一、SQLite 损坏时如何恢复

### metadata.db 暂时不可用与维护互斥

`SQLITE_BUSY (5)`、`SQLITE_LOCKED (6)`、`SQLITE_IOERR (10)` 以及 `IOException` 表示暂时不可用或设备暂时异常，不作为数据库损坏处理，不会因此删除、备份或重建数据库；打开连接和批量持久化都会在有限次数内退避重试。首次初始化失败时，仓库释放初始化期间创建的连接，并仅移除本次失败的连接缓存实例；后续元数据访问或后台持久化重试可以重新初始化。后台持久化失败的操作仍通过已有队列合并机制保留，数据库恢复可用后继续落库。只有 `SQLITE_CORRUPT (11)` 和 `SQLITE_NOTADB (26)` 才会触发备份与重建。

同一租户的元数据连接初始化、发布、维护驱逐与关闭，以及 `VACUUM`，共享数据库锁。优化期间需要通过 `GetDatabase()` 初始化或确认连接的访问会等待维护结束；不同租户使用独立的数据库锁。已有不访问连接的内存操作仍按原有方式执行。

### 连接与缓存生命周期

每个租户的连接、内存缓存、pending 队列和锁对象在进程生命周期内常驻，用于保证调度与配额状态的一致性；内存占用随活跃租户数量线性增长，适合租户集合相对稳定的部署。如果部署需要支持大量租户频繁上下线，应在删除租户后显式卸载对应租户（当前仓库没有自动的按空闲时间卸载路径）。journal 的 cursor、snapshot 与 `projection.deadletter.jsonl` 同样按租户存放。

FileWatcher 采用轮询扫描（不使用平台 `FileSystemWatcher`），以便在不同文件系统、网络卷和容器挂载下保持一致行为；扫描间隔由 `PollingInterval` / `DefaultPollingInterval` 控制。

需要同时持有两类锁的路径遵循“租户信号量 → 数据库锁 → Lazy 初始化”的顺序。初始化工厂不获取租户信号量，避免与持有租户信号量并等待初始化的线程形成死锁。此互斥只覆盖当前仓库实例内的维护和初始化，其他进程造成的 SQLite 锁仍通过上述暂时不可用路径处理。

数据库损坏恢复由两个服务协同完成：

- `DatabaseHealthCheckService`
- `DatabaseRecoveryService`

## 启动时健康检查

应用启动时，`DatabaseHealthCheckService` 会：

1. 等待其他服务初始化完成
2. 检查所有租户的 `metadata.db` 和 `quotas.db`
3. 识别损坏数据库
4. 在配置允许时自动触发恢复

## metadata.db 重建顺序

当某个租户的 `metadata.db` 损坏时，恢复顺序如下：

1. 获取该租户的独占 rebuild 锁
2. 备份损坏数据库文件
3. 优先尝试从 snapshot + `queue.log` 回放恢复 metadata
4. 如果 queue-based recovery 不足以恢复：
   - 回退到扫描物理文件
   - 重新构造 metadata
   - 状态统一按 `Pending` 恢复

### queue-based 恢复的意义

如果 durable queue 是完整的，那么 metadata 投影可以不依赖旧 SQLite，直接从日志重建。

## quotas.db 重建顺序

当某个租户的 `quotas.db` 损坏时，恢复顺序如下：

1. 获取该租户的独占 rebuild 锁
2. 备份损坏数据库文件
3. 优先从当前 metadata 投影聚合出目录和租户计数
4. 如果 metadata 为空且 queue 可用：
   - 先尝试通过 queue 恢复 metadata
5. 如果 metadata 仍然不可用：
   - 回退到扫描物理目录统计文件数量
6. 如需修复 quota 漂移，可在维护窗口显式执行 quota reconciliation

## 恢复流程图

```mermaid
flowchart TD
    A["应用启动"] --> B["DatabaseHealthCheckService"]
    B --> C{"数据库是否健康"}

    C -->|"是"| D["正常启动"]
    C -->|"否"| E["DatabaseRecoveryService"]

    E --> F["重建 metadata.db"]
    F --> G["优先使用 snapshot + queue.log 回放"]
    G --> H{"恢复结果是否足够"}
    H -->|"是"| I["metadata 投影恢复完成"]
    H -->|"否"| J["回退为物理文件扫描恢复"]

    I --> K["重建 quotas.db"]
    J --> K
    K --> L["优先从 metadata 投影聚合 quota"]
    L --> M{"metadata 是否不足"}
    M -->|"是"| N["回退为物理目录扫描统计"]
    M -->|"否"| O["写回 quota 投影"]

    N --> O
O --> P["按需执行手动 quota reconciliation"]
```

## 十二、进程崩溃但数据库没坏，怎么补偿

这和“SQLite 损坏”不是一回事。

这种场景通常是：

- 物理文件已经写成功
- 但 metadata 还没完全 flush 到 SQLite
- 进程突然退出

这时数据库文件本身不一定坏，但投影可能不完整。

### 解决方式

系统通过两条补偿链路处理：

1. orphan file recovery
   - 修复“磁盘上有文件，但 metadata 没了”

2. orphaned metadata cleanup
   - 修复“metadata 还在，但磁盘文件没了”

也就是说，Locus 当前不只考虑“数据库损坏怎么恢复”，还考虑“投影不一致怎么自动收敛”。

## 十三、后台服务总览

### `QueueEventProjectionService`

- 回放 `queue.log`
- 更新 metadata / quota 投影
- 维护 cursor
- 保存 snapshot
- 可选压缩 journal

### `BackgroundCleanupService`

- 清理已完成文件
- 回收处理超时文件
- 清理永久失败文件
- 删除损坏数据库遗留备份文件
- 优化 SQLite 文件空间

### `OrphanedMetadataCleanupService`

- 清理失效 metadata（物理文件已不存在的投影）
- 独立调度，避免长时间扫描阻塞完成文件的物理删除

### `OrphanFileRecoveryService`

- 扫描没有 metadata 的物理文件
- 重建 metadata
- 把文件放回 `Pending`

### `DatabaseHealthCheckService`

- 启动时检查 SQLite 是否损坏
- 必要时自动触发重建

## 十四、推荐的整体理解方式

理解当前 Locus 架构时，最推荐用下面这套心智模型：

- 物理文件层负责保存真实内容
- `queue.log` 负责保存队列状态迁移事实
- SQLite 负责保存当前可查询、可调度、可恢复的投影
- 内存层负责让热路径足够快

换句话说：

- 内容真相在 volume
- 队列真相在 `queue.log`
- 当前运行视图在 projection

## 十五、补充说明

- direct read 依赖 metadata 投影来定位物理文件
- 处理成功后并不会立刻删除文件，而是进入独立的 durable delete 阶段
- 进程崩溃可能导致内存投影丢失，但 orphan recovery 和 queue replay 会帮助系统收敛
- SQLite 仍然非常重要，只是它的定位已经从“唯一真相”转成了“核心投影层”
