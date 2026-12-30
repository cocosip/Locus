# Locus 海量文件存储优化章程

> 状态为提案，尚未实现，仅用于工程讨论。

## 范围与角色

- Codex 负责设计、验证与独立审查；dsh（zhc-opencode/deepseek-v4.1-flash high）负责实现。
- 范围限定在元数据投影、配额、快照与重建链路。代码保持 C# .NET Standard 2.0 至 net10 可构建，启用 nullable。
- 每个阶段合并前由 Codex 复核，测量结果不能替代正确性。本路线图不承诺时间点。

## 样本观测（非目标值）

| 来源 | 观测 | 含义 |
|---|---|---|
| Windows | 两轮 10M 冷数据加 100 热数据。快照生成 92.84/197.94s，删除一条后差量恢复 4.92/6.17s，空库重建 251.76/390.57s。峰值进程约 93MiB，快照生成 4.82GB，journal 为空，路径为合成路径。 | 快照生成与空库重建成本高，且两轮差异明显。 |
| openEuler | 1M 加 100 热数据，删除一条后差量恢复 1.60s，空库重建 35.48s。 | 单机样本，只作对照。 |
| Windows | 独立 1M 不同目录均 count=1，tenant 1M 对账为 5.03s/4.60s。 | 没有覆盖缓存频繁换入换出，不能当作缓存抖动证据。 |

表中数据是环境样本观测，不是目标值或 SLA；目标值在各阶段以提议值单列，须经评审。上述硬件与负载不同，不能据此设定 SLA。必须先固定环境，再比较优化结果。

核心不变量是不丢失、无重复效应（允许重试）。提交前保持旧状态；提交后保留 pending，且 pending 仅在配额与游标应用完成前存在，完成后按完成标识清除；重复重启必须收敛且不留下过期标记。默认语义为最终一致，不为速度修改持久化默认值或跳过校验。

## 阶段与依赖

| 阶段 | 主题 | 依赖 |
|---|---|---|
| 0 | 测量与故障基线 | 起点 |
| 1 | 可靠性与恢复 | 阶段 0 |
| 2 | 低风险全量重建 | 阶段 1 |
| 3 | 快照格式决策 | 阶段 2 |
| 4 | 重启增量 | 阶段 3 |
| Q | 分页与缓存上限 | 阶段 1，与阶段 2 至 4 并行 |
| F | 文件系统规模验证 | 阶段 0 后并行准备，全部阶段完成后作最终门槛 |

### 阶段 0 测量与故障基线

**交付物**

1. 扩展 `metadata-cold-start-memory --projection-roundtrip`，拆分并记录 parse、stage、diff、publish 与 index、checkpoint、quota、validation 各阶段。
2. 在相同硬件、代码版本和同一份数据上做 3 组以上独立配对，baseline 与 candidate 成对使用同一份数据，报告中位数与范围，同时记录 CPU、峰值内存和写路径 p95。
3. 加入完整逻辑校验：流式归一化后的有序 key 与字段、按 tenant 与 dir 的计数、cursor lag、空库与非空库重放。
4. 写放大定义为所有文件级写入字节（含 TEMP、WAL 与 checkpoint）之和除以恢复的未压缩逻辑字节数，区别于同时峰值磁盘占用；同时记录 db、TEMP、WAL 与 snapshot 的峰值磁盘占用。
5. 增加故障注入点，覆盖提交前、元数据写入后、配额写入后、游标写入后、确认前。用真实子进程停止，执行两次重启，验证恢复收敛、无残留 pending 且无重复效应（允许重试）。
6. 第一批改动只增加测量和参考校验，不改变行为。
7. 保留 100k 合成路径的复现命令，不传 `--root`。

```powershell
dotnet run -c Release --project tests/Locus.Benchmarks -- metadata-cold-start-memory --cold 100000 --hot 100 --projection-roundtrip
```

**验收门槛** 同环境可重复跑通；baseline 与 candidate 使用同一份数据成对测量。故障矩阵不丢失、无重复效应（允许重试）。提交前恢复旧状态；提交后 pending 仅在配额与游标应用完成前保留，并按完成标识清除；重复重启收敛且无残留 pending。阶段 0 记录可复现失败，所需修复必须在阶段 1 完成并通过验证后，才允许启用任何性能路径。缺省临时路径可生成并清理。目标数字均为提议值，结果只作基线，不据此承诺 SLA。

**失败与回滚** 只修测量脚本和参考校验。若引入产品行为变化，回退该改动，不合并。

### 阶段 1 可靠性与恢复

**交付物**

1. 保留已有的完成标识与 pending 语义；加固 `projection_pending`，加入幂等完成标识、单调 generation，拒绝过期游标，防止重复完成和旧游标推进。pending 仅在配额与游标均应用完成前保留，完成后按完成标识清除；重复重启必须收敛且不留下过期标记，不重复施加效应（允许重试）。
2. 启动恢复必须在对外可见的配额执行与压缩之前完成；按 tenant 对未解决的 pending 设闸门，不阻塞无关 tenant。
3. 配额预留归所有者，只有所有者能创建、释放或确认，其他路径不得代为完成；瞬态预留仅对同一所有者有效。
4. 保持默认最终一致。若业务要求严格原子，必须单独决策，把权威元数据、配额和游标放入同一个 SQLite 事务，覆盖所有写入路径。JSON 游标和 `quotas.db` 仅作派生数据，须包含迁移与对账、降级闸门，不能声称 WAL 下 ATTACH 多库事务原子。
5. 不为提升速度改变持久化默认值。配额库在 JournalMode=OFF 时使用 SQLite 的 DELETE 日志模式保障事务回滚，其他连接不据此推断断电安全。

**验收门槛** 幂等、并发写入、故障重启、旧游标和所有者隔离测试通过。不丢失、无重复效应（允许重试），提交前保持旧状态；提交后 pending 仅在配额与游标应用完成前保留并按完成标识清除，重复重启收敛且无残留 pending。按 tenant 对未解决 pending 设闸门，不阻塞无关 tenant。不承诺当前磁盘格式永远不变，旧快照保持可读；格式变化须显式决策并保留迁移与回读。阶段 0 记录的可复现失败必须在阶段 1 完成修复并通过验证，之后才允许启用性能路径。

**失败与回滚** 回滚时先停止写入者，再 drain/reconcile pending；pending 未清空或未对账完成前禁止降级到旧版本。发现旧写入者仍在运行则禁止切回旧版本。

### 阶段 2 低风险全量重建

**交付物**

1. 先剖析空目标重建路径。`_insertAll` 已跳过 diff，但仍经过 TEMP 与主库插入，确认时间与写入主要落在哪一段。
2. 复用现有 `FileUpsertCommand`，不新建写入命令；重点优化类型转换、序列化与参数绑定等，其他语义保持不变。
3. 仅在私有新库试验延迟创建的非唯一二级索引，完成后运行包含索引的完整校验。
4. 只有测到明确瓶颈才评估影子发布。影子库放在同一文件系统上的私有路径，完成包含附属文件的 WAL checkpoint，drain 写入并关闭旧文件句柄；切换前完成完整校验，新旧 generation 通过崩溃安全清单切换并附带 pending 交接，验证通过前保留旧 generation。新库产生更新写入后不得盲目切回旧库，回滚需要重放；验证失败且尚无更新写入时可切回当前 staging 并清理未完成的新文件。

**验收门槛** 相对阶段 0 基线，空库重建中位数下降至少 25%、写放大下降至少 20%，TEMP 峰值不得变差，写路径 p95 回退不超过 5%；以上均为提议目标，须经评审。校验不得有捷径，索引也必须校验。达不到门槛就停在已验证选项，不强行推进。

**失败与回滚** 常规优化单独回退。影子发布保留旧 generation，验证失败切回当前 staging 并清理未完成的新文件；新库已有更新写入时不得盲目切回旧库，回滚需重放。禁止用关闭校验或放宽持久化换取数字。

### 阶段 3 快照格式决策

**交付物**

1. 快照 v2 作为显式选择，支持新旧格式双读并保持旧 JSON 可读，同时在影子路径比较结果。
2. 原型采用分块清单，包含 schema、tenant、generation、cursor、counts、lengths 和每块哈希。
3. 解析和解压必须有边界，以原子方式最后发布清单。损坏必须拒绝，压缩与回滚都要保留 baseline 加 journal 的安全基线。
4. Journal 压缩在回滚窗口内必须保留较旧的可用快照与完整重放后缀；只有范围完整时才允许回退到旧快照，否则走完整回退。
5. 对比纯文本块与压缩块，只有端到端收益明确才启用。启用前默认格式不变，不做静默迁移。
6. 严格完整性模式下仍保留整文件哈希。单靠清单不能消除全量扫描，也不能宣称读取成本必然下降。

**验收门槛** 旧快照可读（包括旧 JSON），影子比较一致，截断、损坏、越界和原子发布中断测试通过。只有端到端时间、内存、磁盘和写放大均经评审接受，才允许显式启用 v2。默认关闭。

**失败与回滚** 失败时保持或切回旧 JSON 路径。保留 baseline 与 journal，清理未完成清单，禁止读取半发布文件。

### 阶段 4 重启增量

**交付物**

1. 建立持久化的变更键跟踪，每个写入者在同一个元数据事务中记录原始镜像（UPDATE/DELETE 的变更前内容）或缺失墓碑（新插入键的 absent tombstone），使重启能按游标拼接增量。
2. 设计上限和失效路径。遇到绕过跟踪的外部写入、缺口、generation 变化、溢出或校验未覆盖的变更，必须作废增量并回退完整路径。
3. 当前触发器为每连接 4096 键和 8MiB，且仅连接内可见。持久增量不能建立在这个边界上，必须明确跨连接和重启后的可见性。
4. 区分数据库差异比较与完整快照校验，两者不能混用结论。
5. 部分校验若被提出，必须先明确可信且不可变的存储设计决策。默认模式仍拒绝同大小、同时间戳但内容损坏的文件。
6. 为重启收益和写入开销增加测试，以阶段 0 基线判断是否值得启用。

**验收门槛** 增量拼接在重启、缺口、溢出和外部写入下都不漏键、无重复效应（允许重试），损坏文件仍被拒绝。示例提议门槛：重启单变更中位数快于完整回退路径，写入 p95 不劣于 +5%；校验未覆盖的变更一律回退完整路径。写入开销和重新加载收益必须成对报告并经评审，未达成就保持增量关闭。

**失败与回滚** 关闭增量路径，退回完整快照或全量重建。跟踪数据可保留或清理，但不能让半截增量参与校验。

### 阶段 Q 分页与缓存上限

阶段 Q 在阶段 1 之后启动，与阶段 2 至 4 并行。

**交付物**

1. 为配额目录行分页 API 提供稳定 keyset 游标，支持取消，并在同一快照视图中返回一致结果。保留 `GetAllAsync` 的显式物化语义，不偷偷改成流式。
2. 为干净的 `DirectoryQuotaManager._states` 和仓储缓存设置上限。
3. 不允许驱逐脏数据、预留中的条目、被固定的条目或等待者，防止同一键出现重复状态，并在压力下施加背压。
4. 用 1M 个不同目录加热点键，执行 3 轮并发 flush 与 rebuild，验证有上限且无漂移。

**验收门槛** 游标稳定，取消及时，结果一致，缓存有界。3 轮后计数无漂移，没有重复状态和丢失写入，`GetAllAsync` 行为不变。

**失败与回滚** 回退到受限直读路径或关闭新增缓存层，保留旧的全量物化行为。不得以驱逐脏状态换取内存数字。

### 阶段 F 文件系统规模验证

阶段 F 在阶段 0 后并行准备，作为所有阶段完成后的最终门槛。

**交付物**

1. 准备实体文件规模测试，覆盖 10k、100k、1M 和 10M。10M 仅在容量和 inode 余量充足、隔离目录、哨兵文件和清理方案齐备时执行。
2. 覆盖扁平与分片布局、扫描、删除、失败处理、非空 journal、中途中断、权限不足和磁盘耗尽隔离测试。
3. 在 Windows 与 openEuler 上执行矩阵。Linux 侧在空间不足时不得宣称 10M 结果。

**验收门槛** 全部规模测试可重复清理，故障后 journal 与元数据一致，权限和空间错误被隔离且不破坏已有数据。Codex 在每次合并前复核设计与独立审查意见，验证构建、net8、net9、net10 测试并保留证据。未通过最终门槛前不发布规模化结论。

**失败与回滚** 资源不足或环境不隔离时不运行 10M 用例，只记录容量限制。测试失败回滚对应实现，不删除现场证据，不放宽断言。

## 主要文件映射

除 `tests/` 开头的仓库根路径外，下表路径均相对于 `src/Locus.Storage`。

| 阶段 | 主要文件 |
|---|---|
| 0 | `tests/Locus.Benchmarks/MetadataColdStartMemoryCommand.cs`、`tests/Locus.Benchmarks/MetadataColdStartMemoryCommand.ProjectionRoundtrip.cs` 与对应基准测试 |
| 1 | `Data/MetadataRepository.ProjectionCompletion.cs`、`QueueEventProjectionService.Completion.cs`、`QueueProjectionMetadataState.cs`、`Data/DirectoryQuotaRepository.ProjectionCounts.cs`、恢复与写入存储实现 |
| 2 | `Data/MetadataRepository.ProjectionRebuild.cs`、`Data/MetadataRepository.ProjectionSparse.cs`、`Data/MetadataRepository.cs` |
| 3 | `ProjectionSnapshotReader.cs`、`IProjectionSnapshotSource.cs`、`Data/MetadataRepository.ProjectionSnapshot.cs`、`QueueEventProjectionService.SnapshotDigest.cs` |
| 4 | `Data/MetadataRepository.ProjectionBaseline.cs`、`Data/MetadataRepository.ProjectionSparse.cs`、`QueueEventProjectionService.cs`、`FileQueueEventJournal.cs`、`QueueEventJournalOptions.cs` |
| Q | `DirectoryQuotaManager.cs`、`Data/DirectoryQuotaRepository.cs`、`Data/DirectoryQuotaRepository.ProjectionCounts.cs`、`IQuotaProjectionMaintenanceStore.cs`（不含元数据分页） |
| F | `tests/Locus.Benchmarks` 中的离线压力用例；`tests/Locus.Storage.Tests` 与 `tests/Locus.FileSystem.Tests` 仅保留小型回归用例 |
