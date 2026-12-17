# curvine-csi 内部重构实验方案

> 状态：Phase 0、Phase 1a/EXP-001、Phase 1b/EXP-002、Phase 2/EXP-003、Phase 3/EXP-004（含补充验证 EXP-004S 与合并前门禁 EXP-004M）与 Phase 4 前置技术验证 EXP-004G 已通过；Phase 4/EXP-005 已按窄范围完成并通过（FUSE 启动就绪轮询与 Reconciler 节奏可配置，不引入异步投影/本地 journal/Secret schema 变更/GC 条件放宽）；Phase 5/EXP-006 已完成 embedded 模式 CSI 编排 FUSE 热重启（D2：本地控制面/CLI、精确目标解析、并发去重、后继接管与 Secret PID 同步）；Phase 6 前置项 P2-1/EXP-007 已完成能力声明一致性修复（移除未实现的 volume expansion 声明）；P2-4/EXP-008 已完成 D1 热重启接管/失败回退结构化日志与 L3-15 D1 硬断言；Phase 6 剩余项/EXP-009 已完成 HealthChecker 周期可配置与挂载感知恢复、probe 单飞有界与 controller HA 能力面落地（单节点 leader failover 验证，默认仍单副本）
> 初始保存点：`da827bcce911d25cd6a0852c6d1e91f26bcc676d`（tag：`csi-stability-savepoint-r4`）
> 基线分支：`feature/csi-stability`（保持指向保存点，不随实验推进）
> 实验分支：`exp/csi-internal-refactor`（按阶段小步提交，可随时回退）
> 工作范围：所有代码、测试与记录均位于 `project/curvine-csi` 下

## 1. 目标

在**保持上下游状态与对外契约不变**的前提下，仅对 CSI 驱动内部进行结构性重构，使节点侧挂载生命周期、状态管理和恢复逻辑不再依赖脆弱的参数解析、进程偶合和隐式全局状态，提升 embedded 模式下的稳定性与可恢复性。

重构定位为可回退的实验：每个阶段有独立提交、独立实验记录、独立验收门；任何阶段未通过验收即停在上一保存点，不把未验证的结构变更推进到主线。

## 2. 不可变约束

| 类别 | 约束 |
| --- | --- |
| 外部对象 | 不变更 PV/PVC、StorageClass、CSI Secret 名称与字段结构、CSIDriver 注册信息 |
| CSI 接口 | 不改变已实现的 CSI RPC 语义与错误码约定；清理失败不得伪装成功 |
| 挂载布局 | 不改变 Curvine FUSE 参数、`fs-path` / `curvine-path` 语义、节点挂载点路径规则 |
| 控制面 | 继续兼容 external-provisioner / external-attacher / livenessprobe 的现有协作方式 |
| 恢复契约 | 继续遵守 B1：允许有界中断并经重建存量工作 Pod 恢复；数据不丢不损坏、无重复 FUSE/挂载/状态、无孤儿、无需人工清理 |
| 热重启 | 计划内 `SIGUSR1` 热重启仍要求同 Pod 不重建、不 restage、无重复 FUSE、PID 与状态同步 |
| 后端故障 | 后端短暂不可用或应用层 EIO 不得直接判 stale 或触发破坏性清理 |
| 模式边界 | embedded 为主线；standalone 仅保留存量兼容与历史证据，不新增能力 |

## 3. 文档地图

| 文档 | 内容 |
| --- | --- |
| [design.md](./design.md) | 长期架构判断、CSI-only 分层设计、模块边界与前置技术验证 |
| [roadmap.md](./roadmap.md) | 分阶段计划、P1-4/P1-5 落点、验收门、提交与回退策略 |
| [risks.md](./risks.md) | 重构代价、性能影响、行为与上下游语义风险及缓解措施 |
| [contract-inventory.md](./contract-inventory.md) | 上下游契约、能力矩阵、Secret/路径 golden、容量并发基线、已知缺陷与 Go/No-Go 门槛 |
| [experiments/README.md](./experiments/README.md) | 实验报告留存规范、目录约定、对照指标与执行流程 |
| [experiments/INDEX.md](./experiments/INDEX.md) | 实验总索引，按时间追溯每次实验与结论 |
| [experiments/runs/EXP-000-baseline-r4/](./experiments/runs/EXP-000-baseline-r4/README.md) | 重构前 r4 基线快照与原始报告 |
| [experiments/runs/EXP-001-p1-5-static-pv-cleanup/](./experiments/runs/EXP-001-p1-5-static-pv-cleanup/README.md) | Phase 1a：P1-5 静态 PV 清理、Stage 引用与精确查找 |
| [experiments/runs/EXP-002-p1-4-sidecar-alignment-l1-04/](./experiments/runs/EXP-002-p1-4-sidecar-alignment-l1-04/README.md) | Phase 1b：P1-4 provisioner 版本对齐、attacher 清理与 L1-04 故障域口径 |
| [experiments/runs/EXP-003-low-risk-core-refactor/](./experiments/runs/EXP-003-low-risk-core-refactor/README.md) | Phase 2：不透明查找、per-mount 串行化、FuseSupervisor、清理错误语义与懒初始化 |
| [experiments/runs/EXP-004-conservative-reconciler/](./experiments/runs/EXP-004-conservative-reconciler/README.md) | Phase 3：保守 Reconciler、状态快照校验、Secret 409 重试、结构化清理日志与后台停止 |
| [experiments/runs/EXP-004-conservative-reconciler/supplement-cluster-soak/](./experiments/runs/EXP-004-conservative-reconciler/supplement-cluster-soak/README.md) | Phase 3 补充（EXP-004S）：集群级孤儿挂载注入 L2-13 与 600s 空载 soak L2-14 |
| [experiments/runs/EXP-004-conservative-reconciler/merge-gate-helm-regression/](./experiments/runs/EXP-004-conservative-reconciler/merge-gate-helm-regression/README.md) | Phase 3 合并前门禁（EXP-004M）：镜像 r8、Helm chart 打包安装与 L0～L3/E4 全量回归 |
| [experiments/runs/EXP-004G-phase4-preflight-g2-g4/](./experiments/runs/EXP-004G-phase4-preflight-g2-g4/README.md) | Phase 4 前置技术验证（EXP-004G）：G-2 hostPath 传播时序与 G-4 状态丢失/陈旧收敛 |
| [experiments/runs/EXP-005-fuse-readiness-reconciler-tuning/](./experiments/runs/EXP-005-fuse-readiness-reconciler-tuning/README.md) | Phase 4 窄范围（EXP-005）：挂载恢复/Secret/reconciler 基线、FUSE 启动就绪轮询、Reconciler 节奏 env 可配 |
| [experiments/runs/EXP-006-csi-orchestrated-fuse-hot-restart/](./experiments/runs/EXP-006-csi-orchestrated-fuse-hot-restart/README.md) | Phase 5（EXP-006）：CSI 编排触发 FUSE 热重启（D2 本地控制面/CLI、目标校验、并发去重、后继接管与状态同步） |
| [experiments/runs/EXP-007-remove-unimplemented-volume-expansion-capability/](./experiments/runs/EXP-007-remove-unimplemented-volume-expansion-capability/README.md) | Phase 6 前置项（EXP-007）：P2-1 移除未实现的 `VolumeExpansion_OFFLINE` 声明，L0-12 变为硬断言 PASS |
| [experiments/runs/EXP-008-d1-hot-restart-observability/](./experiments/runs/EXP-008-d1-hot-restart-observability/README.md) | Phase 6（EXP-008）：P2-4 补齐 D1 热重启接管/失败回退结构化事件（requestID/mountKey/卷/旧新 PID/耗时/结果），L3-15 D1 变为硬断言 PASS |
| [experiments/runs/EXP-009-healthcheck-probe-controller-ha/](./experiments/runs/EXP-009-healthcheck-probe-controller-ha/README.md) | Phase 6 残余项（EXP-009）：HealthChecker 可配置周期与挂载感知恢复、probe per-mount bounded singleflight、controller HA（leases RBAC/leader election/PDB/拓扑分布/滚动策略）能力面与单节点 failover 验证 |

## 4. 当前基线事实

- 已修复并回归通过：P0-1、P0-3、P1-1、P1-2、P1-3，P0-2 随 P1-1 修复并在强化 L2-12 复跑通过；P2-2 部分修复；P2-1 已由 EXP-007 修复并通过 L0-12（7/7）与 L0 全量（12/12）。
- 恢复契约 B1 已定标；基线 EXP-000（镜像 `127.0.0.1:5000/curvine-test/runtime:c67bcba7-r4`）下 embedded 主线 E4-00～E4-08 全量回归通过。
- 已修复并通过 Phase 1a（EXP-001，镜像 `c67bcba7-r5`）：P1-5 静态 PV 清理、Stage-only 引用的 Stage→Unstage 登记与共享引用精确查找；单测、L0-06/L0-11、E4-04/E4-06 通过。
- 已完成 Phase 1b（EXP-002，镜像 `c67bcba7-r5` + provisioner `v5.0.1`）：P1-4 仓库 `deploy/deployment.yaml` 与渲染脚本对齐 external-provisioner `v5.0.1`（本地镜像映射）；移除无职责的 `csi-attacher`；L1-04 验收改为 controller Pod 故障域口径（sidecar 随主容器断连按预期退出并恢复、服务收敛、存量卷读写与状态一致、清理无孤儿）；46 项 harness 单测与 L1-01～L1-04、L1-11 通过。
- 已完成 Phase 2（EXP-003，镜像 `c67bcba7-r6`）：不透明 `volumeID` 查找接口、per-mount 生命周期串行化与跨 mount 并发、Secret 写入不阻塞状态读且失败回滚、FuseSupervisor 统一进程身份、清理失败返回可重试错误并保留所有权、unary interceptor panic 恢复、controller/node/PV 懒初始化；23 个新增单测与全量单测通过，L0/L1/L2-12/L3 子集/E4-00～E4-08 通过，内嵌基线容量字节不变，跨 mount 启动并发由 1 提升至 8，Secret 写期间状态读不再阻塞。
- 已完成 Phase 3（EXP-004，镜像 `c67bcba7-r7`）：`NewMountState` fail-closed 与快照结构校验、Secret `UpdateSecretData` 409 重试、保守协调器（权威 Secret 快照对账、内存/Secret 不一致 skip_stale、30s 周期 + 2 轮稳定窗口、活跃锁 skip_busy、仅清理 staging 基目录下零引用挂载与无状态 runtime orphan、清理失败保留观察重试、结构化事件日志）、HealthChecker/FuseManager/nodeService 后台停止与 Driver.Stop 收尾；18 个新增单测与 `-race` 通过，L0/L1/L2-12/L3 子集/E4-00～E4-08 通过，补充 L2-01/L2-02 验证 Secret 丢失/陈旧读保守跳过与重建路径，回归后无残留；内嵌容量字节与并发指标未退化。EXP-004S 补充完成集群级验证：54 项 harness 单测通过，L2-13 真实 FUSE 零引用状态挂载与 runtime orphan 注入后均在稳定窗口（pending→ok）自动清理、staging 基目录外挂载不触碰、引用中 baseline 不受影响；L2-14 600s 空载 soak（39 样本）FUSE/mount/state 计数恒为 1、PID 稳定、数据读写正常、无泄漏和残留。
- 已完成合并前门禁（EXP-004M，镜像 `c67bcba7-r8` + Helm chart `0.2.0-alpha`）：Helm lint/package/install 成功（release `curvine-csi` deployed，controller/node 3/3 Running）；harness 54 单测、Go `pkg/csi` 单测与 L0/L1/L2/L3/E4 全量回归与已知基线一致，L2-13/L2-14 PASS，回归后无残留；Helm 本地适配（controller 独立 `mountMode`、移除无职责 attacher、补充 FUSE 基目录 env、移除未实现 metrics 端口、`preStop rm -f`）位于工作区 `env/helm/curvine-csi`。
- 已完成 Phase 4 前置技术验证（EXP-004G，镜像未变更 `c67bcba7-r8`）：G-2 PASS（hostPath/Bidirectional 下 setup 最大 1.556s、teardown 最大 2.943s，因果顺序成立、host/node/Pod 可见、无残留，满足 `T_recover=120s`）；G-4 PASS（集群外部 stale/Secret 删除/快照损坏均保守跳过或 fail-closed、存量 Pod/FUSE PID 不变、I/O 持续，下一次 mutation 约 8.2s 恢复全量快照；Go 矩阵 24 项含 `-race`、harness 57 项单测通过）。决策：保留同步 Secret 权威与保守 reconciler，不引入异步投影/本地 journal；Phase 4/EXP-005 已按窄范围单独评审后启动。
- 已完成 Phase 4 窄范围（EXP-005，镜像 `c67bcba7-r9`，代码 `592a8fb`）：基线测得 FUSE 启动固定 500ms 为主导延迟（workers=1 `506.24ms`、workers=8 `509.94ms`），改为总 5s 内按 50ms 轮询 `verifyMountPoint` 后快路径 `1.56ms`/`2.41ms`（单测快路径 `313.5µs`），验证失败仍 kill+Wait+清理挂载点、验证调用挂起保留旧行为 warning；reconciler 新增 `RECONCILE_INTERVAL`（默认 30s、最小 1s）与 `RECONCILE_GRACE_RUNS`（默认 2、最小 1），非法值回退默认，清理条件不变。集群验证 `RECONCILE_INTERVAL=15s` 下 L2-13 清理 `25.35s`（默认回归 `54.62s` 与 EXP-004M `55.21s` 一致）；Go 全量 `8.613s`、race 子集 `1.761s`、harness 57 项通过；L0/L1/L2/L3/E4 全量回归与已知基线一致（`pod_recreated_count=1` 仅 E4-08 fuse-abort B1 重建，`T_recover=120s` 内，零残留）。多挂载恢复（`max_concurrent_spawns=1`）、Secret 快照写入与 reconciler 单轮扫描 1000 规模均为毫秒级且量级不变，未改对应路径；明确不引入 Secret 异步投影、节点本地 journal/cache、Secret schema/分片/写顺序变更与 GC 清理条件放宽。
- 已完成 Phase 5（EXP-006，镜像 `c67bcba7-r10`，基线 `aae90d1`）：embedded node plugin 新增本地 Unix HTTP 控制面（`CSI_CONTROL_SOCKET`，默认 `/tmp/curvine-csi-control.sock`，0600/目录 0700）与 `/opt/curvine/csi hot-restart` / `hot-restart-status` CLI；按 `volumeId`/`mountKey`/`mntPath`（可选 `clusterId`）精确解析挂载，缺失返回 `not_found` 且零副作用，非法/歧义/越界返回 `invalid`；同挂载进行中请求共享 `operationId` 去重，`wait=false` 返回 `triggered`，最近 64 条操作可按 `operationId` 查询；`FuseManager.HotRestart` 在 per-mount lifecycle 锁内校验挂载/唯一活进程/argv、发 `SIGUSR1`、等待旧进程退出与唯一后继、校验 mounted table/argv 后 `Supervisor.Adopt` 并同步 Secret PID。Go 全量 `8.727s`、定向 race `1.780s`、harness 66 项单测通过；L3-13 D2 语义 20/20、L3-15 8/8（D2 日志检查从 OBSERVE 提升为硬断言）、L3 全量（L3-01/02/06/13/14/15 PASS，L3-03 standalone SKIP）、E4-07 后端中断 + D2 组合（old 2802→new 2871、0.105s、无 Pod 重建/restage）通过；全量 L0/L1/L2/E4 回归与基线一致（L0-12 已知 P2-1、L1/L2 预期 SKIP、E4-00～E4-08 全 PASS，回归后无活跃 CSI 残留）。standalone 不启用 D2，未改 Secret schema/挂载布局/CSI gRPC 语义。
- 已完成 Phase 6 项 P2-4（EXP-008，镜像 `c67bcba7-r12`，代码 `869ee11`）：新增 `fuse_hot_restart_log.go` 与 `phase6_d1_observability_test.go`，D1 直接 `SIGUSR1` 的 `handleProcessExit`/`MountReady`/`StartFuseProcess` 复用路径输出结构化 klog `HotRestart:` 事件（`trigger=D1`，含 requestID/mountKey/mntPath/clusterID/volumes/oldPID/newPID/elapsed/action/result/sig，失败附 error），同一 `requestID` 关联接管成功、状态同步失败、无后继回退与状态清理失败；采用结构化 klog 事件，不新增 Kubernetes EventRecorder 依赖。Go 全量 `8.645s`、定向 race `1.126s`、harness 67 项通过；Helm release revision 7 部署 controller/node 3/3 Running；L3-15 D1 8/8 硬断言 PASS（oldPID 24→newPID 88、requestID 关联、Secret `fuse-pid` 校准 88）、L3 全量默认 D2 回归 PASS（L3-01/02/06/13/14/15 PASS、L3-03 SKIP），回归后无活跃残留。
- 已完成 Phase 6 残余项（EXP-009，镜像 `c67bcba7-r13`，代码 `ca38b3f`）：`HEALTH_CHECK_INTERVAL` 可配置（默认 30s、最小 1s、非法回退），HealthChecker 对活进程调用 `mountReadyForReuse`，仅 mount table 确认未挂载或 probe 返回明确 `ENOTCONN`/`ENOENT`/`EBADF` 时在 per-mount lifecycle 锁内 `recoverUnusableMount`（停止 daemon、移出进程 map、持久化 PID 清 0、保留卷引用），`EIO`/超时/mountinfo 读取失败只 warning 不误杀；`probeFuseMountRoot` 改为 per-mount bounded singleflight（每 mntPath 最多 1 个悬挂 stat goroutine，共享 in-flight 结果，完成后清表项）；controller 增加 leases RBAC（静态清单与 Helm chart），Helm chart 支持 `controller.leaderElection`/`replicas`/PDB（`replicas>1` 时 `minAvailable=1`）/topologySpreadConstraints（hostname/`ScheduleAnyway`）/RollingUpdate `maxUnavailable=0/maxSurge=1` 及 `node.healthCheckInterval`。Go 全量 `8.871s`、定向 race `1.232s`、harness 67 项；r13 镜像与 Helm 默认部署 revision 10（replicas=1、leaderElection=false）；revision 9 以 2 副本 + leaderElection 验证 leader 强删后 21.35s 租约切换、切换后 PVC 创建/删除与数据读写正常、PDB ALLOWED DISRUPTIONS 1；单节点环境未验证跨节点反亲和/节点故障切换。
- 已完成 Phase 6 项 P2-1（EXP-007，镜像 `c67bcba7-r11`，代码 `08b07d9`）：`GetPluginCapabilities` 移除未实现的 `VolumeExpansion_OFFLINE`，仅保留 `CONTROLLER_SERVICE`；`ControllerGetCapabilities`/`NodeGetCapabilities` 不变，`ControllerExpandVolume`/`NodeExpandVolume` 保持 `Unimplemented`（不实现 volume expansion、无 `csi-resizer`、StorageClass `allowVolumeExpansion: false`）。Go 全量 `8.828s`、定向 race `1.070s`、harness 66 项通过；Helm release revision 6 部署 controller/node 3/3 Running；L0-12 7/7 PASS（由已知缺陷基线提升为硬断言）、L0 全量 12/12 PASS，回归后无活跃残留。本轮仅定向复跑 Go/harness/L0，未重复运行 L1/L2/L3/E4（最近全量基线为 EXP-006）。
- 尚未修复/后续阶段处理：
  - **P1-4 / controller HA 残余**：controller HA 能力面已由 EXP-009 落地（leases RBAC、Helm 可选 leader election、`replicas>1` PDB、默认 topologySpreadConstraints、RollingUpdate `maxUnavailable=0/maxSurge=1`），并在单节点 k3s 以 2 副本验证 leader election 与 leader failover；默认仍保持 `replicas=1`、`leaderElection=false`。跨节点反亲和/节点故障切换/多节点滚动更新窗因单节点环境未验证；sidecar 断连退出仍是既定行为，不在 CSI 进程内规避。
  - **Phase 6 残余**：已清零。`HealthChecker` 周期可配置（`HEALTH_CHECK_INTERVAL`）并具备挂载感知恢复，probe 超时 goroutine 累积已由 per-mount bounded singleflight 修复（EXP-009）；P2-1 已由 EXP-007 修复（L0-12 硬断言 PASS）；P2-4 D1 接管/失败回退结构化日志已由 EXP-008 修复（L3-15 D1 硬断言 PASS）；`NodeUnpublishVolume` 明确保留“只卸载 bind target、引用由 Unstage 释放”的语义。集群级孤儿注入与 600s 空载 soak 已由 EXP-004S 补充闭合，更长时长浸泡可按需复用 L2-14。G-2/G-4 已由 EXP-004G 通过，EXP-005 窄范围已完成且不引入异步投影/本地 journal/Secret schema 变更/GC 条件放宽；FUSE 热重启能力迁移到 CSI 的 embedded D2 已由 EXP-006 完成（standalone 不迁移），更底层 Curvine 重启/EIO 场景按后续路线另行评审。

## 5. 重构摘要

目标是形成三层边界：

1. **领域层**：以不透明 `volumeID`、挂载键和引用关系为核心的生命周期状态机，不把 `volumeHandle` 字符串结构当作身份依据。
2. **执行层**：按挂载键串行化的 per-mount actor、FUSE 进程监管（PID + 启动时间 + argv + 挂载点）与保守协调器，显式区分“后端暂态错误”和“挂载失效”。
3. **适配层**：CSI RPC、Kubernetes Secret/PV 访问、宿主 mountinfo/proc、Curvine CLI 与部署清单，保持对外投影与现有格式兼容。

阶段上先做低风险、可独立验收的内部收敛（精确查找、单写者、进程监管、清理错误语义、controller/node 懒初始化），再考虑异步状态投影、节点本地 journal 与更积极的 GC。详细边界见 [design.md](./design.md) 与 [roadmap.md](./roadmap.md)。

## 6. 实验与回退

- 基线分支 `feature/csi-stability` 与 tag `csi-stability-savepoint-r4` 只读保留，禁止在上面继续实验提交。
- 每个阶段在 `exp/csi-internal-refactor` 上独立提交，并打实验阶段 tag（如 `exp-csi-refactor-phase1`）。
- 每次实验在 `experiments/runs/` 下新增不可变记录目录，原始报告与日志复制归档，详细字段见 [experiments/README.md](./experiments/README.md)。
- 回退方式：`git switch exp/csi-internal-refactor && git reset --hard <上一阶段 tag>`，或直接切回 `feature/csi-stability` / tag `csi-stability-savepoint-r4`。
- 未经明确授权，实验分支与实验提交不推送远端、不创建 PR。
