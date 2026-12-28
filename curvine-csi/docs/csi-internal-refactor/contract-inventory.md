# embedded 模式上下游契约、能力、容量与并发清单

> 状态：Phase 0 契约冻结（2026-12-16）；Phase 1a/EXP-001 已更新 P1-5 与 Stage 引用事实；Phase 1b/EXP-002 已更新控制面部署与 L1-04 故障域事实；Phase 2/EXP-003 已更新不透明查找、per-mount 串行化、清理错误语义与懒初始化事实；Phase 3/EXP-004 已更新状态快照校验、Secret 冲突重试、保守协调器与后台停止事实；Phase 3 补充 EXP-004S 已补充 L2-13 集群孤儿注入与 L2-14 600s 空载 soak 事实；合并前门禁 EXP-004M 已补充镜像 `c67bcba7-r8` + Helm chart `0.2.0-alpha` 实际安装与 L0～L3/E4 全量回归事实；Phase 4 前置验证 EXP-004G 已补充 G-2 hostPath 传播时序与 G-4 状态丢失/陈旧收敛事实；Phase 4 窄范围 EXP-005 已补充 FUSE 启动就绪轮询、Reconciler 节奏 env 与 1/100/200/1000 规模基线事实；Phase 5/EXP-006 已补充 embedded 模式 CSI 编排 FUSE 热重启（D2）控制面、CLI 与后继接管契约事实；Phase 6/EXP-008 已补充 D1 热重启接管/失败回退结构化事件与 L3-15 D1 硬断言事实；Phase 6/EXP-009 已补充 HealthChecker 可配置周期与挂载失效恢复、probe 单飞有界与 controller HA 能力事实
> 基线代码：`da827bcce911d25cd6a0852c6d1e91f26bcc676d`（tag：`csi-stability-savepoint-r4`）
> 实验分支：`exp/csi-internal-refactor`
> 用途：作为内部重构开始前的**行为等价契约与容量/并发底线**。Phase 1/2 的任何结构调整都必须逐项对照本清单；改变某条“当前事实”时必须在新实验记录中明确写出决策与迁移影响，不能把工程实现降级为玩具实现。
>
> 配套测试：
> - `pkg/csi/embedded_contract_test.go`：接口面、身份与路径 golden、Secret schema golden、请求校验矩阵、P1-5 静态 PV 清理与 Stage 引用新契约。
> - `pkg/csi/static_pv_cleanup_test.go`：EXP-001 专项测试（Stage-only、未登记静态 handle、共享 Stage/Published 引用、重启后状态回收、Secret 兼容）。
> - `pkg/csi/embedded_baseline_test.go`：Secret 容量测量、内存基准、FUSE 启动并发、状态锁跨 API I/O 特征化。
> - `pkg/csi/phase2_volume_lookup_test.go`、`phase2_concurrency_test.go`、`phase2_supervisor_test.go`、`phase2_cleanup_errors_test.go`、`phase2_driver_test.go`：EXP-003 专项测试（不透明查找、跨 mount 并发与锁、FuseSupervisor 身份、清理错误与重试、Secret 兼容、driver 懒初始化与 panic 恢复）。
> - `pkg/csi/phase3_state_test.go`、`pkg/csi/phase3_reconciler_test.go`：EXP-004 专项测试（状态加载 fail-closed、快照结构校验、Secret 409 重试、协调器观察窗口/活跃锁/陈旧快照/清理重试/runtime orphan/边界与后台停止）。
> - `pkg/csi/phase4_gate_test.go`：EXP-004G 专项测试（状态 mutation 写失败回滚重试、Secret 丢失/缺 key/损坏/外部 stale/零引用 stale 收敛、Stage/Publish 局部失败重试与 Reconciler 收敛）；配套 `env/scripts/run_phase4_gate.py` 集群 G2-01/G4-01 注入脚本与 `test_harness_unit.py` 的 `TestPhase4GateHarness`（工作区，不入 git）。
> - `pkg/csi/phase5_baseline_test.go`、`pkg/csi/phase5_opt_test.go`：EXP-005 专项测试（挂载恢复/Secret 快照写入/reconciler 单轮扫描基线；FUSE 启动就绪快路径、轮询、验证失败清理、验证超时兼容；reconciler interval/grace env 解析与配置窗口清理时序）。
> - `pkg/csi/phase6_hot_restart_test.go`：EXP-006 专项测试（D2 目标解析/not_found/invalid 语义、锁内 SIGUSR1 与后继 argv/mount/状态同步、timeout/状态失败/多 successor 边界、并发同操作去重、wait=false、控制面/CLI round-trip 与 status 查询、socket 生命周期/权限/stale/普通文件保护）。
> - `pkg/csi/phase6_d1_observability_test.go`：EXP-008 专项测试（D1 结构化 `HotRestart:` 事件格式字段、`handleProcessExit` 接管成功/状态同步失败/无后继回退/状态清理失败事件与 requestID 关联、`MountReady`/`StartFuseProcess` 复用接管事件）。

## 1. 上游与下游固定边界

| 边界 | 当前实现与精确契约 | 冻结要求 | 主要位置 |
| --- | --- | --- | --- |
| CSI 插件身份 | `GetPluginInfo` 返回 `Name=curvine`、`VendorVersion=driverVersion`、manifest `built-by=curvine`/`commit`/`build-date`；`Probe` 恒成功 | 名称、注册方式、endpoint 协议与探测语义不变；版本字段格式不变 | `pkg/csi/identity.go`、`pkg/csi/version.go`、`pkg/csi/driver.go` |
| CSI endpoint | 支持 `unix://`（启动前删除旧 socket）与 `tcp://`；gRPC 只注册 logging unary interceptor（含 panic recover：记录日志并返回泛化 `Internal`）；`NewDriver` 只记录配置，node/controller/PV 首次 RPC 懒初始化 | socket 路径/协议与 sidecar 连接方式不变；panic 恢复不得改变正常返回与错误码；controller 路径不得初始化节点状态或挂载；非法 `MOUNT_MODE` 首次 Node RPC 返回 `FailedPrecondition` 而非进程退出 | `pkg/csi/driver.go` |
| 动态卷身份 | `volumeHandle = <cluster-id>@<fs-path>@<pv-name>`；`cluster-id = SHA256(master-addrs)` 前 8 位 hex | 已创建 PV 的 handle 必须永久可解析、可定位；修改格式即破坏存量 PV | `pkg/csi/volume_handle.go` |
| 挂载键 | 无 FUSE 参数：`SHA1("curvine-mount-key-namespace-v1" + masterAddrs + "|" + fsPath)` 前 32 位 hex；有参数：`SHA256(namespace + masterAddrs+"|"+fsPath+"|" + sorted("k=v;"))` 前 32 位 hex；空参数回退旧键 | 键算法、哈希输入顺序、hex 截断长度不变；参数集合变化必须产生不同挂载点 | `pkg/csi/volume_handle.go`、`pkg/csi/volume_handle_test.go` |
| 静态 PV | 任意非结构化 `volumeHandle` 合法；`IsStaticVolumeID` 以 `ParseVolumeHandle` 失败判定 | 静态 PV 继续允许任意 handle；不得因解析失败误删其他挂载或跳过已登记挂载的清理（P1-5 属实现修正，不改变对外允许范围） | `pkg/csi/fuse_validate.go:55`、`pkg/csi/volume_handle.go` |
| PV/PVC/StorageClass | `CreateVolume` 校验名称/capabilities/StorageClass 参数、`ValidateFuseParameters`、检查/创建 `fs-path` 与 `curvine-path`；返回 volumeContext 含 `author=curvine.io`、`master-addrs`、`fs-path`、`curvine-path`；`DeleteVolume` 通过列 PV 查 handle 属性、拒绝删除 `/`、路径不存在幂等、后端不可达返回可重试错误 | 参数校验、volumeContext 键语义、创建/删除幂等性、禁止删除根路径、不可达不得伪装成功不变 | `pkg/csi/controller.go:63`、`:193`、`pkg/csi/pv_client.go:68` |
| Secret 状态载体 | 名称 `curvine-csi-mount-<nodeName>`；命名空间取 `KUBERNETES_NAMESPACE`（默认 `curvine`）；labels `app=curvine-csi`、`component=node`、`curvine.io/node-name=<node>`；key `mounts.json`；每次状态变化全量 JSON 重写；启动加载一次（Secret 非 NotFound 读取错误或损坏快照 fail-closed，Secret 不存在/缺 key 允许空状态启动），协调器周期读取权威 Secret 快照做对账；`persistMu` 串行快照写，状态互斥锁不跨 Secret API I/O，写失败回滚内存变更；`UpdateSecretData` 最多 5 次 GET+Update，409 冲突重试，NotFound 创建 | 名称、labels、`mounts.json` 键名与字段结构必须可被旧版本读取；新版本字段只能可选且旧版本可忽略；写失败不得让内存与 Secret 脱节；不可用/陈旧 Secret 快照不得触发破坏性清理 | `pkg/csi/k8s_client.go`、`pkg/csi/mount_state.go`、`pkg/csi/reconcile.go` |
| 节点挂载布局（embedded） | `FUSE_STAGING_BASE_DIR` 默认 `/var/lib/kubelet/plugins/kubernetes.io/csi/curvine`；挂载路径 `<base>/<mountKey>/fuse-mount`；环境变量必须为绝对路径；清理/规范化使用 `filepath.Clean` | 默认布局、overrides 的绝对路径约束、`<mountKey>/fuse-mount` 结构不变；宿主机可见性依赖 kubelet-root hostPath + Bidirectional propagation | `pkg/csi/kubelet_paths.go`、`pkg/csi/fuse_cli.go:129` |
| 节点挂载布局（standalone 历史） | `STANDALONE_HOST_MOUNT_BASE_DIR` 默认 `/var/lib/kubelet/plugins/curvine`；每 mountKey 一个 FUSE Pod；State ConfigMap 前缀 `curvine-standalone-state-` / key `state.json` / annotation `curvine.io/state-write-id` | 仅保持存量兼容，不新增 standalone 能力；embedded 重构不得破坏其编译/既有测试 | `pkg/csi/kubelet_paths.go`、`pkg/csi/node_standalone.go`、`pkg/csi/standalone_manager.go` |
| FUSE 进程与 CLI | 默认 binary `/opt/curvine/curvine-fuse`，conf `/opt/curvine/curvine-cluster.toml`；argv 由 `BuildFuseExecArgs` 生成并确定性排序；`mnt-path` 拒绝为 PV/StorageClass 参数；`master-addrs/fs-path/path-type/curvine-path/author/volume-handle` 保留，`csi.storage.k8s.io/*` 等 denylist 不转发；静态 PV 额外执行 `validate-config` | 进程可执行路径、参数顺序与语义、passthrough 过滤、配置校验错误映射不变 | `pkg/csi/fuse_cli.go`、`pkg/csi/fuse_validate.go` |
| 绑定挂载 | Publish 从源挂载 `<mntPath>/<CurvineSubPath(fsPath, curvinePath)>` 做 bind mount 到 kubelet target；只读请求 bind 后 remount ro，失败回滚；目录权限 `0750`；路径 containment 按 path 组件判断 | 源/目标路径公式、只读挂载语义、`/data` 与 `/database` 不误判父子、权限与回滚行为不变 | `pkg/csi/node.go:281`、`pkg/csi/utils.go` |
| 控制面部署 | controller 默认 `replicas=1`、`leaderElection=false`（Helm chart 默认值）；仓库静态清单已补 leases RBAC 与 `--leader-election=true --leader-election-namespace=$(NAMESPACE)`；Helm chart 支持 `controller.replicas`、`controller.leaderElection`（注入两参数与 `NAMESPACE` env）、`replicas>1` 时渲染 PDB（`minAvailable=1`）、默认 `topologySpreadConstraints`（hostname/`ScheduleAnyway`，Helm chart 侧）与 RollingUpdate `maxUnavailable=0/maxSurge=1`（Helm chart 侧；静态清单待后续或多节点门禁同步）；`MOUNT_MODE=embedded`；external-provisioner v5.0.1（`--timeout=300s`，`ExitOnConnectionLoss`）、liveness-probe v2.11.0；已移除无职责 csi-attacher（驱动仅 `CREATE_DELETE_VOLUME`）；node DaemonSet 默认 `MOUNT_MODE=embedded`（2026-12-18 与代码/Helm 默认统一，显式 `standalone` 仍兼容）、registrar v2.5.1、liveness-probe v2.8.0；chart 支持 `node.healthCheckInterval` 条件渲染 `HEALTH_CHECK_INTERVAL` | 现有 sidecar 协作方式保持；不通过修改 CSI 进程消除 sidecar 断连退出；L1-04 按 controller Pod 故障域验收（sidecar 按预期退出并恢复、无孤儿）；默认部署保持单副本单控制器故障域口径以不破坏既有回归；HA 以 values 覆盖启用并单独验证；controller/node 角色初始化缺陷需显式决策（见 §5） | `deploy/deployment.yaml`、`deploy/clusterrole.yaml`、`deploy/daemonset.yaml`、Helm chart 工作区模板 |
| 后端交互 | 控制面通过 Curvine CLI（`fs ls`/`fs mkdir -p`/`fs rm -r` 等）操作目录；节点通过 FUSE 与 CLI `validate-config`；无新增后端协议 | CLI 调用语义、后端不可达/应用 EIO 的错误分类与重试边界保持；后端暂态故障不得直接判 stale 或触发破坏性清理 | `pkg/csi/controller.go`、`pkg/csi/fuse_validate.go`、`pkg/csi/fuse_manager.go` |

### 1.1 固定 golden 向量

| 项 | 输入 | 输出/期望 |
| --- | --- | --- |
| cluster-id | `master-addrs=m1:8995` | `72b342c5` |
| mount key（无参数） | `m1:8995`, `/data` | `4121a1be87305106d02a1ca9281c76dd` |
| mount key（FUSE 参数） | `m1:8995`, `/data`, `{entry-timeout:1, attr-timeout:1}` | `158b318984efafd5725888453782cb09` |
| volumeHandle | `m1:8995`, `/data`, `pvc-a` | `72b342c5@/data@pvc-a` |
| mnt-path（默认 base） | 上述无参数 mount key | `/var/lib/kubelet/plugins/kubernetes.io/csi/curvine/4121a1be87305106d02a1ca9281c76dd/fuse-mount` |
| state map key | 上述 mnt-path + cluster-id | `<mnt-path>@72b342c5` |
| curvine path | `/data`, `pvc-a` | `/data/pvc-a` |

### 1.2 Secret 精确 schema

`mounts.json` 的精确样本（字段顺序与空数组均属现有投影）：

```json
{"mounts":[{"mnt-path":"/mnt/curvine","fs-path":"/data","master-addrs":"m1:8995","cluster-id":"72b342c5","fuse-pid":42,"ref-count":2,"volumes":["vol-a","vol-b"]}]}
```

- 字段：`mnt-path`、`fs-path`、`master-addrs`、`cluster-id`、`fuse-pid`、`ref-count`、`volumes`；EXP-001 新增可选 `staged-volumes`（`omitempty`），仅承载尚未 Publish 的 Stage→Unstage 内部引用，`ref-count`/`volumes` 仍只表示已发布引用。无 Stage 引用时字段不输出，上例 golden 不变。
- 兼容性：旧版本读取 `staged-volumes` 时忽略未知字段；Publish 将对应引用提升到 `volumes` 并移除 `staged-volumes` 条目，避免重复计数与容量膨胀。
- 内存 map key：`mnt-path@cluster-id`。
- 每次变更调用 `saveToSecret` 全量写回（`persistMu` 串行化，状态锁只覆盖序列化/深拷贝）；`GetMount`/`FindMountForVolume`/`FindMountsByClusterIDAndFSPath`/`GetAllMounts` 返回深拷贝（含 `volumes`/`staged-volumes` 切片复制）。

## 2. CSI 能力表面

### 2.1 Identity / Controller

| RPC | 当前状态 |
| --- | --- |
| `GetPluginInfo` | 已实现，见 §1 |
| `GetPluginCapabilities` | 仅声明 `CONTROLLER_SERVICE`（EXP-007/P2-1 移除了未实现的 `VolumeExpansion_OFFLINE` 声明）；`ControllerExpandVolume` 保持 `Unimplemented`，与声明一致 |
| `Probe` | 恒成功（空响应） |
| `CreateVolume` | 已实现；校验、CLI 创建/检查、返回 `volumeHandle` 与 context |
| `DeleteVolume` | 已实现；按 handle 查询 PV（内部为全量 List PV），拒绝 `/`，幂等删除，错误映射可重试 |
| `ControllerGetCapabilities` | 仅 `CREATE_DELETE_VOLUME` |
| `ControllerPublishVolume` / `ControllerUnpublishVolume` | `Unimplemented` |
| `ValidateVolumeCapabilities` | `Unimplemented` |
| `ListVolumes` / `GetCapacity` | `Unimplemented` |
| `CreateSnapshot` / `DeleteSnapshot` / `ListSnapshots` | `Unimplemented` |
| `ControllerExpandVolume` / `ControllerGetVolume` | `Unimplemented` |

### 2.2 Node

| RPC | 当前状态与关键语义 |
| --- | --- |
| `NodeStageVolume` | 校验 volumeID、`mnt-path` 禁用参数、`master-addrs` 必须、`fs-path`/`curvine-path` 绝对路径与 containment；静态 PV 先 `validate-config`；生成挂载键与 mnt-path；在 per-mount 生命周期锁内调 `StartFuseProcess`；登记内部 Stage 引用（`AddStageVolume`→`staged-volumes`，持久化失败返回 `Unavailable`）；创建 staging 目录 |
| `NodeUnstageVolume` | 缺 volumeID 返回 `InvalidArgument`；通过不透明 `volumeMountLookup` 先按原始 volumeID 精确查找（覆盖 `volumes` 与 `staged-volumes`），默认 lookup 仅在未命中时做 `ParseVolumeHandle` legacy fallback（解析失败/未登记/多匹配不触碰其他挂载）；在 per-mount 锁内二次查找并判断引用；最后引用或零引用 fallback 挂载先 `StopFuseProcess`（失败返回可重试 `Unavailable` 且保留进程/状态所有权），共享引用仅 `RemoveVolume`；两类引用统一由 Unstage 释放；重复清理幂等 |
| `NodePublishVolume` | 校验 volumeID/target/capability/access mode/禁用参数/必要 context/绝对路径，并在 probe/启动挂载前先校验 `CurvineSubPath`/子路径 containment；`MountReady` 不就绪时内部调 `NodeStageVolume` 再验证；stat 子路径缺失时尝试 `MkdirAll`；bind mount（只读时 remount ro，失败回滚）；在 per-mount 锁内成功后 `AddVolume` 登记引用并把 Stage 引用提升为 Published，写失败回滚 bind mount 并返回 `Unavailable` |
| `NodeUnpublishVolume` | 校验 volumeID/target；按目标锁与 mountinfo 判断是否挂载并 lazyUnmount；错误返回 `Internal`；显式保留“不释放引用”语义（Stage/Published 引用均由 `NodeUnstageVolume` 释放，避免 Unpublish 提前停止共享挂载） |
| `NodeGetCapabilities` | 仅 `STAGE_UNSTAGE_VOLUME` |
| `NodeGetInfo` | 仅返回 `NodeId`，不声明 `MaxVolumesPerNode` 与拓扑 |
| `NodeGetVolumeStats` / `NodeExpandVolume` | `Unimplemented` |

### 2.3 Access mode 支持矩阵

| access mode | `isValidVolumeCapabilities` |
| --- | --- |
| `SINGLE_NODE_WRITER` | 支持 |
| `MULTI_NODE_MULTI_WRITER` | 支持 |
| `MULTI_NODE_READER_ONLY` | 支持 |
| `SINGLE_NODE_READER_ONLY` | 拒绝 |
| `MULTI_NODE_SINGLE_WRITER` | 拒绝 |
| `UNKNOWN` 及其他 | 拒绝 |

### 2.4 请求错误矩阵特征

新增 `TestEmbeddedNodeRequestValidationMatrix` 固定以下路径均在副作用前返回 `InvalidArgument` 且错误文案非空：

- Stage：缺 volumeID、`mnt-path` 禁用参数、缺 master-addrs、相对 fs-path、curvine-path 超出 fs-path。
- Publish：缺 volumeID、缺 target、缺 capability、不支持的 access mode、`mnt-path` 禁用参数、缺 master-addrs、缺 curvine-path、相对 curvine-path、curvine-path 超出 fs-path。
- Unpublish：缺 volumeID、缺 target。
- 另有 12 个未实现 RPC 统一返回 `Unimplemented`。

## 3. 生命周期与恢复模型现状

### 3.1 引用与状态

- `MountInfo.FusePID`、`RefCount`、`Volumes` 同存于 Secret；启动 `NewMountState` 只加载一次，Secret 非 NotFound 读取错误或快照结构非法（JSON/绝对路径/cluster-id/非负 PID 与引用/`ref-count==len(volumes)`/key 与引用列表不重复/volumes 与 staged-volumes 不重叠）fail-closed；Secret 不存在或缺少 `mounts` key 允许空状态启动。
- 节点首次 Node RPC 懒初始化 `nodeService`（`NewDriver` 不再无条件初始化，controller 路径不触碰节点状态/挂载）；初始化时执行 `InvalidateFusePIDs`：将已加载条目 PID 置 0 并保存 Secret；节点后续 Publish 通过 `MountReady` 判活，不活则进入 Stage/restage。
- `FuseManager` 维护进程表 key=`mnt-path@cluster-id`，按 key 使用 `keyedLifecycleLocks` 串行同一挂载的生命周期操作（同 mount key 串行、不同 mount 并发、等待支持 context 取消）；manager-wide `mutex` 只保护内存 map 短访问，不覆盖 spawn/停机/探针长时间操作。`FuseSupervisor` 统一以 PID+启动时间+cmdline+挂载点校验进程身份，负责启动归一化、接管与停止。
- `MountState` 使用 `persistMu` 串行化 Secret 快照写，`mutex` 只覆盖内存 map 读写/深拷贝，不覆盖 Secret API I/O；写失败时回滚内存变更；`GetMount`/`FindMountForVolume`/`GetAllMounts` 返回深拷贝。
- 恢复探针：`mountReadyForReuse` 同时检查 mountinfo 与 root probe；`EIO`/超时保留复用，仅 `ENOTCONN`/`ENOENT`/`EBADF` 等确定性失效判死；SIGUSR1 后继进程在 2s 宽限期按同 argv/mnt 接管，校验单挂载并同步 PID。EXP-009 起 `probeFuseMountRoot` 改为 per-mount bounded singleflight：同一 mount path 最多一个悬挂 `os.Stat` goroutine，超时调用共享 in-flight probe，stat 返回后清理表项，后续调用不会累积 goroutine；探针超时默认仍为 2s（测试 seam 可调）。
- D2 热重启编排（EXP-006，embedded only）：node plugin 在 `CSI_CONTROL_SOCKET`（默认 `/tmp/curvine-csi-control.sock`，目录 0700/socket 0600，仅替换 stale socket、不覆盖普通文件，退出清理）提供本地 Unix HTTP 控制面 `POST /v1/fuse/hot-restart` 与 `GET /v1/fuse/hot-restart/status?operationId=...`；`/opt/curvine/csi hot-restart` 按 `volumeId`/`mountKey`/`mntPath` 三选一（可选 `clusterId`）精确解析已登记挂载（`volumeId` 必须出现在 `Volumes`/`StageVolumes`；`mountKey` 白名单校验；`mntPath` 必须位于 staging 基目录且无歧义），缺失返回 `not_found/mount_not_found` 且不写状态/不建目录/不发信号，非法/歧义/越界返回 `invalid/invalid_target`；同 `mntPath@clusterID` 进行中请求共享同一 `operationId` 去重，`wait=true` 默认同步、`wait=false` 立即返回 `triggered`，状态 `triggered/completed/failed/not_found/invalid`，保留最近 64 条操作结果供 `hot-restart-status` 查询。`FuseManager.HotRestart` 在 per-mount lifecycle 锁内复核 mount state 与唯一活进程、捕获旧 PID/argv、发 `SIGUSR1`，等待旧进程退出且恰好一个后继，校验 mounted table 与 successor argv `reflect.DeepEqual` 后 `Supervisor.Adopt`、同步 Secret PID 并 watch；成功检查优先于 deadline。日志含 `requestID`/`operationId`/`mountKey`/`mntPath`/`oldPID`/`newPID`/`elapsed`/`action`/`result`/`sig=SIGUSR1`；standalone 不启动控制面、不支持 D2。
- D1 热重启可观测性（EXP-008，embedded 直接 `SIGUSR1` 路径）：`handleProcessExit`、`MountReady` 与 `StartFuseProcess` 复用健康挂载检测到接管/失败回退时输出结构化 klog 事件 `HotRestart: requestID=... trigger=D1 mountKey=... mntPath=... clusterID=... volumes=... oldPID=... newPID=... elapsed=... action=... result=... sig=SIGUSR1[ error="..."]`；`volumes` 合并 `Volumes`/`StageVolumes` 去重（空为 `none`）；每次 `handleProcessExit` 同一 `requestID` 关联接管成功（`action=adopt_successor result=completed`）、状态同步失败（`adopt_successor/failed`）、无后继回退（`action=clear_fuse_pid result=no_successor`）与状态清理失败（`clear_fuse_pid/failed`）；不新增 Kubernetes EventRecorder 依赖，D2 日志保持独立不变。
- HealthChecker 默认每 30s 运行，可由 `HEALTH_CHECK_INTERVAL` 覆盖（默认 30s、最小 1s，非法/过小回退默认，遵循 `RECONCILE_INTERVAL` 模式）；`Start` 对零值间隔回退默认。EXP-009 起对活进程调用 `mountReadyForReuse` 做挂载感知检查：仅当 mount table 确认未挂载或 probe 返回明确连接死亡错误（`ENOTCONN`/`ENOENT`/`EBADF`）时调用 `recoverUnusableMount`（在 per-mount lifecycle 锁内停止 daemon、移出进程 map、将持久化 PID 清 0 并保留卷引用）；`EIO`、probe 超时、mountinfo 读取失败仅记录 warning 并保留进程不误杀。`monitorProcess` 对 `Cmd`/`Process` 为空的测试伪进程直接返回；Phase 3 增加幂等 `Stop` 并等待循环退出，`FuseManager.StopBackground`、`nodeService.Stop` 与 `Driver.Stop` 统一收尾后台循环。
- 清理路径：`StopFuseProcess` 在 unmount/kill/stray kill/RemoveMount 任一步失败时返回 wrapped error 并保留进程表与 mount state；`NodeUnstageVolume` 清理失败返回可重试 `Unavailable`，成功才回收状态；重复清理幂等。
- 保守协调器：默认 `interval=30s`、`graceRuns=2`（可由 `RECONCILE_INTERVAL`（最小 1s）与 `RECONCILE_GRACE_RUNS`（最小 1）覆盖，非法值 klog error 并回退默认）；对账内存状态、权威 Secret 快照、mountinfo 与 `/proc` FUSE 进程；Secret 快照缺失/key 缺失/读取或解析错误、内存与 Secret 不一致（`validate_snapshot/skip_stale`）、活跃挂载锁（`skip_busy`）或候选证据变化时跳过/重置观察；仅处理 staging 基目录下 `<base>/<key>/fuse-mount`；候选仅为零引用状态挂载（`RefCount==0 && len(Volumes)==0 && len(StageVolumes)==0`）或运行时无状态孤儿；清理前非阻塞同时获取 node 与 FuseManager 挂载锁并复核；失败保留观察与所有权下轮重试；事件含 RequestID/MountKey/OldPID/NewPID/Action/Result/Detail 并写结构化 klog；不探测后端，不因后端错误/EIO 清理。
- Secret 写冲突：`UpdateSecretData` 最多 5 次 GET+mutate+Update，`apierrors.IsConflict` 重取重试，Secret NotFound 时创建，最终失败返回 `%w` 包装错误。

### 3.2 已冻结的恢复验收口径（B1）

- 有计划外中断时允许重建存量工作 Pod 恢复，记录 `pod_recreated`；计划内 `SIGUSR1` 热重启要求同 Pod 不重建、不 restage、无重复 FUSE、PID 与状态同步。
- 数据不丢不损坏；无重复 FUSE/挂载/状态；无孤儿 PV/PVC/CSI Secret/state；不需要人工清理；`T_recover` 默认 120s 内收敛。
- 后端短暂不可用或应用层 EIO 不得直接触发 stale 判定和破坏性清理；清理失败必须可重试、不能伪装成功（Phase 2 修正项）。

## 4. 容量与并发基线（含实测）

### 4.1 结构上限

- Kubernetes Secret 总大小硬上限：1 MiB（`1048576` bytes，包含 key 名等，`mounts.json` 为其中最大项）。
- 当前状态为单条 Secret 全量 JSON 投影，无分片、无 watch/resync、无本地 journal。
- 节点侧不限制卷/挂载数量（`NodeGetInfo.MaxVolumesPerNode=0` 未声明）；controller `DeleteVolume` 每次全量 List PV 后线性查找 handle。
- 单进程状态内存与 Secret 大小同阶；`FindMountForVolume` 对 map 中挂载和 `Volumes` 切片线性扫描并返回深拷贝；共享同一挂载的 `Volumes` 越多，每次查找复制成本越高。

### 4.2 实测容量矩阵

测试命令：

```bash
export GOROOT=/home/myles/桌面/project/curvine-csi/env/cache/gopath/pkg/mod/golang.org/toolchain@v0.0.1-go1.26.0.linux-amd64
export PATH="$GOROOT/bin:$PATH" GOTOOLCHAIN=local GOFLAGS=-mod=mod \
  GOPATH=/home/myles/桌面/project/curvine-csi/env/cache/gopath \
  GOCACHE=/home/myles/桌面/project/curvine-csi/env/cache/gocache-myles
go test ./pkg/csi -run 'TestEmbeddedCapacityBaseline' -count=1 -v
```

形状定义（`FUSE_STAGING_BASE_DIR` 固定为默认值）：

- `per-mount-typical`：每 mount 一个 volume；mnt-path 94 bytes、fs-path 12 bytes、master 13 bytes、handle 40 bytes。
- `per-mount-large`：每 mount 一个 volume；mnt-path 94 bytes、fs-path 38 bytes、master 41 bytes、handle 77 bytes。
- `shared-typical`：1 个 mount 共享 n 个 volume；典型路径/handle。

| shape | n（mount 数或共享卷数） | mounts.json bytes | 占 1MiB | fake save | reload | FindMountForVolume 平均 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| per-mount-typical | 100 | 27,512 | 2.62% | 193µs | 284µs | 725ns |
| per-mount-typical | 1,000 | 275,012 | 26.23% | 1.65ms | 3.05ms | 9.26µs |
| per-mount-typical | 5,000 | 1,375,012 | 131.13% | 7.07ms | 13.83ms | 74.40µs |
| per-mount-typical | 10,000 | 2,751,012 | 262.36% | 15.50ms | 29.88ms | 126.16µs |
| per-mount-large | 100 | 36,612 | 3.49% | 225µs | 363µs | 763ns |
| per-mount-large | 1,000 | 366,012 | 34.91% | 1.19ms | 3.75ms | 10.27µs |
| per-mount-large | 5,000 | 1,830,012 | 174.52% | 9.89ms | 16.45ms | 65.63µs |
| per-mount-large | 10,000 | 3,661,012 | 349.14% | 17.50ms | 34.77ms | 150.14µs |
| shared-typical | 100 | 4,539 | 0.43% | 77.6µs | 54.3µs | 955ns |
| shared-typical | 1,000 | 43,240 | 4.12% | 203µs | 332µs | 8.66µs |
| shared-typical | 5,000 | 215,240 | 20.53% | 778µs | 1.56ms | 33.66µs |
| shared-typical | 10,000 | 430,241 | 41.03% | 1.22ms | 3.87ms | 92.00µs |

说明与推导：

- `save`/`reload` 数字来自 fake clientset，仅反映序列化、反序列化和内存对象复制，不代表真实 API server 网络往返；真实写入还受 API 延迟、超时 5s 与锁持有时间影响。
- 典型每 mount 约 275 bytes（固定头约 12 bytes），1MiB 下约 **3,812 个独立挂载**；长路径/长 handle 每 mount 约 366 bytes，约 **2,864 个**。
- 共享挂载每 volume 约 43 bytes（固定头约 240 bytes），单个 mount 在 1MiB 下约 **24,379 个 volume**。
- 以上估算未计入 Secret key 名字节与对象元数据开销，实际阈值略低；超过 1MiB 时真实 API server 会拒绝写入，当前代码没有前置容量检查。
- 查找成本随条目线性增长；共享挂载每个查找还深拷贝整个 `Volumes` 切片。

Go benchmark 基线（同一 fake clientset，`-benchtime=100x`）：

| benchmark | ns/op |
| --- | ---: |
| persistence per-mount-typical-100 | 127,987 |
| persistence per-mount-typical-1000 | 809,365 |
| persistence per-mount-large-100 | 138,887 |
| persistence per-mount-large-1000 | 1,073,324 |
| persistence shared-typical-100 | 43,224 |
| persistence shared-typical-1000 | 156,758 |
| lookup per-mount-typical-100 / 1000 / 10000 | 895 / 10,506 / 145,282 |
| lookup per-mount-large-100 / 1000 / 10000 | 794 / 14,093 / 159,115 |
| lookup shared-typical-100 / 1000 / 10000 | 722 / 8,005 / 91,788 |

### 4.3 实测并发/阻塞基线

测试命令：`go test ./pkg/csi -run 'TestEmbeddedBaselineFuseLifecycleConcurrency|TestEmbeddedBaselineStateLockDuringSecretWrite' -count=1 -v`

- **FUSE 生命周期全局串行**：8 个独立 mount 并发调用 `StartFuseProcess`，seam 的 spawn 每次休眠 20ms，实测 `max_concurrent_spawns=1`，总耗时 `163.2ms`，与串行下限 `8*20ms=160ms` 一致。原因是 `FuseManager.mutex` 从 reconcile 到 spawn 完成全程持写锁；基线阶段真实 `launchFuseProcess` 还包含 500ms 固定等待与最长 5s verify，按代码常量估算 100 个 mount 的启动关键路径至少约 50s，200 个至少约 100s，已逼近 `T_recover=120s` 上限（为代码级估算，未在真实集群压测）。EXP-005 已将固定 500ms 等待改为总 5s 内 50ms 间隔就绪轮询（见 §5 EXP-005 行），上述启动关键路径估算不再包含固定 500ms；Phase 2 已解除 manager-wide 生命周期锁，跨 mount spawn 可并发。
- **MountState 锁覆盖 Secret API I/O**：在 `UpdateFusePID` 进入 Secret Update 调用前注入阻塞，并发 `GetMount` 在阻塞解除前无法返回（实测 `read_blocked_while_secret_write_in_progress=true`，观测等待约 50.5ms 即注入阻塞时长）；解除后读返回并最终看到 PID 77，状态一致。即 `saveToSecret` 持 `ms.mutex` 跨网络 I/O，所有挂载状态读取/修改都会被单个慢写阻塞。
- **已知非并发但相关的阻塞点（EXP-009 后已闭合）**：EXP-009 已将 `probeFuseMountRoot` 改为 per-mount bounded singleflight（每 mount 最多一个悬挂 stat goroutine，返回后清理表项），并将 `HealthChecker` 周期改为 `HEALTH_CHECK_INTERVAL` 可配置（默认 30s、最小 1s）且对活进程执行 mountinfo + root probe 的挂载感知恢复（明确未挂载或连接死亡错误时停止不可用 daemon 并清 PID，EIO/超时/读取失败不误杀）。Phase 3 新增的保守协调器对账真实 mountinfo/Secret 快照及后台停止保持。

EXP-003（Phase 2）复测（同一 `env/scripts` 外 Go 测口径，日志见 [EXP-003 reports](./experiments/runs/EXP-003-low-risk-core-refactor/reports/go-test-pkg-csi-exp003-baseline.log)）：

- 跨 mount 启动：`fuse_start_workers=8 max_concurrent_spawns=8 elapsed=20.26ms`（基线 `max_concurrent_spawns=1`、`163.2ms`），不同 mount 可并发启动；同 mount 仍串行（`TestPhase2SameMountStageWaitersHonorContext`）。
- 状态读与 Secret 写：`read_blocked_while_secret_write_in_progress=false read_wait=81.86µs`（基线 `true`，等待约 50ms 注入阻塞），状态读不再等待 Secret Update。
- 容量：`TestEmbeddedCapacityBaseline` 的 `mounts.json` payload 字节与基线逐一相同（典型每 mount 27,512/275,012/1,375,012/2,751,012 bytes）；Go benchmark lookup/persistence 同阶（100x 单次运行有噪声，摘要见 `go-test-pkg-csi-exp003-bench-summary.log`）。

### 4.4 全量测试环境说明

- `pkg/csi/testmain_test.go` 在 `TestMain` 中将 standalone 测试挂载根隔离到临时目录并在结束时清理，相关测试内 `t.Setenv` 仍可覆盖恢复。
- 普通用户在未设置 `STANDALONE_HOST_MOUNT_BASE_DIR` 时直接运行 `go test ./pkg/csi -count=1` 全量通过，无目录权限依赖与残留；EXP-001 实测 `8.470s`，EXP-003 实测 `8.464s`，EXP-004 实测 `8.439s`（日志见 [EXP-003 reports](./experiments/runs/EXP-003-low-risk-core-refactor/reports/go-test-pkg-csi-exp003.log) 与 [EXP-004 reports](./experiments/runs/EXP-004-conservative-reconciler/reports/go-test-pkg-csi-exp004.log)）。

## 5. 已知缺陷、风险与显式决策项

以下为审计确认的现状，不得在重构中默默改变；如需改变必须写入对应实验记录并更新本清单：

| 编号/主题 | 当前现状 | 影响与处理方向 |
| --- | --- | --- |
| P1-5 静态 PV 清理 | 已修复（EXP-001）：未命中精确引用后解析失败才走幂等成功；已登记静态 PV（含非结构化 handle）与 Stage-only 引用可精确清理，重启后状态回收 | 由 `TestEmbeddedStaticPVUnstageCleansRegisteredMount`、`TestEmbeddedStageRegistersStageReferenceWithoutChangingPublishedFields` 及 `pkg/csi/static_pv_cleanup_test.go` 锁定；L0-06/L0-11 已提升为硬断言 |
| Stage 引用登记 | 已按 Phase 1a 修复：Stage 写可选 `staged-volumes` 内部引用，对外 `RefCount=0`/`volumes=[]` 不变；Publish 提升到 `volumes` 并移除内部条目，不重复计数；Unstage 同时释放两类引用；Phase 2/EXP-003 明确 `NodeUnpublishVolume` 仅卸载 bind target、不释放引用 | 由 `TestEmbeddedStageRegistersStageReferenceWithoutChangingPublishedFields`、`TestUnstageSharedMountPreservesStageAndPublishedReferences`、`TestPublishPromotesStagedReferenceWithoutRefCountDrift` 与 Secret golden/兼容测试锁定；`TestPhase2SecretSchemaStaysReadableAcrossStageReferenceField` 锁定旧版本可读 |
| 清理错误语义 | Phase 2/EXP-003 已修复：`StopFuseProcess` 失败返回 error 并保留进程/状态所有权；Unstage 失败返回可重试 `Unavailable`，成功才删除状态；幂等只用于目标状态已达成 | 由 `phase2_cleanup_errors_test.go`（`TestPhase2StopFuseProcessPreservesOwnershipOnFailures`、`TestPhase2StopFuseProcessRetriesStateRemovalFailure`、`TestPhase2UnstageOpaqueHandleRetriesAfterStopFailure`、`TestPhase2UnstageSharedVolumeReturnsErrorOnStateWriteFailure`）锁定；Unpublish 显式保留仅卸载 bind target、不释放引用语义 |
| 角色隔离 | Phase 2/EXP-003 已修复：`NewDriver` 只记录配置；controller RPC 不初始化 node/PV；Node 首次 RPC 按 `MOUNT_MODE` 懒构造并缓存成功结果，失败返回 `Unavailable` 可重试；非法 mode 返回 `FailedPrecondition` 不 Fatal | 由 `phase2_driver_test.go` 锁定；`controllerService.ensurePVClient()` 首次 DeleteVolume 懒初始化 PV client，失败不缓存 |
| 状态持久化锁与冲突 | Phase 2/EXP-003 已修复写锁范围：`persistMu` 串行化快照写，状态互斥锁不跨 Secret API I/O，写失败回滚内存；Phase 3/EXP-004 已修复：`NewMountState` 对非 NotFound 读取错误/损坏快照 fail-closed（Secret 不存在/缺 key 允许空状态），`UpdateSecretData` 最多 5 次 GET+Update 并重试 409 冲突、NotFound 创建 | 锁范围/回滚由 `phase2_concurrency_test.go` 与清理错误测试锁定；加载/校验与冲突重试由 `phase3_state_test.go` 锁定（`TestPhase3NewMountState*`、`TestPhase3DecodeMountStateRejectsInvalidSnapshots`、`TestPhase3UpdateSecretData*`） |
| 保守协调器与可观测清理 | Phase 3/EXP-004 新增 `mountReconciler`：权威 Secret 快照对账、内存/Secret 不一致 skip_stale、默认 30s 周期与 2 轮稳定窗口（Phase 4/EXP-005 支持 `RECONCILE_INTERVAL`/`RECONCILE_GRACE_RUNS` 覆盖，默认值与最小 1s/1 不变，非法值回退默认）、活跃挂载锁 skip_busy、仅处理 staging 基目录内零引用挂载与无状态 runtime orphan、清理前双锁复核、失败保留观察重试并保留所有权、结构化事件日志；不因后端 EIO/超时清理 | 由 `phase3_reconciler_test.go` 锁定；集群 L2-01/L2-02 验证 Secret 丢失/陈旧读保守跳过与重建路径，L0/L1/L2-12/E4 回归后无 FUSE/mount/state/Pod 残留；EXP-004S 补充 L2-13 真实 FUSE 零引用状态挂载与 runtime orphan 注入（日志 `pending→ok`、`oldPID=71/newPID=0`、57.17s 收敛、staging 外不触碰、引用中 baseline 不受影响）与 L2-14 600s 空载 soak（39 样本，FUSE/mount/state 恒为 1、PID 稳定、读写正常、无残留）；EXP-005 验证默认清理 `54.62s` 与基线一致、`RECONCILE_INTERVAL=15s` 下 `25.35s`（pending→ok 15s 间隔），清理条件与安全断言不变 |
| 全局 FUSE 锁 | Phase 2/EXP-003 已改为 per-mount `keyedLifecycleLocks`（同 mount 串行、不同 mount 并发、context 取消）；manager-wide 互斥锁只保护内存 map；`FuseSupervisor` 统一进程身份与停止语义 | 并发基线见 EXP-003 §4.3；由 `TestPhase2ConcurrentDifferentMountStartsOverlap`、`TestPhase2SameMountStageWaitersHonorContext`、`TestPhase2Supervisor*` 锁定 |
| P2-1 能力声明一致性 | 已修复（EXP-007）：决策为不实现 volume expansion，`GetPluginCapabilities` 移除 `VolumeExpansion_OFFLINE`，仅保留 `CONTROLLER_SERVICE`；`ControllerGetCapabilities`/`NodeGetCapabilities` 不变；`ControllerExpandVolume`/`NodeExpandVolume` 保持 `Unimplemented`（无 `csi-resizer`、StorageClass `allowVolumeExpansion: false`） | 由 `TestEmbeddedIdentityAndCapabilitySurface`、`TestEmbeddedUnimplementedRPCMatrix` 锁定；L0-12 已由已知缺陷基线提升为硬断言（7/7 PASS），L0 全量 12/12 PASS；不实现 volume expansion 的决策保持 |
| 未实现 RPC 与 gRPC 健壮性 | 12 个 RPC `Unimplemented`；Phase 2/EXP-003 已为 unary interceptor 增加 panic recover（记录日志与堆栈，返回泛化 `Internal`，不泄露 panic 内容） | 正常响应与错误透传不变；由 `TestPhase2UnaryInterceptorRecoversPanic` 锁定 |
| `GetAllMounts` 浅拷贝 | Phase 2/EXP-003 已修复：`GetMount`/`FindMountForVolume`/`FindMountsByClusterIDAndFSPath`/`GetAllMounts` 均返回含切片复制的深拷贝 | 由 `phase2_concurrency_test.go` 与现有 mount_state 测试保护 |
| 容量边界 | 单 Secret 1MiB；无分片/前置上限检查；10k 独立挂载约 2.75MB（262.36% 超限）已无法写入 | 重构不得扩大单条状态大小或降低有效容量；保持 schema 兼容；若需更大规模另行设计并单独立项 |
| P1-4 sidecar 连带重启 | provisioner v1.6.0/v5.0.1 均 `ExitOnConnectionLoss`，主容器重启会连带 sidecar；controller 默认 replicas=1 无 HA | EXP-002 已完成：升级 v5.0.1、移除 attacher、L1-04 改为故障域新口径；EXP-009 已补齐 controller HA 能力面（leases RBAC、Helm `leaderElection` 可选启用、`replicas>1` 时 PDB、默认 topologySpreadConstraints、RollingUpdate 策略）；单节点 k3s 下以 2 副本验证 leader election 与 leader pod 删除后 21.35s 租约切换/PVC 创建删除与数据访问收敛；跨节点反亲和/节点故障切换因单节点环境未验证；默认仍 replicas=1、leaderElection=false；sidecar 行为不修改 CSI 进程规避 |
| Publish 路径校验顺序 | Phase 2/EXP-003 已在 probe/启动挂载前校验 `CurvineSubPath` 与子路径 containment，越界路径不产生 FUSE/目录副作用 | 保持错误码 `InvalidArgument`；由 `TestPhase2InvalidPublishPathHasNoMountSideEffects` 锁定 |
| 其他运维项 | DeleteVolume 全量 List PV；Phase 3 已补齐 HealthChecker/FuseManager/nodeService 后台停止与 Driver.Stop 收尾；Phase 5/EXP-006 已在 D2 路径补齐热重启日志/操作查询；Phase 6 已由 EXP-007 修复 P2-1、由 EXP-008 修复 D1 P2-4（结构化 `HotRestart:` 事件，L3-15 D1 8/8 硬断言 PASS）、由 EXP-009 修复 HealthChecker 周期/挂载感知恢复与 probe 超时 goroutine 累积并落地 controller HA 能力面 | 剩余：DeleteVolume 全量 List PV 维持；controller HA 跨节点验证（反亲和/节点故障切换/滚动更新窗）待多节点环境；默认单副本口径保持 |
| Phase 4 前置验证 G-2/G-4 | EXP-004G 已通过：hostPath/Bidirectional 下 FUSE mount、target bind、Secret 投影与 Pod 挂载传播时序可观测（setup 1.556s、teardown 2.943s <= `T_recover=120s`）；外部 stale/Secret 删除/快照损坏均保守跳过或 fail-closed、不误清理且存量 Pod/FUSE PID/I/O 不变，下一次 mutation 约 8.2s 恢复全量权威快照；Go 矩阵 24 项含 `-race`、harness 57 项通过 | 保留同步 Secret 权威与保守 reconciler；暂不引入异步投影或本地 journal，继续单写者 + 幂等 mutation + 失败回滚重试；Phase 4/EXP-005 已按窄范围单独评审后启动并通过 |
| Phase 4 窄范围 EXP-005 | EXP-005 已通过（代码 `592a8fb`，镜像 `c67bcba7-r9`）：FUSE 启动固定 500ms 等待改为总 5s 内 50ms 间隔就绪轮询，基线 `506.24ms`/`509.94ms` → `1.56ms`/`2.41ms`（单测快路径 `313.5µs`），验证失败仍 kill+Wait+清理挂载点、验证调用挂起保留旧行为 warning；reconciler 新增 `RECONCILE_INTERVAL`/`RECONCILE_GRACE_RUNS`（默认 30s/2、最小 1s/1）；1/100/200/1000 规模基线显示多挂载恢复（`max_concurrent_spawns=1`）、Secret 快照写入、reconciler 单轮扫描 1000 规模均为毫秒级且量级不变 | 由 `phase5_opt_test.go` 锁定；Go 全量 `8.613s`、race 子集 `1.761s`、harness 57 项通过；L0/L1/L2/L3/E4 全量回归与基线一致（E4 `pod_recreated_count=1` 仅 B1 允许重建、`T_recover=120s` 内、零残留）；不引入 Secret 异步投影、节点本地 journal/cache、Secret schema/分片/写顺序变更与 GC 清理条件放宽 |
| Phase 6 D1 热重启可观测性 | EXP-008 已修复 P2-4：D1 直接 `SIGUSR1` 的接管/失败回退路径输出结构化 klog `HotRestart:` 事件（`trigger=D1`，含 requestID/mountKey/mntPath/clusterID/volumes/oldPID/newPID/elapsed/action/result/sig，失败附 error）；覆盖接管成功、状态同步失败、无后继回退、状态清理失败及 `MountReady`/`StartFuseProcess` 复用接管；采用结构化 klog 事件，不新增 Kubernetes EventRecorder 依赖；D2 日志保持独立 | 由 `phase6_d1_observability_test.go` 锁定；harness `d1_hot_restart_log_issues` 与 L3-15 D1 日志检查提升为硬断言（8/8 PASS，oldPID 24→newPID 88、requestID 关联、Secret `fuse-pid` 校准 88）；L3 全量默认 D2 回归 PASS，回归后无残留 |
| Phase 6 残余硬化与 controller HA | EXP-009 已修复：HealthChecker 周期可配置（`HEALTH_CHECK_INTERVAL` 默认 30s、最小 1s、非法回退）并对活进程调用 `mountReadyForReuse`，仅 mount table 未挂载或明确 `ENOTCONN`/`ENOENT`/`EBADF` 时在 lifecycle 锁内 `recoverUnusableMount`（停止 daemon、移出进程 map、持久化 PID 清 0、保留卷引用），`EIO`/超时/读取失败不误杀；`probeFuseMountRoot` per-mount bounded singleflight 限制每 mount 最多一个悬挂 stat goroutine 并清理完成项；Helm/静态清单补 leases RBAC，chart 增加 `controller.leaderElection`（注入 `--leader-election=true`、`--leader-election-namespace=$(NAMESPACE)` 与 `NAMESPACE` env）、`replicas>1` 时 PDB（`minAvailable=1`）、默认 topologySpreadConstraints（hostname/`ScheduleAnyway`）与 RollingUpdate `maxUnavailable=0/maxSurge=1`、`node.healthCheckInterval` 条件 env | 由 `phase6_residual_test.go` 6 个测试函数与 Go 全量/定向 `-race` 锁定；harness `test_provisioner_leader_election_rbac_compatible` 断言 leader election 参数与 leases RBAC 同时存在（67 项通过）；单节点集群 2 副本 leader election 验证：lease `curvine/curvine` 持有者变化、leader pod 删除后 21.35s 新 leader 接管、切换后 PVC 新建/删除与数据读写正常、PDB ALLOWED DISRUPTIONS 1；默认部署（replicas=1、leaderElection=false）恢复并回归 L0/L1/L2/L3/E4；跨节点反亲和与节点故障切换未在单节点环境验证 |
| Phase 5 CSI 编排热重启（D2） | EXP-006 新增 embedded 本地 Unix HTTP 控制面与 `hot-restart`/`hot-restart-status` CLI：`volumeId`/`mountKey`/`mntPath` 精确选目标、缺失零副作用、非法/歧义拒绝、同挂载并发同 `operationId` 去重、`wait=false` + 状态查询（最近 64 条）、锁内 `SIGUSR1` 后继接管（单 successor、mounted table、argv 一致、状态 PID 同步）；`CSI_CONTROL_SOCKET` 默认 `/tmp/curvine-csi-control.sock`（0600/目录 0700，stale 替换、普通文件保护、退出清理） | 由 `phase6_hot_restart_test.go` 14 个测试函数与定向 `-race` 锁定；集群 L3-13（20/20）、L3-15（8/8，D2 日志由 OBSERVE 提升为硬断言）、L3 全量（L3-01/02/06/13/14/15 PASS、L3-03 standalone SKIP）、E4-07 后端中断 + D2 组合（old 2802→new 2871、0.105s、无 Pod 重建/restage）通过；全量 L0/L1/L2/E4 回归与基线一致（L0-12 已知 P2-1、E4-00～E4-08 全 PASS，回归后无活跃 CSI 残留）；standalone 不启用 D2 |

## 6. 重构 Go/No-Go 门槛（防止玩具化）

1. **契约不变**：`embedded_contract_test.go` 全部通过；§1.1 golden 向量、§1.2 Secret JSON、请求校验错误码、access mode 矩阵、RPC 能力表面不回归（除非显式决策并更新记录）。
2. **容量不缩水**：相同形状与规模下 `mounts.json` 字节数、写入/加载可承受规模不得明显劣于 §4.2；不得引入无界内存增长或单条投影超限而无检测。
3. **并发不倒退**：保留同 mount 串行与保守探测；不同 mount 启动应能够并发（Phase 2 指标：并发 spawn 重叠数随并发数增长），且 RPC 快路径不长期持全局锁/不跨 K8s 网络 I/O 持状态锁。
4. **恢复不退化**：B1 验收口径、SIGUSR1 接管、真实 errno 分类、清理后零孤儿、`T_recover=120s` 门槛全部保持；新增清理错误语义必须可重试且幂等。
5. **可回退**：Secret/PV/挂载布局兼容旧版本；实验各阶段独立提交/标签，基线分支与保存点只读保留，实验分支未经授权不推送。
6. **试验可复现**：后续实验需复跑 `embedded_contract_test.go` 与 `embedded_baseline_test.go`，并新增实验目录记录原始输出；历史记录不得覆盖。
