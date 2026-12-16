# EXP-003：Phase 2 低风险核心重构（精确查找、per-mount 串行化、FuseSupervisor、清理错误语义、懒初始化）

- 日期：2026-12-16
- 执行人：szbr00
- 阶段/对应路线：Phase 2 / EXP-003
- 分支：`exp/csi-internal-refactor`
- commit：tag `exp-csi-refactor-phase2` 指向的提交（Phase 2A `14ce768`、2B `e2af90d`、2C `153d54b`、2D `c8d0852` + 本记录归档提交）
- 阶段 tag：`exp-csi-refactor-phase2`
- 对照基线：EXP-000-baseline-r4（`da827bc`）、EXP-001（`exp-csi-refactor-phase1a`）、EXP-002（`exp-csi-refactor-phase1b`）
- 镜像与部署版本：`127.0.0.1:5000/curvine-test/runtime:c67bcba7-r6`（CSI binary `dev-test`，commit `c8d0852`，buildDate `2026-12-16_exp003`）；controller provisioner 保持 `registry.k8s.io/sig-storage/csi-provisioner:v5.0.1`，controller 3 容器
- 环境（embedded/节点/后端/集群）：embedded 主线；单节点 k3s；Curvine master/worker 为 host-network Docker；普通用户 Go 1.26.0 工具链

## 1. 假设与目标

- 假设：节点生命周期路径对 `volumeHandle` 结构的隐式依赖、全局挂载锁与进程表耦合、清理失败静默成功、以及 driver 启动即触碰节点状态，是 Core 内部脆弱性的主要来源；通过 TDD 将行为收敛到不透明查找、per-mount 串行化、统一进程身份、可重试清理错误与懒初始化，可在不改变对外契约的前提下提升并发与可恢复性。
- 本次改动范围（按四个可单独回退的子提交拆分）：
  - 2A `14ce768`：新增 `volumeMountLookup` 不透明 `volumeID` 查找接口与 `mountStateVolumeLookup`；`NodeUnstageVolume` 通过接口查找挂载，`ParseVolumeHandle` 仅保留在默认 lookup 的 legacy fallback 内，生命周期代码不再直接解析 handle 结构。
  - 2B `e2af90d`：新增 per-mount `keyedLifecycleLocks`（同 mount key 串行、不同 mount 并发、等待支持 context 取消）；`FuseManager` 长操作不再持有 manager-wide 锁；`MountState` 使用独立 `persistMu` 串行化快照写，状态互斥锁不再覆盖 Secret API I/O，写失败时回滚内存变更；`GetMount`/`FindMountForVolume`/`FindMountsByClusterIDAndFSPath`/`GetAllMounts` 返回深拷贝；Publish 越界路径校验先于 mount 副作用。
  - 2C `153d54b`：新增 `FuseSupervisor`，统一以 PID + 启动时间 + cmdline + 挂载点确认进程身份，集中实现存活判定、进程发现、启动归一化、SIGUSR1 后继接管、kill/stop；ESRCH 视为已停止，其他 kill 错误返回真实错误；保留现有健康探针分类与 adopted 进程回收。
  - 2D `c8d0852`：
    - 清理错误语义：`StopFuseProcess` 在卸载、停止、清理 stray 进程或删除 mount state 任一步失败时返回 wrapped error 并保留进程表与状态所有权；`NodeUnstageVolume` 对最后引用/零引用 legacy fallback 先 `StopFuseProcess` 再决定状态回收，失败返回 `codes.Unavailable` 可重试错误；共享引用只释放对应引用，失败同样可重试；重复清理幂等。
    - RPC 健壮性：`logUnaryInterceptor` 增加 `recover`，记录 panic 与堆栈并返回泛化 `codes.Internal`，不泄露 panic 内容；正常响应与错误透传保持不变。
    - 懒初始化：`NewDriver` 不再构造 node/controller/PV；非法 `MOUNT_MODE` 不再 `Fatal`，首次 Node RPC 返回 `codes.FailedPrecondition`；Node 工厂失败返回 `codes.Unavailable` 且不缓存，成功初始化一次；Controller 首次 `DeleteVolume` 时懒初始化 PV client，失败不缓存并可重试；`PVClient.clientset` 改为 `kubernetes.Interface` 便于 fake 测试。
  - 测试：新增 23 个 Phase 2 单元测试（`phase2_volume_lookup_test.go`、`phase2_concurrency_test.go`、`phase2_supervisor_test.go`、`phase2_cleanup_errors_test.go`、`phase2_driver_test.go`），覆盖不透明查找、并发与锁、进程身份、清理失败/重试、Secret schema 兼容、driver 懒初始化与 panic 恢复。
- 明确不改变的内容：Secret schema 与 `ref-count`/`volumes`/可选 `staged-volumes` 字段语义；PV/PVC/StorageClass 参数与 `volumeHandle`/mountKey/挂载布局 golden；FUSE argv 与参数过滤；CSI 能力面与既有 RPC 正常返回/错误码约定（清理失败由静默成功改为可重试错误是 Phase 2 计划内修正）；恢复契约 B1、`T_recover=120s`、SIGUSR1 热重启、后端暂态/EIO 不触发破坏性清理；Unpublish 仍只卸载 bind target，Stage/Published 引用统一由 Unstage 释放（显式保留该语义）；不扩展 standalone 能力，不启用 controller HA。
- 预期收益与风险：消除跨 mount 全局串行与状态读被 Secret 写阻塞，进程身份更严格，清理失败可重试不误删，controller 不触碰节点状态；风险为锁顺序、错误语义与懒初始化状态机，已通过新增单测与完整回归矩阵验证。

## 2. 执行命令

```bash
# 单元测试（普通用户环境，未设置 STANDALONE_HOST_MOUNT_BASE_DIR）
env -u STANDALONE_HOST_MOUNT_BASE_DIR go test ./pkg/csi -count=1

# 容量、并发与状态锁基线复跑
env -u STANDALONE_HOST_MOUNT_BASE_DIR go test ./pkg/csi -run 'TestEmbeddedCapacityBaseline|TestEmbeddedBaselineFuseLifecycleConcurrency|TestEmbeddedBaselineStateLockDuringSecretWrite|TestPhase2ConcurrentDifferentMountStartsOverlap|TestPhase2StateReadNotBlockedBySecretWrite' -count=1 -v

# Go benchmark（与契约清单同口径）
env -u STANDALONE_HOST_MOUNT_BASE_DIR go test ./pkg/csi -run '^$' -bench 'BenchmarkEmbedded' -benchtime=100x -benchmem -count=1

# harness 单测
python3 -m unittest scripts/tests/test_harness_unit.py

# 构建并部署 Phase 2 镜像
go build -ldflags "-X github.com/curvineio/curvine-csi/pkg/csi.driverVersion=dev-test   -X github.com/curvineio/curvine-csi/pkg/csi.gitCommit=c8d0852   -X github.com/curvineio/curvine-csi/pkg/csi.buildDate=2026-12-16_exp003"   -o ../../../artifacts/csi main.go
CURVINE_IMAGE=127.0.0.1:5000/curvine-test/runtime:c67bcba7-r6 bash scripts/build-runtime-image.sh
CURVINE_IMAGE=127.0.0.1:5000/curvine-test/runtime:c67bcba7-r6 bash scripts/render-manifests.sh
for f in namespace serviceaccount clusterrole clusterrolebinding csidriver deployment daemonset-embedded; do
  kubectl apply -f manifests/$f.yaml
done
kubectl -n curvine rollout status deploy/curvine-csi-controller --timeout=120s
kubectl -n curvine rollout status ds/curvine-csi-node --timeout=120s

# 回归矩阵（顺序执行）
python3 env/scripts/run_l0.py
python3 env/scripts/run_l1.py
python3 env/scripts/run_l2.py --cases L2-12
python3 env/scripts/run_l3.py --cases L3-01,L3-02,L3-06,L3-14,L3-15
python3 env/scripts/run_e4.py --allow-backend-restart
```

## 3. 验证结果

| 验收项 | 结果 | 证据 |
| --- | --- | --- |
| 单测 | PASS | `reports/go-test-pkg-csi-exp003.log`：`ok github.com/curvineio/curvine-csi/pkg/csi 8.464s` |
| 内嵌基线/并发复跑 | PASS | `reports/go-test-pkg-csi-exp003-baseline.log`：容量字节不变；跨 mount spawn 重叠 8（基线 1），状态读不被 Secret 写阻塞 |
| Go benchmark | PASS | `reports/go-test-pkg-csi-exp003-bench-summary.log`：lookup/persistence 与基线同阶；原始日志见工作区 |
| harness 单测 | PASS | `reports/test-harness-unit-exp003.log`：46 tests OK（Phase 2 未改 harness，回归确认） |
| L0 | PASS（基线项除外） | `reports/L0-20261216-182522.md`：L0-01～L0-11 PASS；L0-12 为已知缺陷基线（P2-1，能力声明不一致，未变） |
| L1 | PASS | `reports/L1-20261216-183222.md`：L1-01～L1-05、L1-07、L1-10、L1-11 PASS；L1-06/08/09 standalone 用例 SKIP |
| L2 | PASS | `reports/L2-20261216-184045.md`：L2-12 PASS（123.3s） |
| L3 | PASS | `reports/L3-20261216-184255.md`：L3-01/02/06/14 PASS；L3-15 为已知基线 OBSERVE（P2-4 热重启日志缺失） |
| E4 | PASS | `reports/E4-20261216-184713.md`：E4-00～E4-08 全部 PASS |
| 专项/新增测试 | PASS | 23 个 Phase 2 单测：`TestPhase2NodeUnstageUsesOpaqueVolumeLookup`、`TestPhase2NodeUnstageDoesNotParseHandleWhenLookupReturnsMiss`、`TestPhase2DefaultVolumeLookupPreservesLegacyFallback`、`TestPhase2ConcurrentDifferentMountStartsOverlap`、`TestPhase2SameMountStageWaitersHonorContext`、`TestPhase2InvalidPublishPathHasNoMountSideEffects`、`TestPhase2StateReadNotBlockedBySecretWrite`、`TestPhase2StateMutationRollsBackOnSecretWriteFailure`、`TestPhase2SupervisorIdentityRequiresStartTimeAndCmdlineMount`、`TestPhase2SupervisorStartNormalizesIdentity`、`TestPhase2SupervisorAdoptPreservesOldMetadata`、`TestPhase2SupervisorStopTreatsESRCHAsSuccessAndReturnsRealErrors`、`TestPhase2StopFuseProcessPreservesOwnershipOnFailures`、`TestPhase2StopFuseProcessRetriesStateRemovalFailure`、`TestPhase2UnstageOpaqueHandleRetriesAfterStopFailure`、`TestPhase2UnstageSharedVolumeReturnsErrorOnStateWriteFailure`、`TestPhase2SecretSchemaStaysReadableAcrossStageReferenceField`、`TestPhase2NewDriverDefersNodeAndPVInitialization`、`TestPhase2InvalidMountModeIsDeferredAndControllerStillWorks`、`TestPhase2NodeInitializationFailureIsRetryable`、`TestPhase2ConcurrentNodeInitializationRunsOnce`、`TestPhase2ControllerPVClientIsLazyAndRetriesFailures`、`TestPhase2UnaryInterceptorRecoversPanic` |

关键断言证据：

- 不透明查找（2A）：Unstage 命中 lookup 时不解析 handle；lookup 未命中时默认实现保留 legacy fallback，解析失败/多匹配不误清其他挂载。
- 并发与状态一致性（2B）：
  - `fuse_start_workers=8 max_concurrent_spawns=8 elapsed=20.26ms`（基线为 `max_concurrent_spawns=1 elapsed=163.2ms`），不同 mount 启动不再全局串行。
  - `read_blocked_while_secret_write_in_progress=false read_wait=81.86µs`（基线为 `true`，等待约 50ms 注入阻塞）；Secret 写入失败回滚内存，读路径不被 API I/O 阻塞。
  - `TestPhase2InvalidPublishPathHasNoMountSideEffects` 确认越界路径在挂载副作用前拒绝。
- 进程监管（2C）：存活判定要求 PID 存活、启动时间一致（若已记录）且 cmdline 服务目标挂载点；SIGUSR1 后继接管保留旧元数据；ESRCH 幂等成功，其他 kill 错误返回真实错误。
- 清理错误语义（2D）：`StopFuseProcess` 在 unmount/kill/stray kill/RemoveMount 失败时保留 process 与 mount state 并返回 error；Unstage 最后引用或 zero-ref legacy fallback 失败返回可重试 `Unavailable`，重试后成功清理且不触碰其他挂载；共享引用写失败不卸载 FUSE，重试仅移除目标引用。
- 懒初始化与 panic 恢复（2D）：`NewDriver` 后 node/controller/PV 均未初始化；仅 Node RPC 构造 Node 服务且并发只成功一次；controller RPC 不触碰节点/PV；非法 `MOUNT_MODE` 返回 `FailedPrecondition` 而 controller 仍可用；unary interceptor panic 返回泛化 `Internal` 不泄露 panic 内容。
- L0：L0-06 静态 PV 清理 `no residual state/FUSE`；L0-11 节点重启后清理 `entries=[]; procs=[]`；L0-10 重复 Stage/Publish/Unstage 幂等且最后引用清理无残留；L0-04 共享卷删除后仅最后引用停止 FUSE。
- L1：L1-04 `clean=True; entries=0; procs=0`，provisioner v5.0.1 与主容器故障域口径通过；L1-05/L1-07 按 B1 记录 `pod_recreated=true`，新 Pod restage 后数据完整、单 FUSE/state；L1-10 共享挂载删除 V1 后 V2 `ref-count=1` 且 FUSE 存活。
- L2-12：完成 8 个 churn 卷生命周期与 3 次 `node-restart`、3 次 `fuse-kill` 注入，`permanent_errors=[]`，基线 Pod 重建/restage 后恢复，孤儿审计 `issues=[]`，基线清理 `clean_ok=True`。
- L3：L3-01 热重启旧/新 PID `291→355`、mount ID `2896` 保持、Secret `fuse-pid=355`、`pod_recreated=false`、无状态文件残留；L3-02 共享/并发热重启保持 ref-count 与 mount ID；L3-06 重建 Pod 复用已热重启挂载不 restage；L3-14 argv/参数完全一致；L3-15 状态 PID 校准与清理 PASS，仅热重启日志/Events 为已知 P2-4 OBSERVE。
- E4：
  - 后端中断：E4-01 恢复 5.529s（EIO×2）、E4-02 9.586s、E4-03 25.006s（ETIMEDOUT×1）；FUSE PID/mount ID 保持，`restage_triggered=false`、`pod_recreated=false`，单 FUSE/mount/state。
  - abort/EIO：E4-05 重建恢复 1.587s、E4-06 1.59s；E4-06 共享引用 `ref-count=2`、C 独立清理 `entries=[] procs=[]`、B 删除后 A 保持 `ref-count=1` 且可读。
  - D1：E4-07 后端中断期间 SIGUSR1 热重启 `2514→2585` 耗时 0.15s，`pod_recreated=false`、`restage_triggered=false`。
  - E4-08 3 轮交替注入（worker-restart / fuse-abort / worker-restart）均收敛，`pod_recreated_count=1`，errno 统计 `EIO×2, ENOTCONN×1`，最终无双 FUSE/mount/state。
- Secret/回退兼容：`TestEmbeddedMountSecretSchemaGolden` 继续通过；`TestPhase2SecretSchemaStaysReadableAcrossStageReferenceField` 确认 legacy JSON 与 `staged-volumes` 可选字段可被旧结构读取，`ref-count`/`volumes` 不变。

## 4. 与基线对比

| 指标 | 基线 EXP-000 | 本次 EXP-003 | 变化与说明 |
| --- | --- | --- | --- |
| 恢复耗时 / T_recover | 后端中断 5.5–25.0s；abort 重建约 1.59s；D1 0.14s；T_recover=120s | 后端中断 5.529/9.586/25.006s；abort 重建 1.587/1.59s；D1 0.15s；均在 120s 内 | 未劣化，E4 同口径通过 |
| `pod_recreated` / `restage_triggered` | 后端中断不重建；abort 后重建+restage（B1 允许）；D1 热重启不重建不 restage | E4-01/02/03/04/07 false/false；E4-05/06 与 E4-08 round2 按 B1 重建+restage；L1-05/07 同基线 | 未出现非预期扩大 |
| 数据完整性与单 FUSE/mount/state | 通过 | 通过 | E4/L3/L1 数据隔离、单 FUSE 与状态一致 |
| 孤儿清理结果 | 清理后 0 残留 | L0-06/L0-11/L1-04/L2-12/E4-06 均无 state/FUSE/mount/Pod 残留 | 硬断言全部 PASS |
| 清理失败与重试语义 | Unstage 清理失败仅 warning 仍成功 | 返回值 `Unavailable` 可重试；`StopFuseProcess` 失败保留所有权，重试成功；单测覆盖 | Phase 2 修正，幂等只用于目标状态已达成 |
| P1-4 sidecar 行为（如涉及） | 主容器重启连带 sidecar（旧 L1-04 口径） | EXP-002 对齐 provisioner v5.0.1、移除 attacher、L1-04 故障域新口径通过，清理 `entries=0 procs=0` | 未劣化 |
| P1-5 静态 PV 残留（如涉及） | 非结构化 handle 解析失败提前返回，残留 FUSE/state | EXP-001 修复后本阶段 L0-06 硬断言 no residual、L0-11 `entries=[] procs=[]` | 保持 |
| RPC 延迟与 Secret 写入（如涉及） | 容量形状 payload 27512/275012/1375012/2751012 bytes（典型）；跨 mount spawn 并发 1；Secret 写期间读阻塞约 50ms | payload 字节逐一相等；跨 mount spawn 并发 8，耗时 20.3ms（原 163.2ms）；写期间读不阻塞（wait 81.9µs）；同口径 100x benchmark lookup/persistence 同阶（单次运行有噪声）；无独立 RPC 延迟基线 | 容量未缩水，并发与状态锁改善；容量/并发曲线完全复现，RPC 级专项压测留待后续环境 |
| 回退后 Secret 可读 | 旧版本读取 golden 通过 | golden/legacy/Stage 字段兼容测试通过，`ref-count`/`volumes` 未变 | 旧版本可正常读取 |
| 角色隔离 / 懒初始化 | `NewDriver` 无条件初始化 node，controller 启动触碰节点 Secret | controller 路径不初始化 node/PV；非法 mode 不 Fatal；并发 Node 初始化一次；失败可重试 | Phase 2 修正 |

## 5. 观察项与残余问题

- 观察：L0-12 仍为已知缺陷基线 P2-1（`GetPluginCapabilities` 声明 `VolumeExpansion_OFFLINE` 但 Expand RPC 未实现），本阶段按要求未顺手修改；L3-15 仍为 P2-4 现状基线（热重启状态校准与清理 PASS，仅日志/Events 缺失）；L1-05/L1-07/L2-12 中同 Pod 不自动恢复、重建 Pod 后恢复属于 B1 既有口径，未扩大。
- 明确决策：`NodeUnpublishVolume` 保持“仅卸载 bind target、不释放引用”，Stage/Published 引用由 `NodeUnstageVolume` 释放；本次不改变既有引用边界，避免在 Unpublish 与 Unstage 之间提前停止共享挂载/FUSE。
- 残余后续：`NewMountState` 加载失败仍 warning 并以空状态启动、Secret Update 无 409 冲突重试、HealthChecker 仍为 30s 存活检查、probe 超时 goroutine 残留与 controller HA 未启用；这些属于 Phase 3/后续范围。无独立 RPC 延迟基准，本阶段以容量字节、并发特征与端到端恢复耗时对照。

## 6. 原始报告归档

| 报告/日志 | 归档路径 | 工作区原始路径 | 说明 |
| --- | --- | --- | --- |
| L0 报告（Markdown） | `reports/L0-20261216-182522.md` | `project/curvine-csi/env/reports/L0-20261216-182522.md` | embedded L0-01～L0-12（节点 IP 已脱敏） |
| L0 报告（JSON） | `reports/L0-20261216-182522.json` | `project/curvine-csi/env/reports/L0-20261216-182522.json` | 原始结构化结果（已脱敏） |
| L1 报告（Markdown） | `reports/L1-20261216-183222.md` | `project/curvine-csi/env/reports/L1-20261216-183222.md` | embedded L1 全量回归 |
| L1 报告（JSON） | `reports/L1-20261216-183222.json` | `project/curvine-csi/env/reports/L1-20261216-183222.json` | 原始结构化结果（已脱敏） |
| L2-12 报告（Markdown） | `reports/L2-20261216-184045.md` | `project/curvine-csi/env/reports/L2-20261216-184045.md` | 并发故障与状态恢复小压测 |
| L2-12 报告（JSON） | `reports/L2-20261216-184045.json` | `project/curvine-csi/env/reports/L2-20261216-184045.json` | 原始结构化结果（已脱敏） |
| L3 报告（Markdown） | `reports/L3-20261216-184255.md` | `project/curvine-csi/env/reports/L3-20261216-184255.md` | L3-01/02/06/14/15 |
| L3 报告（JSON） | `reports/L3-20261216-184255.json` | `project/curvine-csi/env/reports/L3-20261216-184255.json` | 原始结构化结果（已脱敏） |
| E4 报告（Markdown） | `reports/E4-20261216-184713.md` | `project/curvine-csi/env/reports/E4-20261216-184713.md` | E4-00～E4-08 |
| E4 报告（JSON） | `reports/E4-20261216-184713.json` | `project/curvine-csi/env/reports/E4-20261216-184713.json` | 原始结构化结果（已脱敏） |
| 单测日志 | `reports/go-test-pkg-csi-exp003.log` | `project/curvine-csi/env/reports/go-test-pkg-csi-exp003.log` | 普通用户全量 `pkg/csi` 单测 |
| 内嵌基线/并发日志 | `reports/go-test-pkg-csi-exp003-baseline.log` | `project/curvine-csi/env/reports/go-test-pkg-csi-exp003-baseline.log` | 容量、跨 mount 并发、状态锁对比 |
| benchmark 摘要 | `reports/go-test-pkg-csi-exp003-bench-summary.log` | `project/curvine-csi/env/reports/go-test-pkg-csi-exp003-bench.log` | 100x benchmark 结果摘要（原始日志较大，留在工作区） |
| harness 单测日志 | `reports/test-harness-unit-exp003.log` | `project/curvine-csi/env/reports/test-harness-unit-exp003.log` | 46 tests OK |
| 回归控制台日志 | `reports/exp003-regression-console.log` | `project/curvine-csi/env/reports/exp003-regression-console.log` | L0/L1/L2/L3/E4 顺序执行摘要 |

快照目录：`env/reports/snapshots/20261216-182522/`（L0）、`20261216-183222/`（L1）、`20261216-184045/`（L2）、`20261216-184255/`（L3）、`20261216-184713/`（E4）（不入 git，仅登记）

## 7. 结论与决策

- 验收门结论：通过（完整单测、L0 embedded、L1、L2-12 强化并发、L3 子集、E4-00～E4-08 全通过；基线允许的 SKIP/OBSERVE/已知 FAIL 与旧口径保持一致；恢复与清理指标未劣化；容量字节不变并改善跨 mount 并发与状态读阻塞）
- 决策：保留
- 回退点（tag/commit）：各子提交 `14ce768`、`e2af90d`、`153d54b`、`c8d0852` 可按需单独 revert；阶段整体回退到 `exp-csi-refactor-phase1b`（`03b2534`）或基线 `csi-stability-savepoint-r4`（`da827bc`）；阶段 tag：`exp-csi-refactor-phase2`（本地，未推送）
- 后续动作：进入 Phase 3（EXP-004，保守 Reconciler/GC 与状态快照校验）；保留 `NodeUnpublishVolume` 引用语义决策、controller HA 与上述残余项按路线图推进。
