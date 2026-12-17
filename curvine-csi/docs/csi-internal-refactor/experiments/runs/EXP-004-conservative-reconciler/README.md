# EXP-004：Phase 3 保守 Reconciler、状态快照校验与可观测性

- 日期：2026-12-17
- 执行人：szbr00
- 阶段/对应路线：Phase 3 / EXP-004
- 分支：`exp/csi-internal-refactor`
- commit：`6e0a631`（`feat(csi): add conservative mount reconciler and snapshot validation`）+ 本记录归档提交
- 阶段 tag：`exp-csi-refactor-phase3`
- 对照基线：EXP-000-baseline-r4（`da827bc`）、EXP-003（`exp-csi-refactor-phase2`）
- 镜像与部署版本：`127.0.0.1:5000/curvine-test/runtime:c67bcba7-r7`（CSI binary `dev-test`，commit `6e0a631`，buildDate `2026-12-17_exp004`）；controller provisioner 保持 `registry.k8s.io/sig-storage/csi-provisioner:v5.0.1`
- 环境（embedded/节点/后端/集群）：embedded 主线；单节点 k3s；Curvine master/worker 为 host-network Docker；普通用户 Go 1.26.0 工具链

## 1. 假设与目标

- 假设：在 Secret 仍为同步权威的前提下，周期对账真实 mountinfo/proc/Secret 快照，并在可证明零引用或运行时无状态孤儿且无活跃操作时执行清理，同时把状态加载/快照校验与并发写冲突显式化，可消除重启后零引用与运行时无状态挂载残留，且不因 Secret 延迟、陈旧读、后端错误或探测超时误删在用挂载。
- 本次改动范围（commit `6e0a631`，9 个文件）：
  - **状态加载 fail-closed 与快照校验**（`mount_state.go`）：`NewMountState` 对 Secret 非 NotFound 读取错误或损坏快照返回错误，不再空状态启动；Secret 不存在或缺少 `mounts` key 仍允许空状态启动。新增 `decodeMountState` 校验 JSON、挂载路径绝对、cluster-id 非空、fuse-pid/ref-count 非负、`ref-count == len(volumes)`、mount key 唯一、`volumes`/`staged-volumes` 各自不重复且互不重叠。新增权威 Secret 快照读取 `readSecretSnapshot`，Secret NotFound 或缺少 `mounts` key 返回 `errMountSecretSnapshotUnavailable`，由协调器保守跳过。
  - **Secret 写冲突重试**（`k8s_client.go`）：`UpdateSecretData` 最多 5 次循环，每次执行 GET + mutate + Update；`apierrors.IsConflict` 时重取重试，NotFound 时转为创建，最终失败以 `%w` 返回真实错误。
  - **per-mount 生命周期键统一**（`lifecycle_lock.go`、`node.go`、`fuse_manager.go`）：新增 `getMountLifecycleKey(mntPath) = "mount:"+mntPath` 与 `keyedLifecycleLocks.tryAcquire` 非阻塞获取；Node 与 FuseManager 的所有挂载生命周期操作统一使用该键（进程表 key 保持 `mnt@cluster`）。
  - **保守 Reconciler**（`reconcile.go`）：
    - 默认 `interval=30s`、`graceRuns=2`；每轮读取权威 Secret 快照、内存状态、mountinfo 与 `/proc` FUSE 进程；内存与 Secret 不一致时发出 `validate_snapshot`/`skip_stale` 并重置观察窗口；Secret 快照不可用或读取/解析错误时跳过并重置观察。
    - 仅处理 staging 基目录下 `<base>/<key>/fuse-mount` 路径；候选仅包括零引用状态挂载（`stop_zero_reference_mount`，要求 `RefCount==0 && len(Volumes)==0 && len(StageVolumes)==0`）与无状态 runtime orphan（`cleanup_orphan_mount`）。
    - 观察记录包含证据签名（action/mntPath/cluster/oldPID）与连续轮次，证据变化自动重置窗口；活跃操作占用 Node 或 FuseManager 生命周期锁时发出 `skip_busy` 并重置窗口；清理前非阻塞同时获取两把锁并复核候选。
    - 清理失败保留观察以便下轮立即重试并保留所有权；成功发出 `ok`（`NewPID=0`）。事件统一包含 `RequestID(req-前缀)`、`MountKey`、`OldPID`、`NewPID`、`Action`、`Result`、`Detail`，默认写结构化 klog。
    - 不探测后端；已引用挂载在后端 EIO/超时期间不会被列入候选，不触发破坏性清理。
  - **运行时孤儿清理与后台停止**（`fuse_manager.go`、`node.go`、`driver.go`）：`fuseProcInfo` 增加 `MntPath`/`ClusterID`，新增 `listAllFuseProcesses`（`/proc` 读取失败返回错误，不当作空集）；新增 `cleanupOrphanMountLocked` 卸载并停止对应 FUSE；`FuseManager.StopBackground` 与 `HealthChecker.Stop` 幂等停止并等待循环退出；`nodeService` 启动协调器循环并在 `Stop()` 中幂等停止协调器与后台健康检查；`Driver.Stop()` 在 gRPC 优雅停止后调用 node `Stop()`。
  - **测试**：新增 18 个 Phase 3 单元测试（`phase3_state_test.go`、`phase3_reconciler_test.go`），覆盖状态 fail-closed、损坏快照表驱动校验、409 重试/放弃、观察窗口与证据变化、活跃锁跳过、stale/unavailable/读取错误跳过、清理失败重试、runtime orphan、staging 基目录边界、已引用卷后端错误不清理、后台循环启停与 `tryAcquire`。
- 明确不改变的内容：Secret schema 与 `mounts.json` 字段语义；PV/PVC/StorageClass 参数与挂载布局 golden；FUSE argv/参数过滤；CSI 能力面与既有 RPC 正常返回/错误码约定；恢复契约 B1、`T_recover=120s`、SIGUSR1 热重启、后端暂态/EIO 不触发破坏性清理；`NodeUnpublishVolume` 仍只卸载 bind target、不释放引用；不引入节点本地 journal/异步状态投影；不启用 controller HA。
- 预期收益与风险：重启后零引用与运行时无状态孤儿可由协调器自愈，状态加载和写冲突更健壮，清理可观测且可重试；风险为观察窗口/锁竞争、核对快照与清理之间的竞态，已通过锁复核、证据重置、保守跳过和混沌单测覆盖。

## 2. 执行命令

```bash
# 单元测试（普通用户环境，未设置 STANDALONE_HOST_MOUNT_BASE_DIR）
env -u STANDALONE_HOST_MOUNT_BASE_DIR go test ./pkg/csi -count=1

# Phase 3 专项 -race
env -u STANDALONE_HOST_MOUNT_BASE_DIR go test -race ./pkg/csi -run 'TestPhase3' -count=1 -v

# 内嵌容量/并发/状态锁基线复跑
env -u STANDALONE_HOST_MOUNT_BASE_DIR go test ./pkg/csi -run 'TestEmbeddedCapacityBaseline|TestEmbeddedBaselineFuseLifecycleConcurrency|TestEmbeddedBaselineStateLockDuringSecretWrite|TestPhase2ConcurrentDifferentMountStartsOverlap|TestPhase2StateReadNotBlockedBySecretWrite' -count=1 -v

# Go benchmark（与契约清单同口径）
env -u STANDALONE_HOST_MOUNT_BASE_DIR go test ./pkg/csi -run '^$' -bench 'BenchmarkEmbedded' -benchtime=100x -benchmem -count=1

# harness 单测
python3 -m unittest scripts/tests/test_harness_unit.py

# 构建并部署 Phase 3 镜像
go build -ldflags "-X github.com/curvineio/curvine-csi/pkg/csi.driverVersion=dev-test   -X github.com/curvineio/curvine-csi/pkg/csi.gitCommit=6e0a631   -X github.com/curvineio/curvine-csi/pkg/csi.buildDate=2026-12-17_exp004"   -o ../../../artifacts/csi main.go
CURVINE_IMAGE=127.0.0.1:5000/curvine-test/runtime:c67bcba7-r7 bash scripts/build-runtime-image.sh
CURVINE_IMAGE=127.0.0.1:5000/curvine-test/runtime:c67bcba7-r7 bash scripts/render-manifests.sh
for f in namespace serviceaccount clusterrole clusterrolebinding csidriver deployment daemonset-embedded; do
  kubectl apply -f manifests/$f.yaml
done
kubectl -n curvine rollout status deploy/curvine-csi-controller --timeout=120s
kubectl -n curvine rollout status ds/curvine-csi-node --timeout=120s

# 主回归矩阵（顺序执行）
python3 env/scripts/run_l0.py
python3 env/scripts/run_l1.py
python3 env/scripts/run_l2.py --cases L2-12
python3 env/scripts/run_l3.py --cases L3-01,L3-02,L3-06,L3-14,L3-15
python3 env/scripts/run_e4.py --allow-backend-restart

# 补充 Secret 丢失/陈旧快照回归
python3 env/scripts/run_l2.py --cases L2-01,L2-02
```

## 3. 验证结果

| 验收项 | 结果 | 证据 |
| --- | --- | --- |
| 单测 | PASS | `reports/go-test-pkg-csi-exp004.log`：`ok github.com/curvineio/curvine-csi/pkg/csi 8.439s` |
| Phase 3 专项 -race | PASS | `reports/phase3-race-exp004.log`：18 个 Phase 3 测试（含子用例）通过，`ok 1.101s` |
| 内嵌基线/并发复跑 | PASS | `reports/go-test-pkg-csi-exp004-baseline.log`：容量字节不变；跨 mount spawn 并发 8、耗时 20.25ms；状态读不被 Secret 写阻塞（read_wait=28µs） |
| Go benchmark | PASS | `reports/go-test-pkg-csi-exp004-bench-summary.log`：lookup 0.66–298µs/op、persistence 与基线同阶（单次运行有噪声） |
| harness 单测 | PASS | `reports/test-harness-unit-exp004.log`：46 tests OK（Phase 3 未改 harness） |
| L0 | PASS（基线项除外） | `reports/L0-20261217-091502.md`：L0-01～L0-11 PASS；L0-12 为已知缺陷基线（P2-1 能力声明不一致，未变） |
| L1 | PASS | `reports/L1-20261217-092158.md`：L1-01～L1-05、L1-07、L1-10、L1-11 PASS；L1-06/08/09 standalone SKIP |
| L2 | PASS | `reports/L2-20261217-093024.md`：L2-12 PASS（132.7s，3 次 node-restart + 3 次 fuse-kill，churn 9 卷 `permanent_errors=[]`、孤儿审计 `issues=[]`、`clean_ok=True`） |
| L2 补充（Secret 丢失） | PASS | `reports/L2-20261217-094403.md`：L2-01 PASS（46.3s，运行中删 Secret 后存量 I/O 持续、新卷收敛、Secret 重建含全部 3 个卷引用、删 V1 后共享 FUSE 存活）；L2-02 PASS（28.7s，删 Secret + 节点插件重启后旧 FUSE 不残留、重建 Pod 后 restage 数据完整、单 FUSE/一致 Secret、同 Pod 自动恢复为已知观察项） |
| L3 | PASS | `reports/L3-20261217-093244.md`：L3-01/02/06/14 PASS；L3-15 为已知基线 OBSERVE（P2-4 热重启日志缺失） |
| E4 | PASS | `reports/E4-20261217-093701.md`：E4-00～E4-08 全部 PASS |
| 专项/新增测试 | PASS | 18 个 Phase 3 单测：`TestPhase3NewMountStateFailsOnSecretReadError`、`TestPhase3NewMountStateFailsOnCorruptSnapshot`、`TestPhase3NewMountStateAllowsAbsentSecretOrKey`、`TestPhase3DecodeMountStateRejectsInvalidSnapshots`、`TestPhase3UpdateSecretDataRetriesConflict`、`TestPhase3UpdateSecretDataGivesUpAfterRepeatedConflict`、`TestPhase3ReconcilerCleansStableZeroReferenceOrphanAndLogs`、`TestPhase3ReconcilerSkipsWhileMountOperationIsActive`、`TestPhase3ReconcilerSkipsStaleSecretSnapshot`、`TestPhase3ReconcilerSkipsOnSnapshotErrors`、`TestPhase3ReconcilerRetriesCleanupFailure`、`TestPhase3ReconcilerSkipsWhenSecretSnapshotUnavailable`、`TestPhase3ReconcilerResetsObservationWhenOrphanEvidenceChanges`、`TestPhase3ReconcilerCleansOrphanRuntimeWithoutState`、`TestPhase3ReconcilerDoesNotTouchPathsOutsideStagingBase`、`TestPhase3ReconcilerKeepsReferencedMountEvenOnBackendErrors`、`TestPhase3NodeServiceStartsAndStopsReconcilerLoop`、`TestPhase3LifecycleLocksTryAcquire` |

关键断言证据：

- 快照与写冲突：`NewMountState` 在 Secret 读取失败或损坏快照时 fail-closed；Secret 不存在/缺 `mounts` key 允许空状态启动；损坏快照覆盖 JSON、重复 mount key、volumes 重复/重叠、ref-count 漂移、相对挂载路径、负 PID/负引用等；`UpdateSecretData` 首次 409 后第二次成功，持续冲突在 5 次内放弃并保持原 Secret。
- 协调器观察窗口与活跃锁：候选需连续 `graceRuns=2` 轮证据一致且无活跃操作；node 或 fuse 生命周期锁被占用时发 `skip_busy` 并重置窗口，解锁后仍需重新等待稳定窗口；证据签名（如旧 PID 变化）变化时重置窗口。
- 保守跳过与边界：Secret 快照内存不一致发 `validate_snapshot/skip_stale`；Secret 快照不可用（缺 key）、Secret/mountinfo/parse/proc 读取错误均跳过或返回错误并重置观察；staging 基目录之外的 FUSE 路径不触碰；已有引用或后端 EIO/超时调用下不执行任何清理（probe 调用 0 次）。
- 清理与重试：零引用状态挂载与无状态 runtime orphan 在稳定窗口后卸载并停止 FUSE，发出含 RequestID/MountKey/OldPID/NewPID/Action/Result/Detail 的事件；清理失败保留观察以便下轮重试并保留所有权；成功发 `ok` 且 `NewPID=0`。
- 后台停止：`nodeService.Stop()` 幂等停止协调器循环与 FUSE 后台健康检查；`FuseManager.StopBackground`/`HealthChecker.Stop` 不提前挂死且等待循环退出；`Driver.Stop()` 调用 node 清理。
- 集群侧断言：L0-06/L0-11/L1-04/L2-12/E4-06 清理后无 FUSE/state/孤儿；L2-01 在 Secret 被删除期间协调器保守跳过且写路径重建 Secret，L2-02 在 Secret 丢失 + 插件重启后无双 FUSE 且 Secret 与真实状态一致；回归结束后最终 Secret 为 `{"mounts":[]}`，宿主无残留 `curvine-fuse` 进程与 `fuse.curvinefs` 挂载，无遗留测试 Pod。

## 4. 与基线对比

| 指标 | 基线 EXP-000 / EXP-003 | 本次 EXP-004 | 变化与说明 |
| --- | --- | --- | --- |
| 恢复耗时 / T_recover | EXP-003：E4-01 5.529s、E4-02 9.586s、E4-03 25.006s；abort 重建约 1.59s；D1 0.15s；T_recover=120s | E4-01 5.492s、E4-02 8.467s、E4-03 21.776s；E4-05/E4-06 重建约 1.55s；E4-07 D1 0.15s；均在 120s 内 | 未劣化，E4 同口径通过 |
| `pod_recreated` / `restage_triggered` | EXP-003：后端中断不重建不 restage；abort 后重建+restage（B1 允许）；D1 不重建不 restage | E4-01/02/03/07 `false/false`；E4-05/06 与 E4-08 round2 按 B1 重建+restage；L2-02 删除 Secret+重启后 `pod_recreated=true`、单 FUSE | 未出现非预期扩大 |
| 数据完整性与单 FUSE/mount/state | 通过 | 通过（L0/L1/L2/E4 与 L3 热重启） | 未变 |
| 孤儿清理结果 | EXP-003：清理后 0 残留 | 清理后 0 残留；新增稳定窗口后自动清理零引用/runtime orphan（单测锁定）；回归结束 Secret `mounts:[]`、宿主无 FUSE/mount/Pod | Phase 3 新增能力且回归无泄漏 |
| 清理失败与重试语义 | EXP-003：Unstage 失败返回可重试 `Unavailable` 并保留所有权 | 保持；协调器清理失败保留观察、下轮重试并保留所有权；`UpdateSecretData` 409 重试 | Phase 3 增强 |
| 状态加载与快照校验 | `NewMountState` 失败仅 warning 空状态；无 schema 校验 | 非 NotFound 读取错误/损坏快照 fail-closed；Secret 不存在/缺 key 允许空状态；协调器对缺 key/stale 保守跳过 | Phase 3 修正，避免空状态覆盖远端；L2-01 验证重建路径 |
| Secret 写冲突 | `UpdateSecretData` 无 409 重试 | 最多 5 次 GET+Update，Conflict 重试，NotFound 创建；持续冲突放弃并返回错误 | Phase 3 新增 |
| 后台生命周期 | HealthChecker 仅运行无显式 Stop；node 退出不停协调器 | HealthChecker 幂等 Stop 并等待退出；node 启动/幂等停止协调器循环；Driver.Stop 调用 node Stop | Phase 3 新增，避免测试/重启残留 |
| 容量与并发（如涉及） | EXP-003：payload 字节 27512/275012/1375012/2751012 等；并发 spawn 8；状态读 wait 81.86µs | payload 字节逐一相同；并发 spawn 8（20.25ms）；状态读 wait 28µs | 容量未缩水，并发未倒退 |
| 可观测性 | 清理及状态错误缺少统一事件字段 | 协调器事件含 RequestID/MountKey/OldPID/NewPID/Action/Result/Detail，默认结构化 klog；L3-15 仅热重启日志/Events 仍为已知 P2-4 OBSERVE | Phase 3 新增协调器可观测性，P2-4 未顺手修改 |
| 回退后 Secret 可读 | golden/legacy/Stage 字段兼容 | schema golden 与兼容测试继续通过，未改 `mounts.json` 字段 | 旧版本可读 |

## 5. 观察项与残余问题

- 观察：L0-12 保持已知 P2-1（`GetPluginCapabilities` 声明 `VolumeExpansion_OFFLINE` 而 Expand RPC 未实现）；L3-15 保持 P2-4 热重启日志/Events 观察项；L1-05/07、L2-02、L2-12 中同 Pod 不自动恢复、重建 Pod 后恢复属于 B1 既有口径，未扩大。
- 观察：L2-01 在 Secret 被删除期间仍由内存状态维持存量挂载并在下一次写路径以当前内存状态重建 Secret；不存在 Secret 时协调器返回 `errMountSecretSnapshotUnavailable` 跳过清理，避免空快照误删。
- 观察：回归全程约 29 分钟（L0/L1/L2/L3/E4 约 28.9 分钟 + 补充 L2-01/02 约 1.3 分钟），结束后无挂载状态/FUSE/mount/测试 Pod 泄漏；但未单独执行多小时空载 soak，长稳浸泡列入后续跟进。
- 残余后续：
  - `HealthChecker` 仍为 30s 周期且只查进程存活，`probeFuseMountRoot` 超时后 goroutine 残留未在 Phase 3 修改。
  - P2-1 能力声明不一致、P2-4 热重启日志缺失保留原状，单独决策。
  - controller HA（多副本、leader election、PDB）仍按 G-5 暂缓。
  - 协调器清理失败重试与锁竞争已由单测覆盖，集群级直接注入孤儿挂载的端到端用例留待 harness 扩展；当前集群回归主要验证正常路径无回归、Secret 丢失/陈旧读保守跳过与收尾零残留。

## 6. 原始报告归档

| 报告/日志 | 归档路径 | 工作区原始路径 | 说明 |
| --- | --- | --- | --- |
| L0 报告（Markdown） | `reports/L0-20261217-091502.md` | `project/curvine-csi/env/reports/L0-20261217-091502.md` | embedded L0-01～L0-12（节点 IP 已脱敏） |
| L0 报告（JSON） | `reports/L0-20261217-091502.json` | `project/curvine-csi/env/reports/L0-20261217-091502.json` | 原始结构化结果（已脱敏） |
| L1 报告（Markdown） | `reports/L1-20261217-092158.md` | `project/curvine-csi/env/reports/L1-20261217-092158.md` | embedded L1 全量回归（节点 IP 已脱敏） |
| L1 报告（JSON） | `reports/L1-20261217-092158.json` | `project/curvine-csi/env/reports/L1-20261217-092158.json` | 原始结构化结果（已脱敏） |
| L2-12 报告（Markdown） | `reports/L2-20261217-093024.md` | `project/curvine-csi/env/reports/L2-20261217-093024.md` | 并发故障与状态恢复小压测（节点 IP 已脱敏） |
| L2-12 报告（JSON） | `reports/L2-20261217-093024.json` | `project/curvine-csi/env/reports/L2-20261217-093024.json` | 原始结构化结果（已脱敏） |
| L2-01/02 报告（Markdown） | `reports/L2-20261217-094403.md` | `project/curvine-csi/env/reports/L2-20261217-094403.md` | Secret 丢失（运行中/重启）补充回归（节点 IP 已脱敏） |
| L2-01/02 报告（JSON） | `reports/L2-20261217-094403.json` | `project/curvine-csi/env/reports/L2-20261217-094403.json` | 原始结构化结果（已脱敏） |
| L3 报告（Markdown） | `reports/L3-20261217-093244.md` | `project/curvine-csi/env/reports/L3-20261217-093244.md` | L3-01/02/06/14/15（节点 IP 已脱敏） |
| L3 报告（JSON） | `reports/L3-20261217-093244.json` | `project/curvine-csi/env/reports/L3-20261217-093244.json` | 原始结构化结果（已脱敏） |
| E4 报告（Markdown） | `reports/E4-20261217-093701.md` | `project/curvine-csi/env/reports/E4-20261217-093701.md` | E4-00～E4-08（节点 IP 已脱敏） |
| E4 报告（JSON） | `reports/E4-20261217-093701.json` | `project/curvine-csi/env/reports/E4-20261217-093701.json` | 原始结构化结果（已脱敏） |
| 单测日志 | `reports/go-test-pkg-csi-exp004.log` | `project/curvine-csi/env/reports/go-test-pkg-csi-exp004.log` | 普通用户全量 `pkg/csi` 单测 |
| Phase 3 -race 日志 | `reports/phase3-race-exp004.log` | `project/curvine-csi/env/reports/phase3-race-exp004.log` | `TestPhase3*` -race 通过（含子用例） |
| 内嵌基线/并发日志 | `reports/go-test-pkg-csi-exp004-baseline.log` | `project/curvine-csi/env/reports/go-test-pkg-csi-exp004-baseline.log` | 容量、并发、状态锁对比 |
| benchmark 摘要 | `reports/go-test-pkg-csi-exp004-bench-summary.log` | `project/curvine-csi/env/reports/go-test-pkg-csi-exp004-bench.log` | 100x benchmark 摘要（原始日志较大，留在工作区） |
| harness 单测日志 | `reports/test-harness-unit-exp004.log` | `project/curvine-csi/env/reports/test-harness-unit-exp004.log` | 46 tests OK |
| 主回归控制台日志 | `reports/exp004-regression-console.log` | `project/curvine-csi/env/reports/exp004-regression-console.log` | L0/L1/L2-12/L3/E4 顺序执行摘要 |
| L2 补充回归控制台日志 | `reports/exp004-l2-secret-console.log` | `project/curvine-csi/env/reports/exp004-l2-secret-console.log` | L2-01/L2-02 摘要 |

快照目录（不入 git，仅登记）：`env/reports/snapshots/20261217-091502/`（L0）、`20261217-092158/`（L1）、`20261217-093024/`（L2-12）、`20261217-094403/`（L2-01/02）、`20261217-093244/`（L3）、`20261217-093701/`（E4）

## 7. 结论与决策

- 验收门结论：通过（18 个新增 Phase 3 单测与 -race 全通过；内嵌容量字节不变、并发与状态锁指标未退化；L0/L1/L2-12/L3 子集/E4-00～E4-08 全通过；补充 L2-01/L2-02 验证 Secret 丢失/陈旧快照下保守跳过与重建路径；回归后无 FUSE/mount/state/Pod 残留。基线允许的 L0-12 FAIL、L1 standalone SKIP、L3-15 OBSERVE 与旧口径一致。）
- 决策：保留
- 回退点（tag/commit）：阶段整体回退到 `exp-csi-refactor-phase2`（`c8289d3`）或基线 `csi-stability-savepoint-r4`（`da827bc`）；代码提交 `6e0a631` 可单独 revert；阶段 tag：`exp-csi-refactor-phase3`（本地，未推送）
- 后续动作：保留 Phase 3 结论作为当前最新保存点；Phase 4（EXP-005）为有条件探索，需先通过 G-2/G-4 评审；继续跟进上述残余项（HealthChecker 周期/probe 超时残留、P2-1、P2-4、controller HA 与多时长 soak/孤儿注入 harness）。
