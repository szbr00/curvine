# EXP-004G：Phase 4 前置技术验证 G-2 / G-4

- 日期：2026-12-17
- 执行人：szbr00
- 阶段/对应路线：Phase 4 前置技术验证（G-2、G-4；不复用 EXP-005 占位）
- 分支：`exp/csi-internal-refactor`
- 代码基线：`143cce6`（本实验仅新增测试 seam 与 G-2/G-4 测试；归档提交后打阶段 tag）
- 阶段 tag：`exp-csi-refactor-phase4-gate`（本地，未推送）
- 对照基线：EXP-000-baseline-r4（`da827bc`）、EXP-004（`6e0a631`）、EXP-004M（合并前门禁）
- 镜像与部署版本：未重新构建镜像；沿用 `127.0.0.1:5000/curvine-test/runtime:c67bcba7-r8`；Helm release `curvine-csi`（namespace `curvine`，chart `curvine-csi-0.2.0-alpha`，controller/node 3/3 Running）
- 环境（embedded/节点/后端/集群）：embedded 主线；单节点 k3s；`curvine` namespace；Curvine master/worker 运行中；node env `FUSE_STAGING_BASE_DIR=/var/lib/kubelet/plugins/kubernetes.io/csi/curvine`，`/var/lib/kubelet` 为 Bidirectional hostPath

## 1. 假设与目标

- 假设：
  - **G-2**：hostPath/Bidirectional 传播模型下，FUSE staging 挂载、bind target、Secret 投影与 Pod 可见挂载的传播时序可被观测，因果顺序成立，且全部在 `T_recover=120s` 内完成并收敛，卸载后无残留。
  - **G-4**：状态迁移与状态丢失场景（Secret 更新失败、陈旧读、Secret 删除、缺 `mounts` key、快照损坏）均有确定收敛路径：失败回滚且可重试、陈旧/不可用/损坏快照 fail-safe 不清理不杀 FUSE、下一次本地 mutation 恢复全量权威快照，既有 Pod 不重建、I/O 持续。
- 本次改动范围：
  - 生产行为不变；仅在 `pkg/csi/node.go` 为 `NodePublishVolume` 增加可注入 `bindMount` seam（nil 时回退包级 `BindMount`），用于在单测中确定性注入 Publish bind 失败并验证回滚与重试。
  - 新增 `pkg/csi/phase4_gate_test.go`：G-4 Go 测试矩阵（状态 mutation 写失败回滚与重试、Secret 丢失/缺 key/损坏/外部 stale/零引用 stale 收敛、Stage 同步失败重试复用已启动 FUSE、Stage/Publish 引用登记失败回滚与重试、Reconciler 收敛、删除 Secret 后重建保留状态）。
  - 新增工作区集群脚本 `env/scripts/run_phase4_gate.py`（G2-01 传播时序、G4-01 状态注入）与 harness 单测 `TestPhase4GateHarness`（3 项，工作区 `env/scripts/tests/test_harness_unit.py`；脚本与单测位于工作区，不入 `env/src/curvine` git）。
- 明确不改变的内容：Secret/PV/PVC schema、挂载布局、清理语义、`T_recover` 默认 120s、B1 恢复契约、计划内 SIGUSR1 热重启不重建 Pod 语义、同步 Secret 权威与现有 reconciler（30s 周期、`graceRuns=2`）。未修改基线分支 `feature/csi-stability` 与保存点 tag `csi-stability-savepoint-r4`，未改动 EXP-005 占位行。
- 预期收益与风险：用 Go 测试矩阵与真实集群注入补齐 Phase 4 前置 gate 证据，明确是否需要异步投影/本地 journal；风险主要是状态注入会接触集群 Secret，若 fail-safe 失效可能误清理，因此仅在专用测试 namespace/卷路径执行并断言无 cleanup 日志与存量 I/O 持续。

## 2. 执行命令

```bash
cd /home/myles/桌面/project/curvine-csi/env/src/curvine/curvine-csi
export GOROOT=/data/tmp-hugo/go PATH=/data/tmp-hugo/go/bin:$PATH \
  GOPATH=/home/myles/桌面/project/curvine-csi/env/cache/gopath \
  GOCACHE=/home/myles/桌面/project/curvine-csi/env/cache/gocache-myles

# Go 全量单测（解除 standalone host 挂载基目录覆盖）
env -u STANDALONE_HOST_MOUNT_BASE_DIR go test ./pkg/csi -count=1

# Phase 4 Go 测试矩阵与 -race
go test ./pkg/csi -run 'TestPhase4Gate' -count=1 -v
go test ./pkg/csi -run 'TestPhase4Gate' -count=1 -race -v

# harness 单测（57 项；含 TestPhase4GateHarness）
cd /home/myles/桌面/project/curvine-csi/env/scripts
python3 -m unittest tests.test_harness_unit -v

# 集群 G-2/G-4 合并执行（embedded）
python3 run_phase4_gate.py --cases G2-01,G4-01
```

## 3. 验证结果

| 验收项 | 结果 | 证据 |
| --- | --- | --- |
| Go 全量单测 | PASS：`ok github.com/curvineio/curvine-csi/pkg/csi 8.565s` | `reports/go-test-pkg-csi-phase4.log` |
| Go G-4 矩阵 | PASS：7 个顶层测试、17 个子测试共 24 项 PASS（10 个 mutation case + 5 个 Secret 丢失/陈旧子测试 + 2 个 reconciler 子测试） | `reports/go-test-phase4-g4.log` |
| Go G-4 矩阵 `-race` | PASS：24 项 PASS，`ok pkg/csi 1.081s` | `reports/go-test-race-phase4-g4.log` |
| harness 单测 | PASS：57 tests OK（由 54 增至 57，新增 mountKey golden、Secret 校验与用例注册表检查） | `reports/test-harness-unit-phase4.log` |
| 集群 G-2（G2-01） | PASS（22.0s）：传播阶段全部可观测且 <= 120s，因果顺序成立，host/node/Pod 可见，I/O 成功；teardown 2.943s 内清空无残留 | `reports/PHASE4-20261217-111859.md/.json`、`reports/phase4-gate-console.log` |
| 集群 G-4（G4-01） | PASS（96.4s）：外部 stale、Secret 删除、快照损坏均保守跳过/fail-closed，存量 Pod 不重建、FUSE PID 不变、I/O 持续；本地 mutation 恢复全量快照并保留全部引用；最终清理无残留 | `reports/PHASE4-20261217-111859.md/.json`、`reports/phase4-gate-console.log` |

### G-2 实测传播时序（G2-01，run `20261217-111859`）

- 卷：`fs-path=/csi-stability/phase4-20261217-111859/g2-01/vol`，mountKey `59b1568ce398597e727cc8408a1bae2a`，mnt-path `/var/lib/kubelet/plugins/kubernetes.io/csi/curvine/59b1568ce398597e727cc8408a1bae2a/fuse-mount`，FUSE PID 4627。

| setup 阶段 | 观测耗时（s） |
| --- | ---: |
| Pod UID 出现 | 0.291 |
| node 容器可见 FUSE mount | 0.397 |
| host 可见 FUSE mount | 0.408 |
| host 可见 target bind | 0.914 |
| node 容器可见 target bind | 0.956 |
| Secret entry 出现 | 1.099 |
| Secret published（ref-count=1，volume handle 与 v1 一致） | 1.099 |
| Pod Running | 1.381 |
| Pod 内 `/data` 可见 | 1.466 |
| Pod 读写成功 | 1.556 |

| teardown 阶段 | 观测耗时（s） |
| --- | ---: |
| host target bind 消失 | 2.385 |
| node target bind 消失 | 2.439 |
| host FUSE mount 消失 | 2.486 |
| node FUSE mount 消失 | 2.592 |
| Secret entry 消失 | 2.621 |
| FUSE 进程消失 | 2.943 |

- setup 最大 1.556s、teardown 最大 2.943s，均远小于 `T_recover=120s`；校验 Secret entry 的 mnt-path、PID、ref-count、volumes 与计算值一致；host/node/Pod 均可见 target；teardown 后 host/node 无挂载、无 FUSE 进程、无 Secret entry 残留。
- OBSERVE（非缺陷）：NodeStage 到 Publish 极快，约 100ms 轮询未采到瞬时 staged 投影状态（`secret_staged=None`）；published entry 已完整采样并通过计算值校验。Stage→Publish 引用提升与容量/兼容语义由 Go 单测覆盖（EXP-001/003 既有测试与 Phase 4 矩阵）。

### G-4 实测状态收敛（G4-01，run `20261217-111859`）

- 共享挂载：`fs-path=/csi-stability/phase4-20261217-111859/g4-01/shared`，mountKey `4ebc2dd2fcef14b892a582080c0582da`，baseline FUSE PID 5045 全程不变。

| 注入场景 | 状态观察耗时（s） | 修复/收敛耗时（s） | 行为 |
| --- | ---: | ---: | --- |
| 外部写入 stale 快照（PID 0、ref-count 0、volumes []） | 2.292 | 8.189（新卷 v2 触发） | 日志 `action=validate_snapshot result=skip_stale detail="in-memory and Secret mount snapshots differ"`；无 cleanup，Pod UID/I/O 不变；v2 后 ref-count=2 含 v1+v2 |
| 删除 Secret（两个 Pod 共享挂载） | 18.818 | 8.228（新卷 v3 触发） | 日志 `Secret snapshot unavailable, skipping cleanup`；无 cleanup，存量 Pod I/O 持续；v3 后重建 Secret，ref-count=3 含 v1+v2+v3 |
| 写入损坏 `mounts.json`（`{"mounts":[{`） | 19.839 | 8.206（新卷 v4 触发） | 日志 `Reconcile pass failed: ... invalid mount state Secret: ... unexpected end of JSON input`（fail-closed）；无 cleanup，存量 Pod I/O 持续；v4 后覆盖写回合法全量快照，ref-count=4 含 4 个 volume |
| 最终清理 | - | - | `clean_ok=True; entry=None; procs=[]`，无状态/FUSE/mount 残留 |

- 所有阶段观察/修复耗时均 <= 120s；全程无 `stop_zero_reference_mount` / `cleanup_orphan_mount` 日志；现有 Pod UID 未变化、读写正常、host/node mount 存在。
- Go 矩阵补充覆盖（集群注入不易稳定构造的路径）：10 个 mutation（`AddStageVolume`、`AddVolume` 提升 staged、`RemoveVolume` 共享 mount、`UpdateFusePID`、`UpsertMountRuntime` 新增/已有、`InvalidateFusePIDs`、`AddMount` 新/覆盖、`RemoveMount`）写 Secret 失败均回滚内存并返回错误，重试成功；Secret 删除/缺 `mounts` key/损坏/外部 stale/零引用 stale 修复后收敛；Stage 同步失败与 Stage 引用登记失败重试复用已启动 FUSE；Reconciler 对 runtime orphan / 零引用状态在稳定窗口后收敛；Publish 引用登记失败回滚 bind 并重试成功；删除 Secret 后重建保留既有状态。

## 4. 与基线对比

| 指标 | EXP-004M（合并前门禁） | EXP-004G（本次 G-2/G-4） | 变化与说明 |
| --- | --- | --- | --- |
| 代码 commit / 镜像 | `6e0a631` / `c67bcba7-r8` | 基线 `143cce6`，镜像仍为 `c67bcba7-r8` 未重建 | 仅测试 seam 与测试/记录变更；生产行为不变 |
| 部署方式 | Helm release `curvine-csi` | 同部署未变 | 直接复用已部署集群验证 G-2/G-4 |
| harness 单测 | 54 项通过 | 57 项通过 | 新增 `TestPhase4GateHarness` 3 项 |
| Go 单测 | `pkg/csi` 8.459s 通过 | 8.565s 通过；新增 G-4 矩阵 24 项（含 `-race`） | 无回归，新增覆盖失败回滚与状态收敛 |
| G-2 | 未验证 | PASS：setup 1.556s、teardown 2.943s，全阶段 <= 120s | hostPath/Bidirectional 时序可观测且满足 `T_recover` |
| G-4 | 仅既有 L2-01/L2-02 保守跳过与重建验证 | PASS：集群 3 类注入 + Go 矩阵；存量 Pod/FUSE PID 不变，修复 <= 8.228s | 状态丢失/陈旧/损坏均有确定收敛路径 |
| 残留 | 0 | 0（G2/G4 cleanup 后无 FUSE/mount/Secret entry） | 符合期望 |

## 5. 观察项与残余问题

- G-2 的 `secret_staged`（仅 `staged-volumes` 的瞬时投影）轮询未采样到，属观测窗口问题非缺陷；published entry 校验与 Go 单测已覆盖 Stage→Publish 语义。
- G-4 外部注入的观察耗时取决于 reconciler 30s 周期与 2 轮稳定窗口（本次 2.292s / 18.818s / 19.839s），均远小于 `T_recover=120s`；本地 mutation 触发的全量快照恢复约 8.2s（主要来自创建新卷/Pod 调度与挂载就绪），无需本地 journal。
- 本实验未重新构建镜像；`bindMount` seam 仅用于单元测试，nil 回退保证生产路径不变。集群 G2/G4 验证的是当前已部署 r8 生产行为。
- `env/scripts/run_phase4_gate.py` 与 `test_harness_unit.py` 位于工作区 `env/scripts`，不属于 `env/src/curvine` git 仓库；归档保留其日志与单测结果。
- 既有残余（P2-1、P2-4、HealthChecker 30s 周期、controller HA/G-5）不在本次范围；Phase 4/EXP-005 是否启动仍需单独评审。

## 6. 原始报告归档

| 报告/日志 | 归档路径 | 工作区原始路径 | 说明 |
| --- | --- | --- | --- |
| Go 全量单测日志 | `reports/go-test-pkg-csi-phase4.log` | `env/reports/go-test-pkg-csi-phase4.log` | `ok pkg/csi 8.565s`（已脱敏检查） |
| Go G-4 矩阵日志 | `reports/go-test-phase4-g4.log` | `env/reports/go-test-phase4-g4.log` | 24 项 PASS（归档仅保留 RUN/PASS/ok 行，去除含临时路径的 klog） |
| Go G-4 矩阵 `-race` 日志 | `reports/go-test-race-phase4-g4.log` | `env/reports/go-test-race-phase4-g4.log` | 24 项 PASS（同样仅保留 RUN/PASS/ok 行） |
| harness 单测日志 | `reports/test-harness-unit-phase4.log` | `env/reports/test-harness-unit-phase4.log` | 57 tests OK |
| PHASE4 汇总报告（MD/JSON） | `reports/PHASE4-20261217-111859.md/.json` | `env/reports/PHASE4-20261217-111859.md/.json` | 已脱敏 `<node-ip>` |
| PHASE4 控制台日志 | `reports/phase4-gate-console.log` | `env/reports/phase4-gate-console.log` | 合并运行输出 |

快照目录：`env/reports/snapshots/20261217-111859/`（G2-01/G4-01 合并 run），不入 git，仅登记。另有单用例运行 `20261217-111519`（G2-01）、`20261217-111601`（G4-01）保留在工作区，未单独归档，以合并 run 为准。

## 7. 结论与决策

- Gate 结论：**G-2 PASS、G-4 PASS**。hostPath/Bidirectional 下挂载与 Secret 投影传播可观测且满足 `T_recover=120s`；状态迁移/丢失/陈旧/损坏场景均有确定收敛路径，存量 Pod 不重建、不误清理、无残留。
- 决策：保留同步 Secret 权威与现有保守 reconciler 作为主线；G-2/G-4 未显示需要异步投影或本地 journal 的瓶颈，本次**不引入异步投影、不引入本地 journal**，继续单写者 + 幂等 mutation + 失败回滚重试。Phase 4/EXP-005 仍为有条件探索，是否启动及范围待单独评审，不随本实验自动推进。
- 不改变生产代码行为，不推送远端，不创建 PR。
- 回退点：`exp-csi-refactor-phase3-merge-gate`、`exp-csi-refactor-phase3-supplement`（`16f6535`）或基线 `csi-stability-savepoint-r4`。
