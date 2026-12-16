# EXP-001：P1-5 静态 PV 清理与精确查找（Phase 1a）

- 日期：2026-12-16
- 执行人：szbr00
- 阶段/对应路线：Phase 1a / EXP-001
- 分支：`exp/csi-internal-refactor`
- commit：tag `exp-csi-refactor-phase1a` 指向的提交
- 阶段 tag：`exp-csi-refactor-phase1a`
- 对照基线：EXP-000-baseline-r4（`da827bc`，镜像 `c67bcba7-r4`）
- 镜像与部署版本：`127.0.0.1:5000/curvine-test/runtime:c67bcba7-r5`（CSI binary `dev-test`，commit `7a2c65f` + EXP-001 工作区改动）
- 环境（embedded/节点/后端/集群）：embedded 主线；单节点 k3s；Curvine master/worker 为 host-network Docker；普通用户 Go 1.26.0 工具链

## 1. 假设与目标

- 假设：静态 PV 的清理失败根因是 `NodeUnstageVolume` 依赖结构化 handle 解析，且 Stage-only 中间态没有可查找的引用；把“精确引用查找”前移并登记 Stage 引用，可在不改变对外 `ref-count`/`volumes` 语义的前提下消除残留。
- 本次改动范围：
  - `NodeUnstageVolume` 先按原始 `volumeID` 精确查找（覆盖 `volumes` 与 `staged-volumes`）；未命中后才走 `ParseVolumeHandle` fallback；解析失败不再提前返回跳过精确清理，未登记的静态 handle 幂等成功且不触碰其他挂载。
  - `mount_state.go` 新增可选 `MountInfo.StageVolumes`（JSON 字段 `staged-volumes,omitempty`）与 `AddStageVolume`；Stage 成功启动 FUSE 后登记 Stage→Unstage 引用；Publish `AddVolume` 将 Stage 引用提升为已发布引用（不重复计数）；Unstage 同时释放两类引用，`RefCount=len(Volumes)`。
  - `StopFuseProcess` 触发条件改为 `RefCount == 0 && len(StageVolumes) == 0`；确认节点重启后进程表缺失时仍卸载并 `RemoveMount` 回收状态。
  - 测试：新增/改写单测锁定上述语义；`run_l0.py` L0-06/L0-11 清理项由 OBSERVE 提升为硬断言。
- 明确不改变的内容：`ref-count`/`volumes` 对外字段语义；无 Stage 引用时 `mounts.json` golden 精确不变；PV/StorageClass 参数、挂载布局、CSI 错误码与恢复契约 B1；未触碰 standalone 能力。
- 预期收益与风险：消除静态 PV 与 Stage-only 残留及节点重启后 `ref-count=0` 孤儿；风险为 Secret 增加可选字段，旧版本读取忽略未知字段，无 Stage 引用时不出现该字段。

## 2. 执行命令

```bash
# 单测（普通用户环境，未设置 STANDALONE_HOST_MOUNT_BASE_DIR）
env -u STANDALONE_HOST_MOUNT_BASE_DIR go test ./pkg/csi -count=1

# 构建并部署 EXP-001 镜像
go build -ldflags "-X github.com/curvineio/curvine-csi/pkg/csi.driverVersion=dev-test   -X github.com/curvineio/curvine-csi/pkg/csi.gitCommit=7a2c65f   -X github.com/curvineio/curvine-csi/pkg/csi.buildDate=2026-12-16_exp001"   -o ../../../artifacts/csi main.go
CURVINE_IMAGE=127.0.0.1:5000/curvine-test/runtime:c67bcba7-r5 bash scripts/build-runtime-image.sh
CURVINE_IMAGE=127.0.0.1:5000/curvine-test/runtime:c67bcba7-r5 bash scripts/render-manifests.sh
for f in namespace serviceaccount clusterrole clusterrolebinding csidriver deployment daemonset-embedded; do
  kubectl apply -f manifests/$f.yaml
done
kubectl -n curvine rollout status deploy/curvine-csi-controller --timeout=120s
kubectl -n curvine rollout status ds/curvine-csi-node --timeout=120s

# 集群回归
python3 scripts/run_l0.py --cases L0-06,L0-11
python3 scripts/run_e4.py --allow-backend-restart --cases E4-04,E4-06
```

## 3. 验证结果

| 验收项 | 结果 | 证据 |
| --- | --- | --- |
| 单测 | PASS | `reports/go-test-pkg-csi-exp001.log`：`ok github.com/curvineio/curvine-csi/pkg/csi 8.470s` |
| L0 | PASS | `reports/L0-20261216-174503.md`：L0-06 PASS（15.2s）、L0-11 PASS（26.4s） |
| L1 | 未执行（不在本阶段门禁） | Phase 1b 覆盖 P1-4/L1-04 |
| L2 | 未执行（不在本阶段门禁） | Phase 2 完整回归矩阵覆盖 |
| L3 | 未执行（不在本阶段门禁） | Phase 2 完整回归矩阵覆盖 |
| E4 | PASS | `reports/E4-20261216-174602.md`：E4-04 PASS（41.4s）、E4-06 PASS（60.0s） |
| 专项/新增测试 | PASS | `TestStageOnlyStaticPVUnstageCleansAfterRestart`、`TestUnstageUnregisteredStaticPVLeavesOtherMountsUntouched`、`TestUnstageSharedMountPreservesStageAndPublishedReferences`、`TestPublishPromotesStagedReferenceWithoutRefCountDrift`、`TestUnstageStructuredLegacyFallbackStillCleansZeroRefMount`、`TestUnstageAmbiguousStructuredFallbackLeavesMountsUntouched`、`TestMountSecretStageVolumesCompatibility`、`TestEmbeddedStaticPVUnstageCleansRegisteredMount`、`TestEmbeddedStageRegistersStageReferenceWithoutChangingPublishedFields` |

关键断言证据：

- L0-06：`static PV cleanup after pod deletion removes state and FUSE — no residual state/FUSE`，静态 PV 删除后无 state/FUSE 残留。
- L0-11：节点插件重启后状态重载 PID 清零，Pod/PVC 删除后 `cleanup after node restart removes state and FUSE — entries=[]; procs=[]`。
- E4-04：并发 churn + 后端重启期间基线 Pod 不重建、数据可读写，最终共享 fs-path 无 churn 卷/FUSE/state 残留。
- E4-06：FUSE connection abort 后重建恢复数据完整，单 FUSE/mount、共享引用 `ref-count=2`、C 独立清理、B 删除后 A 保持 `ref-count=1`。
- Secret 兼容：`TestEmbeddedMountSecretSchemaGolden` 继续通过；有 Stage 引用时旧版读取器可忽略 `staged-volumes` 并保持 `ref-count`/`volumes` 不变；Publish 后 `staged-volumes` 字段移除不漂移。

## 4. 与基线对比

| 指标 | 基线 EXP-000 | 本次 | 变化与说明 |
| --- | --- | --- | --- |
| 恢复耗时 / T_recover | E4-04/06 通过；abort 恢复约 1.59s | E4-04/06 通过；abort 恢复约 1.59s | 未劣化，本阶段未改恢复路径 |
| `pod_recreated` / `restage_triggered` | E4-06 abort 后重建 + restage | E4-06 同（新 Pod `pod-a-r`，约 1.59s） | 保持 B1 契约 |
| 数据完整性与单 FUSE/mount/state | 通过 | 通过 | E4-06 A/B/C 数据隔离与单 FUSE 保持一致 |
| 孤儿清理结果 | L0-06 静态 PV FUSE 残留（OBSERVE）；L0-11 清理 OBSERVE | L0-06/L0-11 无 state/FUSE 残留，硬断言 PASS | P1-5 已修复并由硬断言保护 |
| 清理失败与重试语义 | Unstage 清理错误仅 warning 仍成功 | 同（未在 Phase 1a 改动） | 留待 Phase 2 |
| P1-4 sidecar 行为（如涉及） | 已知：主容器重启连带 sidecar | 未改动 | Phase 1b/EXP-002 |
| P1-5 静态 PV 残留（如涉及） | 非结构化 handle 解析失败即提前返回，残留 FUSE/state；重启后可能残留 `ref-count=0` | 已登记静态 PV 精确查找并清理；未登记静态 handle 幂等且不触碰其他挂载；Stage-only 可清理；重启后状态回收 | 核心目标 |
| RPC 延迟与 Secret 写入（如涉及） | 基线未单列 | 未做专项基准 | 新增可选字段仅在存在未 Publish Stage 引用时出现；容量/并发基准留待后续阶段复跑 |
| Stage 引用投影 | Stage 仅写 PID 与空 `volumes`、`ref-count=0` | Stage 写内部 `staged-volumes`，对外 `ref-count`/`volumes` 不变；Publish 提升并移除内部字段；Unstage 同时释放 | 旧版本可兼容忽略 |

## 5. 观察项与残余问题

- 观察：`staged-volumes` 仅在 Stage 后尚未 Publish 时存在；发布后提升为 `volumes` 并从内部字段移除，正常已发布挂载 JSON 不膨胀。旧版本降级读取会忽略该字段；极端降级场景下 Stage-only 静态引用可能丢失，但旧版本原本也无法清理非结构化 handle，不影响已发布卷数据与引用。
- 未解决/后续跟进：`NodeUnstageVolume` 清理失败仍只记 warning 并返回成功；`NodeUnpublishVolume` 仍不释放已发布引用；这两项属于 Phase 2 清理错误语义与引用边界范围。完整 L1/L2/L3 与容量/并发基准按后续阶段门禁执行。

## 6. 原始报告归档

| 报告/日志 | 归档路径 | 工作区原始路径 | 说明 |
| --- | --- | --- | --- |
| L0-06/L0-11 报告（Markdown） | `reports/L0-20261216-174503.md` | `project/curvine-csi/env/reports/L0-20261216-174503.md` | embedded L0-06/L0-11 回归 |
| L0-06/L0-11 报告（JSON） | `reports/L0-20261216-174503.json` | `project/curvine-csi/env/reports/L0-20261216-174503.json` | 原始结构化结果 |
| E4-04/E4-06 报告（Markdown） | `reports/E4-20261216-174602.md` | `project/curvine-csi/env/reports/E4-20261216-174602.md` | embedded E4 精确卸载/共享引用回归 |
| E4-04/E4-06 报告（JSON） | `reports/E4-20261216-174602.json` | `project/curvine-csi/env/reports/E4-20261216-174602.json` | 原始结构化结果 |
| 单测日志 | `reports/go-test-pkg-csi-exp001.log` | `project/curvine-csi/env/reports/go-test-pkg-csi-exp001.log` | 普通用户全量 `pkg/csi` 单测 |
| 回归控制台日志 | `reports/exp001-L0-06-L0-11.log`、`reports/exp001-E4-04-E4-06.log` | 同左 | 执行摘要 |

快照目录：`env/reports/snapshots/20261216-174503/` 与 `env/reports/snapshots/20261216-174602/`（不入 git，仅登记）

## 7. 结论与决策

- 验收门结论：通过
- 决策：保留
- 回退点（tag/commit）：`csi-stability-savepoint-r4`（`da827bc`）；本阶段阶段 tag：`exp-csi-refactor-phase1a`
- 后续动作：进入 Phase 1b（EXP-002，P1-4 sidecar 版本对齐与 L1-04 验收口径）；Phase 2 前保留清理错误语义与引用边界剩余项。
