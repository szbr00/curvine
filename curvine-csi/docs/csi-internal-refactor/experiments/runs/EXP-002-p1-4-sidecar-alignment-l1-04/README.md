# EXP-002：P1-4 sidecar 版本对齐与 L1-04 故障域口径（Phase 1b）

- 日期：2026-12-16
- 执行人：szbr00
- 阶段/对应路线：Phase 1b / EXP-002
- 分支：`exp/csi-internal-refactor`
- commit：tag `exp-csi-refactor-phase1b` 指向的提交
- 阶段 tag：`exp-csi-refactor-phase1b`
- 对照基线：EXP-000-baseline-r4（`da827bc`）、EXP-001（tag `exp-csi-refactor-phase1a`）
- 镜像与部署版本：CSI 运行时镜像保持 `127.0.0.1:5000/curvine-test/runtime:c67bcba7-r5`；controller sidecar 升级为 `registry.k8s.io/sig-storage/csi-provisioner:v5.0.1`（本地镜像 `127.0.0.1:5000/mirror/sig-storage/csi-provisioner:v5.0.1`）；移除无效 `csi-attacher`
- 环境（embedded/节点/后端/集群）：embedded 主线；单节点 k3s；Curvine master/worker 为 host-network Docker；普通用户 Go 1.26.0 工具链

## 1. 假设与目标

- 假设：sidecar 断连退出是 external-provisioner/attacher 既定行为，不能在 CSI 进程内伪造 socket 托管来消除；本阶段应解决版本漂移、无效 sidecar 与错误验收口径，而不是要求“主容器重启而 sidecar 零重启”。
- 本次改动范围：
  - `deploy/deployment.yaml`：`csi-provisioner` 从 `quay.io/k8scsi/csi-provisioner:v1.6.0` 升级为 `registry.k8s.io/sig-storage/csi-provisioner:v5.0.1`（与外部 chart 一致）；保留 `--csi-address=$(ADDRESS)`、`--timeout=300s`、`--v=5`，RBAC 无需新增权限。
  - `scripts/render-manifests.sh`：新增 `SIG_MIRROR=127.0.0.1:5000/mirror/sig-storage` 映射 v5.0.1；移除 attacher 镜像映射。
  - `scripts/mirror-image.py`：将 `registry.k8s.io/sig-storage/csi-provisioner:v5.0.1` 单架构镜像到本地 registry。
  - 评估并移除 `csi-attacher`：驱动 `ControllerGetCapabilities` 仅返回 `CREATE_DELETE_VOLUME`，不声明 `PUBLISH_UNPUBLISH_VOLUME`；实测 attacher 日志为 `CSI driver does not support ControllerPublishUnpublish, using trivial handler`，无实际挂载/卸载职责。controller 容器从 4 个收敛为 3 个（`csi-plugin`、`csi-provisioner`、`liveness-probe`），`run_common.wait_controller_ready` 的容器数校验从 4 更新为 3。
  - controller HA 评估：当前 k3s 为单节点；controller 部署为 `replicas=1`、无 leader election、无 PDB，RBAC 不含 `coordination.k8s.io/leases`（leader election 所需）。按 G-5 回退策略，本次不修改部署拓扑以伪造 HA，仅保留清晰 controller/node 边界与默认滚动更新；后续多节点 HA 需要补租约 RBAC、leader election 参数、反亲和与 PDB 单独验证。
  - `scripts/run_l1.py` L1-04 新口径：
    - 运行期检查 controller 的 `csi-provisioner` 镜像以 `csi-provisioner:v5.0.1` 结尾。
    - 保留 sidecar 单独重启场景：kill provisioner 后 sidecar 重启并恢复，主容器 `csi-plugin` restartCount 不变，并发 create/delete 收敛。
    - 主容器重启场景：从旧的“provisioner restartCount 必须不变”改为“主容器重启后 provisioner sidecar 按预期退出/重启并恢复、controller Ready、create/delete 收敛、存量卷仍可读写且 mount state 一致、清理后无孤儿挂载或 Secret state 条目”。该场景明确作为 controller Pod 故障域验收。
  - `scripts/tests/test_harness_unit.py`：新增 4 个 Phase 1b 约束测试，锁定 deployment 版本/参数/容器集合、render 脚本 v5 映射，以及 `l1_04_main_restart_issues` 的恢复/收敛/无孤儿判定。
- 明确不改变的内容：未修改 CSI Go 代码、Secret schema、PV/StorageClass 参数与卷数据；未在 CSI 进程内规避 sidecar 退出；未启用多副本 leader election/PDB（G-5 回退）。
- 预期收益与风险：消除 external-provisioner 版本漂移与无效 attacher 故障面；验收口径与 sidecar 真实行为一致。风险为移除 attacher 后不再有“不存在的 Attach 路径”sidecar 日志，但驱动本身不提供 ControllerPublish/Unpublish，无功能回退。

## 2. 执行命令

```bash
# harness 单测（测试先行，先 RED 后 GREEN）
python3 -m unittest scripts/tests/test_harness_unit.py

# 镜像 v5.0.1 到本地 registry
python3 scripts/mirror-image.py registry.k8s.io/sig-storage/csi-provisioner:v5.0.1

# 渲染并滚动部署 controller
CURVINE_IMAGE=127.0.0.1:5000/curvine-test/runtime:c67bcba7-r5 bash scripts/render-manifests.sh
kubectl -n curvine apply -f manifests/deployment.yaml
kubectl -n curvine rollout status deployment/curvine-csi-controller --timeout=120s

# 集群回归
python3 scripts/run_l1.py --cases L1-01,L1-02,L1-03,L1-04,L1-11
```

## 3. 验证结果

| 验收项 | 结果 | 证据 |
| --- | --- | --- |
| harness 单测 | PASS | `reports/test-harness-unit-exp002.log`：46 tests OK，含 Phase 1b 配置/口径约束 |
| L1 | PASS | `reports/L1-20261216-180050.md`：L1-01 PASS（42.9s）、L1-02 PASS（104.3s）、L1-03 PASS（75.0s）、L1-04 PASS（56.9s）、L1-11 PASS（45.0s） |
| L0 | 未执行（不在本阶段门禁） | Phase 1a 已覆盖；本阶段不改 CSI 运行时镜像 |
| L2 | 未执行（不在本阶段门禁） | Phase 2 完整回归矩阵覆盖 |
| L3 | 未执行（不在本阶段门禁） | Phase 2 完整回归矩阵覆盖 |
| E4 | 未执行（不在本阶段门禁） | Phase 1a 已覆盖；本阶段不改挂载/引用路径 |
| 专项/新增测试 | PASS | `test_provisioner_image_aligned_to_v5_0_1`、`test_provisioner_args_remain_rbac_compatible`、`test_unused_attacher_removed_from_controller`、`test_render_script_maps_v5_provisioner_to_local_mirror`、`TestL104SidecarFaultDomain` 3 例 |

关键断言证据：

- L1-04：`controller csi-provisioner image aligned to v5.0.1 — image=127.0.0.1:5000/mirror/sig-storage/csi-provisioner:v5.0.1`。
- L1-04：`csi-provisioner container restarts and recovers alone — restart=1`；`sidecar restart does not restart main container — plugin restarts 0->0`。
- L1-04：主容器 kill 后 `plugin_restart=1, provisioner_restart=2, controller=curvine-csi-controller-...`，并发 `b3=True, t2_gone=True, provisioner_ready=2`。
- L1-04：存量卷 `issues=[]; phase=Running; read=l1-04-base; write_ok=True; state=[]`；清理后 `clean=True; absent=[]; entries=0; procs=0`。
- L1-02/L1-03：CreateVolume/DeleteVolume 过程中杀控制面全部 PASS，说明 v5.0.1 参数/RBAC 下 Create/Delete 路径无回归；Attach 路径：驱动不提供 `PUBLISH_UNPUBLISH_VOLUME`，attacher 已移除且无权限/参数回归。
- v5.0.1 启动日志：`Detected CSI driver curvine`、`ControllerGetCapabilities` 返回 `CREATE_DELETE_VOLUME`、`Started provisioner controller`。

## 4. 与基线对比

| 指标 | 基线 EXP-000 / EXP-001 | 本次 EXP-002 | 变化与说明 |
| --- | --- | --- | --- |
| external-provisioner 版本 | `quay.io/k8scsi/csi-provisioner:v1.6.0` | `registry.k8s.io/sig-storage/csi-provisioner:v5.0.1` | 与 chart 对齐；参数/RBAC 兼容 |
| controller 容器数 | 4（含 csi-attacher） | 3（移除无效 attacher） | 驱动不支持 ControllerPublishUnpublish，attacher 仅 trivial handler |
| L1-04 sidecar 口径 | 主容器重启要求 sidecar restartCount 不变（与 ExitOnConnectionLoss 冲突） | 主容器重启接受 sidecar 按预期退出/重启并恢复；硬断言收敛、存量卷读写、状态一致、无孤儿 | 明确 controller Pod 故障域 |
| L1-04 结果 | 旧口径通过但语义不真实 | PASS（新口径，5 个 L1 用例全部 PASS） | 版本、恢复、清理均被断言 |
| Create/Delete 路径 | v1.6.0 通过 | v5.0.1 通过（L1-02/L1-03/L1-04 覆盖） | 无权限或参数回归 |
| 挂载/Secret 状态与数据 | EXP-001 通过 | 未改 CSI 代码；L1-04 清理后 entries=0/procs=0 | 无残留挂载/Secret 条目 |
| 恢复契约 / B1 | 通过 | L1-01/L1-11 及存量卷读写通过 | 未改变恢复契约 |

## 5. 观察项与残余问题

- controller HA 未启用：单节点 k3s 环境无法验证多副本反亲和/PDB；RBAC 缺少租约权限。按 G-5 仅做版本对齐与去无效 sidecar，未改 `replicas=1` 与无 leader election 拓扑。
- standalone 部署未在本阶段重新部署验证：当前集群以 embedded 主线部署；本阶段未改 CSI Go 代码，L1-04 harness 新口径与挂载模式无关，standalone 完整回归留待后续阶段矩阵。
- 根目录分析文档（如 `待验证疑点.md`、`问题清单与优先级汇报.md`）如仍记录 P1-4 旧现状，后续统一同步；本实验记录与 `docs/csi-internal-refactor/` 文档为本阶段权威结论。

## 6. 原始报告归档

| 报告/日志 | 归档路径 | 工作区原始路径 | 说明 |
| --- | --- | --- | --- |
| L1-01～L1-04/L1-11 报告（Markdown） | `reports/L1-20261216-180050.md` | `project/curvine-csi/env/reports/L1-20261216-180050.md` | embedded 控制面 restart 与故障域回归 |
| L1-01～L1-04/L1-11 报告（JSON） | `reports/L1-20261216-180050.json` | `project/curvine-csi/env/reports/L1-20261216-180050.json` | 原始结构化结果（节点 IP 已脱敏为 `<node-ip>`） |
| harness 单测日志 | `reports/test-harness-unit-exp002.log` | `project/curvine-csi/env/reports/test-harness-unit-exp002.log` | 46 tests OK |
| 回归控制台日志 | `reports/exp002-L1-01-L1-04-L1-11.log` | `project/curvine-csi/env/reports/l1-exp002-console.log` | 执行摘要 |

快照目录：`env/reports/snapshots/20261216-180050/`（不入 git，仅登记）

## 7. 结论与决策

- 验收门结论：通过（embedded 可用部署；L1-01～L1-04、L1-11 新口径全部通过）
- 决策：保留
- 回退点（tag/commit）：`exp-csi-refactor-phase1a`；若仅回退本阶段，可回退本提交（清单/脚本/测试/文档改动，不改既有 Secret 与卷数据）；阶段 tag：`exp-csi-refactor-phase1b`
- 后续动作：进入 Phase 2（EXP-003，低风险核心重构）；controller multi-replica/leader election/PDB 留待具备多节点环境后单独验证。
