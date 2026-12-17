# EXP-004M：合并前 Helm 打包部署与全量回归门禁

- 日期：2026-12-17
- 执行人：szbr00
- 阶段/对应路线：Phase 3 合并前门禁（EXP-004 / EXP-004S 之后的部署与全量回归记录，不复用 EXP-005）
- 分支：`exp/csi-internal-refactor`
- 代码 commit：`6e0a631`（本记录归档于 `16f6535` 之后）
- 阶段 tag：`exp-csi-refactor-phase3-merge-gate`（本地，未推送）
- 对照基线：EXP-000-baseline-r4（`da827bc`）、EXP-004（`6e0a631`）、EXP-004S（`16f6535`）
- 镜像与部署版本：`127.0.0.1:5000/curvine-test/runtime:c67bcba7-r8`（registry digest `sha256:489bbbdd24feb90513a9855c673c7b82ef5c6b56be7e0bca1ce474d7cdbbef1f`；CSI binary `curvine-csi dev-test (commit: 6e0a631)`，buildDate `2026-12-17_exp004`）
- Helm：chart `curvine-csi-0.2.0-alpha`，包 `env/helm/packages/curvine-csi-0.2.0-alpha.tgz`（sha256 `d95d9f7e5e27f5ce79fa21be4bd4a113ab501638713a37bd8fddcf27bd21c255`），release `curvine-csi`（namespace `curvine`，revision 1，STATUS deployed）
- 环境（embedded/节点/后端/集群）：embedded 主线；单节点 k3s；`curvine` namespace；Curvine master/worker 运行中

## 1. 假设与目标

- 假设：在最新代码镜像（commit `6e0a631`）以 Helm 方式实际部署到集群后，embedded 主线在完整回归矩阵（harness 单测、Go 单测、L0/L1/L2/L3/E4）上与已知基线一致，Phase 3 新增的 L2-13/L2-14 在完整回归中继续通过，且回归后无 FUSE/mount/Secret/PV/Pod 残留。
- 本次改动范围：
  - 镜像：基于当前工作区代码构建并推送 `c67bcba7-r8`（与 EXP-004/004S 同一代码 commit，重新打包用于 Helm 部署验证）。
  - Helm chart（工作区 `env/helm/curvine-csi/`，来自上游 `CurvineIO/curvine-helm` commit `034a625` 的本地复制与适配，不属于 `env/src/curvine` git 仓库）：
    - controller 新增独立 `controller.mountMode`（默认 `embedded`），`deployment.yaml` 的 `MOUNT_MODE` 改用该值，避免受 node 段配置影响；
    - 移除 controller 侧 `csi-attacher` sidecar（驱动未实现 ControllerPublish/Unpublish，attacher 无职责），与 EXP-002/Phase 1b 结论一致；
    - `daemonset.yaml` 为 node 容器补充 `FUSE_STAGING_BASE_DIR`、`STANDALONE_HOST_MOUNT_BASE_DIR` 环境变量，与进程实际使用的基目录对齐；
    - 移除 node 容器无实现的 metrics 9002 端口声明；
    - node `preStop` 改为 `rm -f /csi/csi.sock`，避免 socket 已被清理时失败。
  - 本地部署值 `env/helm/values-local-embedded.yaml`（工作区，不入 git）：镜像 r8 + `IfNotPresent`、sidecar 使用本地 mirror 镜像、provisioner timeout 300s、node 插件目录 `/var/lib/kubelet/plugins/curvine` 且 registrar `DRIVER_REG_SOCK_PATH` 对齐、`registrationDir`/`kubeletDir` 类型与本地 k3s 匹配、沿用既有 service account 名称、`fullnameOverride: curvine-csi`。
  - 安装前清理旧的 kubectl 部署对象（deployment/daemonset/旧 service account/旧 clusterrole 与 binding/旧 CSIDriver），保留 Secret、ConfigMap、StorageClass 与 Curvine 后端；随后执行 `helm upgrade --install`。
- 明确不改变的内容：CSI Go 生产代码（仍为 `6e0a631`）、Secret/PV/PVC schema、staging base 与挂载布局、`T_recover` 默认 120s、B1 恢复契约、embedded 主线与 standalone 弃用方向。未改基线分支 `feature/csi-stability` 与保存点 tag `csi-stability-savepoint-r4`。
- 预期收益与风险：验证“镜像打包 → Helm 打包 → Helm 实际部署 → 全量回归”的合并前链路端到端可用，避免仓库清单与真实部署长期分叉；风险是 Helm 替换旧部署对象可能造成短暂中断（仅测试 namespace，回归在部署稳定后开始），以及 Helm chart 适配仍位于本地工作区、尚未回流上游 chart。

## 2. 执行命令

```bash
cd /home/myles/桌面/project/curvine-csi

# 1) 构建并推送部署镜像
CURVINE_IMAGE=127.0.0.1:5000/curvine-test/runtime:c67bcba7-r8 ./env/scripts/build-runtime-image.sh

# 2) Helm 校验、渲染与打包
HELM=env/cache/helm-bin/helm   # 本地下载的 helm v3.16.3
$HELM lint env/helm/curvine-csi -f env/helm/values-local-embedded.yaml
$HELM template curvine-csi env/helm/curvine-csi -n curvine -f env/helm/values-local-embedded.yaml
mkdir -p env/helm/packages
$HELM package env/helm/curvine-csi -d env/helm/packages

# 3) 清理旧 kubectl 对象后安装/升级 Helm release
kubectl -n curvine delete deployment,daemonset,serviceaccount ... --ignore-not-found
kubectl delete clusterrole,clusterrolebinding,csidriver ... --ignore-not-found
$HELM upgrade --install curvine-csi env/helm/packages/curvine-csi-0.2.0-alpha.tgz \
  -n curvine -f env/helm/values-local-embedded.yaml --wait

# 4) 合并前全量回归
env -u STANDALONE_HOST_MOUNT_BASE_DIR go test ./pkg/csi -count=1
python3 -m unittest tests.test_harness_unit -v       # 在 env/scripts 下执行
python3 env/scripts/run_l0.py
python3 env/scripts/run_l1.py
python3 env/scripts/run_l2.py
python3 env/scripts/run_l3.py
python3 env/scripts/run_e4.py --allow-backend-restart
```

## 3. 验证结果

| 验收项 | 结果 | 证据 |
| --- | --- | --- |
| 镜像构建与推送 | PASS：`c67bcba7-r8`，digest `sha256:489bbbdd...` | 构建输出；CSI binary commit `6e0a631` |
| Helm lint / template | PASS：lint 0 failed；渲染结果确认 r8 镜像、无 attacher、无 metrics 端口、env 与 preStop 正确 | `helm lint`/`helm template` 输出 |
| Helm 打包 | PASS：`curvine-csi-0.2.0-alpha.tgz` | 包路径与 sha256 见页首 |
| Helm 安装 | PASS：release `curvine-csi` deployed；controller 3/3 Running、node 3/3 Running；registrar 日志 `PluginRegistered:true` | `helm list -n curvine`、`kubectl get pod` |
| harness 单测 | PASS：54 tests OK | `reports/test-harness-unit-premerge.log` |
| Go 单测 | PASS：`ok github.com/curvineio/curvine-csi/pkg/csi 8.459s` | `reports/go-test-pkg-csi-premerge.log` |
| L0（`20261217-102012`） | L0-01～L0-11 PASS；L0-12 FAIL（已知缺陷基线 P2-1 能力声明不一致） | `reports/L0-20261217-102012.md/.json`、`reports/premerge-L0-console.log` |
| L1（`20261217-102713`） | L1-01～L1-05、L1-07、L1-10、L1-11 PASS；L1-06/L1-08/L1-09 SKIP（standalone 专用） | `reports/L1-20261217-102713.md/.json`、`reports/premerge-L1-console.log` |
| L2（`20261217-103539`） | L2-01/02/07/09/12/13/14 PASS；L2-03/04/05/06/08 SKIP（standalone）；L2-10/11 SKIP（环境限制） | `reports/L2-20261217-103539.md/.json`、`reports/premerge-L2-console.log` |
| L3（`20261217-104533`） | L3-01/02/06/14 PASS；L3-03 SKIP（standalone）；L3-15 OBSERVE（现状基线，P2-4 已知） | `reports/L3-20261217-104533.md/.json`、`reports/premerge-L3-console.log` |
| E4（`20261217-104955`） | E4-00～E4-08 全部 PASS | `reports/E4-20261217-104955.md/.json`、`reports/premerge-E4-console.log` |
| 回归后残留检查 | PASS：Secret `{"mounts":[]}`；无 PV/PVC、无宿主 `fuse.curvinefs` 挂载残留；无活跃 FUSE 进程/状态 | 回归结束检查 |

### 关键指标与证据

- **L2-13 集群孤儿注入自动清理**：PASS（整项 86.7s）；真实注入的零引用状态挂载与 runtime orphan 在稳定窗口后自动清理，清理完成耗时 55.21s；结构化日志 `pending→ok`，runtime orphan `oldPID=64, newPID=0`（`cleanup_orphan_mount`），零引用状态条目 `oldPID=0, newPID=0`（`stop_zero_reference_mount`）；staging 基目录外控制挂载未被触碰，引用中 baseline 卷读写正常，node plugin 日志无 panic。
- **L2-14 默认空载 soak**：PASS（整体 144.1s，采样窗口 121.1s，9 样本）；`fuse_procs=1`、`mount_entries=1`、`state_entries=1`、FUSE PID 568 恒定、`io_ok=true`；CSI 节点插件 RSS 41948–42356 kB，FUSE 进程 RSS 25084–26048 kB，未见持续单向增长；结束后无残留。本轮为合并前默认时长冒烟，600s 长稳证据仍在 EXP-004S。
- **E4 关键时延/行为**：
  - E4-01 worker 单次重启：`fault_to_recovered=5.485s`，存量 Pod 未重建；E4-02 master 单次重启：`8.632s`，未重建；E4-03 master+worker 同时中断：`27.962s`，未重建。
  - E4-04 并发生命周期：`churn_count=1`，永久错误 0，临时错误 1，baseline Pod 未重建。
  - E4-05 abort 后 B1 重建恢复：`recreate_to_recovered=1.57s`，单 FUSE/mount/state；E4-06 重建恢复 `1.64s`。
  - E4-07 后端中断 + D1 SIGUSR1 热重启：热重启 `0.17s`，同 Pod 不重建、不 restage；E4-08 三轮循环 `pod_recreated_count=1`（仅第 2 轮 `fuse-abort` 按 B1 允许重建）。
- **回归后注入副产物**：L2-13 注入进程被 kill 后，节点容器 PID 1 未回收，容器内可见两个 `[curvine-fuse] <defunct>` 条目（对应注入 PID 64/120）；无对应活跃进程、mountinfo 条目或 Secret 状态，不属于 CSI 行为残留。

### 观察项

- L0-12（P2-1 plugin capabilities 声明不一致）与 L3-15（P2-4 热重启日志可观测性）与历史基线一致，本次不修复。
- L1/L2/L3 中 standalone 用例按“standalone 弃用、embedded 为主线”口径 SKIP；L2-10/L2-11 因本机 k3s 节点即工作站且无 passwordless sudo/crictl 控制面而 SKIP。
- L2-12 中 mixed faults 后“存量 Pod 不重建自动恢复”为 OBSERVE 基线项（`auto_ok=False`），属预期现状；用例本身按既有口径 PASS。
- Helm chart 源与本地适配位于 `env/helm/curvine-csi`、部署值位于 `env/helm/values-local-embedded.yaml`，均在工作区、未纳入 `env/src/curvine` git 跟踪；上游 chart 仓库克隆在 `env/src/curvine-helm`（commit `034a625`）保持未改动。

## 4. 与基线对比

| 指标 | 基线 EXP-000 | EXP-004 / EXP-004S | 本次合并前门禁 | 变化与说明 |
| --- | --- | --- | --- | --- |
| 代码 commit | `da827bc` | `6e0a631` | `6e0a631` | 生产代码未变更，仅重新构建镜像 r8 并改为 Helm 部署验证 |
| 部署方式 | kubectl 清单 | kubectl 清单 | Helm release `curvine-csi`（chart 0.2.0-alpha） | 首次实际安装本地适配 Helm chart，controller/node 3/3 Running |
| harness 单测 | - | 54 项 | 54 项通过 | 与 EXP-004S 持平 |
| Go 单测 | 基线通过 | 通过 | `pkg/csi` 8.459s 通过 | 无回归 |
| L0 | 已知 L0-12 FAIL | 同基线 | L0-01～11 PASS，L0-12 已知 FAIL | 一致 |
| L1 | 通过（standalone SKIP） | 同基线 | L1-01～05/07/10/11 PASS，06/08/09 SKIP | 一致 |
| L2 | 通过 | L2-13/14 补充通过 | L2-13 PASS 55.21s、L2-14 默认 120s PASS | Phase 3 专项纳入完整回归并通过 |
| L3 | 子集通过，L3-15 OBSERVE | 同基线 | L3-01/02/06/14 PASS，03 SKIP，15 OBSERVE | 一致 |
| E4 | E4-00～08 PASS | 同基线 | E4-00～08 PASS，`pod_recreated_count=1` | 一致，时延在基线量级 |
| 残留 | 0 | 0 | Secret 空、无 PV/FUSE/mount | 符合期望 |

## 5. 观察项与残余问题

- Helm 适配清单（本地 chart）已收敛 controller `mountMode`、移除无职责 attacher、补齐 node FUSE 基目录 env、移除未实现 metrics 端口、`preStop` 幂等清理；但尚未回流到上游 `CurvineIO/curvine-helm`，也尚未替换仓库 `deploy/` 清单为 Helm 模板，后续如需合并需单独评估。
- 本地 harness 默认镜像变量已随后统一更新为 `c67bcba7-r8`（`env/scripts/build-runtime-image.sh`、`render-manifests.sh`、`curvine-ctl.sh`、`env/cluster/env.sh`，工作区非 git）。
- 未解决/后续跟进：P2-1（能力声明）、P2-4（热重启日志）、HealthChecker 30s 周期与 probe 超时 goroutine 残留、controller HA（G-5 暂缓）均维持既有记录，不在本次范围；Phase 4/EXP-005 仍需 G-2/G-4 评审。

## 6. 原始报告归档

| 报告/日志 | 归档路径 | 工作区原始路径 | 说明 |
| --- | --- | --- | --- |
| harness 单测日志 | `reports/test-harness-unit-premerge.log` | `env/reports/test-harness-unit-premerge.log` | 54 tests OK |
| Go 单测日志 | `reports/go-test-pkg-csi-premerge.log` | `env/reports/go-test-pkg-csi-premerge.log` | `ok pkg/csi 8.459s` |
| L0 报告（MD/JSON） | `reports/L0-20261217-102012.md/.json` | `env/reports/L0-20261217-102012.md/.json` | 已脱敏 `<node-ip>` |
| L0 控制台日志 | `reports/premerge-L0-console.log` | `env/reports/premerge-L0-console.log` | 运行输出 |
| L1 报告（MD/JSON） | `reports/L1-20261217-102713.md/.json` | `env/reports/L1-20261217-102713.md/.json` | 已脱敏 |
| L1 控制台日志 | `reports/premerge-L1-console.log` | `env/reports/premerge-L1-console.log` | 运行输出 |
| L2 报告（MD/JSON） | `reports/L2-20261217-103539.md/.json` | `env/reports/L2-20261217-103539.md/.json` | 含 L2-13/L2-14，已脱敏 |
| L2 控制台日志 | `reports/premerge-L2-console.log` | `env/reports/premerge-L2-console.log` | 运行输出 |
| L3 报告（MD/JSON） | `reports/L3-20261217-104533.md/.json` | `env/reports/L3-20261217-104533.md/.json` | 已脱敏 |
| L3 控制台日志 | `reports/premerge-L3-console.log` | `env/reports/premerge-L3-console.log` | 运行输出 |
| E4 报告（MD/JSON） | `reports/E4-20261217-104955.md/.json` | `env/reports/E4-20261217-104955.md/.json` | 已脱敏 |
| E4 控制台日志 | `reports/premerge-E4-console.log` | `env/reports/premerge-E4-console.log` | 运行输出 |

快照目录：`env/reports/snapshots/20261217-102012/`（L0）、`20261217-102713/`（L1）、`20261217-103539/`（L2）、`20261217-104533/`（L3）、`20261217-104955/`（E4），均不入 git，仅登记。

## 7. 结论与决策

- 验收门结论：通过。镜像 r8 构建推送、Helm chart 校验打包与集群安装、合并前全量回归均完成；结果与已知基线一致，L2-13/L2-14 在完整回归中通过，回归后无 CSI 残留；Helm 部署形态下 controller/node 运行稳定。
- 决策：保留；作为合并前部署与回归门禁记录归档。不改变生产代码，不推送远端，不创建 PR。
- 回退点：`exp-csi-refactor-phase3-supplement`（`16f6535`）、`exp-csi-refactor-phase3`（`e4a4f75`）或基线 `csi-stability-savepoint-r4`。
- 后续动作：如需将 Helm chart 适配回流上游及更新本地脚本默认镜像，另行提交/评估；合并前保持实验分支本地状态。
