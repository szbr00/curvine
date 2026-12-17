# EXP-009：HealthChecker 挂载感知恢复、probe 单飞有界与 controller HA 能力落地面（Phase 6 残余项）

- 日期：2026-12-17
- 执行人：szbr00
- 阶段/对应路线：Phase 6 残余项：`HealthChecker` 周期/挂载感知恢复、`probeFuseMountRoot` 超时 goroutine 累积、controller HA（G-5）
- 分支：`exp/csi-internal-refactor`
- commit：`ca38b3f`（Phase 6 残余项代码与测试；基线 EXP-008 归档提交 `d44fd44`，代码基线 `869ee11`）
- 阶段 tag：`exp-csi-refactor-exp009`（本地，未推送，归档提交后创建）
- 对照基线：EXP-000-baseline-r4（`da827bc`）、EXP-008（`869ee11` / `d44fd44`，镜像 `c67bcba7-r12`）
- 镜像与部署版本：`127.0.0.1:5000/curvine-test/runtime:c67bcba7-r13`（digest 前缀 `sha256:36564793748e...`，size 80310601 bytes；CSI binary `curvine-csi dev-test (commit: ca38b3f)`，buildDate `2026-12-17_exp009`）；Helm chart `curvine-csi-0.2.0-alpha`，release `curvine-csi`（namespace `curvine`；默认部署最终 revision 10，controller/node 3/3 Running；HA 验证 revision 9 为 2 副本 leaderElection=true）
- 环境（embedded/节点/后端/集群）：embedded 主线；单节点 k3s；`curvine` namespace；Curvine master/worker 运行中；默认部署保持 replicas=1、leaderElection=false

## 1. 假设与目标

- 假设：
  - Phase 6 评审剩余两项为：(1) `HealthChecker` 固定 30s 周期且仅按 PID 判活（不探测 mountinfo/连接），`probeFuseMountRoot` 2s 超时后 goroutine 可能残留；(2) controller HA（G-5）缺少多副本、leader election、PDB 与滚动更新能力面。
  - 超时本身不应直接判进程死亡：后端暂态 `EIO`、probe 超时或 mountinfo 读取失败必须保守保留进程；仅当 mount table 确认未挂载，或 probe 返回明确连接死亡错误（`ENOTCONN`/`ENOENT`/`EBADF`）时才恢复挂载。
  - 探针 goroutine 累积的根因是每次超时调用新起独立 `os.Stat` goroutine；采用 per-mount bounded singleflight，同 mount path 共享 in-flight probe，超时调用不再新增 goroutine，stat 完成后清理表项。
  - 默认部署必须保持单副本、关闭 leader election，避免破坏已有 harness/L1-01/L1-04 的单控制器故障域假设；HA 以 Helm values 覆盖启用并单独验证。
- 本次改动范围：
  - `pkg/csi/fuse_manager.go`：
    - 新增 `HEALTH_CHECK_INTERVAL` env（默认 30s、最小 1s，非法/过小回退默认，遵循 `RECONCILE_INTERVAL` 模式）；`ResolveHealthCheckInterval()` 供 `NewHealthChecker` 读取，`Start` 对零值间隔回退默认。
    - `HealthChecker.checkHealth` 对死进程保持原 `handleProcessExit`；对活进程调用 `mountReadyForReuse`（mount table + root probe）。返回不可用时记录 warning 并调用 `recoverUnusableMount`：在 per-mount lifecycle 锁内复核进程表与 `exiting` 标记，调用 `supervisor().Stop(proc)` 停止 daemon，成功后从进程 map 删除并将 Secret 持久化 PID 清 0（保留卷引用，交由既有 restage/恢复路径），失败则回滚 `exiting` 并保留进程。
    - `probeFuseMountRoot` 改为 `FuseManager` 方法，新增 `probeMu`/`probeInFlight`/`probeTimeout`/`statMountRootFn` 测试 seam；同一 mntPath 的并发/超时调用共享同一 `fuseMountProbe`，默认仍 2s 超时，stat 返回后清理表项；`mountReadyForReuse` 默认改调 bounded probe。
  - 新增 `pkg/csi/phase6_residual_test.go`（TDD，6 个测试函数）：周期解析默认/有效/非法/零值/负值/过小与 env 读取；挂载失效（detached mount、ENOTCONN）恢复并清 PID；EIO/probe 超时/mountinfo 读取错误不误杀；probe 单飞限制悬挂 stat 数、共享并发结果、有界默认探针。
  - 静态清单 `deploy/clusterrole.yaml`：controller ClusterRole 增加 `coordination.k8s.io/leases` 的 get/list/watch/create/update/patch/delete 权限；`deploy/deployment.yaml`：csi-provisioner 增加 `--leader-election=true` 与 `--leader-election-namespace=$(NAMESPACE)`，并注入 `NAMESPACE` env（replicas 仍 1）。
  - 工作区 Helm chart（非 `env/src/curvine` git）：`controller.leaderElection` 可选启用并条件注入两参数与 `NAMESPACE` env；controller ClusterRole 增加 leases 权限；新增 `templates/pdb.yaml`（`replicas>1` 时渲染 PDB，`minAvailable=1`）；Deployment RollingUpdate `maxUnavailable=0/maxSurge=1` 与默认 `topologySpreadConstraints`（hostname/`ScheduleAnyway`）；DaemonSet 支持 `node.healthCheckInterval` 条件渲染 `HEALTH_CHECK_INTERVAL`。
  - 工作区配套：`env/scripts/tests/test_harness_unit.py` 将 provisioner 参数测试改为断言 leader election 参数与 leases RBAC 同时存在（67 tests）；`env/scripts/build-runtime-image.sh` 与 `env/helm/values-local-embedded.yaml` 更新镜像 tag 为 `c67bcba7-r13`。
  - 文档同步：`contract-inventory.md`、`docs/csi-internal-refactor/README.md`、`roadmap.md`、`experiments/INDEX.md` 记录 EXP-009。
- 明确不改变的内容：不改变 Secret schema、挂载布局、CSI gRPC/RPC 能力表面、Reconciler 清理条件、D2/D1 热重启语义、`NodeUnpublishVolume` 语义；默认 Helm values 保持 `replicas=1`、`leaderElection=false`；未修改基线分支 `feature/csi-stability` 与保存点 tag `csi-stability-savepoint-r4`，历史实验记录未覆盖。
- 预期收益与风险：HealthChecker 可配置周期并能在挂载明确失效时自动停 daemon/清 PID 释放恢复路径，同时避免后端暂态错误误杀；probe 超时不再无界累积 goroutine；controller 具备多副本/leader election/PDB/滚动更新能力面。风险可控：挂载感知恢复复用既有 per-mount 串行与 supervisor 停止语义；EIO/超时/读取失败保持保守；HA 默认关闭，验证通过 values 覆盖并在单节点环境如实标明跨节点未验证边界。

## 2. 执行命令

```bash
cd /home/myles/桌面/project/curvine-csi/env/src/curvine/curvine-csi
export GOROOT=/data/tmp-hugo/go PATH=/data/tmp-hugo/go/bin:$PATH \
  GOPATH=/home/myles/桌面/project/curvine-csi/env/cache/gopath \
  GOCACHE=/home/myles/桌面/project/curvine-csi/env/cache/gocache-myles

# Go 全量与定向 race
env -u STANDALONE_HOST_MOUNT_BASE_DIR go test ./pkg/csi -count=1
env -u STANDALONE_HOST_MOUNT_BASE_DIR go test -race ./pkg/csi -count=1 \
  -run 'TestPhase6|TestHealthChecker|TestProcessAlive|TestMountReady'

# harness 单测（67 项）
cd /home/myles/桌面/project/curvine-csi/env/scripts
python3 -m unittest tests.test_harness_unit -q

# CSI 二进制、镜像构建（tag r13）、Helm 打包与默认部署
cd /home/myles/桌面/project/curvine-csi/env/src/curvine/curvine-csi
go build -ldflags "-X github.com/curvineio/curvine-csi/pkg/csi.driverVersion=dev-test \
  -X github.com/curvineio/curvine-csi/pkg/csi.gitCommit=ca38b3f \
  -X github.com/curvineio/curvine-csi/pkg/csi.gitBranch=exp/csi-internal-refactor \
  -X github.com/curvineio/curvine-csi/pkg/csi.buildDate=2026-12-17_exp009" \
  -o /home/myles/桌面/project/curvine-csi/env/artifacts/csi .
cd /home/myles/桌面/project/curvine-csi
bash env/scripts/build-runtime-image.sh
HELM=env/cache/helm-bin/helm
$HELM lint env/helm/curvine-csi -f env/helm/values-local-embedded.yaml
$HELM package env/helm/curvine-csi -d env/helm/packages
$HELM upgrade --install curvine-csi env/helm/packages/curvine-csi-0.2.0-alpha.tgz \
  -n curvine -f env/helm/values-local-embedded.yaml --wait --timeout 180s

# controller HA 覆盖部署（2 副本 + leader election）与 failover 验证
$HELM upgrade curvine-csi env/helm/packages/curvine-csi-0.2.0-alpha.tgz \
  -n curvine -f env/helm/values-local-embedded.yaml \
  --set controller.replicas=2 --set controller.leaderElection=true --wait --timeout 180s
python3 /tmp/exp009_ha_failover.py  # 创建 pvc-a/pod 写入 -> 强删 leader pod -> 等待新 leader -> pvc-b 新建/删除与 pvc-a 数据读取

# 恢复默认部署（replicas=1、leaderElection=false）
$HELM upgrade curvine-csi env/helm/packages/curvine-csi-0.2.0-alpha.tgz \
  -n curvine -f env/helm/values-local-embedded.yaml --wait --timeout 180s

# 集群全量回归 L0/L1/L2/L3/E4
python3 env/scripts/run_l0.py
python3 env/scripts/run_l1.py
python3 env/scripts/run_l2.py
python3 env/scripts/run_l3.py
python3 env/scripts/run_e4.py --allow-backend-restart

# 敏感扫描（提交前，所有 payload 先扫描后提交）
cd /home/myles/桌面/project/curvine-csi/env/src/curvine
export CV_SENSITIVE_DOMAIN_SUFFIXES="internal,corp,local,lan"
export CV_INTERNAL_EMAIL_DOMAINS="oppo.com"
bash .agents/skills/cv-sensitive-review/scripts/scan.sh --staged
```

## 3. 验证结果

| 验收项 | 结果 | 证据 |
| --- | --- | --- |
| Go 全量单测 | PASS：`ok github.com/curvineio/curvine-csi/pkg/csi 8.871s`（含新增 6 个 Phase 6 残余项测试） | `reports/exp009-go-test-20261217.log` |
| Go 定向 race | PASS：`ok github.com/curvineio/curvine-csi/pkg/csi 1.232s`（Phase 6 新测试 + HealthChecker/MountReady/ProcessAlive 窗口） | `reports/exp009-go-race-20261217.log` |
| harness 单测 | PASS：`Ran 67 tests in 0.039s`，OK（provisioner leader election 参数与 leases RBAC 断言） | `reports/exp009-harness-unit-20261217.log` |
| 镜像与默认部署 | PASS：镜像 `c67bcba7-r13`（digest 前缀 `sha256:36564793748e...`，size 80310601）；Helm lint 0 failed、package 成功；默认部署 revision 10 deployed，controller/node 3/3 Running；node plugin `--version-json` commit `ca38b3f`、branch `exp/csi-internal-refactor` | `reports/exp009-image-build-20261217.log`、`reports/exp009-helm-upgrade-20261217.log`、`reports/exp009-image-deploy-check-20261217.log` |
| controller HA 部署（revision 9） | PASS：controller `replicas=2`（`...-9wtn9`、`...-mm5fs` 均 3/3 Running）；PDB `curvine-csi-controller` MIN AVAILABLE 1 / ALLOWED DISRUPTIONS 1；provisioner args 含 `--leader-election=true` 与 `--leader-election-namespace=$(NAMESPACE)`；lease `curvine/curvine` 被 leader 持有，follower 日志 `lock is held` | `reports/exp009-helm-ha-20261217.log`、`reports/exp009-controller-ha-20261217.log` |
| controller HA leader failover | PASS：pvc-a Bound + writer-a 数据读取 `before-failover`；强删 leader pod `...-9wtn9` 后 **21.35s** 新 leader `...-qbs2l` 获取 lease（holder `1797490416572-9108-curvine`，leaseTransitions 1→2），两副本恢复 Ready；切换后 pvc-b Bound、writer-b 读写 `after-failover` 成功、reader-a 读取 pvc-a 数据 `before-failover` 保留；删除 PVC 后两 PV 均被回收；清理 namespace/SC/FS 目录 | `reports/exp009-controller-ha-20261217.log` |
| 默认部署恢复 | PASS：revision 10 deployed，controller replicas=1、无 PDB、provisioner args 不含 leader election、RollingUpdate `maxUnavailable=0/maxSurge=1`、默认 topologySpreadConstraints（hostname/`ScheduleAnyway`），controller/node 3/3 Running | `reports/exp009-helm-restore-20261217.log` |
| L0/L1/L2/L3/E4 回归 | PASS：L0 12/12 PASS（run `20261217-145437`）；L1 8 PASS + 3 standalone SKIP（run `20261217-150135`）；L2 L2-01/02/07/09/12/13/14 PASS + 7 standalone SKIP（run `20261217-150958`，L2-02/07/12 OBSERVE 为已知 B1 基线）；L3 L3-01/02/06/13/14/15 PASS + L3-03 standalone SKIP（run `20261217-151945`，默认 D2）；E4-00～E4-08 全 PASS（run `20261217-152518`，`--allow-backend-restart`，含后端重启/EIO/热重启组合 E4-07） | `reports/exp009-regression-{l0,l1,l2,l3,e4}-20261217.log`、`reports/L0-20261217-145437.{md,json}`、`reports/L1-20261217-150135.{md,json}`、`reports/L2-20261217-150958.{md,json}`、`reports/L3-20261217-151945.{md,json}`、`reports/E4-20261217-152518.{md,json}` |
| 回归后残留 | 通过：Secret `curvine-csi-mount-<node-name>` 的 `mounts.json` 为 `{"mounts":[]}`；无测试 PV/PVC；无遗留测试 namespace；节点插件无活跃 FUSE、无 state 文件；宿主 mountinfo 无 `fuse.curvinefs` 挂载；controller/node Running；仅存 2 个 `<defunct>` 僵尸条目（PID 65/121，L2-13 注入已知副产物） | `reports/exp009-post-regression-residue-20261217.log` |

### HealthChecker / probe TDD 细节

- `TestPhase6ResolveHealthCheckInterval`：未设置/空值/非法/0/负值/低于 1s 均回退 30s，合法值（如 5s）生效；`NewHealthChecker` 读取 env。
- `TestPhase6HealthCheckerRecoversUnusableMount`：mount table 确认 detached 或 probe 返回 `ENOTCONN` 时，HealthChecker 停止进程（记录 kill PID）、从进程表删除、将持久化 `fuse-pid` 清 0，卷引用保留。
- `TestPhase6HealthCheckerKeepsProcessOnUnknownOrBackendErrors`：`EIO`、probe 超时、mountinfo 读取错误均只 warning 并保留进程/PID。
- `TestPhase6ProbeSingleflightBoundsHangingStat`：3 次超时调用只触发 1 个 stat goroutine，in-flight 表项恒为 1；stat 放行后表项清理且可再次 probe。
- `TestPhase6ProbeSingleflightSharesInFlightResult`：并发调用共享一次 in-flight probe 结果。
- `TestPhase6MountReadyForReuseUsesBoundedDefaultProbe`：默认 probe 路径 `ENOTCONN` 判不可用；超时保留复用且 stat goroutine 有界。

### controller HA 验证细节与环境边界

- 单节点 k3s 下通过 `ScheduleAnyway` 拓扑分布约束允许 2 个 controller 副本同节点调度，验证了 leader election、lease 持有/续约、leader Pod 强删后的租约过期与接管（21.35s，leaseDurationSeconds=15）、PDB 与切换后的 PVC 生命周期/存量卷数据访问。
- 受单节点环境限制，跨节点反亲和、节点级故障切换与多节点滚动更新窗口未验证；默认部署仍为 `replicas=1`、`leaderElection=false`，HA 能力通过 Helm values 覆盖启用，后续应在多节点环境补做跨节点验证。
- 静态清单 `deploy/deployment.yaml` 已启用 leader election 与 leases RBAC 但 replicas 仍为 1；Helm chart 默认值保持关闭 leader election，避免影响既有单控制器回归口径。

## 4. 与基线对比

| 指标 | 基线 EXP-008（r12） | 本次 EXP-009（r13） | 变化与说明 |
| --- | --- | --- | --- |
| HealthChecker 周期 | 固定 30s | 默认 30s，可由 `HEALTH_CHECK_INTERVAL` 覆盖（最小 1s，非法回退） | 与 `RECONCILE_INTERVAL` 同模式；默认行为不变 |
| HealthChecker 判活 | 仅进程存活 | 活进程调用 `mountReadyForReuse`；仅明确未挂载或 `ENOTCONN`/`ENOENT`/`EBADF` 时停止 daemon + 清持久化 PID（保留卷引用）；`EIO`/超时/读取失败不误杀 | 挂载感知恢复；避免后端暂态错误误杀 |
| probe 超时 goroutine | 每次 2s 超时独立起 stat goroutine，可能累积 | per-mount bounded singleflight：每 mntPath 最多 1 个悬挂 stat，共享 in-flight 结果，完成后清理 | 消除 goroutine 无界累积 |
| controller HA | replicas=1、无 leader election、无 PDB、无拓扑分布/滚动策略 | Helm 可选 leader election + leases RBAC、`replicas>1` PDB、默认 topologySpreadConstraints、RollingUpdate maxUnavailable=0/maxSurge=1；单节点 2 副本 failover 21.35s 通过 | 能力面落地并验证 leader failover；默认仍单副本；跨节点未验证 |
| Go 全量 / 定向 race | `8.645s` / `1.126s`（EXP-008 定向） | `8.871s` / `1.232s` | 量级一致；新增 6 个 Phase 6 残余项测试 |
| harness 单测 | 67 tests OK（D1 日志解析） | 67 tests OK（provisioner leader election + leases RBAC 断言） | 单测语义更新为新的 RBAC/leader election 契约 |
| Secret schema / 挂载布局 / D2 / D1 / Reconciler | 保持 | 未改动相关契约 | 无兼容性变化 |

## 5. 观察项与残余问题

- 单节点 k3s 环境无法验证跨节点反亲和、节点故障切换与多节点滚动更新窗口；controller HA 能力面已落地并在同节点 2 副本下验证 leader election/failover/PVC 收敛，需在多节点环境补做跨节点门禁。
- 静态清单 `deploy/` 与工作区 Helm chart 的滚动策略/拓扑分布同步情况：Helm chart 已带 RollingUpdate 与 topologySpreadConstraints，静态清单仅补 leases RBAC 与 leader election 参数/env，未改 replicas/策略；后续可在多节点门禁时统一。
- `DeleteVolume` 全量 List PV 的运维优化不在本次范围；`NodeUnpublishVolume` 保持“只卸载 bind target、引用由 Unstage 释放”语义不变。
- 工作区 `env/scripts`、`env/artifacts`、`env/helm`（非 `env/src/curvine` git）配套改动保留在工作区，不入库；归档报告中的 RFC1918 地址/节点名/pod IP 已脱敏为占位符，长 digest 在镜像构建日志归档副本中截断前缀（完整 digest 见部署检查日志），原始报告保留在工作区 `env/reports/`。
- 未修改基线分支 `feature/csi-stability` 与保存点 `csi-stability-savepoint-r4`；实验分支未推送、未创建 PR。

## 6. 原始报告归档

| 报告/日志 | 归档路径 | 工作区原始路径 | 说明 |
| --- | --- | --- | --- |
| Go 全量单测日志 | `reports/exp009-go-test-20261217.log` | `env/reports/exp009-go-test-20261217.log` | `ok pkg/csi 8.871s` |
| Go 定向 race 日志 | `reports/exp009-go-race-20261217.log` | `env/reports/exp009-go-race-20261217.log` | `ok pkg/csi 1.232s` |
| harness 单测日志 | `reports/exp009-harness-unit-20261217.log` | `env/reports/exp009-harness-unit-20261217.log` | 67 tests OK |
| 镜像构建日志 | `reports/exp009-image-build-20261217.log` | `env/reports/exp009-image-build-20261217.log` | r13 digest 前缀/size（归档副本截断长 digest） |
| 默认 Helm 升级日志 | `reports/exp009-helm-upgrade-20261217.log` | `env/reports/exp009-helm-upgrade-20261217.log` | revision 8 deployed（归档副本移除 kubeconfig 权限警告行） |
| HA Helm 升级日志 | `reports/exp009-helm-ha-20261217.log` | `env/reports/exp009-helm-ha-20261217.log` | revision 9（2 副本 + leaderElection）deployed |
| controller HA failover 原始日志 | `reports/exp009-controller-ha-20261217.log` | `env/reports/exp009-controller-ha-20261217.log` | lease/failover/PVC/读写与清理（归档副本脱敏） |
| 默认部署恢复日志 | `reports/exp009-helm-restore-20261217.log` | `env/reports/exp009-helm-restore-20261217.log` | revision 10 默认单副本恢复 |
| 部署与版本检查 | `reports/exp009-image-deploy-check-20261217.log` | `env/reports/exp009-image-deploy-check-20261217.log` | r13 imageID、pods 3/3、version-json commit `ca38b3f` |
| 集群回归日志 | `reports/exp009-regression-{l0,l1,l2,l3,e4}-20261217.log` | `env/reports/` 同名 | 全量回归原始输出 |
| 集群回归报告 | `reports/L0-*.md/.json` 等 | `env/reports/` 同名 | 已脱敏节点地址/节点名/pod IP |
| 回归后残留核对 | `reports/exp009-post-regression-residue-20261217.log` | `env/reports/exp009-post-regression-residue-20261217.log` | Secret 空 mounts、无 PV/PVC/FUSE/state/mount 残留 |

归档副本中的节点地址已替换为 `<node-ip>`，节点名替换为 `<node-name>`，pod IP 替换为 `<pod-ip>`；镜像构建日志中的长 digest 截断为前缀，完整 digest 见部署检查日志；原始报告保留在工作区 `env/reports/`。

## 7. 结论与决策

- 验收门结论：**通过**（TDD 6 个新测试、Go 全量/定向 race、harness 67 项、r13 镜像与 Helm 默认/HA 部署、controller leader failover 21.35s、默认部署恢复、L0/L1/L2/L3/E4 全量回归与残留核对）。
- 决策：**保留**。Phase 6 剩余项（HealthChecker 周期/挂载感知恢复、probe 单飞有界、controller HA 能力面）已闭合；默认部署保持单副本单控制器口径，HA 通过 values 覆盖启用；跨节点 HA 验证与 `DeleteVolume` 全量 List PV 保留为后续多节点/运维项。
- 代码提交：本实验 Go 代码提交 `ca38b3f`（`fix(csi): harden health checks and enable controller HA surface`）；归档提交 `docs(csi): archive exp009 phase6 residue and controller HA`（本地，未推送）；阶段 tag `exp-csi-refactor-exp009`（本地，未推送）。
- 回退点：`exp-csi-refactor-p2-4`（`d44fd44`，镜像 r12）；基线分支 `feature/csi-stability` 与保存点 `csi-stability-savepoint-r4`（`da827bc`）未动。
- 后续动作：Phase 6 评审项清零；未经明确授权不推送、不创建 PR。
