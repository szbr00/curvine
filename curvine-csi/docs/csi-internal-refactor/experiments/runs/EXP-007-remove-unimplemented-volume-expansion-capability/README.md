# EXP-007：移除未实现的 volume expansion 能力声明（P2-1）

- 日期：2026-12-17
- 执行人：szbr00
- 阶段/对应路线：Phase 6 评审前置项 P2-1：修复 `GetPluginCapabilities` 能力声明不一致
- 分支：`exp/csi-internal-refactor`
- commit：`08b07d9`（P2-1 代码与契约测试；基线 EXP-006 归档提交 `e62c5a5`，归档提交见本地 git log）
- 阶段 tag：`exp-csi-refactor-p2-1`（本地，未推送，归档提交后创建）
- 对照基线：EXP-000-baseline-r4（`da827bc`）、EXP-006（`0a6b0e7` / `e62c5a5`，镜像 `c67bcba7-r10`）
- 镜像与部署版本：`127.0.0.1:5000/curvine-test/runtime:c67bcba7-r11`（digest `sha256:e235f1397920...`，size 80306065 bytes；CSI binary `curvine-csi dev-test (commit: 08b07d9)`，buildDate `2026-12-17_exp007`）；Helm chart `curvine-csi-0.2.0-alpha`，release `curvine-csi`（namespace `curvine`，revision 6，controller/node 3/3 Running）
- 环境（embedded/节点/后端/集群）：embedded 主线；单节点 k3s；`curvine` namespace；Curvine master/worker 运行中；默认配置

## 1. 假设与目标

- 假设：
  - `GetPluginCapabilities` 当前错误声明 `VolumeExpansion_OFFLINE`，但 `ControllerExpandVolume` 与 `NodeExpandVolume` 均返回 `Unimplemented`，`ControllerGetCapabilities` 仅声明 `CREATE_DELETE_VOLUME`，`NodeGetCapabilities` 仅声明 `STAGE_UNSTAGE_VOLUME`；README 明确不支持 volume expansion、无 `csi-resizer`、StorageClass `allowVolumeExpansion: false`。
  - P2-1 决策为“不实现 volume expansion，移除未实现的 OFFLINE 扩展声明”，使对外能力声明与实际 RPC 实现一致；无需改变 CSI gRPC 实现集合、Secret schema、挂载布局或调度逻辑。
  - `ControllerExpandVolume` / `NodeExpandVolume` 保持 `Unimplemented`，L0-12 应断言“未声明扩展能力且 Expand RPC 保持 Unimplemented”，不再作为已知缺陷基线。
- 本次改动范围：
  - `pkg/csi/identity.go`：`GetPluginCapabilities` 仅保留 `PluginCapability_Service_CONTROLLER_SERVICE`，移除 `VolumeExpansion_OFFLINE`。
  - `pkg/csi/embedded_contract_test.go`：`TestEmbeddedIdentityAndCapabilitySurface` 按 TDD 先更新为期望 plugin capabilities 数量为 1、仅 `CONTROLLER_SERVICE`，出现任何 `PluginCapability_VolumeExpansion_` 即失败；`TestEmbeddedUnimplementedRPCMatrix` 继续覆盖两个 Expand RPC 返回 `Unimplemented`。
  - 工作区（非 `env/src/curvine` git）配套：`env/scripts/run_l0.py` 的 `case_l0_12` 改为断言不声明 `VOLUME_EXPANSION`、Controller/Node capabilities 与实现一致、`ControllerExpandVolume`/`NodeExpandVolume` 均返回 `Unimplemented`；移除旧“已知缺陷基线 FAIL”分支。`env/scripts/build-runtime-image.sh` 与 `env/helm/values-local-embedded.yaml` 更新镜像 tag 为 `c67bcba7-r11`。
  - 文档同步：`contract-inventory.md` 更新能力表面与 P2-1 状态；`README.md` 的 No volume expansion 说明补充“未声明扩展能力”；`design.md`、`docs/csi-internal-refactor/README.md`、`roadmap.md`、`experiments/INDEX.md` 记录 EXP-007。
- 明确不改变的内容：不实现 volume expansion、不引入 `csi-resizer`、不修改 `ControllerExpandVolume`/`NodeExpandVolume` 的 `Unimplemented` 返回；`ControllerGetCapabilities`（仅 `CREATE_DELETE_VOLUME`）与 `NodeGetCapabilities`（仅 `STAGE_UNSTAGE_VOLUME`）不变；不改变其他 RPC 语义、Secret schema/写顺序、挂载布局、Reconciler、热重启 D2、HealthChecker、P2-4、controller HA；未修改基线分支 `feature/csi-stability` 与保存点 tag `csi-stability-savepoint-r4`，历史实验记录未覆盖。
- 预期收益与风险：消除 CSI 客户端/Operator 看到“支持 OFFLINE 扩容”声明但调用实际 `Unimplemented` 的契约不一致；L0-12 从已知缺陷基线提升为硬断言。风险极低：仅收窄未实现的声明面，不删除任何已实现能力；无下游依赖未实现的扩展 RPC。

## 2. 执行命令

```bash
cd /home/myles/桌面/project/curvine-csi/env/src/curvine/curvine-csi
export GOROOT=/data/tmp-hugo/go PATH=/data/tmp-hugo/go/bin:$PATH \
  GOPATH=/home/myles/桌面/project/curvine-csi/env/cache/gopath \
  GOCACHE=/home/myles/桌面/project/curvine-csi/env/cache/gocache-myles

# Go 全量与定向 race
env -u STANDALONE_HOST_MOUNT_BASE_DIR go test ./pkg/csi -count=1
env -u STANDALONE_HOST_MOUNT_BASE_DIR go test -race ./pkg/csi -count=1 \
  -run 'TestEmbeddedIdentityAndCapabilitySurface|TestEmbeddedUnimplementedRPCMatrix'

# harness 单测（66 项）
cd /home/myles/桌面/project/curvine-csi/env/scripts
python3 -m unittest tests.test_harness_unit -q

# CSI 二进制、镜像构建（tag r11）、Helm 打包与部署
cd /home/myles/桌面/project/curvine-csi/env/src/curvine/curvine-csi
go build -ldflags "-X github.com/curvineio/curvine-csi/pkg/csi.driverVersion=dev-test \
  -X github.com/curvineio/curvine-csi/pkg/csi.gitCommit=08b07d9 \
  -X github.com/curvineio/curvine-csi/pkg/csi.gitBranch=exp/csi-internal-refactor \
  -X github.com/curvineio/curvine-csi/pkg/csi.buildDate=2026-12-17_exp007" \
  -o /home/myles/桌面/project/curvine-csi/env/artifacts/csi .
cd /home/myles/桌面/project/curvine-csi
bash env/scripts/build-runtime-image.sh
HELM=env/cache/helm-bin/helm
$HELM lint env/helm/curvine-csi -f env/helm/values-local-embedded.yaml
$HELM package env/helm/curvine-csi -d env/helm/packages
$HELM upgrade --install curvine-csi env/helm/packages/curvine-csi-0.2.0-alpha.tgz \
  -n curvine -f env/helm/values-local-embedded.yaml --wait --timeout 180s

# 集群验证：L0-12 定向与 L0 全量
python3 env/scripts/run_l0.py --cases L0-12
python3 env/scripts/run_l0.py

# 敏感扫描（提交前，所有 payload 先扫描后提交）
cd /home/myles/桌面/project/curvine-csi/env/src/curvine
export CV_SENSITIVE_DOMAIN_SUFFIXES="internal,corp,local,lan"
export CV_INTERNAL_EMAIL_DOMAINS="oppo.com"
bash .agents/skills/cv-sensitive-review/scripts/scan.sh --staged
```

## 3. 验证结果

| 验收项 | 结果 | 证据 |
| --- | --- | --- |
| Go 全量单测 | PASS：`ok github.com/curvineio/curvine-csi/pkg/csi 8.828s`（含更新后的能力表面与 Expand RPC 契约测试） | `reports/exp007-go-test-20261217.log` |
| Go 定向 race | PASS：`ok github.com/curvineio/curvine-csi/pkg/csi 1.070s`（`TestEmbeddedIdentityAndCapabilitySurface\|TestEmbeddedUnimplementedRPCMatrix`） | `reports/exp007-go-race-20261217.log` |
| harness 单测 | PASS：66 tests OK（`Ran 66 tests in 0.031s`，更新 `run_l0.py` 后复跑） | `reports/exp007-harness-unit-20261217.log` |
| 镜像与部署 | PASS：镜像 `c67bcba7-r11`（digest 前缀 `sha256:e235f1397920...`，完整 digest 见部署检查日志；size 80306065）；Helm lint 0 failed、package 成功、upgrade 成功，release `curvine-csi` revision 6 deployed，controller/node 3/3 Running；node plugin `--version-json` 显示 commit `08b07d9`、branch `exp/csi-internal-refactor` | `reports/exp007-image-build-20261217.log`、`reports/exp007-helm-upgrade-20261217.log`、`reports/exp007-image-deploy-check-20261217.log` |
| L0-12 能力声明自洽 | PASS：7/7 检查通过（2.8s）；plugin capabilities 仅 `SERVICE_CONTROLLER_SERVICE`，无 `VOLUME_EXPANSION`；controller 仅 `CREATE_DELETE_VOLUME`；node 仅 `STAGE_UNSTAGE_VOLUME`；`ControllerExpandVolume` 与 `NodeExpandVolume` 均返回 `Unimplemented` | `reports/L0-20261217-140800.md/.json`、`reports/exp007-l0-12-20261217.log` |
| L0 全量 | PASS：12/12 PASS（L0-01～L0-12，L0-12 2.6s；总耗时约 5 分钟内，各用例 15.3s～47.8s，L0-12 硬断言通过） | `reports/L0-20261217-140811.md/.json`、`reports/exp007-l0-full-20261217.log` |
| 回归后残留 | 通过：Secret `curvine-csi-mount-<node-name>` 的 `mounts.json` 为 `{"mounts":[]}`；无测试 PV/PVC；节点插件容器无活跃 `curvine-fuse` 进程、mountinfo 无 `fuse.curvinefs` 挂载；controller/node 3/3 Running | `reports/exp007-post-l0-residue-20261217.log` |

### L0-12 断言细节

- `plugin declares CONTROLLER_SERVICE`：`plugin_capabilities=['SERVICE_CONTROLLER_SERVICE']`
- `plugin does not declare volume expansion capability`：`plugin_capabilities=['SERVICE_CONTROLLER_SERVICE']`（旧镜像会因仍声明 OFFLINE 而 FAIL）
- `controller capabilities match implemented RPCs`：`['CREATE_DELETE_VOLUME']`
- `node capabilities declare STAGE_UNSTAGE_VOLUME`：`['STAGE_UNSTAGE_VOLUME']`
- `Expand RPCs stay Unimplemented and match undeclared expansion capability`：controller-expand `Unimplemented`；node-expand `Unimplemented desc = NodeExpandVolume not implemented`

## 4. 与基线对比

| 指标 | 基线 EXP-006（r10） | 本次 EXP-007（r11） | 变化与说明 |
| --- | --- | --- | --- |
| `GetPluginCapabilities` | `CONTROLLER_SERVICE` + `VolumeExpansion_OFFLINE` | 仅 `CONTROLLER_SERVICE` | 移除未实现的 OFFLINE 扩展声明（P2-1） |
| `ControllerGetCapabilities` / `NodeGetCapabilities` | `CREATE_DELETE_VOLUME` / `STAGE_UNSTAGE_VOLUME` | 同左 | 不变 |
| `ControllerExpandVolume` / `NodeExpandVolume` | 均 `Unimplemented` | 均 `Unimplemented` | 不变；不实现 volume expansion、无 `csi-resizer` |
| L0-12 | FAIL（已知缺陷基线 P2-1，5/7 检查通过） | PASS（7/7 检查通过，2.8s / 全量中 2.6s） | 能力声明与实际 RPC 自洽，已知缺陷基线清零 |
| L0 全量 | 11 PASS + L0-12 FAIL（已知基线） | 12/12 PASS | 无其他回归 |
| Go 全量 / race | `8.727s` / `1.780s` | `8.828s` / `1.070s` | 量级一致；契约测试更新后通过 |
| harness 单测 | 66 tests OK | 66 tests OK | `run_l0.py` 更新后无回归 |
| Secret schema / 挂载布局 / 其他写入与恢复语义 | 保持 | 未改动相关代码 | 无兼容性变化 |
| P1-4 / P1-5 / Reconciler / D2 | 已通过 | 未改动相关逻辑 | 本轮不重复运行 L1/L2/L3/E4 全量回归 |

## 5. 观察项与残余问题

- 本轮 P2-1 仅修改 identity capability 声明与对应契约测试/harness 断言，验证范围为 Go 单测（含 race）、harness 单测、镜像/Helm 部署与 L0 全量；未复跑 L1/L2/L3/E4。最近一次全量回归基线为 EXP-006（r10，L0/L1/L2/E4 与 L3 全量均通过），如进入合并前门禁仍应按统一流程复跑全量回归。
- 不实现 volume expansion 的决策不变：`ControllerExpandVolume`/`NodeExpandVolume` 保持 `Unimplemented`，仓库无 `csi-resizer`，`examples/storage-class.yaml` 保持 `allowVolumeExpansion: false`。
- 工作区 `env/scripts`、`env/artifacts`、`env/helm`（非 `env/src/curvine` git）配套改动保留在工作区，不入库；归档报告中的 RFC1918 地址已脱敏为 `<node-ip>`。
- 既有残余不在本次范围：HealthChecker 30s 周期、probe 超时 goroutine 残留、D1 热重启日志 P2-4、controller HA（G-5）、异步 Secret 投影/节点本地 journal、Secret schema/分片/写顺序变更与 GC 清理条件放宽。

## 6. 原始报告归档

| 报告/日志 | 归档路径 | 工作区原始路径 | 说明 |
| --- | --- | --- | --- |
| Go 全量单测日志 | `reports/exp007-go-test-20261217.log` | `env/reports/exp007-go-test-20261217.log` | `ok pkg/csi 8.828s` |
| Go 定向 race 日志 | `reports/exp007-go-race-20261217.log` | `env/reports/exp007-go-race-20261217.log` | `ok pkg/csi 1.070s` |
| harness 单测日志 | `reports/exp007-harness-unit-20261217.log` | `env/reports/exp007-harness-unit-20261217.log` | 66 tests OK |
| 镜像构建日志 | `reports/exp007-image-build-20261217.log` | `env/reports/exp007-image-build-20261217.log` | r11 digest/size |
| Helm 升级日志 | `reports/exp007-helm-upgrade-20261217.log` | `env/reports/exp007-helm-upgrade-20261217.log` | release `curvine-csi` revision 6 deployed |
| 部署与版本检查 | `reports/exp007-image-deploy-check-20261217.log` | `env/reports/exp007-image-deploy-check-20261217.log` | r11 imageID、pods 3/3、version-json commit `08b07d9` |
| L0-12 定向报告 | `reports/L0-20261217-140800.md/.json`、`reports/exp007-l0-12-20261217.log` | `env/reports/` 同名 | 已脱敏 `<node-ip>`；7/7 PASS |
| L0 全量报告 | `reports/L0-20261217-140811.md/.json`、`reports/exp007-l0-full-20261217.log` | `env/reports/` 同名 | 已脱敏 `<node-ip>`；12/12 PASS |
| 回归后残留核对 | `reports/exp007-post-l0-residue-20261217.log` | `env/reports/exp007-post-l0-residue-20261217.log` | 无活跃 FUSE/mount/测试 PV/PVC，Secret `{"mounts":[]}` |

归档副本中的长十六进制摘要/挂载路径片段按扫描误报规则做了截断或占位（完整 digest 见部署检查日志，原始报告保留在工作区 `env/reports/`）。

快照目录（大快照不入 git，仅登记）：`env/reports/snapshots/20261217-140800/`（L0-12）、`env/reports/snapshots/20261217-140811/`（L0 全量）。

## 7. 结论与决策

- 验收门结论：**通过**（TDD 契约测试更新、Go 全量/race、harness 单测、r11 镜像与 Helm 部署、L0-12 定向与 L0 全量 12/12 PASS，无残留）
- 决策：**保留**。P2-1 采用“移除未实现 volume expansion 的 OFFLINE 声明”，保持 Expand RPC 为 `Unimplemented`，不实现 volume expansion、不引入 `csi-resizer`。
- 代码提交：本实验 Go 代码提交 `08b07d9`（`fix(csi): remove unimplemented volume expansion capability`）；归档提交 `docs(csi): archive exp007 p2-1 capability alignment`（本地，未推送）；阶段 tag `exp-csi-refactor-p2-1`（本地，未推送）。
- 回退点：`exp-csi-refactor-phase6`（`e62c5a5`，镜像 r10）；基线分支 `feature/csi-stability` 与保存点 `csi-stability-savepoint-r4`（`da827bc`）未动。
- 后续动作：继续 Phase 6 评审后续项（D1 热重启日志 P2-4、HealthChecker 30s 周期/probe 超时 goroutine 残留、controller HA 等待定项）；未经明确授权不推送、不创建 PR。
