# EXP-008：D1 热重启接管/失败回退结构化日志与状态同步（P2-4）

- 日期：2026-12-17
- 执行人：szbr00
- 阶段/对应路线：Phase 6 评审项 P2-4：补齐 D1 `SIGUSR1` 热重启接管/失败回退可观测性
- 分支：`exp/csi-internal-refactor`
- commit：`869ee11`（P2-4 代码与测试；基线 EXP-007 归档提交 `511e725`，代码基线 `08b07d9`）
- 阶段 tag：`exp-csi-refactor-p2-4`（本地，未推送，归档提交后创建）
- 对照基线：EXP-000-baseline-r4（`da827bc`）、EXP-007（`08b07d9` / `511e725`，镜像 `c67bcba7-r11`）
- 镜像与部署版本：`127.0.0.1:5000/curvine-test/runtime:c67bcba7-r12`（digest 前缀 `sha256:db9d6c9d6b5b...`，size 80301650 bytes；CSI binary `curvine-csi dev-test (commit: 869ee11)`，buildDate `2026-12-17_exp008`）；Helm chart `curvine-csi-0.2.0-alpha`，release `curvine-csi`（namespace `curvine`，revision 7，controller/node 3/3 Running）
- 环境（embedded/节点/后端/集群）：embedded 主线；单节点 k3s；`curvine` namespace；Curvine master/worker 运行中；默认配置

## 1. 假设与目标

- 假设：
  - D1 指节点侧直接对 FUSE 进程发 `SIGUSR1` 后的接管/退出处理路径（`handleProcessExit` 监视 `monitorProcess`、HealthChecker 与 adopted watcher；以及 `MountReady`/`StartFuseProcess` 复用健康挂载路径）。P2-4 审计要求该路径具备可关联的热重启接管/失败回退日志，携带卷/mountKey/旧新 PID/requestID。
  - 本次决策采用与 reconciler（EXP-004）和 D2（EXP-006）一致的结构化 klog 事件口径，不新增 Kubernetes EventRecorder 依赖，避免引入新的 RBAC/客户端 API 面；D2 的 `fuse_hot_restart.go` 日志与 `run_common.hot_restart_log_issues` 保持不动，D1 事件通过 `trigger=D1` 与 D2 区分。
  - 需要同时覆盖成功接管、状态同步失败、无后继回退与状态清理失败四类结果，确保失败路径不会被静默吞掉。
- 本次改动范围：
  - 新增 `pkg/csi/fuse_hot_restart_log.go`：`fuseHotRestartEvent`（`RequestID/Trigger/MountKey/MntPath/ClusterID/Volumes/OldPID/NewPID/Elapsed/Action/Result/Err`）、`formatFuseHotRestartEvent`、`emitD1HotRestartEvent`（生产默认 klog，`completed` 用 Infof，其余用 Warningf）、`currentFusePID`（先查内存 map 再查持久化 mount state）、`mountVolumeIDs`（合并 `Volumes` 与 `StageVolumes` 并去重）。
  - `pkg/csi/fuse_manager.go`：`FuseManager` 新增测试 seam `hotRestartEventFn func(fuseHotRestartEvent)`；`handleProcessExit` 为每次退出处理生成 `requestID`，接管成功/状态同步失败输出 `action=adopt_successor`、`result=completed|failed`，无后继回退输出 `action=clear_fuse_pid`、`result=no_successor`，状态清理失败追加同 `requestID` 的 `result=failed`；`MountReady` 与 `StartFuseProcess` 复用健康挂载时捕获旧 PID，检测到接管后输出对应 D1 事件。删除原有非结构化 `Adopted FUSE successor` / `exited without a successor` / `Failed to persist` 日志。
  - 新增 `pkg/csi/phase6_d1_observability_test.go`（TDD）：覆盖事件格式字段、`handleProcessExit` 成功接管/状态同步失败/无后继回退/状态清理失败、`MountReady` 接管事件。
  - 工作区（非 `env/src/curvine` git）配套：`env/scripts/run_common.py` 新增 `d1_hot_restart_log_issues` 解析 D1 结构化行；`env/scripts/run_l3.py` 的 `case_l3_15` 将 D1 日志与 Secret PID 校准从 OBSERVE 提升为硬断言；`env/scripts/tests/test_harness_unit.py` 新增对应 harness 单测（共 67 项）；`env/scripts/build-runtime-image.sh` 与 `env/helm/values-local-embedded.yaml` 更新镜像 tag 为 `c67bcba7-r12`。
  - 文档同步：`contract-inventory.md`、`docs/csi-internal-refactor/README.md`、`roadmap.md`、`experiments/INDEX.md` 记录 EXP-008。
- D1 日志格式：
  ```text
  HotRestart: requestID=%s trigger=D1 mountKey=%s mntPath=%s clusterID=%s volumes=%s oldPID=%d newPID=%d elapsed=%s action=%s result=%s sig=SIGUSR1[ error=%q]
  ```
  `volumes` 为空输出 `none`，否则逗号拼接去重后的卷 ID；`elapsed` 从进入退出处理（或复用路径开始）计时。
- 明确不改变的内容：不新增 Kubernetes EventRecorder 依赖；不改变 D2 控制面/CLI/日志格式、Secret schema、挂载布局、CSI gRPC 语义、Reconciler 清理条件、HealthChecker 周期、probe 超时 goroutine、controller HA；未修改基线分支 `feature/csi-stability` 与保存点 tag `csi-stability-savepoint-r4`，历史实验记录未覆盖。
- 预期收益与风险：D1 接管与失败回退均有与 D2/reconciler 一致的可关联结构化事件（requestID 串联同一次退出处理的多条结果），运维可按 mountKey/卷/旧新 PID 定位热重启；失败路径显式 warning 并保留错误。风险低：仅日志与事件 seam，不改变状态机与信号行为。

## 2. 执行命令

```bash
cd /home/myles/桌面/project/curvine-csi/env/src/curvine/curvine-csi
export GOROOT=/data/tmp-hugo/go PATH=/data/tmp-hugo/go/bin:$PATH \
  GOPATH=/home/myles/桌面/project/curvine-csi/env/cache/gopath \
  GOCACHE=/home/myles/桌面/project/curvine-csi/env/cache/gocache-myles

# Go 全量与定向 race
env -u STANDALONE_HOST_MOUNT_BASE_DIR go test ./pkg/csi -count=1
env -u STANDALONE_HOST_MOUNT_BASE_DIR go test -race ./pkg/csi -count=1 \
  -run 'TestD1HotRestart|TestHandleProcessExitLogsStructured|TestMountReadyLogsStructured|TestMountReadyAdopts|TestHandleProcessExitClears|TestHealthChecker|TestProcessAlive'

# harness 单测（67 项）
cd /home/myles/桌面/project/curvine-csi/env/scripts
python3 -m unittest tests.test_harness_unit -q

# CSI 二进制、镜像构建（tag r12）、Helm 打包与部署
cd /home/myles/桌面/project/curvine-csi/env/src/curvine/curvine-csi
go build -ldflags "-X github.com/curvineio/curvine-csi/pkg/csi.driverVersion=dev-test \
  -X github.com/curvineio/curvine-csi/pkg/csi.gitCommit=869ee11 \
  -X github.com/curvineio/curvine-csi/pkg/csi.gitBranch=exp/csi-internal-refactor \
  -X github.com/curvineio/curvine-csi/pkg/csi.buildDate=2026-12-17_exp008" \
  -o /home/myles/桌面/project/curvine-csi/env/artifacts/csi .
cd /home/myles/桌面/project/curvine-csi
bash env/scripts/build-runtime-image.sh
HELM=env/cache/helm-bin/helm
$HELM lint env/helm/curvine-csi -f env/helm/values-local-embedded.yaml
$HELM package env/helm/curvine-csi -d env/helm/packages
$HELM upgrade --install curvine-csi env/helm/packages/curvine-csi-0.2.0-alpha.tgz \
  -n curvine -f env/helm/values-local-embedded.yaml --wait --timeout 180s

# 集群验证：L3-15 D1 定向与默认 D2 L3 全量
python3 env/scripts/run_l3.py --cases L3-15 --trigger d1
python3 env/scripts/run_l3.py

# 敏感扫描（提交前，所有 payload 先扫描后提交）
cd /home/myles/桌面/project/curvine-csi/env/src/curvine
export CV_SENSITIVE_DOMAIN_SUFFIXES="internal,corp,local,lan"
export CV_INTERNAL_EMAIL_DOMAINS="oppo.com"
bash .agents/skills/cv-sensitive-review/scripts/scan.sh --staged
```

## 3. 验证结果

| 验收项 | 结果 | 证据 |
| --- | --- | --- |
| Go 全量单测 | PASS：`ok github.com/curvineio/curvine-csi/pkg/csi 8.645s`（含新增 6 个 D1 可观测性测试） | `reports/exp008-go-test-20261217.log` |
| Go 定向 race | PASS：`ok github.com/curvineio/curvine-csi/pkg/csi 1.126s`（D1 新测试 + MountReady/HandleClears/HealthChecker/ProcessAlive） | `reports/exp008-go-race-20261217.log` |
| harness 单测 | PASS：`Ran 67 tests in 0.035s`，OK（新增 `d1_hot_restart_log_issues` 单测） | `reports/exp008-harness-unit-20261217.log` |
| 镜像与部署 | PASS：镜像 `c67bcba7-r12`（digest 前缀 `sha256:db9d6c9d6b5b...`，完整 digest 见部署检查日志；size 80301650）；Helm lint 0 failed、package 成功、upgrade 成功，release `curvine-csi` revision 7 deployed，controller/node 3/3 Running；node plugin `--version-json` 显示 commit `869ee11`、branch `exp/csi-internal-refactor` | `reports/exp008-image-build-20261217.log`、`reports/exp008-helm-upgrade-20261217.log`、`reports/exp008-image-deploy-check-20261217.log` |
| L3-15 D1 结构化事件 | PASS：8/8 检查通过（21.1s）；node plugin 日志命中 `HotRestart: requestID=req-c0f2b653 trigger=D1 ... oldPID=24 newPID=88 elapsed=129.858µs action=adopt_successor result=completed sig=SIGUSR1`；Secret `fuse-pid` 校准为 88；无 FUSE/state 残留 | `reports/L3-20261217-143400.md/.json`、`reports/exp008-L3-15-d1-20261217.log` |
| L3 全量（默认 D2 回归） | PASS：L3-01/02/06/13/14/15 PASS，L3-03 standalone SKIP；各用例耗时 21.4s～71.6s | `reports/L3-20261217-143437.md/.json`、`reports/exp008-L3-full-20261217.log` |
| 回归后残留 | 通过：Secret `curvine-csi-mount-<node-name>` 的 `mounts.json` 为 `{"mounts":[]}`；无测试 PV/PVC；节点插件容器无 `curvine-fuse` 进程、无 state 文件；宿主 mountinfo 无 `fuse.curvinefs` 挂载；controller/node 3/3 Running | `reports/exp008-post-l3-residue-20261217.log` |

### L3-15 D1 断言细节

- `hot restart succeeds`：`trigger=D1`，旧进程 PID 24 → 后继 PID 88（`elapsed=0.14`，D1 信号路径）
- `FUSE process log records persist/reload/restore with mount key context`：FUSE 侧 persist/reload/restore 与 `fuse session started running` 均命中
- `state_dir state file cleaned after successful restore (no accumulation)`：`state_files=[]`
- `CSI node plugin logs include trigger=D1/requestID/mountKey/volumes/old->new PID/elapsed/result/SIGUSR1`：`issues=[]`；结构化行包含 `requestID=req-c0f2b653`、`trigger=D1`、`mountKey=091653c251f79faa117fa9a4576a9a72`、`mntPath=.../fuse-mount`、`clusterID=8e9746a4`、`volumes=<volumeID>`、`oldPID=24`、`newPID=88`、`elapsed=129.858µs`、`action=adopt_successor`、`result=completed`、`sig=SIGUSR1`
- `state carrier fuse-pid calibrated to successor PID`：`secret_fuse_pid=88` 与 `new_pid=88` 一致
- `no FUSE-state-file / old process leftovers after restart`：`pids=[88]`、`files=[]`

## 4. 与基线对比

| 指标 | 基线 EXP-007（r11） | 本次 EXP-008（r12） | 变化与说明 |
| --- | --- | --- | --- |
| D1 接管/回退日志 | 非结构化 klog 文本，缺 mountKey/requestID/卷/耗时 | 结构化 `HotRestart:` 事件（`trigger=D1`），含 requestID/mountKey/mntPath/clusterID/volumes/oldPID/newPID/elapsed/action/result/sig，失败附 `error` | P2-4 修复；覆盖接管成功、状态同步失败、无后继回退、状态清理失败与复用路径 |
| L3-15 D1 检查 | OBSERVE（仅记录日志，不断言） | PASS：8/8 硬断言（含结构化字段与 Secret PID 校准） | 已知残余基线清零 |
| D2 热重启日志/控制面 | 已由 EXP-006 通过 | 未改动 `fuse_hot_restart.go`；D1 用 `trigger=D1` 区分 | L3 全量 D2 回归通过 |
| L3 全量 | EXP-006：L3-01/02/06/13/14/15 PASS、L3-03 SKIP，L3-15 OBSERVE 口径 | L3-01/02/06/13/14/15 PASS、L3-03 SKIP，L3-15 全 PASS | 无回归 |
| Go 全量 / race | `8.828s` / `1.070s`（EXP-007 定向） | `8.645s` / `1.126s`（EXP-008 定向） | 量级一致；新增 6 个 D1 测试 |
| harness 单测 | 66 tests OK | 67 tests OK | 新增 D1 日志解析单测 |
| Secret schema / 挂载布局 / D2 / Reconciler | 保持 | 未改动相关契约 | 无兼容性变化 |

## 5. 观察项与残余问题

- 本轮 P2-4 仅修改 D1 事件日志与对应测试/harness 断言，验证范围为 Go 单测（含定向 race）、harness 单测、镜像/Helm 部署、L3-15 D1 定向与默认 D2 L3 全量；未复跑 L0/L1/L2/E4。最近一次全量回归基线为 EXP-006（r10，L0/L1/L2/E4 与 L3 全量均通过），如进入合并前门禁仍应按统一流程复跑全量回归。
- P2-4 采用结构化 klog 事件而非 Kubernetes EventRecorder：与 reconciler/D2 现有可观测口径一致，不新增 RBAC/客户端依赖；若未来需要 `kubectl describe` 可见的 K8s Events，应作为独立需求评估 RBAC 与事件风暴风险。
- 工作区 `env/scripts`、`env/artifacts`、`env/helm`（非 `env/src/curvine` git）配套改动保留在工作区，不入库；归档报告中的 RFC1918 地址已脱敏为 `<node-ip>`，长 digest 在镜像构建日志归档副本中截断前缀（完整 digest 保留在部署检查日志），原始报告保留在工作区 `env/reports/`。
- 既有残余不在本次范围：HealthChecker 30s 周期、probe 超时 goroutine 残留、controller HA（G-5）、异步 Secret 投影/节点本地 journal、Secret schema/分片/写顺序变更与 GC 清理条件放宽。`NodeUnpublishVolume` 保持“只卸载 bind target、引用由 Unstage 释放”语义不变。

## 6. 原始报告归档

| 报告/日志 | 归档路径 | 工作区原始路径 | 说明 |
| --- | --- | --- | --- |
| Go 全量单测日志 | `reports/exp008-go-test-20261217.log` | `env/reports/exp008-go-test-20261217.log` | `ok pkg/csi 8.645s` |
| Go 定向 race 日志 | `reports/exp008-go-race-20261217.log` | `env/reports/exp008-go-race-20261217.log` | `ok pkg/csi 1.126s` |
| harness 单测日志 | `reports/exp008-harness-unit-20261217.log` | `env/reports/exp008-harness-unit-20261217.log` | 67 tests OK |
| 镜像构建日志 | `reports/exp008-image-build-20261217.log` | `env/reports/exp008-image-build-20261217.log` | r12 digest 前缀/size（归档副本截断长 digest） |
| Helm 升级日志 | `reports/exp008-helm-upgrade-20261217.log` | `env/reports/exp008-helm-upgrade-20261217.log` | release `curvine-csi` revision 7 deployed（归档副本移除 kubeconfig 权限警告行） |
| 部署与版本检查 | `reports/exp008-image-deploy-check-20261217.log` | `env/reports/exp008-image-deploy-check-20261217.log` | r12 imageID、pods 3/3、version-json commit `869ee11`（归档副本移除 kubeconfig 权限警告行） |
| L3-15 D1 定向报告 | `reports/L3-20261217-143400.md/.json`、`reports/exp008-L3-15-d1-20261217.log` | `env/reports/` 同名 | 已脱敏 `<node-ip>`；8/8 PASS |
| L3 全量报告（D2） | `reports/L3-20261217-143437.md/.json`、`reports/exp008-L3-full-20261217.log` | `env/reports/` 同名 | 已脱敏 `<node-ip>`；6 PASS + L3-03 SKIP |
| 回归后残留核对 | `reports/exp008-post-l3-residue-20261217.log` | `env/reports/exp008-post-l3-residue-20261217.log` | 无活跃 FUSE/state/PV/PVC，Secret `{"mounts":[]}` |

归档副本中的 RFC1918 节点地址已替换为 `<node-ip>`；镜像构建日志中的长十六进制 digest 截断为前缀，完整 digest 见部署检查日志；原始报告保留在工作区 `env/reports/`。

快照目录（大快照不入 git，仅登记）：`env/reports/snapshots/20261217-143400/`（L3-15 D1）、`env/reports/snapshots/20261217-143437/`（L3 全量 D2）。

## 7. 结论与决策

- 验收门结论：**通过**（TDD 新测试、Go 全量/定向 race、harness 67 项单测、r12 镜像与 Helm revision 7 部署、L3-15 D1 8/8 硬断言 PASS、L3 全量 D2 回归 PASS，回归后无残留）
- 决策：**保留**。D1 采用结构化 klog 事件（`trigger=D1`，与 D2/reconciler 同口径），不新增 Kubernetes EventRecorder 依赖；D2 日志与行为保持不变。
- 代码提交：本实验 Go 代码提交 `869ee11`（`feat(csi): log structured d1 fuse hot restart events`）；归档提交 `docs(csi): archive exp008 p2-4 d1 hot restart observability`（本地，未推送）；阶段 tag `exp-csi-refactor-p2-4`（本地，未推送）。
- 回退点：`exp-csi-refactor-p2-1`（`511e725`，镜像 r11）；基线分支 `feature/csi-stability` 与保存点 `csi-stability-savepoint-r4`（`da827bc`）未动。
- 后续动作：继续 Phase 6 评审后续项（HealthChecker 30s 周期/probe 超时 goroutine 残留、controller HA 等待定项）；未经明确授权不推送、不创建 PR。
