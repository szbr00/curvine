# EXP-006：CSI 编排触发 FUSE 热重启（D2）

- 日期：2026-12-17
- 执行人：szbr00
- 阶段/对应路线：Phase 5（原 Phase 4 后续评审项）：FUSE 热重启能力迁移到 CSI，建立 embedded 模式下的 CSI 控制面与 CLI 编排入口（D2）
- 分支：`exp/csi-internal-refactor`
- commit：`0a6b0e7`（D2 代码实现；基线 EXP-005 文档提交 `aae90d1`，归档提交见本地 git log）
- 阶段 tag：`exp-csi-refactor-phase6`（本地，未推送）
- 对照基线：EXP-000-baseline-r4（`da827bc`）、EXP-004M（`c67bcba7-r8`）、EXP-005（`592a8fb` / 镜像 `c67bcba7-r9`）
- 镜像与部署版本：`127.0.0.1:5000/curvine-test/runtime:c67bcba7-r10`（digest `sha256:5cf0ebe770d431b22765354db7bca4b00b6c805b97c498cbea849c5d00c1378b`，size 80305235 bytes；CSI binary `curvine-csi dev-test (commit: aae90d1)`，buildDate `2026-12-17_exp006`）；Helm chart `curvine-csi-0.2.0-alpha`，release `curvine-csi`（namespace `curvine`，revision 5，controller/node 3/3 Running）
- 环境（embedded/节点/后端/集群）：embedded 主线；单节点 k3s；`curvine` namespace；Curvine master/worker 运行中；默认配置（无 `RECONCILE_INTERVAL` / `RECONCILE_GRACE_RUNS` env）

## 1. 假设与目标

- 假设：
  - 现状 embedded 热重启（D1）由外部直接向 FUSE 进程发送 `SIGUSR1`，依赖调用方预先解析挂载与 PID；缺少“目标校验 → 去重/串行触发 → 等待后继进程 → 接管与状态同步 → 可查询结果/日志”的 CSI 内部闭环。当存在错误目标、并发触发或缓慢状态写时，外部触发可能产生无操作、重复信号或错误接管风险。
  - Curvine FUSE 的 `SIGUSR1` 进程内热重启已由上游实现；CSI 只需在 per-mount 生命周期锁内编排触发、校验后继身份并接管，不需要改变 FUSE 参数、挂载布局、Secret schema 或 CSI gRPC 契约。
  - 通过同 Pod、同 mountID、单 FUSE、PID 与 Secret 同步、读写不丢的既有要求验证 D2，不引入 Pod 重建或 restage 路径。
- 本次改动范围：
  - `pkg/csi/fuse_hot_restart.go`（新增）：D2 核心实现。
    - `HotRestartRequest` / `HotRestartResult` JSON 契约与状态常量 `triggered` / `completed` / `failed` / `not_found` / `invalid`；错误码 `mount_not_found`、`invalid_target`、`no_live_fuse`、`inspect_failed`、`signal_failed`、`successor_argv_mismatch`、`multiple_successors`、`mount_not_ready`、`successor_timeout`、`state_sync_failed`、`unsupported` 等。
    - 目标解析（`volumeId` / `mountKey` / `mntPath` 三选一，可选 `clusterId`），与 mount state 精确匹配，拒绝路径逃逸/非法 mountKey/模糊匹配；未命中返回 `not_found` 且不写状态、不建目录、不发信号；`volumeId` 必须精确出现在目标挂载的 `Volumes`/`StageVolumes`，避免 `lookupVolumeMount` 旧结构化 handle fallback 将缺失卷误解析到同集群/同 fs 的共享挂载。
    - `FuseManager.HotRestart`：在 per-mount `fm.lifecycle` 锁内校验 mount state → reconcile 唯一活进程 → 捕获旧 PID/argv → 发 `SIGUSR1` → 轮询等待旧进程退出且恰好一个 successor → 校验 mounted table 与 successor argv 与旧 argv `reflect.DeepEqual` → `Supervisor.Adopt` 保留元数据替换进程表 → 旧 adopted 进程 reap → `watchAdoptedProcess` → `updateStatePID` 同步 Secret → 记录结构化日志。成功检查优先于 deadline 检查，因此极短 timeout 下若切换已完成仍返回 `completed`；超时/多 successor/argv 不一致/挂载不在表内/状态同步失败均返回明确错误码并保留既有所有权数据。
    - `nodeService.HotRestartFuse` / `HotRestartOperation`：`hotRestarts`（`hotRestartOperations`）按 `mntPath@clusterID` 对进行中请求去重/串行，同一目标并发请求共享同一 `operationId`（`hr-...`）；默认 `wait=true` 同步等待，`wait=false` 立即返回 `triggered`；保留最近 64 条操作结果供按 `operationId` 查询；日志含 `requestID`/`operationId`/`mountKey`/`mntPath`/`oldPID`/`newPID`/`elapsed`/`action`/`result`/`sig=SIGUSR1`。
  - `pkg/csi/hot_restart_control.go`（新增）：同 node plugin 内嵌入式本地 Unix-domain HTTP 控制面。
    - 仅 embedded 模式启动；socket 路径由 `CSI_CONTROL_SOCKET` 解析，默认 `/tmp/curvine-csi-control.sock`；目录 0700、socket 0600；只替换 stale socket，不覆盖普通文件；Driver 停止/退出时关闭并清理 socket。
    - `POST /v1/fuse/hot-restart`（JSON 请求，拒绝未知字段与尾部多余内容，缺省 `requestId` 自动生成）与 `GET /v1/fuse/hot-restart/status?operationId=...`；HTTP 状态映射 completed 200、triggered 202、not_found 404、invalid 400、failed 502（unsupported 501、timeout 504）。
    - `RunHotRestartCLI`：`/opt/curvine/csi hot-restart [--socket PATH] (--volume-id ID | --mount-key KEY | --mnt-path PATH) [--cluster-id ID] [--timeout 10s] [--no-wait] [--request-id ID]`；严格要求三选一、超时正数且上限 60s；输出 JSON 到 stdout，错误到 stderr；返回码 0（completed/triggered）、1（控制面或 not_found/invalid/failed）、2（参数错误）。
    - `RunHotRestartStatusCLI`：`/opt/curvine/csi hot-restart-status [--socket PATH] --operation-id ID [--timeout 10s]`，输出 JSON，HTTP 200/202 返回 0，其余返回 1，参数错误返回 2。
  - `main.go`：在 `flag.Parse()` 前分发 `hot-restart` / `hot-restart-status` 子命令，保留既有启动参数与语义。
  - `pkg/csi/fuse_manager.go`、`fuse_supervisor.go`：增加 `cmdlineFn`、`signalPIDFn`、`hotRestartPollInterval` seam，并将 `cmdlineFn` 透传到 Supervisor。
  - `pkg/csi/driver.go`、`node.go`：Driver 增加 `HotRestartFuse`/`GetHotRestartOperation` 与 embedded 控制面生命周期；nodeService 增加 `hotRestarts` 操作管理。
  - `pkg/csi/phase6_hot_restart_test.go`（新增）：14 个测试函数（成功 adopt/同步状态、not found 无副作用、无活进程、timeout、argv 不一致、mount not ready、状态同步失败、按 volume/mountKey/path 解析、not found/invalid 语义、并发去重、控制面/CLI round-trip（含 status CLI）、no-wait triggered、socket 生命周期/权限/stale/普通文件保护）。
  - 工作区（非 `env/src/curvine` git）配套：`env/scripts/run_common.py` 增加 D2 CLI 命令生成/输出解析/响应校验/日志字段校验 helper；`env/scripts/run_l3.py` 增加 `L3-13`、默认 `--trigger d2`、embedded 热重启用例改走 D2 编排并升级 `L3-15` 日志断言；`env/scripts/run_e4.py` 增加 `--hot-restart-mode {d1,d2}`（默认 d2），E4-07 走后端中断 + D2 热重启组合；`env/scripts/tests/test_harness_unit.py` 增加 `TestD2HotRestartHarness`（66 项单测）；`env/scripts/build-runtime-image.sh`、`env/helm/values-local-embedded.yaml` 更新镜像 tag 为 `r10` 并重新构建 `env/artifacts/csi`、重打 Helm 包。
- 明确不改变的内容：Secret schema/字段名/写入顺序、PV/PVC/StorageClass/CSIDriver、CSI gRPC RPC 语义与实现集合、挂载布局与 FUSE 参数、清理条件与失败重试语义、`T_recover=120s`、B1 恢复契约、计划内热重启“不重建 Pod/不 restage”的验收口径、HealthChecker 周期、Reconciler 默认 30s/2、P2-1/P2-4 的既有口径（D2 新增日志与状态查询不改 D1/基线项）、standalone 模式（不启动控制面，不支持 D2，保持 L3-03 现状基线 SKIP）、controller HA。未修改基线分支 `feature/csi-stability` 与保存点 tag `csi-stability-savepoint-r4`，历史实验记录未覆盖。
- 预期收益与风险：embedded 模式获得受校验、去重、可查询的本地编排入口，消除外部脚本直接猜 PID/发信号的风险，并将 L3-15 热重启日志类检查从 OBSERVE 提升为 D2 硬断言。风险主要在控制面 socket 生命周期、并发去重/等待语义以及接管后继进程的竞态；已由 Phase 6 单测（含 `-race` 定向）、L3-13/L3-15、L3 全量与 E4-07 集群验证覆盖。

## 2. 执行命令

```bash
cd /home/myles/桌面/project/curvine-csi/env/src/curvine/curvine-csi
export GOROOT=/data/tmp-hugo/go PATH=/data/tmp-hugo/go/bin:$PATH \
  GOPATH=/home/myles/桌面/project/curvine-csi/env/cache/gopath \
  GOCACHE=/home/myles/桌面/project/curvine-csi/env/cache/gocache-myles

# Go 全量与定向 race
env -u STANDALONE_HOST_MOUNT_BASE_DIR go test ./pkg/csi -count=1
env -u STANDALONE_HOST_MOUNT_BASE_DIR go test -race ./pkg/csi -count=1 \
  -run 'TestHotRestart|TestNodeServiceHotRestart|TestControlServer|TestPhase3|TestPhase4Gate|TestPhase5|TestStartFuseProcess'

# harness 单测（66 项）
cd /home/myles/桌面/project/curvine-csi/env/scripts
python3 -m unittest tests.test_harness_unit -q

# CSI 二进制、镜像构建、Helm 打包与部署（镜像 tag r10）
cd /home/myles/桌面/project/curvine-csi
cd env/src/curvine/curvine-csi
go build -ldflags "-X github.com/curvineio/curvine-csi/pkg/csi.driverVersion=dev-test \
  -X github.com/curvineio/curvine-csi/pkg/csi.gitCommit=aae90d1 \
  -X github.com/curvineio/curvine-csi/pkg/csi.gitBranch=exp/csi-internal-refactor \
  -X github.com/curvineio/curvine-csi/pkg/csi.buildDate=2026-12-17_exp006" \
  -o /home/myles/桌面/project/curvine-csi/env/artifacts/csi .
cd /home/myles/桌面/project/curvine-csi
bash env/scripts/build-runtime-image.sh
HELM=env/cache/helm-bin/helm
$HELM lint env/helm/curvine-csi
$HELM package env/helm/curvine-csi -d env/helm/packages
$HELM upgrade --install curvine-csi env/helm/packages/curvine-csi-0.2.0-alpha.tgz \
  -n curvine -f env/helm/values-local-embedded.yaml --wait --timeout 180s

# D2 专项集群验证（L3-13/L3-15、短截止复跑、L3 全量 D2、E4-07 D2）
python3 env/scripts/run_l3.py --cases L3-13,L3-15 --run-id exp006-l3-d2
python3 env/scripts/run_l3.py --cases L3-13 --run-id exp006-l3-timeout
python3 env/scripts/run_l3.py --run-id exp006-l3-full --trigger d2
python3 env/scripts/run_e4.py --cases E4-07 --allow-backend-restart --run-id exp006-e4-07

# 全量回归（默认 D2；L0/L1/L2/E4，L3 由上方 D2 全量覆盖）
for s in L0 L1 L2; do python3 env/scripts/run_${s,,}.py; done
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
| Go 全量单测 | PASS：`ok github.com/curvineio/curvine-csi/pkg/csi 8.727s`（含 Phase 6 14 个测试函数） | `reports/exp006-go-test-20261217-132409.log` |
| Go race 子集 | PASS：`ok github.com/curvineio/curvine-csi/pkg/csi 1.780s`（`TestHotRestart|TestNodeServiceHotRestart|TestControlServer|TestPhase3|TestPhase4Gate|TestPhase5|TestStartFuseProcess`） | `reports/exp006-go-race-20261217-132409.log` |
| harness 单测 | PASS：66 tests OK（新增 `TestD2HotRestartHarness`） | `reports/exp006-harness-unit-20261217-132409.log` |
| 镜像与部署 | PASS：镜像 `c67bcba7-r10`（digest `sha256:5cf0ebe770d431b22765354db7bca4b00b6c805b97c498cbea849c5d00c1378b`，size 80305235）；Helm lint/package/upgrade 成功，release `curvine-csi` revision 5 deployed，controller/node 3/3 Running；node plugin 内 `--version-json` 显示 commit `aae90d1`，控制 socket `srw------- root root`；缺失 mountKey CLI 返回 `not_found/mount_not_found` | `reports/exp006-image-deploy-check-20261217-132600.log` |
| L3-13 / L3-15（D2 专项） | PASS：L3-13 20/20 检查通过、L3-15 8/8 检查通过；并发同操作去重、no-wait triggered→completed、缺失/非法目标零副作用、旧 mountKey 删除后 not_found 且 V2 健康；L3-15 日志与状态载体检查提升为硬断言 | `reports/L3-exp006-l3-d2.md/.json`、`reports/exp006-L3-13-15-20261217-131549.log` |
| L3-13 短截止复跑 | PASS：1ms 截止请求在 14ms 内 completed（成功检查优先于 deadline），收敛单 FUSE；随后 normal retry 正常完成、Secret PID 同步；缺失卷/mountKey/path 与非法路径均返回预期语义且零副作用 | `reports/L3-exp006-l3-timeout.md/.json`、`reports/exp006-L3-13-timeout-20261217-131706.log` |
| L3 全量（D2） | PASS：L3-01/02/06/13/14/15 PASS；L3-03 standalone 按预期 SKIP；各用例均走 D2 编排且零残留 | `reports/L3-exp006-l3-full.md/.json`、`reports/exp006-L3-full-20261217-131818.log` |
| E4-07（后端中断 + D2 组合） | PASS：D2 `operationId=hr-req-85006235`，old PID 2802→new PID 2871，elapsed 0.105s；`pod_recreated=false`、`restage_triggered=false`；同 Pod/同 mountID、Secret fuse-pid 同步、数据可读写；`fault_to_backend_healthy=3.476s`、`fault_to_recovered=6.383s` | `reports/E4-exp006-e4-07.md/.json`、`reports/exp006-E4-07-d2-20261217-132325.log` |
| L0（全量） | PASS：11 PASS（L0-01～L0-11 检查全通过）+ L0-12 FAIL（已知缺陷基线 P2-1 能力声明不一致，5/7 检查通过） | `reports/L0-20261217-132511.md/.json`、`reports/exp006-full-L0.log` |
| L1（全量） | PASS：8 PASS（L1-01/02/03/04/05/07/10/11）、3 SKIP（L1-06/08/09 standalone）；L1-05/L1-07 既有自动恢复 OBSERVE 项保留 | `reports/L1-20261217-133208.md/.json`、`reports/exp006-full-L1.log` |
| L2（全量） | PASS：7 PASS（L2-01/02/07/09/12/13/14）、7 SKIP（standalone/环境限制）；L2-02/07/12 既有自动恢复 OBSERVE 口径保留；L2-13 默认清理耗时 54.98s；L2-14 空载 soak 121.1s/9 样本，FUSE PID 572 恒定，CSI RSS 43196–44052 kB、FUSE RSS 25112–25864 kB | `reports/L2-20261217-134034.md/.json`、`reports/exp006-full-L2.log` |
| E4 全量（默认 D2） | PASS：E4-00～E4-08 全 PASS；E4-07（D2）old PID 2282→new PID 2354（0.106s，operationId `hr-req-6a235331`），`pod_recreated=false`、`restage_triggered=false`，`fault_to_recovered=6.406s`；E4-08 `pod_recreated_count=1`（round 2 fuse-abort B1 重建），E4-05 B1 abort 重建口径保持（`pod_recreated=true`/`restage_triggered=true`） | `reports/E4-20261217-135024.md/.json`、`reports/exp006-full-E4.log` |
| 回归后残留 | 通过：Secret `mounts.json` 为 `{"mounts":[]}`；无测试 PV/PVC/StorageClass/Pod；节点容器无活跃 `curvine-fuse` 进程、`/proc/self/mountinfo` 无 `fuse.curvinefs` 挂载；仅保留既有历史空 staging 目录（518 个 hash 目录，无挂载内容）与 L2-13 注入占位进程 kill 后 PID 1 未回收的 2 个 `<defunct>` 僵尸条目（PID 65/121，非 CSI 行为残留，同 EXP-004 merge-gate 记录） | `reports/exp006-post-regression-residue-20261217-140005.log`、`reports/exp006-full-regression.log` |

### D2 专项验证细节

- **L3-13 并发去重**：同一挂载并发两次触发返回相同 `operationId`（`hr-req-eb541da0` / 复跑 `hr-req-d4ac1ded`），仅触发一次 `SIGUSR1`；旧 PID `703` → 新 PID `807`，单 FUSE、mountID 保持不变、Secret fuse-pid 同步为 `807`；另一独立挂载 V2 PID/mountID 不受影响，两 Pod 读写正常。
- **L3-13 no-wait 与状态查询**：`--no-wait` 立即返回 `status=triggered` 和 `operationId`，随后 `hot-restart-status` 查询收敛到 `status=completed`，含 `oldPid/newPid/elapsedMs/mountKey/mntPath/clusterId` 完整字段；最终单 FUSE、mountID 不变。
- **L3-13 短截止行为**：`--timeout 1ms` 时成功检查优先于 deadline 判断，若切换已完成仍返回 `completed`（`elapsedMs=14`）；随后正常重试返回 `completed`，单 FUSE、Secret PID 同步、无重复进程。该行为已在单测覆盖 `ErrHotRestartTimeout` 的真实未完成分支。
- **L3-13 缺失/非法目标零副作用**：缺失 `mountKey`、缺失 `volumeId`（既有结构化 handle fallback 不得误命中共享挂载）、缺失 `mntPath` 均返回 `not_found/mount_not_found`；staging 基目录外路径返回 `invalid/invalid_target`；状态快照、FUSE PID 不变，不创建目录，不清理/重建现有挂载。删除 V1 卷/挂载后旧 `mountKey` 触发返回 `not_found`，无 FUSE/state 残留且 V2 仍健康。
- **L3-15 可观测性与状态载体**：D2 模式下 node plugin 日志必填字段（触发 `sig=SIGUSR1`、完成 `oldPID/newPID/elapsed`、operation 行 `operationId/status`）由 observe 提升为 check；Secret 状态载体 PID 与实际新 PID 一致，FUSE/mount 无残留；D1 回退仍保留 observe 行为。
- **E4-07 组合场景**：后端 worker 停止窗口内通过 D2 触发 FUSE 热重启，`pod_recreated=false`、`restage_triggered=false`，同 Pod/同 mountID、Secret fuse-pid 同步、最终恢复耗时 6.383s（<=180.0s），数据读写完整。

## 4. 与基线对比

| 指标 | 基线 EXP-000 / EXP-005 | 本次 EXP-006 | 变化与说明 |
| --- | --- | --- | --- |
| 热重启触发入口 | D1：外部直接 `SIGUSR1`（harness 侧解析 PID/argv） | D2：embedded 本地 Unix socket + `/opt/curvine/csi hot-restart`（保留 D1 回退开关） | 编排入口回归 CSI；目标解析/信号/接管/状态同步/日志闭环；standalone 不启用 |
| 目标选择与安全 | 调用方需自行确保 PID 与挂载正确；无统一 not_found/invalid 语义 | volumeId/mountKey/mntPath 三选一 + 可选 clusterId；精确引用校验、路径 containment、歧义拒绝；缺失目标零副作用 | 防止误触发共享挂载或越界路径；D2 错误码显式且可查询 |
| 并发/重复触发 | 外部无去重，可能重复 `SIGUSR1` | 同 `mntPath@clusterID` 进行中请求共享同一 `operationId`，仅发一次信号；支持 `wait=false` 与状态查询 | L3-13 并发同 op 验证通过；最近 64 条操作可按 `operationId` 查询 |
| 热重启恢复语义 | 同 Pod、不 restage、不重建 Pod；单 FUSE、PID/状态同步 | 仍同 Pod、不重建/不 restage；D2 锁内接管后继并同步 Secret；E4-07 `pod_recreated=false`/`restage_triggered=false` | 契约保持，新增编排闭环 |
| 可观测性 / P2-4 日志 | L3-15 为已知 P2-4 现状 OBSERVE | D2 模式下 L3-15 8/8 PASS：触发/完成/operation 日志字段与状态载体均为硬断言；D1 仍保留 observe fallback | 仅在 D2 路径新增完整日志；未修改基线 D1 日志口径之外的行为 |
| L3 回归 | L3-01/02/06/14 PASS；L3-03 standalone SKIP；L3-15 OBSERVE | L3-01/02/06/13/14/15 PASS；L3-03 SKIP；新增 L3-13 D2 语义专项 | D2 编排覆盖全部 embedded 热重启用例，无残留 |
| E4 回归 | E4-00～08 PASS；`pod_recreated_count=1`（E4-08 fuse-abort B1 重建）；E4-07 D1 热重启 | E4-00～08 全 PASS；E4-07 D2 PASS（old 2282→new 2354、0.106s、`pod_recreated=false`/`restage_triggered=false`）；E4-08 `pod_recreated_count=1`（round 2 fuse-abort B1 重建），E4-05 B1 abort 重建口径保持 | B1 口径与 `pod_recreated`/`restage_triggered` 不扩大 |
| 数据完整性与单 FUSE/mount/state | 数据完整、无重复 FUSE/mount/state | L3-13/L3-15、L3 全量、E4-07 读写与状态一致；无重复 FUSE、mountID 保持、Secret PID 同步 | 符合契约 |
| Secret schema / 异步投影 / 本地 journal | 同步 Secret 权威，无 schema 变更 | 未改 Secret schema/写顺序/同步权威；D2 状态同步仍走既有 `updateStatePID` | 无兼容性/降级变化 |
| P1-4 sidecar / P1-5 静态 PV / Reconciler | EXP-002/EXP-001/EXP-005 通过 | 未修改对应逻辑；L0/L1/L2 全量回归见结果 | 无回归 |

## 5. 观察项与残余问题

- D2 仅实现 embedded 模式；standalone 不启动控制面，`L3-03` 保持既有 standalone 基线 SKIP，未迁移 standalone 热重启编排。
- `hot-restart` 的超时语义有两点需运维知悉：第一，`FuseManager.HotRestart` 在等待循环中先检查切换完成再检查 deadline，因此极短 timeout 下若后继已接管仍返回 `completed`；第二，`HotRestartFuse` 在后台 goroutine 中以请求 timeout 执行操作，`wait=true` 的调用方 context 取消只取消等待，不中止已开始的切换。Go 单测覆盖了真实 timeout（后继未出现）返回 `ErrHotRestartTimeout` 的分支。
- 操作查询保留最近 64 条已完成/结束记录；内存态在 node plugin 重启后清空，不做持久化（不引入本地 journal，符合既有约束）。
- 控制面仅绑定本地 Unix socket（0600，同容器/同 Pod 内可访问），不暴露 TCP 端口，不改变 CSI gRPC socket 与 sidecar 协作；多节点环境下每个 node plugin 只管理本节点挂载，请求需路由到目标节点 Pod。
- L3-15 在 D2 下已从 OBSERVE 提升为 PASS；D1 直接 `SIGUSR1` 仍未提供 CSI 编排日志，保持旧口径。L0-12 仍为已知 P2-1（能力声明不一致），未在本次修改；P2-4 的 D2 路径日志已闭环。
- 全量回归中的既有观察项按历史口径处理：standalone/环境限制用例 SKIP，L0-12 为已知 P2-1，L2-02/07/12 自动恢复 OBSERVE 属既有契约（存量 Pod 经 restage 恢复，B1 允许重建）。
- 全量回归后集群无活跃 CSI 残留；节点容器存在 L2-13 注入占位进程被 kill 后 PID 1 未回收的 2 个 `<defunct>` 僵尸条目（PID 65/121），与 EXP-004 merge-gate 记录的注入副产物同类，无对应活跃进程/挂载/状态；staging 根目录保留 518 个历史空目录（496 个含空 `fuse-mount` 目录，3 个含 2026-12-16 创建的空 PVC 子目录），无挂载内容。
- 工作区 `env/scripts`、`env/artifacts`、`env/helm`（非 `env/src/curvine` git）配套改动与报告归档保留在工作区，不入库；归档日志已去除临时路径/无用 verbose 噪声，并对报告中的 RFC1918 地址脱敏为 `<node-ip>`。
- 既有残余不在本次范围：HealthChecker 30s 周期、probe 超时 goroutine 残留、P2-1、controller HA（G-5）、异步 Secret 投影/节点本地 journal、Secret schema/分片/写顺序变更与 GC 清理条件放宽。

## 6. 原始报告归档

| 报告/日志 | 归档路径 | 工作区原始路径 | 说明 |
| --- | --- | --- | --- |
| Go 全量单测日志 | `reports/exp006-go-test-20261217-132409.log` | `env/reports/exp006-go-test-20261217-132409.log` | `ok pkg/csi 8.727s` |
| Go race 子集日志 | `reports/exp006-go-race-20261217-132409.log` | `env/reports/exp006-go-race-20261217-132409.log` | `ok pkg/csi 1.780s` |
| harness 单测日志 | `reports/exp006-harness-unit-20261217-132409.log` | `env/reports/exp006-harness-unit-20261217-132409.log` | 66 tests OK |
| 镜像/部署/控制面检查 | `reports/exp006-image-deploy-check-20261217-132600.log` | `env/reports/exp006-image-deploy-check-20261217-132600.log` | r10 digest/size、revision 5、version-json、socket、not_found smoke |
| L3-13/L3-15 专项报告 | `reports/L3-exp006-l3-d2.md/.json`、`reports/exp006-L3-13-15-20261217-131549.log` | `env/reports/` 同名 | 已脱敏 `<node-ip>`；20/20 与 8/8 检查通过 |
| L3-13 短截止报告 | `reports/L3-exp006-l3-timeout.md/.json`、`reports/exp006-L3-13-timeout-20261217-131706.log` | `env/reports/` 同名 | 已脱敏 `<node-ip>`；1ms 截止收敛与 normal retry |
| L3 全量报告 | `reports/L3-exp006-l3-full.md/.json`、`reports/exp006-L3-full-20261217-131818.log` | `env/reports/` 同名 | 已脱敏 `<node-ip>`；L3-01/02/06/13/14/15 PASS，L3-03 SKIP |
| E4-07 专项报告 | `reports/E4-exp006-e4-07.md/.json`、`reports/exp006-E4-07-d2-20261217-132325.log` | `env/reports/` 同名 | 已脱敏 `<node-ip>`；D2 后端中断组合 PASS |
| L0 全量回归报告/日志 | `reports/L0-20261217-132511.md/.json`、`reports/exp006-full-L0.log` | `env/reports/` 同名 | 已脱敏 `<node-ip>`；11 PASS + L0-12 已知基线 FAIL |
| L1 全量回归报告/日志 | `reports/L1-20261217-133208.md/.json`、`reports/exp006-full-L1.log` | `env/reports/` 同名 | 已脱敏 `<node-ip>`；8 PASS + 3 SKIP（standalone） |
| L2 全量回归报告/日志 | `reports/L2-20261217-134034.md/.json`、`reports/exp006-full-L2.log` | `env/reports/` 同名 | 已脱敏 `<node-ip>`；7 PASS + 7 SKIP；L2-13 54.98s、L2-14 121.1s |
| E4 全量回归报告/日志 | `reports/E4-20261217-135024.md/.json`、`reports/exp006-full-E4.log` | `env/reports/` 同名 | 已脱敏 `<node-ip>`；E4-00～E4-08 全 PASS，E4-07 默认 D2 |
| 全量回归汇总与残留核对 | `reports/exp006-full-regression.log`、`reports/exp006-post-regression-residue-20261217-140005.log` | `env/reports/` 同名 | 汇总 L0/L1/L2/E4 rc=0；回归后无活跃 FUSE/mount/状态/PV/PVC/Pod 残留 |

快照目录（大快照不入 git，仅登记）：`env/reports/snapshots/exp006-l3-d2/`、`.../exp006-l3-timeout/`、`.../exp006-l3-full/`、`.../exp006-e4-07/`；全量回归 `env/reports/snapshots/20261217-132511/`（L0）、`.../20261217-133208/`（L1）、`.../20261217-134034/`（L2）、`.../20261217-135024/`（E4）。

## 7. 结论与决策

- 验收门结论：**通过**（D2 实现、单测/race、harness、L3 D2 全量、E4-07 D2、镜像部署与 L0/L1/L2/E4 全量回归均完成；结果与已知基线一致，回归后无活跃 CSI 残留）
- 决策：**保留**。D2 作为 embedded 模式 CSI 编排热重启入口；不移动 standalone 热重启，不引入 Secret schema 变更、异步投影/本地 journal、GC 条件放宽或 controller HA。
- 代码提交：本实验 Go 代码提交 `0a6b0e7`（`feat(csi): add csi-orchestrated fuse hot restart`）；归档提交 `docs(csi): archive phase 5 csi fuse hot restart`（本地，未推送）；阶段 tag `exp-csi-refactor-phase6`（本地，未推送）。
- 回退点：`exp-csi-refactor-phase5`（`aae90d1`）；基线分支 `feature/csi-stability` 与保存点 `csi-stability-savepoint-r4`（`da827bc`）未动。
- 后续动作：本地提交并打 tag `exp-csi-refactor-phase6`（不推送、不创建 PR）；后续更底层 Curvine 重启/EIO 场景按 roadmap 另行评审。
