# EXP-005：FUSE 启动就绪轮询与 Reconciler 节奏可配置

- 日期：2026-12-17
- 执行人：szbr00
- 阶段/对应路线：Phase 4 可选探索（窄范围：挂载恢复基线、FUSE 启动延迟、Reconciler 清理节奏）
- 分支：`exp/csi-internal-refactor`
- commit：`592a8fb`（`perf(csi): poll fuse mount readiness and configure reconciler timing`）
- 阶段 tag：`exp-csi-refactor-phase5`（本地，未推送）
- 对照基线：EXP-000-baseline-r4（`da827bc`）、EXP-004（`6e0a631`）、EXP-004M / EXP-004G（镜像 `c67bcba7-r8`）
- 镜像与部署版本：`127.0.0.1:5000/curvine-test/runtime:c67bcba7-r9`（digest `sha256:8bc51954bf5ce6b3d3b1f44d83957f1db30ecb68a55f22a343a52edd534c289d`，镜像大小 79864004 bytes；CSI binary `curvine-csi dev-test (commit: 592a8fb)`，buildDate `2026-12-17_exp005`）；Helm chart `curvine-csi-0.2.0-alpha`，release `curvine-csi`（namespace `curvine`，controller/node 3/3 Running）
- 环境（embedded/节点/后端/集群）：embedded 主线；单节点 k3s；`curvine` namespace；Curvine master/worker 运行中；默认配置（无 `RECONCILE_INTERVAL` / `RECONCILE_GRACE_RUNS` env）

## 1. 假设与目标

- 假设：
  - FUSE 启动路径中的固定 500ms 等待是挂载恢复链路的显式延迟下限；改为有界就绪轮询可在保持“验证失败即清理、验证挂起按旧行为告警并继续”语义不变的前提下，显著缩短快路径启动耗时。
  - Reconciler 默认 30s 周期 + 2 轮稳定窗口对 `T_recover=120s` 仍有充足余量，但清理窗口固定不可调；提供环境变量（默认值不变）可在需要更快 GC 的部署中把孤儿/零引用清理窗口减半，同时不改变清理条件与保守策略。
  - 多挂载恢复、Secret 快照写入与 reconciler 单轮扫描的基线耗时处于微秒到毫秒量级；本阶段不对 Secret 异步投影、节点本地 journal/cache、Secret schema/分片/写顺序与 GC 清理条件做改动。
- 本次改动范围：
  - `pkg/csi/fuse_manager.go`：`launchFuseProcess` 移除固定 `time.Sleep(500ms)`，改为在总 5s 超时内按 50ms 间隔轮询 `verifyMountPoint`（测试注入 seam `verifyMountPointFn`、`launchVerifyTimeout`、`launchVerifyPollInterval`，nil/0 回退默认值）；快路径就绪立即返回；所有验证尝试持续报错到超时时仍 kill+Wait+清理挂载点并返回 `failed to verify mount point`；验证调用本身挂起无结果到超时则保留旧行为（warning 并假定进程运行成功）。
  - `pkg/csi/reconcile.go`：新增 `RECONCILE_INTERVAL`（默认 30s，最小 1s）与 `RECONCILE_GRACE_RUNS`（默认 2，最小 1），非法值记录 klog error 并回退默认；`newMountReconciler` 使用解析结果；默认行为与清理条件不变。
  - `pkg/csi/phase5_baseline_test.go`：基线测量（FUSE 启动延迟、多挂载恢复 1/100/200/1000、Secret 快照写入 1/100/200/1000、reconciler 单轮扫描 1/100/200/1000）。
  - `pkg/csi/phase5_opt_test.go`：优化专项测试（快路径无固定等待、轮询至就绪、验证失败杀进程并清理、验证超时保留运行进程、env 解析默认/显式/非法/低于下限、配置 grace 窗口清理时序）。
  - 工作区（非 `env/src/curvine` git）配套：`env/helm/curvine-csi/values.yaml` 增加 `node.reconcileInterval`/`node.reconcileGraceRuns`（默认空字符串，不渲染 env）；`templates/daemonset.yaml` 仅在非空时注入对应 env；`values-local-embedded.yaml` 与渲染/镜像脚本镜像 tag 更新为 `c67bcba7-r9`；重新构建 `env/artifacts/csi` 并重打 Helm 包。
- 明确不改变的内容：Secret schema、Secret 字段名与写入顺序、PV/PVC/StorageClass/CSIDriver、挂载布局、清理条件与失败重试语义、`T_recover` 默认 120s、B1 恢复契约、计划内 SIGUSR1 热重启不重建 Pod 语义、HealthChecker 30s 周期、P2-1/P2-4、controller HA。未修改基线分支 `feature/csi-stability` 与保存点 tag `csi-stability-savepoint-r4`，历史实验记录未覆盖。
- 预期收益与风险：FUSE 启动快路径消除 500ms 固定下限；部署可通过 env 调整 GC 稳定窗口。风险主要是轮询改变启动就绪判定时序与新增 env 解析错误，已由 `phase5_opt_test.go` 覆盖超时/失败清理/挂起兼容与非法 env 回退；集群回归验证默认配置行为与基线一致、无残留。

## 2. 执行命令

```bash
cd /home/myles/桌面/project/curvine-csi/env/src/curvine/curvine-csi
export GOROOT=/data/tmp-hugo/go PATH=/data/tmp-hugo/go/bin:$PATH \
  GOPATH=/home/myles/桌面/project/curvine-csi/env/cache/gopath \
  GOCACHE=/home/myles/桌面/project/curvine-csi/env/cache/gocache-myles

# 优化前基线度量（commit 43dee97，运行于代码改动前）
env -u STANDALONE_HOST_MOUNT_BASE_DIR go test ./pkg/csi -run '^TestPhase5Baseline' -count=1 -v

# 优化后专项、全量与 race
env -u STANDALONE_HOST_MOUNT_BASE_DIR go test ./pkg/csi -run '^TestPhase5' -count=1 -v
env -u STANDALONE_HOST_MOUNT_BASE_DIR go test ./pkg/csi -count=1
env -u STANDALONE_HOST_MOUNT_BASE_DIR go test ./pkg/csi -count=1 -race \
  -run 'TestPhase5|TestPhase3|TestPhase2Concurrent|TestStartFuseProcess|TestPhase4Gate'

# harness 单测（57 项）
cd /home/myles/桌面/project/curvine-csi/env/scripts
python3 -m unittest tests.test_harness_unit -v

# 镜像构建、Helm 打包与默认部署
cd /home/myles/桌面/project/curvine-csi
bash env/scripts/build-runtime-image.sh
helm lint env/helm/curvine-csi
helm package env/helm/curvine-csi -d env/helm/packages
helm upgrade --install curvine-csi env/helm/packages/curvine-csi-0.2.0-alpha.tgz \
  -n curvine -f env/helm/values-local-embedded.yaml

# GC env 集群验证（仅此轮时设置 RECONCILE_INTERVAL=15s / RECONCILE_GRACE_RUNS=2）
python3 env/scripts/run_l2.py --cases L2-13

# 恢复默认值并全量回归（默认 30s/2）
helm upgrade curvine-csi env/helm/packages/curvine-csi-0.2.0-alpha.tgz \
  -n curvine -f env/helm/values-local-embedded.yaml
bash -c 'for s in L0 L1 L2 L3; do python3 env/scripts/run_${s,,}.py; done; \
  python3 env/scripts/run_e4.py --allow-backend-restart'
```

## 3. 验证结果

| 验收项 | 结果 | 证据 |
| --- | --- | --- |
| Go 全量单测 | PASS：`ok github.com/curvineio/curvine-csi/pkg/csi 8.613s` | `reports/go-test-pkg-csi-exp005-20261217-120113.log` |
| Go race 子集 | PASS：`ok github.com/curvineio/curvine-csi/pkg/csi 1.761s`（`TestPhase5|TestPhase3|TestPhase2Concurrent|TestStartFuseProcess|TestPhase4Gate`） | `reports/go-test-race-exp005-20261217-120113.log` |
| Phase 5 专项（优化后） | PASS：快路径 `elapsed=313.497µs verify_calls=1`；轮询就绪 `40.592795ms verify_calls=3`；验证失败杀进程+清理、验证超时保留运行进程、env 解析 9 子项、配置 grace 窗口清理均 PASS | `reports/phase5-post-opt-20261217-1242.log` |
| harness 单测 | PASS：57 tests OK | `reports/test-harness-unit-exp005-20261217-120131.log` |
| 镜像与部署 | PASS：镜像 `c67bcba7-r9` 构建推送（size 79864004）；Helm lint 0 failed、package、default 部署与恢复默认 deploy 成功，controller/node 3/3 Running；部署节点无 `RECONCILE_INTERVAL`/`RECONCILE_GRACE_RUNS` env | `reports/phase5-image-build-20261217-120211.log`、`reports/phase5-helm-upgrade-default.log`、`reports/phase5-helm-upgrade-default-restore.log` |
| GC env 集群验证（L2-13） | PASS：`RECONCILE_INTERVAL=15s`、`RECONCILE_GRACE_RUNS=2` 下清理耗时 25.35s（pending→ok 间隔 15s），零引用状态挂载与 runtime orphan 全清理、out-of-base 未触碰、引用 baseline 不受影响、事件字段完整 | `reports/phase5-gc-env-L2-13-20261217-120254.log`、`reports/L2-20261217-120254.md/.json` |
| L0 | PASS：L0-01～L0-11 PASS；L0-12 FAIL（已知 P2-1 能力声明基线） | `reports/L0-20261217-120418.md`、`reports/phase5-L0-console.log` |
| L1 | PASS：L1-01～05、07、10、11 PASS；L1-06/08/09 standalone SKIP | `reports/L1-20261217-121115.md`、`reports/phase5-L1-console.log` |
| L2 | PASS：L2-01/02/07/09/12/13/14 PASS（L2-13 默认配置 54.62s）、standalone/环境限制 SKIP、L2-02/07/12 OBSERVE 与基线一致 | `reports/L2-20261217-121934.md`、`reports/phase5-L2-console.log` |
| L3 | PASS：L3-01/02/06/14 PASS；L3-03 standalone SKIP；L3-15 OBSERVE（已知 P2-4 现状基线） | `reports/L3-20261217-122920.md`、`reports/phase5-L3-console.log` |
| E4 | PASS：E4-00～E4-08 全 PASS；`pod_recreated_count=1`（仅 E4-08 round 2 fuse-abort 的 B1 重建），其余场景同 Pod 恢复或 D1 热重启；无残留 | `reports/E4-20261217-123338.md/.json`、`reports/phase5-E4-console.log` |
| 回归后残留 | 0：Secret `{"mounts":[]}`；无测试 PV/PVC/StorageClass/Pod/FUSE/mount 残留；仅 controller/node 运行中 | `reports/phase5-full-regression.log`；集群查询已核对 |

### Phase 5 基线/后测实测（Go，fake FUSE/seam）

优化前基线（`43dee97`，`reports/phase5-baseline-20261217-120005.log`）：

- FUSE 启动：workers=1 `506.242189ms`；workers=8 `509.938991ms`（avg `63.742373ms`）；verify 已是已就绪 mountpoint，耗时完全由固定 500ms sleep 主导。
- 多挂载恢复（seam spawn 无延迟）：1 `144.063µs`；100 `3.214032ms`（avg `32.14µs`）；200 `1.648928ms`（avg `8.244µs`）；1000 `7.722829ms`（avg `7.722µs`）；`max_concurrent_spawns=1`。
- Secret 快照写入（fake client）：1 payload `287B` avg `21.172µs`（min `16.843µs` max `38.132µs`）；100 payload `27512B` avg `127.684µs`；200 payload `55012B` avg `189.774µs`；1000 payload `275012B` avg `1.076652ms`。
- reconciler 单轮扫描：1 `10.525µs`；100 `283.975µs`；200 `492.408µs`；1000 `2.139322ms`；`default_interval=30s default_grace_runs=2 cleanup_window_floor=1m0s`。

优化后（`592a8fb`，`reports/phase5-post-opt-20261217-1242.log`）：

- FUSE 启动：workers=1 `1.563687ms`；workers=8 `2.407706ms`（avg `300.963µs`）；快路径单测 `313.497µs` 且 verify_calls=1（相对基线约缩短 2 个数量级，去除了固定 500ms 下限）。
- 多挂载恢复：1 `32.052µs`；100 `744.666µs`；200 `2.059564ms`；1000 `7.661579ms`；`max_concurrent_spawns=1`（未在本阶段改并发恢复，量级一致）。
- Secret 快照写入：1 avg `44.537µs`（min `16.973µs`，单次噪声）；100 avg `120.183µs`；200 avg `227.252µs`；1000 avg `1.170646ms`（未改 schema/写路径，量级一致）。
- reconciler 单轮扫描：1 `8.64µs`；100 `320.181µs`；200 `387.09µs`；1000 `2.049586ms`；默认值仍为 `30s`/`2`（未改清理条件，量级一致）。

### 集群清理节奏对比（L2-13）

| 配置 | 清理耗时（`reconcile_cleanup_elapsed_s`） | 说明 |
| --- | ---: | --- |
| 默认 `30s` / `2`（EXP-004M 基线） | 55.21s | 30s 周期 × 2 轮稳定窗口主导 |
| 默认 `30s` / `2`（EXP-005 全量回归） | 54.62s | 与基线一致，默认行为未变 |
| `RECONCILE_INTERVAL=15s` / `GRACE=2`（GC env 验证） | 25.35s | 事件 pending `04:03:27.510345` → ok `04:03:42.514335`，正好 15s 周期；清理条件与安全断言全部保持 |

## 4. 与基线对比

| 指标 | 基线 EXP-000 / EXP-004M | 本次 EXP-005 | 变化与说明 |
| --- | --- | --- | --- |
| 恢复耗时 / `T_recover` | 默认 120s；E4 同 Pod 恢复最高约 27s 级 | 默认 120s 不变；E4-01 `5.497s`、E4-02 `8.655s`、E4-03 `25.922s`、E4-05 B1 `fault_to_recovered=6.525s`/`recreate_to_recovered=1.57s`、E4-07 热重启 `0.14s`/恢复 `6.469s`、E4-08 三轮 `5.512s`/`3.922s`/`4.433s` | 全部 <= `T_recover=120s`，无回归 |
| `pod_recreated` / `restage_triggered` | E4-05 B1 允许重建；其余同 Pod/D1 | E4-00～08 `pod_recreated_count=1`（仅 E4-08 round 2 fuse-abort）；E4-05 `restage_triggered=true` 属 B1；E4-07 热重启 `pod_recreated=false`/`restage_triggered=false` | 未扩大重建/restage 范围 |
| 数据完整性与单 FUSE/mount/state | 数据完整、无重复 | E4/L2/L3 各用例读写与状态一致；回归后 Secret 空 `mounts:[]`，无重复 FUSE/mount/PV/PVC | 符合契约 |
| 孤儿清理结果 | L2-13 默认约 55s 清理、安全边界保持 | 默认 54.62s；env 15s 时 25.35s；out-of-base 未触碰、baseline 不受影响、零残留 | 清理耗时可通过 env 线性调整，条件不变 |
| 清理失败与重试语义 | 保留观察、双锁复核、失败重试 | 未改条件/重试；Phase 5 单测覆盖验证失败清理与配置窗口时序 | 无变化 |
| 启动延迟（FUSE launch） | `506.24ms`（workers=1）/ `509.94ms`（workers=8） | `1.56ms`（workers=1）/ `2.41ms`（workers=8）；快路径 `313.5µs` | 固定 500ms 等待改为有界 50ms 轮询，快路径显著改善 |
| 多挂载恢复 / Secret 快照写入 / reconciler 单轮扫描 | 1/100/200/1000 秒级以下，1000 数量级分别为 7.72ms / 1.08ms / 2.14ms | 1000 数量级 7.66ms / 1.17ms / 2.05ms | 同一量级，未改对应路径；1 挂载 Secret 单次 min `16.973µs` 与基线一致，avg 受单次噪声影响 |
| P1-4 sidecar / P1-5 静态 PV | 已通过（EXP-002/EXP-001） | L1-04、L0-06、E4 等回归 PASS，Helm chart 仍无 attacher、provisioner v5.0.1 | 无回归 |
| RPC 延迟与 Secret 写入 | 同步 Secret 权威、无异步投影/本地 journal | 本轮未改 Secret schema/写顺序/同步权威；仅提供 reconcile env | 无需降级测试，旧版本读取兼容性未变 |

## 5. 观察项与残余问题

- 基线度量显示真正可消除的显式瓶颈是 FUSE 启动固定 500ms sleep；多挂载恢复（`max_concurrent_spawns=1`）、Secret 全量 JSON 写入与 reconciler 单轮扫描在 1000 挂载下仍在毫秒级，且本阶段范围明确排除 Secret 异步投影/本地 journal/分片与 GC 条件放宽，因此不据基线改动这些路径。
- Reconciler 清理窗口由 `RECONCILE_INTERVAL × RECONCILE_GRACE_RUNS` 决定；默认 30s/2 保持 1 分钟下限。提供 env 后，部署可自行缩短（最小 interval 1s、grace 1），但清理条件（零引用状态、runtime orphan、staging 基目录、双锁复核、失败保留观察）完全未变。
- 全量回归中的观察项与基线一致：L0-12 为已知 P2-1；L3-15 为已知 P2-4 现状 OBSERVE；L2-02/07/12 的自动恢复 OBSERVE 为既有契约（存量 Pod 通过 restage 恢复，B1 允许重建）；standalone 项与环境限制项按预期 SKIP。
- 工作区 `env/helm/curvine-csi`（values/templates）与 `env/scripts`、`env/artifacts`、`env/helm/packages` 不属于 `env/src/curvine` git；其变更与归档日志保留在工作区，报告已登记。
- 归档的 Go 基线/后测日志仅保留 `RUN/PASS/ok` 与指标行（去除 verbose klog 临时路径，避免高熵误报与体积膨胀）；完整原始日志保留在 `env/reports/`。
- 既有残余不在本次范围：HealthChecker 30s 周期、probe 超时 goroutine、P2-1、P2-4、controller HA（G-5）、异步 Secret 投影/节点本地 journal 未引入。

## 6. 原始报告归档

| 报告/日志 | 归档路径 | 工作区原始路径 | 说明 |
| --- | --- | --- | --- |
| 优化前基线度量日志 | `reports/phase5-baseline-20261217-120005.log` | `env/reports/phase5-baseline-20261217-120005.log` | 过滤为 RUN/PASS/指标行 |
| 优化后 Phase 5 专项日志 | `reports/phase5-post-opt-20261217-1242.log` | `env/reports/phase5-post-opt-20261217-1242.log` | 过滤为 RUN/PASS/指标行 |
| Go 全量单测日志 | `reports/go-test-pkg-csi-exp005-20261217-120113.log` | `env/reports/go-test-pkg-csi-exp005-20261217-120113.log` | `ok pkg/csi 8.613s` |
| Go race 子集日志 | `reports/go-test-race-exp005-20261217-120113.log` | `env/reports/go-test-race-exp005-20261217-120113.log` | `ok pkg/csi 1.761s` |
| harness 单测日志 | `reports/test-harness-unit-exp005-20261217-120131.log` | `env/reports/test-harness-unit-exp005-20261217-120131.log` | 57 tests OK |
| 镜像构建日志 | `reports/phase5-image-build-20261217-120211.log` | `env/reports/phase5-image-build-20261217-120211.log` | r9 digest/size |
| Helm 日志 | `reports/phase5-helm-upgrade-default.log`、`reports/phase5-helm-upgrade-gc-env.log`、`reports/phase5-helm-upgrade-default-restore.log` | `env/reports/` 同名 | 默认部署、GC env 验证、恢复默认部署 |
| GC env L2-13 控制台 | `reports/phase5-gc-env-L2-13-20261217-120254.log` | `env/reports/phase5-gc-env-L2-13-20261217-120254.log` | 15s 周期验证 |
| GC env L2 报告 | `reports/L2-20261217-120254.md/.json` | `env/reports/L2-20261217-120254.md/.json` | 已脱敏 `<node-ip>` |
| 全量回归日志与控制台 | `reports/phase5-full-regression.log`、`reports/phase5-{L0,L1,L2,L3,E4}-console.log` | `env/reports/` 同名 | 默认配置全量回归 |
| 全量回归报告 | `reports/L0-20261217-120418.md/.json`、`reports/L1-20261217-121115.md/.json`、`reports/L2-20261217-121934.md/.json`、`reports/L3-20261217-122920.md/.json`、`reports/E4-20261217-123338.md/.json` | `env/reports/` 同名 | 已脱敏 `<node-ip>` |

快照目录（大快照不入 git，仅登记）：`env/reports/snapshots/20261217-120254/`（GC env L2-13）、`.../20261217-120418/`（L0）、`.../20261217-121115/`（L1）、`.../20261217-121934/`（L2）、`.../20261217-122920/`（L3）、`.../20261217-123338/`（E4）。

## 7. 结论与决策

- 验收门结论：**通过**。FUSE 启动固定等待已替换为有界就绪轮询且失败/超时语义保持；Reconciler 节奏 env 默认值不变、可配且集群验证有效；Secret schema/挂载布局/旧版本兼容不变；Go/race、harness、L0–L3、E4 与 B1/SIGUSR1 回归通过；`T_recover=120s` 与 `pod_recreated`/`restage_triggered` 未扩大；零残留。
- 决策：**保留**。不引入 Secret 异步投影、节点本地 journal/cache、Secret schema/分片/写顺序变更、GC 条件放宽与 controller HA；本实验仅保留 FUSE 启动轮询与 Reconciler env 两项低风险优化。
- 回退点（tag/commit）：`exp-csi-refactor-phase4-gate`（`43dee97`）；基线分支 `feature/csi-stability` 与保存点 `csi-stability-savepoint-r4`（`da827bc`）未动。
- 后续动作：本地提交并打 tag `exp-csi-refactor-phase5`（不推送、不创建 PR）；后续 FUSE 热重启能力迁移到 CSI 及更底层重启/EIO 场景按 roadmap 另行评审。
