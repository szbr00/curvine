# 分阶段路线、验收门与回退策略

> 原则：每阶段独立提交、独立实验记录、独立 tag；前一阶段未通过门禁不进入下一阶段。

## 阶段总览

| 阶段 | 实验 | 重点 | 风险 | 状态 |
| --- | --- | --- | --- | --- |
| Phase 0 | EXP-000 | 冻结 r4 基线、保存点、文档与报告归档 | 无代码改动 | 已建立 |
| Phase 1a | EXP-001 | P1-5 静态 PV 清理与不透明卷查找 | 低 | 已完成（EXP-001，tag `exp-csi-refactor-phase1a`） |
| Phase 1b | EXP-002 | P1-4 sidecar 版本对齐与 L1-04 验收口径 | 低-中 | 已完成（EXP-002，tag `exp-csi-refactor-phase1b`） |
| Phase 2 | EXP-003 | 低风险核心重构：精确身份、per-mount 串行化、FuseSupervisor、清理错误语义、controller/node 懒初始化 | 中 | 已完成（EXP-003，tag `exp-csi-refactor-phase2`） |
| Phase 3 | EXP-004 / EXP-004S / EXP-004M | 保守 Reconciler/GC 与状态快照校验（Secret 仍为同步权威），并完成 Helm 部署与合并前全量回归门禁 | 中-高 | 已完成（EXP-004 + EXP-004S + EXP-004M，tag `exp-csi-refactor-phase3` / `exp-csi-refactor-phase3-supplement` / `exp-csi-refactor-phase3-merge-gate`） |
| Phase 4 | EXP-004G / EXP-005 | 前置技术验证 G-2/G-4；窄范围 FUSE 启动就绪轮询与 Reconciler 节奏可配置（异步投影/本地 journal 不引入） | 高 | 已完成（EXP-004G 通过；EXP-005 通过，tag `exp-csi-refactor-phase5`，本地未推送） |
| Phase 5 | EXP-006 | CSI 编排触发 FUSE 热重启（D2：embedded 本地 Unix 控制面/CLI、精确目标解析、并发去重、后继接管与 Secret PID 同步） | 中 | 已完成（EXP-006，tag `exp-csi-refactor-phase6`，本地未推送） |

## Phase 0：基线冻结（已完成）

- commit：`da827bcce911d25cd6a0852c6d1e91f26bcc676d`
- tag：`csi-stability-savepoint-r4`
- 基线分支：`feature/csi-stability`
- 实验分支：`exp/csi-internal-refactor`
- 基线文档、报告归档与索引：见 [experiments/INDEX.md](./experiments/INDEX.md) 与 [EXP-000](./experiments/runs/EXP-000-baseline-r4/README.md)。

完成条件：工作区干净；基线分支与 tag 指向保存点；实验分支从保存点出发；基线报告已归档可追溯。

补充基线：契约清单见 [contract-inventory.md](./contract-inventory.md)；embedded 特征化测试位于 `pkg/csi/embedded_contract_test.go`，容量/并发基线位于 `pkg/csi/embedded_baseline_test.go`。

## Phase 1a：P1-5 静态 PV 清理与精确查找（EXP-001，已完成）

### 改动范围

- `NodeUnstageVolume`：先按原始 `volumeID` 精确查找挂载；`ParseVolumeHandle` 仅作为未命中后的兼容 fallback；解析失败不再提前返回成功而跳过清理。
- 未命中的任意静态 handle：幂等成功，且不触碰其他挂载。
- 引用登记覆盖 Stage 至 Unstage：补齐“Stage 成功但未 Publish”的中间态可清理性；投影到 Secret 的现有字段含义保持兼容（如内部引用与对外字段分离，避免无意改变 `ref-count` 语义）。
- 节点重启后 `ref-count=0` 残留：确认 `StopFuseProcess` 现有修复覆盖，补齐清理后的状态回收断言。
- 测试：
  - 单测：非结构化 handle、已登记/未登记静态 PV、共享挂载保留其他引用、Stage-only 引用、删除幂等。
  - harness：`run_l0.py` L0-06 静态 PV 清理断言从 OBSERVE 提升为硬断言；L0-11 节点重启清理回归。

### 验收门

- `go test ./pkg/csi` 全通过；
- L0-06 无可解释残留，L0-11 PASS；
- E4-04/E4-06 精确卸载与共享引用不回归；
- 无 Secret schema 变更或变更方向为旧版本可兼容忽略。

### 回退点

- 回退到 `csi-stability-savepoint-r4` 或上一阶段 tag；本阶段不涉及部署拓扑和持久化格式。
- 验收记录：见 [EXP-001](./experiments/runs/EXP-001-p1-5-static-pv-cleanup/README.md)；镜像 `c67bcba7-r5`；单测、L0-06/L0-11、E4-04/E4-06 全部通过。

## Phase 1b：P1-4 sidecar 连带重启与故障域（EXP-002，已完成）

### 结论前提

external-provisioner v1.6.0 与 v5.0.1 均使用 `connection.OnConnectionLoss(connection.ExitOnConnectionLoss())`，CSI socket 断连时 sidecar 必然退出。升级版本不会实现“主容器重启而 sidecar 零重启”。

### 改动范围

- 对齐仓库 `deploy/deployment.yaml`、渲染脚本与镜像 catalog 的 external-provisioner 版本（目标 v5.0.1，与 chart 一致），确认 RBAC 与参数兼容。
- 评估 controller 部署层 HA 能力（多副本、leader election、PDB、滚动更新）与 external-attacher 是否仍需要；不在 CSI 进程内伪造 socket 托管。
- 调整 `run_l1.py` L1-04：验收重点从“sidecar restartCount 不变”改为“sidecar 按预期退出并恢复、服务收敛、存量卷读写不受影响、无孤儿状态”；若要保留“单容器重启”场景，明确其为 controller Pod 故障域而非静默吞掉 sidecar 退出。
- 更新相关文档与基线说明。

### 验收门

- L1-01～L1-04、L1-11 在 embedded 与可用部署下通过新口径；
- Create/Delete/Attach 路径无权限或参数回归；
- 主容器与 sidecar 恢复后无残留挂载/Secret 条目；
- 明确记录 harness 口径变更及原因。

### 回退点

- 仅清单/脚本/文档改动时可直接回退该提交；不改动既有 Secret 与卷数据。
- 验收记录：见 [EXP-002](./experiments/runs/EXP-002-p1-4-sidecar-alignment-l1-04/README.md)；provisioner 对齐 `v5.0.1` 并移除无职责 attacher，L1-04 新口径与 L1-01/L1-02/L1-03/L1-11 全部 PASS，harness 46 单测通过；controller HA 按 G-5 暂缓。

## Phase 2：低风险核心重构（EXP-003，已完成）

### 改动范围

1. 引入不透明 `volumeID` 查找接口，移除生命周期路径对 handle 解析结构的隐式依赖。
2. 将挂载生命周期操作收敛到 per-mount 协调器/锁：同 mount key 串行，不同 mount 并发；RPC 快路径不长期持锁。
3. 引入 FuseSupervisor：统一 PID+启动时间+cmdline+挂载点的进程身份与启动/接管/停止；保留现有健康探针分类。
4. 清理错误语义：真实失败返回可重试错误，幂等成功只用于目标状态已达成；RPC panic 恢复。
5. controller/node 懒初始化：controller 路径不触碰节点状态与宿主挂载。
6. 保持 Secret 为同步状态权威与现有 schema；只增加内部校验/封装，不引入异步可见性。

### 验收门

- 完整单测（含新增并发/状态迁移测试）通过；
- 回归矩阵：L0 embedded、L1、L2-12 强化并发、L3-01/02/06/14/15、E4-00～E4-08 全通过；
- 关键恢复指标不劣化：`T_recover` 默认 120s 内收敛，`pod_recreated`/`restage_triggered` 不出现非预期扩大，清理后孤儿 FUSE/mount/state/Pod 为 0；
- RPC 延迟无显著回退（Stage/Publish/Unstage 相对基线可接受，单挂载锁不造成跨卷阻塞）；
- 回退到基线后 Secret 可被旧版本正常读取。

### 回退点

- 按子提交拆分（身份查找 → 串行化 → Supervisor → 错误语义/初始化），每步可单独 revert；阶段末打 tag `exp-csi-refactor-phase2`。
- 验收记录：见 [EXP-003](./experiments/runs/EXP-003-low-risk-core-refactor/README.md)；镜像 `c67bcba7-r6`；23 个新增 Phase 2 单测与全量单测通过，L0/L1/L2-12/L3 子集/E4-00～E4-08 全通过（基线已知项与 B1/SKIP 口径不变）；容量字节不变，跨 mount 启动并发由 1 提升至 8，Secret 写期间状态读不再阻塞。

## Phase 3：保守 Reconciler 与状态校验（EXP-004，已完成）

### 改动范围

- 周期协调器对账真实 mountinfo/proc/Secret 快照，仅在可证明孤儿且无活跃操作时清理。
- 清理失败保留所有权重试；不因 Secret 更新延迟、探测超时或 EIO 触发清理。
- 加入状态快照校验与可观测日志（含 requestID、mountKey、旧新 PID、动作与结果）。
- 仍不使用本地 journal 作为权威；不改变 Secret schema。

### 验收门

- 注入 Secret 写失败/陈旧读、清理失败、重复调用与并发 RPC，状态最终收敛且无误删；
- 现有 L0～L3/E4 与新增混沌用例通过；
- 长稳运行无 FUSE/挂载/状态泄漏增长；
- 明确验证降级/回退路径。

### 验收记录

- 见 [EXP-004](./experiments/runs/EXP-004-conservative-reconciler/README.md)；镜像 `c67bcba7-r7`，代码 commit `6e0a631`；18 个新增 Phase 3 单测（含 `-race`）与全量单测通过。
- 实现：`NewMountState` 对非 NotFound 读取错误/损坏快照 fail-closed，Secret 缺失/缺 key 仍允许空状态；快照结构校验；`UpdateSecretData` 5 次 GET+Update 并在 409 冲突时重试；保守协调器默认 30s 周期、2 轮稳定窗口，对账权威 Secret 快照/mountinfo/proc，仅在 staging 基目录内清理零引用状态挂载与无状态 runtime orphan，活跃锁/证据变化/快照不可用或错误时跳过并重置观察，清理失败保留观察重试并保留所有权，事件含 RequestID/MountKey/OldPID/NewPID/Action/Result/Detail；HealthChecker/FuseManager/nodeService 后台停止与 Driver.Stop 收尾。
- 回归：L0/L1/L2-12/L3 子集/E4-00～E4-08 全通过，补充 L2-01/L2-02 验证 Secret 丢失/陈旧读保守跳过与重建路径；L0-12 已知 P2-1、L1 standalone SKIP、L3-15 已知 P2-4 OBSERVE 与旧口径一致；回归后 Secret 为空 `mounts:[]`、宿主无 FUSE/mount/测试 Pod 残留。
- EXP-004 当时残余：未执行多小时空载 soak 与集群级孤儿挂载注入 harness（已由下方 EXP-004S 补充闭合）；HealthChecker 30s 周期与 probe 超时 goroutine 残留未变；P2-1/P2-4/controller HA 保留。回退点：`exp-csi-refactor-phase2`（`c8289d3`）或基线 `csi-stability-savepoint-r4`；阶段 tag `exp-csi-refactor-phase3`（本地，未推送）。
- 补充验证（EXP-004S，2026-12-17）：TDD 新增 harness 单测与 L2-13/L2-14；54 项 harness 单测通过，L2-13 真实 FUSE 零引用状态挂载与 runtime orphan 经 `pending→ok` 稳定窗口自动清理、staging 基目录外不触碰、引用中 baseline 不受影响（清理收敛 57.17s）；L2-14 600s 空载 soak（39 样本）无 FUSE/mount/state 泄漏、无重启/PID 变化、读写正常，结束后无残留。详见 [supplement-cluster-soak](./experiments/runs/EXP-004-conservative-reconciler/supplement-cluster-soak/README.md)；tag `exp-csi-refactor-phase3-supplement`（本地，未推送）。

### 合并前门禁（EXP-004M，2026-12-17）

- 镜像 `c67bcba7-r8`（代码 `6e0a631`）；Helm chart `curvine-csi-0.2.0-alpha` 由上游 `CurvineIO/curvine-helm`（`034a625`）复制到工作区 `env/helm/curvine-csi` 并本地适配：controller 独立 `controller.mountMode`（默认 embedded）、移除无职责 `csi-attacher`、node 补充 `FUSE_STAGING_BASE_DIR`/`STANDALONE_HOST_MOUNT_BASE_DIR` env、移除未实现 metrics 9002 端口、`preStop` 使用 `rm -f /csi/csi.sock`；部署值见 `env/helm/values-local-embedded.yaml`。
- Helm `lint` 0 failed、`package` 生成 tgz、`upgrade --install` release `curvine-csi` deployed，controller/node 3/3 Running；安装前清理旧 kubectl 对象，保留 Secret/ConfigMap/StorageClass 与后端。
- 回归：harness 54 单测 OK、Go `pkg/csi` 单测 8.459s OK、L0-01～11 PASS（L0-12 已知 P2-1）、L1 全部可用项 PASS（standalone SKIP）、L2-01/02/07/09/12/13/14 PASS（L2-13 55.21s 清理、L2-14 默认 120s soak PASS）、L3-01/02/06/14 PASS（L3-15 OBSERVE、standalone SKIP）、E4-00～08 PASS（`pod_recreated_count=1`）；回归后 Secret 空 `mounts:[]`、无 PV/FUSE/mount 残留。
- 记录见 [merge-gate-helm-regression](./experiments/runs/EXP-004-conservative-reconciler/merge-gate-helm-regression/README.md)；tag `exp-csi-refactor-phase3-merge-gate`（本地，未推送）。

## Phase 4：可选探索（EXP-005）

### 前置技术验证（EXP-004G，2026-12-17）

- 记录见 [EXP-004G-phase4-preflight-g2-g4](./experiments/runs/EXP-004G-phase4-preflight-g2-g4/README.md)；镜像未变更（`c67bcba7-r8`），基线 `143cce6`，tag `exp-csi-refactor-phase4-gate`（本地，未推送）。
- G-2（hostPath/Bidirectional 传播时序）：PASS。集群 G2-01 观测 setup 最大 1.556s（Pod UID 0.291s → node FUSE mount 0.397s → host target bind 0.914s → Secret published 1.099s → Pod `/data` 可见 1.466s → 读写 1.556s），teardown 最大 2.943s；因果顺序成立、host/node/Pod 均可见、无残留，满足 `T_recover=120s`。瞬时 `secret_staged` 轮询未采到（OBSERVE 非缺陷，published entry 校验与 Go 测试覆盖）。
- G-4（状态迁移/丢失收敛）：PASS。集群 G4-01 注入外部 stale（`validate_snapshot/skip_stale`，2.292s 观察）、删除 Secret（`Secret snapshot unavailable, skipping cleanup`，18.818s 观察）、损坏 `mounts.json`（fail-closed，19.839s 观察），均不清理、不杀 FUSE、存量 Pod UID/I/O 不变，下一次新卷 mutation 在 8.189s / 8.228s / 8.206s 恢复全量权威快照（ref-count 2→3→4），最终清理无残留；Go 矩阵 24 项（含 `-race`）覆盖 10 个 mutation 写失败回滚重试、Secret 丢失/缺 key/损坏/外部 stale/零引用 stale、Stage/Publish 局部失败重试与 Reconciler 收敛；harness 57 项单测通过。
- 决策：G-2/G-4 通过，保留同步 Secret 权威与保守 reconciler，不引入异步投影或本地 journal，继续单写者 + 幂等 mutation + 失败回滚重试。Phase 4/EXP-005 仍为有条件探索，是否启动及范围待单独评审。

### EXP-005 窄范围实现（已完成，2026-12-17）

- 记录见 [EXP-005-fuse-readiness-reconciler-tuning](./experiments/runs/EXP-005-fuse-readiness-reconciler-tuning/README.md)；镜像 `127.0.0.1:5000/curvine-test/runtime:c67bcba7-r9`，代码 `592a8fb`，tag `exp-csi-refactor-phase5`（本地，未推送）。
- 范围：纳入挂载恢复、FUSE 启动延迟、Secret 快照写入与 reconciler 单轮扫描基线（1/100/200/1000 规模）；`launchFuseProcess` 固定 500ms 等待改为总 5s 内按 50ms 轮询 `verifyMountPoint`（快路径立即返回，验证失败仍 kill+Wait+清理挂载点，验证调用挂起保留旧行为 warning）；reconciler 新增 `RECONCILE_INTERVAL`（默认 30s、最小 1s）与 `RECONCILE_GRACE_RUNS`（默认 2、最小 1），非法值回退默认；工作区 Helm chart（非 git）支持 `node.reconcileInterval`/`node.reconcileGraceRuns` 条件渲染 env。明确排除 Secret 异步投影、节点本地 journal/cache、Secret schema/分片/写顺序变更、GC 清理条件放宽、HealthChecker 周期、P2-1/P2-4 与 controller HA。
- 结果：基线 FUSE 启动 workers=1 `506.24ms`、workers=8 `509.94ms`，优化后 `1.56ms`/`2.41ms`（快路径 `313.5µs`）；多挂载恢复/Secret 写/reconciler 单轮扫描在 1000 规模为毫秒级且量级不变（未改对应路径）；默认配置 L2-13 清理 `54.62s` 与 EXP-004M `55.21s` 一致，`RECONCILE_INTERVAL=15s` 时 `25.35s`（pending→ok 间隔 15s），清理条件与安全断言保持。Go 全量 `8.613s`、race 子集 `1.761s`、harness 57 项通过；L0-01～11 PASS、L0-12 已知 P2-1；L1 可用项 PASS/standalone SKIP；L2-01/02/07/09/12/13/14 PASS；L3-01/02/06/14 PASS、L3-15 OBSERVE；E4-00～08 PASS，`pod_recreated_count=1`（E4-08 fuse-abort B1 重建），`T_recover=120s` 内恢复，回归后 Secret 空 `mounts:[]`、无残留。
- 决策：保留；不引入异步投影/本地 journal/Secret schema 变更/GC 条件放宽。

### 原探索方向（EXP-004G/EXP-005 评审输入）

- 节点本地 journal/cache 与 Secret 异步投影、更快 GC 与并发挂载恢复、任何引入新字段或写先后顺序变化的方案均需单独 gate；EXP-004G 与 EXP-005 基线均未显示需要引入这些高风险改动的瓶颈，本阶段不实施。

## Phase 5：CSI 编排 FUSE 热重启（EXP-006，已完成）

- 记录见 [EXP-006-csi-orchestrated-fuse-hot-restart](./experiments/runs/EXP-006-csi-orchestrated-fuse-hot-restart/README.md)；镜像 `127.0.0.1:5000/curvine-test/runtime:c67bcba7-r10`，基线 `aae90d1`，tag `exp-csi-refactor-phase6`（本地，未推送）。
- 范围：embedded node plugin 新增本地 Unix HTTP 控制面（`CSI_CONTROL_SOCKET`，默认 `/tmp/curvine-csi-control.sock`）与 `/opt/curvine/csi hot-restart` / `hot-restart-status` CLI；按 `volumeId`/`mountKey`/`mntPath`（可选 `clusterId`）精确解析挂载，缺失返回 `not_found` 且零副作用，非法/歧义/越界返回 `invalid`；同挂载进行中请求共享 `operationId` 去重，`wait=false` 返回 `triggered`，状态查询保留最近 64 条；`FuseManager.HotRestart` 在 per-mount lifecycle 锁内校验挂载/唯一活进程/argv、发 `SIGUSR1`、等待旧进程退出与唯一后继、校验 mounted table/argv 后 `Supervisor.Adopt` 并同步 Secret PID。standalone 不启动控制面、不支持 D2；未改 Secret schema、挂载布局、CSI gRPC 语义、P2-1、controller HA、异步投影/本地 journal/GC 条件。
- 结果：Go 全量 `8.727s`、定向 race `1.780s`、harness 66 项单测通过；L3-13 D2 语义 20/20、L3-15 8/8（D2 日志检查从 OBSERVE 提升为硬断言）、L3 全量（L3-01/02/06/13/14/15 PASS，L3-03 standalone SKIP）、E4-07 后端中断 + D2 组合（old 2802→new 2871、0.105s、无 Pod 重建/restage）通过；全量 L0/L1/L2/E4 回归与基线一致（L0-12 已知 P2-1、L1/L2 预期 SKIP、E4-00～E4-08 全 PASS，回归后无活跃 CSI 残留）。
- 决策：保留 D2 作为 embedded 模式 CSI 编排热重启入口；不迁移 standalone 热重启、不引入 Secret schema 变更/异步投影/本地 journal/GC 条件放宽；后续更底层 Curvine 重启/EIO 场景另行评审。

## Phase 6：评审与收尾（P2-1 / EXP-007、P2-4 / EXP-008、残余项 / EXP-009，已完成）

- 记录见 [EXP-007-remove-unimplemented-volume-expansion-capability](./experiments/runs/EXP-007-remove-unimplemented-volume-expansion-capability/README.md)；镜像 `127.0.0.1:5000/curvine-test/runtime:c67bcba7-r11`，代码 `08b07d9`，tag `exp-csi-refactor-p2-1`（本地，未推送）。
- 范围：不实现 volume expansion；`GetPluginCapabilities` 移除未实现的 `VolumeExpansion_OFFLINE` 声明，仅保留 `CONTROLLER_SERVICE`；`ControllerGetCapabilities`/`NodeGetCapabilities` 不变，`ControllerExpandVolume`/`NodeExpandVolume` 保持 `Unimplemented`（无 `csi-resizer`、StorageClass `allowVolumeExpansion: false`）。更新 `embedded_contract_test.go`（TDD）与工作区 `env/scripts/run_l0.py` 的 L0-12 断言；未改 Secret schema、挂载布局、其他 RPC 语义、D2/Reconciler/HealthChecker/P2-4/controller HA。
- 结果：Go 全量 `8.828s`、定向 race `1.070s`、harness 66 项通过；r11 镜像 digest `sha256:e235f1397920...`，Helm release revision 6 部署 controller/node 3/3 Running；L0-12 7/7 PASS（由已知缺陷基线提升为硬断言）、L0 全量 12/12 PASS，回归后无活跃 CSI 残留。本轮仅定向复跑 Go/harness/L0，未重复运行 L1/L2/L3/E4。
- 决策：保留 P2-1 修复；P2-4 见下方 EXP-008；其余 Phase 6 项（HealthChecker 30s 周期/probe 超时 goroutine 残留、controller HA）当时继续评审，已由下方 EXP-009 处理并闭合。

### EXP-008：D1 热重启接管/失败回退结构化日志（P2-4，2026-12-17）

- 记录见 [EXP-008-d1-hot-restart-observability](./experiments/runs/EXP-008-d1-hot-restart-observability/README.md)；镜像 `127.0.0.1:5000/curvine-test/runtime:c67bcba7-r12`，代码 `869ee11`，tag `exp-csi-refactor-p2-4`（本地，未推送）。
- 范围：新增 `pkg/csi/fuse_hot_restart_log.go` 与 `phase6_d1_observability_test.go`；`handleProcessExit`、`MountReady`、`StartFuseProcess` 复用路径在接管/回退时输出结构化 klog `HotRestart: requestID=... trigger=D1 mountKey=... mntPath=... clusterID=... volumes=... oldPID=... newPID=... elapsed=... action=... result=... sig=SIGUSR1`（失败附 `error`）；同一 requestID 关联接管成功、状态同步失败、无后继回退、状态清理失败；采用结构化 klog 事件，不新增 Kubernetes EventRecorder 依赖；D2 日志与行为不变；工作区 `run_common.py`/`run_l3.py` 将 L3-15 D1 日志与 Secret PID 校准从 OBSERVE 提升为硬断言，harness 单测增至 67 项。
- 结果：Go 全量 `8.645s`、定向 race `1.126s`、harness 67 项通过；r12 镜像 digest 前缀 `sha256:db9d6c9d6b5b...`，Helm release revision 7 部署 controller/node 3/3 Running；L3-15 D1 8/8 PASS（oldPID 24→newPID 88、requestID `req-c0f2b653`、Secret `fuse-pid` 校准 88）、L3 全量默认 D2 回归 PASS（L3-01/02/06/13/14/15 PASS、L3-03 SKIP），回归后无活跃残留。本轮仅定向复跑 Go/harness/L3，未重复运行 L0/L1/L2/E4。
- 决策：保留 P2-4 修复；Phase 6 剩余项（HealthChecker 30s 周期/probe 超时 goroutine 残留、controller HA）当时继续评审，已由下方 EXP-009 处理并闭合。

### EXP-009：Phase 6 残余项硬化与 controller HA 能力面（2026-12-17）

- 记录见 [EXP-009-healthcheck-probe-controller-ha](./experiments/runs/EXP-009-healthcheck-probe-controller-ha/README.md)；镜像 `127.0.0.1:5000/curvine-test/runtime:c67bcba7-r13`，代码 `ca38b3f`，tag `exp-csi-refactor-exp009`（本地，未推送）。
- 范围：`HEALTH_CHECK_INTERVAL` 可配置（默认 30s、最小 1s、非法回退默认）；HealthChecker 对活进程调用 `mountReadyForReuse`，仅 mount table 确认未挂载或 probe 返回明确连接死亡错误（`ENOTCONN`/`ENOENT`/`EBADF`）时在 per-mount lifecycle 锁内 `recoverUnusableMount`（停止 daemon、移出进程 map、持久化 PID 清 0、保留卷引用），`EIO`/probe 超时/mountinfo 读取失败仅 warning 不误杀；`probeFuseMountRoot` 改为 per-mount bounded singleflight（每 mntPath 最多 1 个悬挂 `os.Stat` goroutine，共享 in-flight 结果，完成后清表项）；静态 `deploy/` 与 Helm chart 补 `coordination.k8s.io/leases` RBAC；Helm chart 增加 `controller.leaderElection` 可选启用（`--leader-election=true`、`--leader-election-namespace=$(NAMESPACE)`、`NAMESPACE` env）、`replicas>1` 时 PDB（`minAvailable=1`）、默认 topologySpreadConstraints（hostname/`ScheduleAnyway`）、RollingUpdate `maxUnavailable=0/maxSurge=1` 与 `node.healthCheckInterval` 条件 env；默认 Helm values 保持 `replicas=1`、`leaderElection=false`；未改 Secret schema、挂载布局、CSI gRPC 语义、D2/D1 热重启、Reconciler 清理条件。
- 结果：Go 全量 `8.871s`、定向 race `1.232s`、harness 67 项通过（provisioner 参数与 leases RBAC 断言）；r13 镜像 digest 前缀 `sha256:36564793748e...`，Helm 默认部署 revision 10 deployed（controller/node 3/3 Running）；revision 9 以 2 副本 + leaderElection 验证：PDB MIN AVAILABLE 1 / ALLOWED DISRUPTIONS 1、lease `curvine/curvine` 持有与 follower `lock is held`；强删 leader pod 后 **21.35s** 新 leader 接管（leaseTransitions 1→2），切换后 PVC 创建/删除、新卷读写与存量卷数据读取均正常；恢复默认单副本后全量回归 L0/L1/L2/L3/E4 与残留核对通过（详见实验记录）。单节点环境未验证跨节点反亲和/节点故障切换/多节点滚动更新窗。
- 决策：保留；Phase 6 评审项清零；默认部署维持单副本单控制器口径，HA 以 values 覆盖启用；跨节点 HA 门禁与 `DeleteVolume` 全量 List PV 优化留待后续。

## 每次实验的统一执行流程

1. 从当前实验分支创建提交，确保基线分支与保存点标签不动。
2. 编写实验记录目录（模板见 `experiments/templates/EXP-README-template.md`）。
3. 执行单测与对应层级回归，保存原始报告到 `experiments/runs/<EXP-ID>/reports/`，大快照保留在 `env/reports/snapshots/` 并在记录中写路径。
4. 对照基线指标填写结论与决策（保留 / 回退 / 迭代），更新 `experiments/INDEX.md`。
5. 本地提交（不推送）；未通过门禁则回退到上一 tag。
