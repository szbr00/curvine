# EXP-004S：Phase 3 保守 Reconciler 集群孤儿注入与空载 Soak 补充验证

- 日期：2026-12-17
- 执行人：szbr00
- 阶段/对应路线：Phase 3 / EXP-004 补充记录（不复用 EXP-005）
- 分支：`exp/csi-internal-refactor`
- commit：基于 `e4a4f75`（EXP-004 归档）+ 本补充记录归档提交
- 阶段 tag：`exp-csi-refactor-phase3-supplement`（本地，未推送）
- 对照基线：EXP-000-baseline-r4（`da827bc`）、EXP-004（`6e0a631` / `e4a4f75`）
- 镜像与部署版本：未变更，沿用 `127.0.0.1:5000/curvine-test/runtime:c67bcba7-r7`（CSI binary commit `6e0a631`，buildDate `2026-12-17_exp004`）
- 环境（embedded/节点/后端/集群）：embedded 主线；单节点 k3s；`curvine` namespace；Curvine master/worker 运行中

## 1. 假设与目标

- 假设：Phase 3 保守协调器在真实集群中面对“Secret 中存在零引用状态条目但 FUSE 已不在/已重启”和“staging 基目录内 runtime 无状态孤儿 FUSE”两类残留时，能在稳定窗口后自动清理且不误删引用中挂载、不触碰 staging 基目录外挂载；空载运行时不应出现 FUSE/mount/state 泄漏、进程重启、PID 变化或数据面失败。
- 本次改动范围：
  - 仅在 harness 侧新增 TDD 约束与集群用例（工作区 `env/scripts/`，不改变 CSI 生产代码、镜像与 Secret schema）：
    - `env/scripts/tests/test_harness_unit.py`：新增 8 个 harness 单测，覆盖协调器事件解析、清理证据校验、soak 趋势判定与用例注册；
    - `env/scripts/run_l2.py`：新增 `L2-13`（embedded 协调器孤儿挂载注入自动清理）与 `L2-14`（embedded 协调器空载长稳 soak），以及 `parse_reconcile_events`、`reconcile_cleanup_issues`、`soak_trend_issues`、真实 FUSE 注入/清理与 Secret 状态注入辅助。
  - 文档：在 EXP-004 下新增不可变补充记录，并同步 INDEX/README/roadmap/contract-inventory。
- 明确不改变的内容：CSI Go 生产代码、镜像、部署清单、PVC/PV/Secret schema、`T_recover` 默认 120s、B1 恢复契约、staging base 与挂载布局。`L2-13` 中通过 Secret patch + node plugin 重启构造零引用状态条目，重启后引用中 baseline Pod 重建恢复，符合 B1 允许的有界中断口径；未触碰真实存量卷数据。
- 预期收益与风险：补上 Phase 3 遗留的集群级孤儿注入与长稳验证证据；风险是 harness 直接注入 FUSE 可能受容器挂载命名空间可见性影响（已通过容器 `/proc/self/mounts` 校正），且 `L2-13` 会重启 node plugin，需在独立 namespace 中操作并确认结束后无残留。

## 2. 执行命令

```bash
cd /home/myles/桌面/project/curvine-csi/env/scripts

# TDD 红灯 → 实现后绿灯
python3 -m unittest tests.test_harness_unit -v

# 集群级孤儿注入（真实 FUSE 进程 + 零引用 Secret 状态 + staging 外控制挂载）
python3 run_l2.py --cases L2-13

# soak 冒烟与长稳（600s，15s 采样）
CSI_SOAK_DURATION=40 CSI_SOAK_INTERVAL=10 python3 run_l2.py --cases L2-14
CSI_SOAK_DURATION=30 CSI_SOAK_INTERVAL=10 python3 run_l2.py --cases L2-14
CSI_SOAK_DURATION=600 CSI_SOAK_INTERVAL=15 python3 run_l2.py --cases L2-14
```

## 3. 验证结果

| 验收项 | 结果 | 证据 |
| --- | --- | --- |
| harness 单测 | PASS：54 tests，0 failures（新增 8 项） | `reports/test-harness-unit-exp004-supplement.log` |
| L2-13 集群孤儿注入 | PASS（88.1s） | `reports/L2-20261217-095757.md/.json` |
| L2-14 600s 空载 soak | PASS（整体 623.8s，采样窗口 600.9s，39 样本） | `reports/L2-20261217-100216.md/.json`、`reports/l2-14-soak-600s-console.log` |
| L0/L1/L3/E4 回归 | 未重跑（无 Go 生产代码变更，沿用 EXP-004 全量回归结论） | EXP-004 README |
| 残留检查 | 通过：Secret `mounts:[]`；无 L2-13/14 namespace、Pod、FUSE 挂载或状态残留 | 运行结束检查记录 |

### L2-13 关键证据

- 注入内容：
  - 零引用状态条目：在 staging base 下启动真实 `curvine-fuse` 挂载，向 Secret 追加 `ref-count:0, volumes:[]` 条目并带真实 `fuse-pid`；重启 node plugin 加载状态后 `fuse-pid` 被 `InvalidateFusePIDs` 置 0。
  - runtime orphan：在 staging base 下直接启动无状态记录的真实 `curvine-fuse` 挂载（PID 71）。
  - staging 外控制挂载：`/tmp/curvine-csi-l2-13-<runid>/fuse-mount`（PID 127），用于验证协调器边界。
- 稳定窗口与清理：
  - 注入后 12s 检查：runtime orphan 与 staging 外挂载均存活，baseline 读写正常，未被提前清理。
  - 清理完成耗时（从 runtime 注入起算）57.17s；runtime orphan 与零引用条目的进程/mountinfo/Secret 状态均消失。
  - 日志证据：同一 requestID `req-f3a080bd` 下发 `pending`（1/2 稳定窗口），下一轮 `req-f4b0e87d` 下发 `ok`；`oldPID=71, newPID=0`（runtime orphan）与 `oldPID=0, newPID=0`（零引用状态）、`action` 分别为 `cleanup_orphan_mount` / `stop_zero_reference_mount`。
- 不误删/边界：
  - staging 外控制挂载保持存活且无任何协调器清理事件。
  - baseline 引用中挂载保持单 FUSE/mount/state，数据可读可写，无针对 baseline 的清理事件。
  - 节点插件日志无 panic；最终 Secret 仅剩 baseline 条目，清理后无注入残留。

### L2-14 关键证据

- 采样窗口 600.9s（请求 600s），间隔 15s（受单样本 exec 采样耗时影响共 39 个样本）；实际从启动到清理完成整体 623.8s。
- 所有样本：`ready=true`、`node_pod_same=true`、`fuse_procs=1`、`mount_entries=1`、`state_entries=1`、`ref_count=1`、`staging_fuse_total=1`、`fuse_pid=1021` 恒定、`io_ok=true`（每 4 个样本追加写读校验）。
- 进程 RSS（kB）：CSI 节点插件（PID 1）min/max/first/last = 43528/44520/44420/43772；FUSE 进程 min/max/first/last = 25012/27116/25012/27116，未见持续单向增长。
- 结束后 baseline 状态/FUSE/mount 一致，清理后无残留。

### 观察项

- 首次 L2-13 在检查 staging 外挂载时失败：宿主 `/proc/self/mountinfo` 看不到容器内 `/tmp` 挂载；改为通过节点容器 `/proc/self/mounts` 验证容器内挂载后通过。该失败为 harness 观测面问题，不是 CSI 行为缺陷。
- L2-13 的注入进程由容器内 shell 启动并脱离为 PID 1 子进程，`kill -9` 后容器 PID 1 不回收会留下无 `--mnt-path` 的 `<defunct>` 行；它们不匹配 CSI 管理的 staging 挂载路径，也不影响 Secret/mountinfo 与 soak 计数，属于注入方式副产物。
- L2-13 重启 node plugin 后，零引用状态条目的 `fuse-pid` 已由状态加载逻辑清零，因此协调器事件 `oldPID=0`；runtime orphan 事件携带真实 `oldPID=71`，两类均验证 `newPID=0` 与 `pending→ok`。

## 4. 与基线对比

| 指标 | 基线 EXP-000 | EXP-004 | 本次补充 | 变化与说明 |
| --- | --- | --- | --- | --- |
| harness 单测 | - | 46 项 | 54 项通过 | 新增 8 项（事件解析/证据校验/soak 趋势/用例注册） |
| 集群级孤儿注入 | - | 未执行 | L2-13 PASS | 零引用与 runtime orphan 均自动清理，边界外不触碰，baseline 不受影响 |
| 空载长稳 | - | 未执行 | L2-14 600s PASS | 39 样本零泄漏/零重启/零 PID 变化/零 IO 失败 |
| 清理收敛耗时 | - | 单测覆盖观察/重试 | 57.17s（含稳定窗口与轮询） | 落在 `T_recover=120s` 口径内 |
| 数据与状态一致性 | B1 | 回归一致 | L2-13/L2-14 均一致 | 单 FUSE/mount/state，baseline 可读可写 |
| 残留 | 期望 0 | 回归后 0 | 结束后 Secret 空、无挂载/状态/namespace 残留 | 符合期望 |
| 生产代码/镜像 | `c67bcba7-r4` | `c67bcba7-r7` | 未变更 | 仅 harness 与文档补充 |

## 5. 观察项与残余问题

- 观察：本轮 soak 为 600s（10 分钟）空载浸泡，覆盖 30s 协调周期约 20 次；更长多小时浸泡可在后续里程碑按需复用 `L2-14`（`CSI_SOAK_DURATION`/`CSI_SOAK_INTERVAL` 可调）。
- 观察：`L2-13` 会重启 node plugin 并在独立 namespace 重建 baseline Pod，符合 B1 允许的有界中断口径。
- 未解决/后续跟进：`HealthChecker` 30s 周期与 probe 超时 goroutine 残留、P2-1（能力声明）、P2-4（热重启日志）、controller HA 均维持 EXP-004 记录，不在本次范围。

## 6. 原始报告归档

| 报告/日志 | 归档路径 | 工作区原始路径 | 说明 |
| --- | --- | --- | --- |
| L2-13 报告（MD） | `reports/L2-20261217-095757.md` | `env/reports/L2-20261217-095757.md` | 已脱敏 `<node-ip>` |
| L2-13 报告（JSON） | `reports/L2-20261217-095757.json` | `env/reports/L2-20261217-095757.json` | 含 reconciler 结构化事件证据 |
| L2-14 报告（MD） | `reports/L2-20261217-100216.md` | `env/reports/L2-20261217-100216.md` | 600s soak，已脱敏 |
| L2-14 报告（JSON） | `reports/L2-20261217-100216.json` | `env/reports/L2-20261217-100216.json` | 含 39 个 soak 样本 |
| L2-14 控制台日志 | `reports/l2-14-soak-600s-console.log` | `/tmp/l2_14_soak_600.log` | 600s soak 运行输出 |
| harness 单测日志 | `reports/test-harness-unit-exp004-supplement.log` | `/tmp/test-harness-unit-exp004b.log` | 54 tests OK |

快照目录：`env/reports/snapshots/20261217-095757/`（L2-13）、`env/reports/snapshots/20261217-100216/`（L2-14，不入 git，仅登记）。

## 7. 结论与决策

- 验收门结论：通过。补充完成 Phase 3 遗留的集群级孤儿注入与长稳 soak 验证；L2-13 证明保守协调器在稳定窗口后清理零引用状态挂载与 runtime orphan、保留引用中挂载并遵守 staging 边界，L2-14 证明 600s 空载运行无 FUSE/mount/state/PID/IO 泄漏或重启。
- 决策：保留，Phase 3 补充验证闭合；不改变生产代码与镜像。
- 回退点：`exp-csi-refactor-phase3`（`e4a4f75`）或基线 `csi-stability-savepoint-r4`；补充 tag `exp-csi-refactor-phase3-supplement`（本地，未推送）。
- 后续动作：更新 INDEX/README/roadmap/contract-inventory；更长时长 soak 与 Phase 4 前置技术验证（G-2/G-4）另行评估。
