# EXP-000：r4 重构前基线冻结

- 日期：2026-12-16
- 阶段：Phase 0 基线冻结
- 基线分支：`feature/csi-stability`
- 实验分支：`exp/csi-internal-refactor`
- commit：`da827bcce911d25cd6a0852c6d1e91f26bcc676d`
- 保存点 tag：`csi-stability-savepoint-r4`（annotated tag 指向上述 commit）
- 镜像：`127.0.0.1:5000/curvine-test/runtime:c67bcba7-r4`
- 环境：embedded 主线；单节点 k3s，Curvine master/worker 为 host-network Docker

## 1. 目的与范围

固定重构前的可回退保存点，并将已有 r4 回归报告归档入库，作为后续实验的对照基线。本实验仅包含分支/标签建立、文档与报告归档，无源码改动。

已修复且作为基线组成部分的项：P0-1、P0-3、P1-1、P1-2、P1-3；P0-2 随 P1-1 修复并在强化 L2-12 复跑确认；P2-2 部分修复。恢复契约采用 B1，`T_recover` 默认 120s。

尚未修复、留待实验处理的项：

- P1-4：`csi-plugin` 主容器重启导致 external-provisioner sidecar 因 socket 断连退出并连带重启。
- P1-5：静态 PV 非结构化 `volumeHandle` 在 `NodeUnstageVolume` 中解析失败提前返回，跳过清理并残留 FUSE/状态；节点重启后可能残留 `ref-count=0` 条目。

## 2. 分支与回退点

| 用途 | 引用 |
| --- | --- |
| 基线分支（保持不动） | `feature/csi-stability` → `da827bc` |
| 基线保存点 | tag `csi-stability-savepoint-r4` → `da827bc` |
| 实验分支 | `exp/csi-internal-refactor`（从 `da827bc` 出发） |

回退命令示例：

```bash
git switch exp/csi-internal-refactor
git reset --hard csi-stability-savepoint-r4
```

未经授权不推送实验分支或基线分支。

## 3. 基线验证结果

### 3.1 单元测试

- 命令（root 容器内，显式 GOROOT）：`go test ./pkg/csi`
- 结果：`ok github.com/curvineio/curvine-csi/pkg/csi 8.018s`（归档日志 `reports/go-test-pkg-csi-20261216.log`）

### 3.2 集群回归

| 层级/报告 | 模式 | 结果摘要 |
| --- | --- | --- |
| L0 `L0-20261216-144035.md` + 复跑 `L0-20261216-144903.md` | embedded | L0-01～L0-11 全 PASS；L0-12 为已知缺陷基线（P2-1）；L0-06 越界路径在 NodeStage 拒绝，但静态 PV 删除后 FUSE 残留作为 OBSERVE 记录（P1-5） |
| L1 `L1-20261215-175016.md` | embedded | L1-01/02/03/05/07/10/11 PASS，L1-04 FAIL(缺陷，P1-4)，standalone 用例 SKIP；L1-05/L1-07 按 B1 记录 `pod_recreated` 允许基线 |
| L2 `L2-20261216-162309.md`（强化 L2-12） | embedded | L2-12 PASS：强制命中 `node-restart`×3 与 `fuse-kill`×3，churn 无永久错误，孤儿审计仅基线 1 条 `ref-count=1`，churn FUSE/state/Pod 全 0，基线清理成功 |
| L3 `L3-20261216-145015.md` | embedded | L3-01/02/06/14 PASS（PID 接管、单 FUSE/mount、无 restage、数据与 open-fd 连续、多 mountKey 精确清理）；L3-15 OBSERVE：状态 PID 校准与状态清理 PASS，仅热重启日志/Events 缺失（P2-4） |
| E4 `E4-20261216-142937.md` | embedded | E4-00～E4-03 PASS（worker/master/master+worker 中断，FUSE 存活、无 restage、恢复 5.5–25.0s、真实 errno） |
| E4 `E4-20261216-142538.md` | embedded | E4-07 D1 PASS（后端中断期间 SIGUSR1 热重启，PID 26→96，state `fuse-pid=96`，单 FUSE/mount，`pod_recreated=false`、`restage_triggered=false`） |
| E4 `E4-20261216-142618.md` | embedded | E4-04/05/06/08 PASS（abort 后重建恢复数据 ≈1.59s、`pod_recreated=true`、`restage_triggered=true`、单一 FUSE/mount、同 cluster-id 多 fs-path 精确清理、3 轮交替无泄漏） |

其他说明：

- L2-10 节点重启用例因单节点环境阻塞 SKIP（P3-2），以 L2-11/L2-12 作为替代验证，不声称覆盖真实节点重启。
- Standalone 结果仅作为退场参考保留，不作为本重构主线验收目标。
- E4-07 D2（上游热重启触发接口）尚未补齐。

### 3.3 基线恢复与一致性指标

- 恢复门限：`T_recover` 默认 120s；基线观测：后端中断恢复 5.5–25.0s，abort 后重建恢复约 1.59s，D1 热重启 0.14s。
- 计划内热重启：同 Pod、无 restage、单 FUSE/mount/state 一致。
- B1 允许行为：FUSE abort 等故障后重建工作 Pod 可恢复，记录 `pod_recreated`；数据不丢不损坏，无重复 FUSE/挂载/状态。
- 已知待修：P1-4 sidecar 连带重启；P1-5 静态 PV 清理残留；P2-1/P2-3/P2-4 及若干 P3。

## 4. 原始报告归档

已复制入仓库的关键报告与日志（位于 `reports/`）：

| 文件 | 工作区原始路径 | 说明 |
| --- | --- | --- |
| `reports/L0-20261216-144903.md` | `project/curvine-csi/env/reports/L0-20261216-144903.md` | L0-06 修复 harness 后复跑 |
| `reports/L1-20261215-175016.md` | `project/curvine-csi/env/reports/L1-20261215-175016.md` | embedded L1 基线（含 L1-04 失败） |
| `reports/L2-20261216-162309.md` | `project/curvine-csi/env/reports/L2-20261216-162309.md` | 强化 L2-12 复跑 |
| `reports/L3-20261216-145015.md` | `project/curvine-csi/env/reports/L3-20261216-145015.md` | embedded L3 D1 复跑 |
| `reports/E4-20261216-142937.md` | `project/curvine-csi/env/reports/E4-20261216-142937.md` | E4-00～03 |
| `reports/E4-20261216-142538.md` | `project/curvine-csi/env/reports/E4-20261216-142538.md` | E4-07 |
| `reports/E4-20261216-142618.md` | `project/curvine-csi/env/reports/E4-20261216-142618.md` | E4-04/05/06/08 |
| `reports/go-test-pkg-csi-20261216.log` | `project/curvine-csi/env/reports/go-test-pkg-csi-20261216.log` | 单测通过日志 |

未复制入仓库的完整历史报告位于：`project/curvine-csi/env/reports/`（共 130 个文件，含 JSON 与日志）；对应快照位于 `project/curvine-csi/env/reports/snapshots/<run>/`。

## 5. 结论

基线已冻结并具备可追溯的提交、标签、镜像与回归证据。后续实验以本记录为对照，按 `roadmap.md` 的验收门推进，任何阶段失败均可回退到 `csi-stability-savepoint-r4`。
