# 实验总索引

> 只追加；按时间倒序或正序均可，但不得删除历史记录。

| 实验编号 | 日期 | 阶段 | 基线 | 分支/commit | 镜像 | 结果 | 决策 | 记录 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| EXP-000 | 2026-12-16 | Phase 0 基线冻结 | - | `feature/csi-stability` / `da827bc` | `127.0.0.1:5000/curvine-test/runtime:c67bcba7-r4` | 基线建立完成 | 保留为基线 | [EXP-000-baseline-r4](./runs/EXP-000-baseline-r4/README.md) |
| EXP-001 | 2026-12-16 | Phase 1a P1-5 | EXP-000 | `exp/csi-internal-refactor` / tag `exp-csi-refactor-phase1a` | `127.0.0.1:5000/curvine-test/runtime:c67bcba7-r5` | 通过（单测、L0-06/L0-11、E4-04/06） | 保留，进入 Phase 1b | [EXP-001-p1-5-static-pv-cleanup](./runs/EXP-001-p1-5-static-pv-cleanup/README.md) |
| EXP-002 | 2026-12-16 | Phase 1b P1-4 | EXP-000 / EXP-001 | `exp/csi-internal-refactor` / tag `exp-csi-refactor-phase1b` | `c67bcba7-r5` + provisioner v5.0.1 | 通过（46 harness 单测、L1-01～L1-04、L1-11） | 保留，进入 Phase 2 | [EXP-002-p1-4-sidecar-alignment-l1-04](./runs/EXP-002-p1-4-sidecar-alignment-l1-04/README.md) |
| EXP-003 | 2026-12-16 | Phase 2 低风险核心重构 | EXP-000 / EXP-001 / EXP-002 | `exp/csi-internal-refactor` / tag `exp-csi-refactor-phase2` | `127.0.0.1:5000/curvine-test/runtime:c67bcba7-r6` | 通过（23 个新增单测、L0/L1/L2-12/L3 子集/E4-00～08，内嵌基线与并发改善） | 保留，进入 Phase 3 | [EXP-003-low-risk-core-refactor](./runs/EXP-003-low-risk-core-refactor/README.md) |
| EXP-004 | 2026-12-17 | Phase 3 保守 Reconciler | EXP-000 / EXP-003 | `exp/csi-internal-refactor` / tag `exp-csi-refactor-phase3`（代码 `6e0a631`） | `127.0.0.1:5000/curvine-test/runtime:c67bcba7-r7` | 通过（18 个新增单测与 -race、L0/L1/L2-12/L2-01/02/L3 子集/E4-00～08、基线项不变） | 保留，Phase 4 为有条件探索 | [EXP-004-conservative-reconciler](./runs/EXP-004-conservative-reconciler/README.md) |
| EXP-004S | 2026-12-17 | Phase 3 补充：集群孤儿注入与 soak | EXP-000 / EXP-004 | `exp/csi-internal-refactor` / 基于 `e4a4f75` + 补充记录提交 / tag `exp-csi-refactor-phase3-supplement` | 未变更（`c67bcba7-r7`） | 通过（54 harness 单测、L2-13 集群孤儿注入 PASS、L2-14 600s 空载 soak PASS） | 保留，闭合 Phase 3 遗留验证 | [EXP-004-conservative-reconciler/supplement-cluster-soak](./runs/EXP-004-conservative-reconciler/supplement-cluster-soak/README.md) |
| EXP-004M | 2026-12-17 | Phase 3 合并前：Helm 打包部署与全量回归 | EXP-000 / EXP-004 / EXP-004S | `exp/csi-internal-refactor` / 代码 `6e0a631` / tag `exp-csi-refactor-phase3-merge-gate`（本地，未推送） | `127.0.0.1:5000/curvine-test/runtime:c67bcba7-r8`；Helm chart `curvine-csi-0.2.0-alpha`，release `curvine-csi` | 通过（镜像/Helm 打包安装、54 harness 单测、Go 单测、L0/L1/L2/L3/E4 全量回归与基线一致，L2-13/L2-14 PASS） | 保留，作为合并前门禁记录 | [EXP-004-conservative-reconciler/merge-gate-helm-regression](./runs/EXP-004-conservative-reconciler/merge-gate-helm-regression/README.md) |
| EXP-005 | 有条件探索 | Phase 4 可选异步/journal | 最近通过阶段 | `exp/csi-internal-refactor` | - | - | - | - |
