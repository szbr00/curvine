# CSI-only 重构架构设计

## 1. 长期判断与技术路线

curvine-csi 当前的主要脆弱点不是某个单点 bug，而是节点侧把多类职责混在同一组函数和共享状态里：

- 卷身份解析（`volumeHandle` 三段式解析）与生命周期定位耦合；
- 进程管理、挂载状态、引用计数、健康检查共享内存与 Secret 状态；
- FUSE 进程、mountinfo、bind mount 与 Secret 的更新时序没有统一写者；
- 后端错误、挂载失效、进程退出和计划内热重启共用部分判断路径；
- controller 与 node 角色在启动时都初始化节点相关逻辑。

修补式补丁可以逐项缓解，但会持续增加条件分支。长期方向是**控制面与节点面职责分离、节点侧生命周期状态机化、外部存储投影兼容**。该方向不需要改变 K8s 或 Curvine 上下游，也不依赖未提供的上游能力。

## 2. 范围与非目标

### 2.1 范围内

- `pkg/csi` 内部模块划分与依赖方向；
- 节点侧卷身份、挂载键、引用、FUSE 监管、状态校准与清理；
- controller/node 初始化职责与并发模型；
- 对外错误语义在不破坏 CSI 规范前提下的明确化；
- 与既有单测、L0～L3、E4 harness 的对接。

### 2.2 非目标

- 不实现 CSI volume expansion、快照等当前未实现能力；P2-1 已由 EXP-007 决策为移除未实现的 `VolumeExpansion_OFFLINE` 声明，保留 `ControllerExpandVolume`/`NodeExpandVolume` 为 `Unimplemented`；
- 不要求工作 Pod 在同 Pod 内自动恢复（B1 口径）；
- 不改变 standalone 生命周期模型，不新增 standalone 能力；
- 不引入新的外部数据库、消息队列或常驻代理；
- 不要求修改 Curvine 后端、FUSE 参数协议或 K8s 版本；
- 不通过 fork/patch sidecar 来强求单 Pod 内 sidecar 不退出。

## 3. 上下游边界

只重构 CSI 本身时，对外保持不变的内容：

| 边界 | 固定内容 |
| --- | --- |
| PV/PVC | `volumeHandle` 格式对动态卷保持兼容；静态 PV 仍允许任意非结构化 handle |
| Secret | 名称 `curvine-csi-mount-<nodeName>`、`mounts.json` 键名及现有字段保持可被旧版本读取 |
| CSI RPC | 已实现 RPC 的参数校验、成功/失败语义与可重试判定保持兼容 |
| 挂载 | FUSE 可执行文件、命令行参数、mount key 规则、bind 源与目标路径布局保持兼容 |
| 控制面 sidecar | 现有部署拓扑不变；故障域按 controller Pod / HA 设计，不要求单 Pod 内容器独立存活 |
| 后端 | 通过既有 Curvine CLI 与 FUSE 交互，不新增后端接口依赖 |

允许在后置阶段新增“只被新版本读取”的可选字段，但必须保证旧版本可忽略、新版本在字段缺失时可降级恢复；是否引入节点本地 journal 必须单独做回滚与一致性验证。

## 4. 目标分层

```
CSI RPC (identity / controller / node)
        │
        ├── controller service ──► Curvine CLI adapter（无节点依赖，可懒初始化 node service）
        │
        └── node service
                ├── Volume Lifecycle (Stage / Publish / Unpublish / Unstage)
                │       └── per-mount coordinator（单写者，按 mountKey 串行）
                ├── Mount Repository（精确 volumeID 查找、引用、挂载键）
                ├── Fuse Supervisor（进程身份、启动/接管/停止、挂载活性）
                ├── Reconciler / GC（保守对账与清理，独立于 RPC 快路径）
                └── Adapters：Secret、Kubelet paths、mountinfo/proc、PV client
```

依赖方向固定为外层适配器依赖领域接口，领域层不直接调用 Kubernetes client、exec 或读 `/proc`，便于用纯单测覆盖状态迁移与故障序列。

## 5. 关键设计

### 5.1 不透明卷身份与精确查找

- `volumeID` 是 CSI 侧的不透明字符串，生命周期查找一律先按原始 `volumeID` 精确匹配。
- `ParseVolumeHandle` 只作为动态卷创建/兼容路径的辅助手段，不得在精确查找之前作为 `Unstage` 的前置条件。
- 静态 PV 的任意 handle：已登记则精确清理；未登记则幂等成功，不猜测、不误删其他挂载。
- 引用登记覆盖完整生命周期：至少保证 `Stage` 成功后在 `Unstage` 前可被定位；`Publish` 引用与 `Stage` 内部引用在投影到 Secret 时保持与现有字段兼容，避免对外可见引用计数语义漂移。

### 5.2 挂载键与 per-mount 单写者

- 物理挂载身份由 mount key / `mnt-path` 决定；所有状态变更（创建、接管、restage、停止、引用增减）通过同一挂载键的协调器串行化。
- 锁粒度到挂载键，避免同 cluster-id 不同 fs-path 的误命中，也避免全局锁影响多卷并发。
- RPC 快路径只做必要的校验与状态迁移；耗时或可重试工作不长期持锁。
- 多副本/多进程假设按单节点单活节点插件设计；若存在短暂双实例，以节点侧保守单写者锁 + 挂载/进程实测校验避免互相破坏。

### 5.3 FuseSupervisor 与真实状态校准

- 进程身份使用 `PID + 启动时间 + cmdline + 挂载点`，不只用 PID 或 argv 子串。
- 启动、复用、接管、停止都通过 Supervisor；HealthChecker 只在确认挂载失效后触发恢复，不因 Secret 中 PID 暂未同步而误清理。
- 挂载活性判定与后端健康分离：
  - mountinfo 缺失、挂载不可达的确定性失效（如 `ENOTCONN`/`ENOENT`/`EBADF`）才触发清理/restage；
  - `EIO`、超时、后端暂态不可用保留复用并返回可重试错误，不做破坏性清理。
- 计划内 `SIGUSR1`：保留交接宽限期，识别同挂载键、同参数的后继进程并接管为唯一活实例，校验单 mount 后同步状态；旧进程退出不误清有效挂载。

### 5.4 状态权威与投影

分两步走，降低一次性改写风险：

1. **第一阶段（推荐先落地）**：保持 Secret 作为对外兼容状态载体与同步权威；领域层通过 repository 接口读写，先引入快照、校验和与单写者，避免直接散落修改。
2. **后置第二阶段（需单独 gate）**：节点本地持久状态（journal/cache）作为进程内权威或写前日志，Secret 作为兼容投影。必须解决：
   - 写本地成功、写 Secret 失败时重启如何收敛；
   - Secret 被外部修改或双写冲突时的合并/回滚；
   - 降级回旧版本时的可读性与孤儿清理。

### 5.5 保守 Reconciler / GC

- 协调器只处理可证明的孤儿：无引用、无 PV 绑定且可重试清理的条件同时满足。
- 清理失败保留所有权并在下一轮重试，不通过返回成功来丢弃清理责任。
- 不因 Secret 暂时不可见、单次探测超时或后端 EIO 触发删除；不主动深 stat 后端目录来判活。
- 协调器与 RPC 共享 per-mount 串行化，不与进行中的 Stage/Publish 竞态。

### 5.6 错误语义与幂等

- 清理路径中真实失败（卸载失败、状态持久化失败、进程无法停止）必须返回可重试错误，不能静默成功。
- 仅当目标资源已不存在或已处于目标状态时幂等返回成功。
- RPC 入口增加 panic 恢复与明确错误映射，避免单个异常请求导致整个 node 插件退出，从而放大为 control-plane 连带故障。
- 所有写操作可安全重试；重试不得增加重复引用、重复 FUSE 或重复挂载。

### 5.7 controller / node 角色隔离

- `NewDriver` 按角色懒初始化服务：controller 路径不得触碰节点状态、节点挂载目录或 `InvalidateFusePIDs`。
- controller 继续通过 Curvine CLI 完成 Create/Delete，不依赖宿主 FUSE 与特权挂载，为后续 controller HA/独立部署保留清晰边界。
- 节点 sidecar 断连退出属于 CI 生态既定行为，长期通过 controller 多副本、leader election、PDB 与滚动更新承接，而不是要求单 Pod 内所有容器同生共死。

## 6. P1-4 / P1-5 与架构的关系

- **P1-5** 是不透明卷身份原则的直接落点：先精确查找、解析仅作 fallback；补齐 Stage 成功后的引用登记与清理收敛。属于低风险第一批改动。
- **P1-4** 是故障域与验收口径问题：sidecar v1.6.0/v5.0.1 均会在 CSI socket 断连时退出，升级只解决版本漂移，不实现零重启。通过版本对齐 + controller HA/部署收敛 + 调整 L1-04 验收口径处理，不通过修改 CSI 内部去规避 sidecar 行为（EXP-002 已完成 v5.0.1 对齐、移除 attacher 与 L1-04 新口径；controller HA 因 G-5 暂缓）。

## 7. 实施前必须验证的技术前提（Go/No-Go）

| 编号 | 前提 | 失败时的处理 |
| --- | --- | --- |
| G-1 | 节点侧单写者锁/串行化在容器重启、短时双实例下确实生效 | 不进入 per-mount actor 大改，先退化为进程内锁并延长保守期 |
| G-2 | hostPath 下挂载与 Secret 投影的传播时序可被观测并满足 T_recover | 保留同步 Secret 权威，放弃异步投影 |
| G-3 | 区分 EIO/超时与 mount stale 的探针在真实环境可复现 | 维持现有错误分类，不扩大自动清理范围 |
| G-4 | 状态迁移与状态丢失场景（Secret 更新失败/陈旧读）均有确定收敛路径 | 暂不引入本地 journal，只做单写者与幂等 |
| G-5 | controller 拆分/HA 所需 RBAC、leader election、镜像版本可落地 | 仅做懒初始化与版本对齐，不改部署拓扑 |
| G-6 | 节点重启场景可被测试或被明确隔离替代验证（L2-10 环境缺口） | 以 L2-11/L2-12 作为替代门，不声称已覆盖真实节点重启 |

## 8. 设计原则

1. 先让状态转换可证明，再谈异步和性能优化。
2. 对外 Secret/PV/挂载布局兼容优先于内部实现整洁。
3. 任何清理都必须可归因、可重试、可观测；宁可保留引用重试，不误删。
4. 后端故障与 CSI 自身故障分开处理；恢复能力不等于自动重建一切。
5. 每个阶段可独立合回或回退，不把多个高风险变更绑在一次实验里。
