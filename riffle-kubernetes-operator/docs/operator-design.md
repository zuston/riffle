# Riffle Kubernetes Operator 设计

本文对应 `riffle.io/v1alpha1` 的 Rust 实现。安装和日常操作见 [README](../README.md)。

## 1. 从一次缩容看职责边界

假设用户把 `demo` 的 Worker 数从 3 改成 1。规划器根据 StatefulSet 配置的副本数判断缩容方向，再逐个核对 Pod 身份和就绪状态。规划器分别接收以下输入。

| 输入 | 来源 | 本例 |
| --- | --- | --- |
| [DesiredCluster](../src/api.rs) | 校验后的 CR spec | 目标为 1，镜像不变。 |
| [KubernetesObservation](../src/observer.rs) | Kubernetes API | 版本 1 配置了 3 个副本。Pod 序号为 0、1、2，三个 Pod 均已 Ready。 |
| [RiffleClusterObservation](../src/observer.rs) | Coordinator 和 Worker HTTP 接口 | Coordinator 可能仍登记了 3 个 Worker。保留的 0 号能否继续接单，需要单独探测。 |
| [ObservationTime](../src/observer.rs) | Operator 时钟 | 提供本轮采样时间和当前进程的首次采样时间，供超时和静默期检查使用。 |
| [ReconcileProgress](../src/planner/mod.rs) | 从上轮 status 解码的操作进度 | 首轮为空，后续记录缩容目标、阶段及排空证据。 |

首轮计划只维护共享资源和 Coordinator，记录待下线序号并等待。下一轮确认 0 号可接单后，才能让 1、2 号停止接单。只有排空、静默期和持久化检查均通过，计划才会包含 `Shrink`。

```mermaid
flowchart TD
    CR["RiffleCluster"] --> C["Controller"]
    C -->|DesiredCluster + ReconcileProgress| P["ClusterPlanner"]
    K["Kubernetes API"] --> KO["KubernetesObserver"]
    R["Coordinator / Worker HTTP"] --> RO["RiffleObserver"]
    KO -->|KubernetesObservation| O["Observations"]
    RO -->|RiffleClusterObservation| O
    T["Operator 时钟"] -->|ObservationTime| O
    O --> P
    P -->|RiffleProbe 补读| RO
    P -->|"Next::Execute 完整计划"| E["Executor"]
    E -->|复核和条件写入| K
    E -->|Worker 管理指令| R
    E -->|执行回执| F["ReconcilePlan::finish"]
    F -->|健康指标和进度| C
    C -->|有差异才写 status| CR
```

[ClusterReconciler](../src/reconciler.rs) 负责驱动上图中的循环。规划器的三个参数为期望、[本轮观测](../src/observer.rs)和进度。两种观测并列存放，补读只能更新 Riffle 数据。拿到完整计划后才执行写入，每轮最多执行一份计划。

## 2. 文件和依赖边界

| 代码 | 责任 |
| --- | --- |
| [Controller](../src/controller.rs)、[Status](../src/status.rs) | 校验 CR 身份和 spec，处理事件、重试和去重。负责 CR JSON 与带类型的进度和结果之间的转换。 |
| [KubernetesObserver](../src/observer.rs) | 只持有 Kubernetes 资源客户端，采集工作负载、Pod 及调度事实。 |
| [RiffleObserver](../src/observer.rs) | 只持有 Riffle 管理客户端，按地址采集注册表、服务状态和排空详情。 |
| [Observations](../src/observer.rs) | 在本轮内组合两份独立观测与时间。模型不持有 CR、SDK 对象或客户端。 |
| [ClusterPlanner](../src/planner/mod.rs) | 同步函数，输入全由调用方提供。返回补读请求或有序的 `ReconcilePlan`。执行后由 `finish` 解释回执并生成 `ReconcileResult`。 |
| [WorkerPlanner](../src/planner/mod.rs) | 按场景生成动作。[扩容](../src/planner/scale_up.rs)和[日常维护](../src/planner/worker.rs)共用激活逻辑。[缩容和取消](../src/planner/scale_down.rs)、[升级和回滚](../src/planner/upgrade.rs)共用[下线检查](../src/planner/decommission.rs)。 |
| [Executor](../src/executor.rs) | 只解释计划列出的动作。写入前检查前置条件，变化时放弃当前写入。 |
| [Kubernetes 客户端](../src/clients/kubernetes.rs)、[Riffle 客户端](../src/clients/riffle.rs)、[资源渲染](../src/resources/mod.rs) | 封装 SDK、HTTP、归属和版本检查、命名及清单生成。 |

观测和执行共用底层客户端和 ServiceAccount。规划代码没有网络调用、Kubernetes SDK 类型或系统时钟依赖。修改权限时检查 [Role](../deploy/operator.yaml)。

## 3. 事件如何进入调谐

1. 在 Operator 所在的 namespace 监听 `RiffleCluster`。创建、更新、初次列举和重新同步都可能把对象放入队列。Pod、StatefulSet 和 K8s `Event` 没有独立的 Watch。
2. 取出通知后按名称重新 GET 最新 CR。对象已经消失、正在删除，或同名对象 UID 已改变时，忽略这条旧通知。
3. 正常结束或出错后约 5 秒重试。子资源就绪、心跳和排空进度靠后续调谐发现。控制器按 CR UID 记录自身写回 status 的版本和时间，5 秒内忽略该版本的重复通知。去重信息不进入规划器。
4. `kubectl scale rifflecluster/demo --replicas=1` 通过 [scale 子资源](../deploy/crd.yaml) 更新 `spec.worker.replicas`。当前实现由调用方决定目标副本数，不根据负载计算副本数。

## 4. 两类观测在哪里汇合

### 4.1 Kubernetes 资源观测

[KubernetesObservation](../src/observer.rs) 回答集群部署了哪些实例、哪些实例已就绪。CR 的 spec 提供期望，status 提供可恢复的进度，两者均由控制器单独解码。

| 字段 | 来源和含义 |
| --- | --- |
| `coordinator` | `CoordinatorWorkload` 记录 Coordinator StatefulSet 的 Ready 副本数。未达到期望时，按归属查找 Pod 调度失败原因。 |
| `worker_revisions` | [版本转换](../src/clients/kubernetes.rs) 从每个 Worker StatefulSet 提取 `WorkerRevision`，包含版本号、UID、名称、镜像、配置副本数和删除标记。 |
| `worker_pods` | [Pod 转换](../src/clients/kubernetes.rs) 核对控制器 UID、种类和名称，提取 `WorkerPod` 的版本 UID、序号、实例 UID、就绪 IP、重启次数、启动历史和调度结果。 |

无关 Pod 不进入清单。已知版本下的异常名称、缺失 UID，或当前 CR 仍管理旧版 Coordinator Deployment，都会阻塞本轮写入。只有 Ready、未删除且 IP 可解析的 Worker 才有就绪 IP。Kubernetes 观测不推断 Worker 是否注册或可接单。

### 4.2 Riffle 服务观测

[RiffleClusterObservation](../src/observer.rs) 保存服务报告的事实。采集入口接收 Coordinator 地址或 Worker IP，无需访问 Pod、StatefulSet 或 CR。

| 字段 | 来源和含义 |
| --- | --- |
| `registrations` | 并行调用各 Coordinator 的 `GET /workers`，逐份保留注册状态、可用标记、标签及心跳年龄。[HTTP 客户端](../src/clients/riffle.rs) 校验 Worker ID 的地址及端口后按 IP 建表。空表和请求失败可以区分。 |
| `worker_states` | Worker 的 `GET /admin?get_state`。按 IP 保存本轮状态或查询错误，允许与 Coordinator 的注册状态不一致。 |
| `decommission_statuses` | 待下线 Worker 的 `GET /admin?get_state=detail`，旧接口返回纯文本时回退到 `GET /decommission`。区分尚未查询、查询失败和成功返回。 |

### 4.3 规划器如何对照两类事实

[版本选择](../src/planner/mod.rs) 对照 `spec.worker.replicas` 与 `WorkerRevision.replicas` 选择扩缩容方向。[缩容](../src/planner/scale_down.rs)按 Pod 序号分组，[升级](../src/planner/upgrade.rs)按版本身份分组。两者都用 `WorkerGroups` 表示保留、下线、恢复和可跳过的实例。只有规划器会将这些实例与服务观测关联。

[worker_health](../src/planner/worker.rs) 先选出目标版本中已就绪的 Pod，再按 IP 查各个 Coordinator 的注册表。以下三种情况都假设期望副本数和 StatefulSet 配置副本数为 2，镜像不变，且没有进行中的操作。

| Kubernetes 观测 | Riffle 观测 | 规划结果 |
| --- | --- | --- |
| 2 个 Ready Pod | 两个 IP 均已注册、可接单，Worker 也确认服务正常 | 保持 2 个副本，报告 `WorkersRegistered`。 |
| 2 个 Ready Pod，Coordinator Pod 也 Ready | 所有 Coordinator 的注册表请求都失败，Worker 自报正常 | 保持 2 个副本，报告 `CoordinatorUnavailable`。 |
| 1 个 Ready Pod，另 1 个未就绪 | 注册表仍列出两个 IP | 保持 2 个副本，只计 1 个匹配注册，报告 `WaitingForWorkers`。 |

[Coordinator 判定逻辑](../src/planner/worker.rs) 根据期望配置检查排他标签和心跳。心跳允许的最大年龄为 15 秒和 3 倍 Worker 心跳间隔中的较大值。展示注册数时取各 Coordinator 单独统计的最大值。下线需要全部 Coordinator 的报告，不能拼接多个不完整的注册表来批准下线。

### 4.4 本轮的读取与执行顺序

1. [ClusterReconciler](../src/reconciler.rs) 先采集 Kubernetes 观测。已有 Worker 版本时读取 Coordinator 注册表，冷启动跳过服务请求。Operator 单独提供采样时间和进程时间标识。
2. 规划器通过 `RiffleProbe::States` 指定待查的保留组 IP，通过 `RiffleProbe::Details` 指定待查的下线组 IP。补读后重新规划，保留本轮 Kubernetes 观测。排空详情返回时刷新采样时间。
3. 收到 `Next::Execute` 后，Executor 按序执行。首次创建或升级新建版本时，本轮到创建为止。升级进度使用创建回执中的 UID。新增实例在后续观测中确认。
4. `finish` 结合执行回执生成健康指标和下轮进度。写入成功不会增加本轮观测到的 Ready 数或注册数。

两份观测没有跨系统原子性，清理前必须复核身份和意图。每轮重新读取服务状态，跨轮只恢复 CR 中的操作进度。

## 5. 决策如何产生动作

### 5.1 选择操作

优先读取 `status.scaleDown`。存在缩容计划时，先恢复或调整它，即使当前副本数已经等于新的期望值，也可能还需要恢复此前停接任务的 Worker。没有进行中的缩容计划时，按下表选择。

| 当前资源与目标 | 操作 | 对 Worker StatefulSet 的处理 |
| --- | --- | --- |
| 没有 Worker 版本，且没有遗留升级计划 | `Start` | 等所有 Coordinator 就绪后创建版本 1。已有 Worker 时允许在 Coordinator 降级期间继续观测。 |
| 单版本，同镜像，期望副本数大于当前值 | `ScaleUp` | 计划包含原版本、当前和目标副本数。 |
| 单版本，同镜像，期望副本数等于当前值 | `Maintain` | 保持副本数，修复配置漂移，按需激活实例。 |
| 单版本，同镜像，期望副本更少 | `ScaleDown` | 保持当前大小，先记录待下线 Pod 列表。 |
| 单版本，镜像改变，副本数不变 | `BeginUpgrade` | 创建下一版本，原版本继续服务。 |
| 两个版本 | `Upgrade` | 期望镜像匹配的版本成为目标，另一版本成为源。回滚时两组交换角色。 |

同时调整镜像和副本数、升级时引入第三个镜像、版本身份不一致等冲突会阻止本轮推进。Coordinator 镜像和副本数受 CRD 不可变规则约束。

### 5.2 按业务场景读代码

从 [ClusterPlanner::plan](../src/planner/mod.rs) 中的 `match operation` 进入对应场景。每轮先安排共享资源和 Coordinator 的维护，再由选中的场景追加 Worker 动作。需要补读时，规划器只返回 `Next::Observe`，本轮已列出的动作暂不执行。

| 场景 | 入口 | 关键决策 |
| --- | --- | --- |
| 首次启动 | [plan_start](../src/planner/mod.rs) | 等 Coordinator 就绪，再创建第一个 Worker 版本。 |
| 日常维护 | [plan_maintain](../src/planner/worker.rs) | 维护当前版本，调用 `activate_ready` 激活已就绪的实例。 |
| 扩容 | [plan_scale_up](../src/planner/scale_up.rs) | 增加当前版本的副本数。本轮只处理已就绪的实例，新增 Pod 在后续调谐中激活。 |
| 缩容与取消 | [plan_scale_down](../src/planner/scale_down.rs) | 恢复或记录下线序号，检查保留组能否接单。取消时恢复曾被排除的实例，正常缩容时等待允许执行 `Shrink`。 |
| 升级与回滚 | [begin_upgrade、plan_upgrade](../src/planner/upgrade.rs) | 创建新版本，按目标镜像决定两组角色。确认目标组可以独立接单后，才允许排空源组并执行 `Retire`。 |

[plan_activation](../src/planner/worker.rs) 只请求尚未采集的保留组状态。即使部分探测失败，仍可激活已确认需要激活的实例，但不能继续排空。激活后需要等下一轮观测确认服务已恢复。

[plan_decommission](../src/planner/decommission.rs) 核对所有 Coordinator 的下线组心跳，再按需补读 Worker 详情。`DecommissionProgress::advance` 负责停接、排空、静默期和清理确认。缩容和升级各自提供最终的清理动作。

[ReconcilePlan::finish](../src/planner/mod.rs) 根据执行回执生成健康状态和下一轮进度。缩容与升级各自在本场景的 `finish` 中处理命令失败和恢复阶段。

### 5.3 执行层能做哪些写入

| 动作 | 实际操作 | 限制 |
| --- | --- | --- |
| `EnsureSharedResources` / `EnsureCoordinator` | 创建或更新配置、Service、Coordinator StatefulSet | 核对命名空间、所有权和删除状态。冷启动创建 Worker 前复核 Coordinator 就绪数。 |
| `CreateRevision` / `ScaleUp` / `Maintain` | 创建或更新目标 Worker StatefulSet | 禁止原地替换镜像和普通路径减少副本。已有版本必须匹配观测时的 UID、镜像和副本数。缩容跳过这些动作。 |
| `Activate` / `Restore` | Worker `update_state=ACTIVE` / `CANCEL_DECOMMISSION` | 恢复只允许作用于明确列入恢复集合的 Worker。 |
| `Exclude` / `Decommission` | Worker `update_state=UNHEALTHY` / `DECOMMISSIONING` | 先停接新分配，等所有 Coordinator 确认后再开始排空。 |
| `Wait` | 不发送 Worker 或清理指令 | 控制器仍可写入等待原因和本轮进度。 |
| `Shrink` | PATCH 当前 StatefulSet 的 `spec.replicas` | 必须通过缩容清理复核。 |
| `Retire` | 前台删除升级源 StatefulSet | 必须通过升级清理复核。 |
| `update_status` | Controller PATCH `RiffleCluster/status` | 使用 CR 的 `resourceVersion`，只提交差异。 |

Riffle 的管理协议使用 HTTP GET 发送 `/admin?update_state=...`。虽然 HTTP 方法是 GET，这些调用仍属于写操作，只有执行层发出，并要求 Worker 返回 `OK`。Operator 不直接删除 Worker Pod。

### 5.4 Worker 数据卷

每个 Worker Pod 最多挂载一个数据卷。[Pod 模板](../src/resources/statefulset.rs)和 [Worker 配置](../src/resources/configmap.rs)共用路径 `/data/riffle`。存储方式在创建集群时确定。

| `spec.worker.storage` | `spec.worker.ephemeralVolume` | 每个 Worker 的数据卷 |
| --- | --- | --- |
| `MEMORY_LOCALFILE`（默认） | 省略 | 一个 `emptyDir` |
| `MEMORY_LOCALFILE` | 指定 `storageClassName` 和正数容量 `size` | 一个[临时 PVC](../deploy/ephemeral.yaml) |
| `MEMORY` | 省略 | 无，配置中也省略 `localfile_store` |

启用临时 PVC 时，Operator 在 Pod 模板中声明 `ephemeral.volumeClaimTemplate`，由 Kubernetes 随 Pod 创建和回收 PVC。蓝绿升级期间新旧两组 Pod 各自申请存储，需要为两组同时预留配额。

## 6. 三条业务流程

### 6.1 扩容 2 → 3

1. `WorkerOperation::select` 读取当前版本，确认镜像不变、目标数更大。
2. Executor 在原 StatefulSet 上把 `spec.replicas` 提到 3。K8s 创建序号 2 的 Pod。创建失败或尚未 Ready 时，后续调谐继续观测。
3. 新 Worker 以 `UNHEALTHY` 启动。就绪后查询状态，必要时发送 `ACTIVE`。已有 Worker 也会在这一轮重新探测。
4. 后续调谐再确认服务状态和注册数。正常情况下 `WORKERS`、`REGISTERED` 都到达 `3/3`，所有 Coordinator 都能服务时进入 `Ready`。

### 6.2 缩容 3 → 1

下表中的每一行可能持续多轮。首次进入 `Cleaning` 仍保留原来的 3 个副本。

| 阶段 | 观测与决策 | 这一阶段允许的操作 |
| --- | --- | --- |
| `Preparing` | 根据序号确定保留 0，下线 1 和 2。记录 StatefulSet UID、起止副本数、最低下线序号、目标列表和开始时间。 | 首轮只持久化缩容计划。 |
| `Preparing` / `Restoring` | 所有保留 Worker 需处于服务状态，在每个 Coordinator 都有新鲜的 ACTIVE 心跳，且每个 Coordinator 至少能向其中一个分配新任务。 | 必要时激活或恢复保留组。 |
| `Switching` | 每个 Coordinator 都要看到待下线组的新鲜心跳。 | 向仍在服务的 1、2 发送 `UNHEALTHY`，等待所有 Coordinator 确认它们已停止接收新分配。 |
| `Decommissioning` | 确认排除后开始排空。现有应用仍可读取存量数据。 | 发送 `DECOMMISSIONING`，采集应用数、在途请求和读写计数。 |
| `Cleaning` | 排空完成且静默期满足。先把阶段和指纹持久化。 | 后续调谐再次验证后才 PATCH 到 1，等待 Pod 1、2 消失，再清除 `status.scaleDown`。 |

在 `Cleaning` 之前把目标从 1 调回 2，原来的 1 号 Worker 进入恢复集合，2 号继续下线。调回 3 时恢复整个原组。调到 4 时先恢复原组、清除缩容计划，再按普通扩容创建第 4 个副本。改变目标会生成新计划，重新计时。缩容默认超时 1 天，超时进入 `Paused` 并保留副本。

### 6.3 蓝绿升级与回滚

升级时保持 Worker 副本数固定。以 `demo-worker` 升级到 `demo-worker-r2` 为例，调度资源需能同时容纳两个完整版本。

1. **Provisioning** 创建目标 StatefulSet，等待新组所有 Pod Ready，且每个 Coordinator 都报告新组全部 Worker 的新鲜注册。允许已注册但未激活的 Worker 接收激活指令。
2. **切换前检查** 等所有新 Worker 都已激活，在每个 Coordinator 上都可用，并且每个 Coordinator 都能向新组分配任务。旧组不能计入新组的可用性。旧组所有 Pod 也必须能核实身份或满足可跳过条件。
3. **Switching 和 Decommissioning** 复用缩容的停接、排空和静默检查，作用范围是整个源版本。升级默认启动超时 30 分钟，进入排空流程后使用独立的 1 天超时。超时进入 `Paused`。
4. **Cleaning** 在后续调谐中复核两组版本及 CR 后，删除源 StatefulSet，等待删除完成。目标版本继续服务，Coordinator 地址保持不变。
5. **回滚** 在清理开始前将镜像改回原镜像。规划器交换源和目标，优先恢复原版本，确认其可用后再排空替代版本。只允许跳过有证据表明 Worker 容器从未启动的 Pending Pod，例如镜像拉取失败且没有重启或终止记录的 Pod。

缩容与升级都通过 [DecommissionProgress](../src/planner/decommission.rs) 判断排空。两者不同的部分是保留组的可用性要求、下线对象的选择和最后的 K8s 操作。

## 7. 删除前为什么必须再读一次

一次快照可以说明当时观察到什么。读完快照后，用户可能撤销缩容，Pod 可能重建，Worker 也可能重新产生流量。清理需要依次满足以下三层检查。

### 7.1 业务状态连续满足条件

- 所有 Coordinator 的新鲜报告都确认待下线 Worker 已排除且状态为 `DECOMMISSIONED`。
- 所有待下线 Worker 的详情都已返回，状态为 `DECOMMISSIONED`，`active_applications` 和 `inflight_requests` 都为 0，且 `safe_to_delete=true`。后者由 [ServerStateManager](../../riffle-server/src/server_state_manager.rs) 判断，包含待落盘事件已清空等条件。
- 读写字节累计值在静默期内保持不变。默认静默期为 1 分钟，可分别通过 `scaleDown.decommissionStablePeriod` 和 `upgrade.decommissionStablePeriod` 调整。
- 进程标识、保留组与下线组的身份、跳过的 Pod UID 和读写计数共同生成指纹。指纹变化、时间倒退、采样间隔超过 30 秒或检查中断都会重新开始静默计时。

### 7.2 先持久化意图，再执行清理

```mermaid
sequenceDiagram
    participant P as WorkerPlanner
    participant C as Controller
    participant E as Executor
    participant K as K8s API
    P-->>C: 首次满足条件，返回 Wait 和 Cleaning 进度
    C->>K: 写入 status 中的 Cleaning 和指纹
    Note over P,K: 下一轮重新获取快照并重复业务检查
    P-->>E: Shrink 或 Retire
    E->>K: 重新 LIST Pod，核对分组和身份
    E->>K: GET 相关 StatefulSet，核对版本并获取 resourceVersion
    E->>K: GET 最新 CR，核对身份、目标和已持久化的指纹
    alt 复核全部通过
        E->>K: 条件 PATCH 副本数或条件 DELETE 源版本
    else 发现变化或无法验证
        E-->>P: 放弃本次清理，返回错误或待复查结果
    end
```

[ClusterResourceClient](../src/clients/kubernetes.rs) 先验证 StatefulSet 所有权、UID、版本、镜像、副本数和删除标记。再检查 CR 的 UID、generation、删除标记及本次操作对应的 status。缩容要求目标副本数与原计划匹配。升级要求源与目标 UID 不同、两组身份匹配且目标镜像仍是用户期望的镜像。

### 7.3 写入使用独立的并发保护

| 写操作 | 保护措施 |
| --- | --- |
| 常规子资源创建和更新 | GET 返回 404 后执行 CREATE，避免接管并发创建的对象。已存在时检查所有权、终止状态和 `resourceVersion`，再执行 Server-Side Apply。 |
| 缩容 | 校验合法副本范围和清理凭据，使用刚读到的 StatefulSet `resourceVersion` 做 Merge Patch。 |
| 退役旧版本 | 分别检查源和目标版本。对源执行带 UID 和 `resourceVersion` 前置条件的前台删除。 |
| CR status | 按本轮读取的 CR `resourceVersion` 更新。冲突后由下一轮重新读取。 |

这些检查能拦截已观察到的变化，并保护被写入的单个对象。K8s 和 Riffle 之间没有跨对象事务，最后一次检查和实际写入之间仍有时间窗口。直接修改 StatefulSet 或手动删除 Pod 会绕过业务排空流程。

## 8. 故障恢复与排查

恢复所需的操作计划保存在 `status.scaleDown` 和 `status.upgrade`，包括版本身份、目标、阶段、时间和排空证据。Worker 服务状态只在当轮有效。Operator 重启后从 CR 恢复计划，重新探测并重新计算静默期。

| 现象 | 行为与排查重点 |
| --- | --- |
| `Pending` / `Degraded` | 对照 Coordinator 就绪数、Worker Ready 数和注册数。仅部分 Coordinator 拥有完整可用的注册表时可能显示 Degraded，清理仍需要全部 Coordinator 的报告。 |
| `Preparing` / `Provisioning` 持续不变 | 检查调度、保留组或新组的注册、心跳及排他标签。Worker 不可达或身份不完整时保留原资源。 |
| `Switching` / `Decommissioning` 持续不变 | 检查所有 Coordinator 对下线组的报告、剩余应用注册数、在途请求、落盘状态和计数变化。 |
| 缩容 PATCH 结果不确定 | 保持 `Cleaning`，清空静默证据。下一轮先读实际副本数。已缩小时只等 Pod 消失，否则重新验证。 |
| `Paused` | 超时不触发强制删除。排查原因后延长对应超时，或在允许阶段恢复原目标。 |
| `Blocked` | 检查 spec、资源归属、并发操作和遗留部署。保留已有操作进度，清空连续静默证据。 |

操作进度和阻塞原因写入 `status.conditions`，控制器错误输出到标准错误。排查时先确认 `status.observedGeneration` 已跟上 `metadata.generation`，再看进度。以 README 设置的 namespace 和集群为例，以下命令只读。

```sh
riffle_kubectl get rifflecluster "$CLUSTER" -o json | jq '{
  generation: .metadata.generation, observed: .status.observedGeneration,
  desired: .spec.worker.replicas, phase: .status.phase,
  display: .status.display, scaleDown: .status.scaleDown,
  upgrade: .status.upgrade, conditions: .status.conditions
}'
riffle_kubectl get sts,pods -l "app.kubernetes.io/instance=$CLUSTER" -L riffle.io/revision
```

## 9. 如何验证和扩展

从仓库根目录运行 `make -C riffle-kubernetes-operator check`，执行格式检查、Clippy 和构建。以下行为需要单独验证。

| 改动位置 | 应验证的行为 |
| --- | --- |
| [Pod 转换](../src/clients/kubernetes.rs) | Ready 与删除标记、UID、重启次数、从未启动的判定。 |
| [Worker 存储](../src/resources/statefulset.rs) | 检查三种存储模式下的数据卷、挂载路径和 Worker TOML 一致，拒绝无效容量和冲突配置。 |
| [集群规划](../src/planner/mod.rs) | 固定一种观测，只改变另一种，直接检查动作、补读范围和健康结果。 |
| [注册判定](../src/planner/worker.rs) | 对同一份注册表应用不同的心跳与标签配置，验证报告缺失时禁止清理。 |
| [缩容](../src/planner/scale_down.rs) 和 [升级](../src/planner/upgrade.rs) | 用指定采样时间和执行回执回放多轮 status，验证取消、回滚、静默期重置、超时和故障恢复。 |
| [Kubernetes API](../src/clients/kubernetes.rs) | 核对 PATCH 请求、`resourceVersion`、身份变化和清理凭据。 |
| [HTTP 协议](../src/clients/riffle.rs) | 检查 ID 与端口校验、命令参数、响应确认和部分 Coordinator 故障。 |
| 独立 K8s 集群 | 验证扩容、缩容时原副本保留到排空完成、升级双组共存、清理与回滚后的实际 StatefulSet 和 Pod UID。 |

后续若要新增一项下线条件，例如检查新的 Worker 业务计数，先在 `WorkerStatus` 中增加可观测字段，再由 `DecommissionProgress::advance` 判断缺失或不满足时是否等待。若已有动作足够，执行层和 RBAC 都无需改变。只有需要新的外部操作时才扩展指令、执行器和客户端，并为该操作定义重试与并发保护。
