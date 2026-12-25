> - **Purpose**: Normative backend, object-ownership, execution, and protocol specification (single source of truth for Host semantics).
> - **Baseline**: `0.26.13` · **Updated**: `2026-12-25`
> - **Update when**: Changing any protocol schema, ownership boundary, Turn/delegation/tree rule, persistence semantics, or acceptance invariant. Keep operational config details in `docs/guide.md`.

**设计基线：v4.11.22｜2026-12-03。** Host 管理自身与直属对象，其他 Host 的连接与调用归工具。对象按直接归属标识，会话内操作复用已有 Session 调用上下文；普通消息正文仅为 text。异步委派采用 DSH 模式：启动工具返回受理事实后结束，子 Session 独立执行，最终结果作为新消息通知原直接父方。主会话与委派子会话遵循统一的权威运行生命周期状态 `SessionStatus`（`idle`／`running`／`waiting_input`／`paused`／`compacting`／`blocked`／`closing`／`closed`）与正交的 `last_outcome`（`completed`／`failed`／`cancelled`）：每轮 Turn 结束后会话回到 `idle` 并保留完整上下文，随时可接受后续消息；仅显式关闭（`closed`）或内存 LRU 回收（`released`）后不可再投递。SessionController 通过可复用的 `InputLanes` 抽象分别持有独立的 User 队列（`next_step` / `next_turn`）与 Agent 队列（`agent_next_step` / `agent_next_turn`），由既有任务唯一驱动完整 Turn，并保持人工优先消费顺序；同 workspace 的内部 Runtime 提供模型调用和工具执行原语。`MessageSource::Agent` 由 Host 权威补齐 `member`、`agent_name`、`role`、`relation` 与 `message_kind`，Agent 来源的 `Input context` 额外附带 `mode` 与 `received_at`。`AgentSummary` 与 `SessionSummary` 暴露 `role`、`status`、`last_outcome` 与双通道排队计数。模型响应结束、Turn 结束和子执行结束分别表达。核心流程保留明确的状态、交接与竞争边界；辅助接口首版提供实际对接所需的基本功能。回执、事件、状态、读取、持久记录、执行交接、配置、错误与交互共用已有身份和类型定义，各自表达对应事实。

阅读主线：先确定对象和直接所有者，再看创建、输入、执行、工具结果交接与关闭，最后核对接口、观察、错误和验收。每类规则在对应章节集中定义，接口目录只维护一份；验收章节保留用于验证这些规则的场景。

# 1. 范围与规则

## 产品范围

minicore-host 是承载多 Agent、多 Session 的后端。产品可以包含管理、存储、执行适配和客户端接入等模块；其中 Host 对象只管理自身与所属对象，并提供对外通信入口；不管理其他 Host，也不因此成为全部业务的执行者。

Host 直接管理 Agent 与 Session，SessionController 管本会话并完整驱动每个 Turn。Runtime 收入同一 Host workspace 的 `crates/host-runtime`，只提供模型调用、工具执行及共享原生数据类型。Agent 是有身份的参与者，Role 是纯角色配置，Session 是可经历多轮执行的上下文；使用层说的 subagent 不要求每次都创建一个新 Agent 实体。

| 范围 | 本版安排 |
| --- | --- |
| Host 核心 | 对象和配置管理、逐层消息接收、生命周期、存储、状态及结果读取、事件、错误、日志 |
| 实际对接 | 完成 TUI 与 Runtime 的实际对接，包含通用工具卡片和既有标准交互；60 项已列名本地资源方法，以及客户端认证、连接初始化和操作权规则一并交付 |
| 同 Host 协作 | 同 Agent 的多 Session，以及不同 Agent 之间的创建、投递、观察和控制 |
| 客户端接入 | 同进程 API、stdio、WSS；不同设备连接同一个 Host 属于本版 |
| 既有能力 | 保留模型、普通工具、历史、运行交互、上下文压缩、工作区、文件与差异读取等能力，调整归属与接口；工具按独立模块组织，首版随 Host 构建登记 |
| 后续扩展 | 无需重新编译的外置工具安装、更新与卸载按第 7 章延期；专属客户端展示、展示插件加载及需要新增特殊界面能力的工具按第 7 章延期；远程 tool/subagent 调用其他 Host 的标准接口；HTTP RPC 加 SSE 和新增独立 GUI、移动产品按需要安排；已授权的独立 minicore-web 沿用原网页界面并直接接入 Host WSS。其他 Host 的连接与调用不属于 Host 核心职责 |

首版中 Agent 与其所属 Sessions 固定在同一 Host，不做 Agent 自动迁移或故障自动接管。

原 minicore-tui 网页拆为独立 minicore-web，保留既有界面并适配 Host 原生 WSS；Host 不承载网页静态资源、旧远程协议或兼容网关。工具卡片的布局、收起展开和滚动由客户端约定，Host 只提供通用数据与事件。

本版不做旧配置、实体记录或历史的数据迁移、导入、转换、双写及迁移回退。程序读取实际支持的格式；不支持时明确报错，不自动改写旧文件。正常持久化初始化和 JSONL 历史读取继续保留。本地 Host、Agent 与内部 Runtime 随同编译、验证和发布；不保留独立 Runtime 产品或完整 AgentLoop API 的兼容承诺。外部客户端与所连接 Host 的兼容由使用者手动保证，不设计版本或能力差异协商、自动适配与降级。

## Rule：所有实现共同遵守的要求

### A. 架构归属与设计哲学

1. **严格分层归属，只管自身与直接下级。** Host 直接管理 Agent 与 Session，SessionController 管本 Session 并唯一驱动本轮模型与工具循环，Runtime 执行明确交付的单次模型调用或工具工作；Host 只关注自身与直属对象，不维护其他 Host 的地址簿、连接或路由（跨 Host 调用归工具客户端）。有生命周期的对象只保存自身 ID 与直接归属 ID，引用不嵌套整份所属对象；上层不跨层操作队列、取消 Turn、写历史或结算工具等待，下层不持有全 Host 操控权。每项配置与元数据仅归属于真正所属的一层（Host、Network、Remote、Provider、Model、Session）：凭据、连接端点、流传输方式、请求超时、自定义 Header 与出口网络仅归 Provider，多提供商天然独立并发运行；Model 只表达自身身份、上下文窗口与能力声明；Session 不持有与提供商、网络或单一适配器绑定的冗余状态。

2. **概念唯一、类型严格、契约复用。** 配置文件、内部类型、公共 RPC 接口、运行诊断与前端指令对同一概念使用唯一规范词（如 `default_reasoning`／`reasoning`、`network`、`remote`），不为同一概念保留多套同义命名，也不在同一语义域内用同一词混指不同职责。控制回执以具体回执类型区分功能（直接返回，不带冗余 `.kind` 包装与服务端回执轮询缓存），公共身份与关联在外层，`result` 按功能严格定义；事件以 `kind` 与 `data` 表达事实，查询类型已由接口确定时不重复标签；按实际类型限制必填字段与有效组合，拒绝全可选大结构。复用既有类型、校验、编解码与同构代码（如 `InputLanes`），执行产出只交新增记录，避免反复复制整份历史。普通消息正文仅为纯 `text` 字符串，Host 消息层不解释文件格式，前端与工具按纯文本约定在所属边界适配。

3. **极简正交原语，有界失败，策略留给模型与操作者。** 执行正确性、数据完整性、身份与操作权以及实时状态衔接必须严谨细化；辅助接口只提供当前客户端与工具实际需要的字段与基本查询，不做泛化管理平台或复杂筛选。优先提供少量清晰、正交的事实查询与动作原语，不为低概率边界竞态或窄场景引入隐性状态机、多态续接协议、冗余覆盖层或重复选择器；成员查询全量返回实时状态，消息投递不按内部生命周期强行分叉，业务策略与续接决策留给模型或操作者。上游错误统一有界重试后直接停止，不设自动暂停、静默降级或复杂补偿机制；权限与审批控制保持极简正交（如 `ask`／`auto`）。

4. **不背历史兼容包袱，严守有效数据安全。** 配置、内部模型与公共协议演进以当前正确设计为唯一标准，不保留旧字段别名、废弃变体或历史过渡加载／双写／迁移路径，不再需要的结构随版本直接清理，不支持的格式明确报错；但绝不破坏或误改写有效已持久化的历史会话数据。

### B. 调用、执行与事实语义

5. **标准接口逐层交接，复用调用上下文。** 普通业务输入统一使用 `message.send`，Host 按稳定 SessionId 直接定位 SessionController，跨 Agent 调用遵守同一绑定校验。同进程使用普通调用，应用启动入口以窄接口装配共享能力，不强要求每层独立进程、actor 或序列化。直接调用标准接口投递，不内置防重、自动补投或可靠投递机制。会话内访问 Turn／ToolCall 复用已有 Session 调用上下文，多 Session 上下文可并存，上下文只封装定位信息，不授予操作权、不延长实体寿命，也不设服务端“当前 Session”。 新增客户端业务接口须在协议清单登记唯一方法名及权限类别，定义请求与结果类型，并在共用操作表绑定同一分层实现；stdio 与 WSS 共用分发，内嵌客户端复用同一操作，不按传输复制业务逻辑。交付前须验证 WSS 的实际调用及适用的权限边界，不能只测同进程入口。纯内部辅助函数和可信本地进程／连接控制不因 Rust 可见性而加入远端接口。

6. **单会话单 Turn，双通道隔离且人工优先。** 每 Session 最多一个活动 Turn；启动调用只完成启动受理即返回，独立子执行不阻塞父 Turn，子完成通知可驱动后续模型请求或新 Turn。User 队列（`next_step`／`next_turn`）与 Agent 队列（`agent_next_step`／`agent_next_turn`）基于同一 `InputLanes` 抽象独立维护，队列内按接受顺序排列，消费保持人工优先且 `next_step` 先于 `next_turn`；Agent 间协作消息默认走 `steer`。取消、关闭和根委派范围收尾各有明确作用域，不以同名 `final` 混淆不同结束事实。

7. **每项已接受工作都有明确所有者。** 状态短时串行修改；耗时工作先登记、锁外执行、返回后核对原关联并提交。上层不持锁等待下层；调用者断线或不再等待不撤销已接受工作，只有明确交接才能转移责任，旧完成和旧取消不得作用于新执行。

8. **事实分段表达，度量锚定真实上游值。** 接受、完成、交付、保存与可读性严格区分（`accepted` 不代表执行完成，启动 ToolCall 完成不代表子任务完成，父模型 `final` 不代表委派范围结束，可读回不代表 `persisted`，不合成单一 `success`）；`operation_id` 与 `MessageId` 只用于关联，不提供重复请求只执行一次的保证。组合动作逐层委托、按阶段如实回报，部分成功不自动回滚、重建或重发，汇总索引不成为第二份权威状态。统计、估算与截断均锚定真实事实：缺失值保持未知而非补 `0`；上下文压缩估算以上游真实 `usage` 锚定已知部分并单列密文重放，避免粗估放大；长程压缩锚定当前最新用户意图维度；输出截断使用确定性字节边界。

### C. 多 Agent 协作与提示词契约

9. **平等同构委派，薄封装通用能力。** 内部按直接归属分工，对外按使用意图组合标准能力：扁平 schema 的 `agent` 工具薄封装 `create`、`send`、`inspect`、`wait`、`control` 五项协作动作，创建委派成员直接携带 `member` 与首条任务 `text`；工具适配层的运行期委派范围复用 Session／Message／ToolCall 引用，不新增公开 Task 实体、Host 子任务调度表或专属传输协议。所有委派节点平等同构，仅由直接委派边定义协作关系；活动成员须由根方明确授予直属派发权限，不得向下转授；协作域内统一采用父指定的会话内唯一 `member` 寻址，支持 `parent`／`children`／`<member>` 正交单发、群发与互发。

10. **提示词前缀缓存友好，职责正交分层。** System prompt 前缀按**静态配置与边界稳定内容**组织并以 `snake_case` 标签分层（`<host_instructions>`、`<role_instructions>`、`<agent_instructions>`、`<workspace_context>`、`<session_context>`、`<subagent_protocol>`），跨轮保持稳定以命中 KV 缓存；配置信息（如 `available_agents`、`available_models`）归属静态前缀，重载与压缩的生效边界见第 2 章。动态运行态事实（如变化中的团队成员列表 `<current-team>`、子委派结果 `<delegation-result ...>`、压缩摘要 `<compaction-summary>` 与续跑提示 `<compaction-resume>`、未结算历史工具记录 `<historical-tool-call>`）采用 `kebab-case` 标签仅在请求尾部只追加（append-only）、永不回改历史前缀，其协议说明写入可见模板 `prompts/host.md`，并配合按需只读工具（`agent(inspect, target:"team")`）拉取实时成员与可用 Agent／模型目录。Role 与 Agent 指令层各自可选，互不覆盖。协作礼仪与汇报约束靠提示词引导，身份、执行与生命周期由实际所有者落实，不在内核硬编码拦截。

11. **临时执行传出结果，观察不参与结算。** `memory` 子方不保存自身 JSONL，Host 不代存结果正文；启动 ToolResult 只记录启动事实，最终结果由委派范围整理为新文本消息按实际接收顺序通知主方，不补写旧 ToolResult，必要数据交出后子方不等待主方落盘、模型阅读或 UI 确认。共享事件设施分发真实状态与流式输出，父模型不逐片接收子流正文；订阅、展示与断线均不决定业务结算或回收，读取只指向实际仍存在的数据。

### D. 生命周期、存储与安全边界

12. **扁平归属存储，持久与诊断解耦，不恢复运行现场。** Host 根目录保持扁平布局（`host.json`、`agents/<AgentId>.json`、`sessions/<SessionId>/`），业务归属以记录为准，单运行实例独占数据目录；停止、关闭与回收不隐式删除 `persistent` 历史，显式删除逐层执行且不扩大到他人结果或工作区产物。`persistent` 历史按实际消费与产生顺序在里程碑（完整模型响应、普通工具批次结束、Turn 收尾）追加并完成同步后才声明 `persisted`，不逐 token 同步。重启沿用稳定身份、更新运行编号并读取通过校验的 JSONL，不重建旧 Turn、运行态队列、工具、交互、委派范围或未完成通知。日志统一结构、只存安全诊断元信息，不保存正文且故障不阻断业务或 `memory` 回收。

13. **不设业务资源配额，仅保留防泄漏回收与安全护栏。** 不设执行名额、模型或工具调用额度、速率限流及消息／历史／正文／连接的字节或保留时长预算，不做容量预留或容量准入以阻断正常执行。仅允许对**已结束的瞬态内存残留**做有界防泄漏回收（如已完成 `memory` 子会话的全局 64 条 LRU 淘汰，绝不影响运行中任务），以及防失控安全护栏（如每个委派范围共用的活跃成员上限，仅在启动新委派时预留）。

14. **配置按确定边界生效，运行期覆盖不写盘。** Agent 的 SessionDefaults 只影响新建 Session（切换模型时可应用目标 `default_reasoning`）；已有 Session 保留自身模型配置，重载移除模型时由后续 Turn 资源解析显式报错。显式 `session.update`、`session.rebind` 的提示词变更下一 Turn 生效；后台模板重载与 `agent.update` 的继承字段在压缩后刷新，当前 Turn 保持配置与资源绑定；配置保持最小合理默认值，部分更新、显式清空与数组整体替换经整次校验和配置版本确认后提交，Host 实际变更含需重启项时整次不应用，密钥按成功发布边界生效。运行期动态覆盖（如 `remote` 监听地址覆盖、按 Provider 粒度的 `network.select`）不改写磁盘配置，对后续新绑定资源的 Turn 即时生效，已绑定的活动 Turn 继续沿用原绑定传输，不中途切换。

15. **操作权绑定当前连接。** 可信本机入口建立连接上下文，网络入口先验证 Host 密钥；没有操作连接时，第一条完成认证或可信初始化的连接取得本 Host 全部业务操作权，保持到断线、认证失效或接入句柄关闭，其他有效连接只读查看。重连一律按新连接处理，不识别原客户端实例，不设置客户端粘滞、重连凭据或主动抢占；已接受的内部工作继续由原所有者收尾。

16. **工具与客户端解耦，凭据与出站网络严格隔离。** 内置与外置工具使用统一的注册、调用与观察契约，默认与客户端形态无关，客户端提供通用展示，确实依赖客户端交互的能力须明确声明（具体扩展边界见第 7 章）。敏感凭据、代理与 CA 路径支持 `$ENV_VAR` 间接引用，严禁泄露到日志、回执、工具输出或子进程环境；出口代理、自定义 CA 与 Header 仅作用于 Provider 层模型通信（天然覆盖多 Provider 并发与子代理模型请求），本地工具（`bash`／`read`／`write`／`edit`／`apply_patch`）保持直连与凭据隔离。

上述规则及正文已明确的字段约定是实现约束；其余示意类型由工程规格补齐。参数封装、协议编码和模块划分由实施者按既定职责细化，不因接口形式或客户端展示操作新增领域对象、状态机或服务。需要改变已定行为的冲突再单独提出。

# 2. 对象身份与配置

## 对象与直接所有者

| 对象 | 直接职责 | 身份与主要数据 |
| --- | --- | --- |
| Host | 管理 Agent、Session、自身配置、共享能力、通信入口和整个 Host 的客户端操作归属；本 Host 内跨 Agent 路由 | id、host_incarnation、Agent 与 Session 注册表、有效连接上下文与当前操作连接引用；根对象没有上级 |
| Agent | 管理配置、创建准入与启停 | id、host_id、mode、名称、AgentConfig |
| Session | 由 SessionController 管理本上下文的两类输入、历史、配置、Turn、保存与收尾 | id、agent_id、mode、有效配置、next-step／next-turn 及实际结果 |
| Turn | Session 管理并完整驱动的一轮执行；按本轮固定绑定串行推进模型请求和工具批次，持有本轮未完成 ToolCalls | id、session_id、本轮输入、配置与资源绑定、工具执行及结果 |
| ToolCall | 一次标准工具调用，执行与收尾归所属 Turn；启动子代理的调用只负责启动并返回 | id、turn_id、工具名、参数、状态、输出与结果；启动回执可引用子 Session 和任务 MessageId |
| SessionRunner | 当前驱动 Session 的驻留对象；卸载后必要的会话数据仍由 SessionController 管理 | id（LoadId）、session_id、执行任务、取消信号与瞬时资源 |
| HostConfig.max_active_team_members | 每个根委派范围的活跃委派上限，含准备中的名额、不含根 Session；正整数，默认 12。新派发读取当前已成功发布的值，已预留或在途委派继续，不驱逐已有成员 |
| Role | 职责与工作方式的配置值，无运行生命周期 | name、description、instructions |
| Message 与 Input | Message 表示投递内容；Input 是 Session 已接收的队列条目 | MessageId、可信来源、目标、text、所属队列与队内顺序；Input 保留 session_id，对外沿用 MessageId |

这些是职责边界，不要求每一项成为独立进程、crate、actor 或队列。SessionController 由 Host 直接持有，沿用自己的驱动任务管理完整 Turn；Runtime 不持有独立循环任务、Session 队列或 Turn 状态机，也不决定后继模型请求或下一 Turn。Host 汇总 Agent 提供的公开状态；Host 直接定位 Session，SessionController 处理本会话。共享模型客户端、存储适配和事件设施通过窄接口使用，不建立第二份会话权威状态。

## 身份、归属与运行编号

HostId 标识承载服务，不等同设备、IP、端口或 PID；一台设备可以运行多个 Host。同一持久化 Host 重启沿用 HostId，每次启动生成新的 host_incarnation，用来区分新旧运行，不用于续接旧执行。

有生命周期的对象保存自身 id 与关联 ID：Agent.host_id、Session.agent_id（当前绑定）、Turn.session_id、ToolCall.turn_id；Host 是根对象。ID 不透明，显示名称与 ID 分开，不嵌套保存整份上级对象。归属以记录为权威，不从 ID 字符串推导；持久化目录须与归属一致，遇到不一致报告加载错误，不自动迁移目录或改写归属。ToolCall 以所属 Turn 与调用 ID 共同定位，不假定提供方的调用编号全局唯一。LoadId 只标识一次 Runner 驻留；状态版本的比较范围见“输出观察与读取”。

委派关系不改变实体所有权或目录。主 Session 可以委派给同一 Agent 或其他 Agent 的 Session；目标仍由 Host 管理。工具适配层只持有本次运行的根协作范围、直接父方和子执行关联，所有控制仍经标准接口交实际所有者执行。中间委派者结束不把后代改归其 Agent，也不把后代通知自动改投根方。

## ID 格式与生成

MiniCore 自行生成的对象 ID、运行编号、消息 ID、操作 ID 等，统一采用 20 位小写安全随机字符串，字符集为 `0123456789abcdefghjkmnpqrstvwxyz`。每位从 32 个字符中独立、均匀选择，共 100 位随机空间；不附加类型前缀、分隔符、时间戳、设备或父级编码。类型由字段名表达，归属与时间另存，不从 ID 推导排序或对象关系。

```text
9k3m7x2p5v8c4r6t0w1z
```

SDK／公共工具模块提供薄的本地 `newId()` 函数，复用成熟的安全随机实现并使用系统安全随机源；不增加 Host 发号 RPC、模型发号工具、中央发号服务或独立去重系统。直接按指定字符集生成，不先生成混合大小写再转小写，也不截短上游 ID。

对象编号由负责创建它的直接所有者生成：Host 创建 Agent 时生成 AgentId，Agent 创建 Session 时生成 SessionId，SessionController 创建 Turn 时生成 TurnId；Host 自身身份和各层运行编号由负责其初始化或启动的代码生成。重新加载持久化对象沿用原身份；消息与操作编号的调用方责任见第 6 章。

上游提供的 ToolCallId 保持原样，仍与所属 Turn 共同定位。RPC 传输编号、版本计数、队内顺序和正文游标按各自语义定义，不强制套用此格式。本文 H1、A1、S1、T1 等仅为阅读方便的示意缩写，实际存储和接口传递使用完整 ID。

## 配置形状与角色文本

下表定义配置组成与字段职责。相同设置复用实际类型；创建覆盖、已有配置更新和 Turn 绑定分别遵守明确语义。具体模型、工具和执行参数沿用现有适配定义，由工程实现列出允许修改及清空的字段。 对象表列出逻辑字段，持久化封装见第 4 章。

| 结构 | 字段及职责 |
| --- | --- |
| HostConfig.workspace_roots | 显式允许目录选择的绝对路径数组；默认空数组，不隐式开放 HOME、cwd、磁盘根或所有 Session 工作区；准备配置时规范化并验证目录，随已有 Host reload 整次发布 |
| Role | name 是角色名称，description 用于选择与说明，instructions 是角色工作约定的唯一主文本 |
| AgentConfig | role、可空 instructions 与 session_defaults；instructions 是该 Agent 的独立补充指令 |
| SessionDefaults | model、reasoning、tools、可选 workspace、execution；执行循环、压缩等默认值归 execution |
| SessionConfig | 复用 SessionDefaults 的字段类型，并包含本会话 Role 与 instructions；表示已解析的完整有效配置 |
| SessionOverrides／SessionConfigPatch | 复用允许修改字段的值类型；前者用于创建覆盖，后者用于更新已有会话 |
| AgentRecord | id、host_id、mode、config_revision，以及互斥的文件引用或独立配置；具体持久形状见第 4 章 |
| SessionRecord | id、agent_id、mode、agent_config_revision、config_revision、effective_config（本会话 Role 与执行配置）、可选 parent，以及本方历史与结果元数据 |
| TurnRecord | id、session_id，以及本轮输入、状态与结果；不因此新建独立持久化文件 |
| ToolCallRecord | id、turn_id，以及工具名、参数、状态、输出与结果；随所属会话按既定历史规则保留 |

```typescript
type AgentConfig = {
  role: Role;
  instructions: string;
  session_defaults: SessionDefaults;
};

type SessionConfig = SessionDefaults & {
  role: Role;
  instructions: string;
};
```

配置值不混入对象 ID、mode、版本或活动执行状态；这些属于相应对象记录。模型客户端、工具执行器与连接句柄由运行期绑定持有。

Role 不承载模型、工具、工作目录、Host 地址、运行历史或权限策略，也不另设一份 system_prompt。角色工作约定不被解释为访问控制。Agent 名称表示参与者身份，Role 名称表示职责；两个 Agent 可以采用同一 Role 和不同执行配置。Role 文件复用由配置目录加载器解析为同一结构；原生 AgentConfig、SessionConfig 中仍保存完整 Role 值，不建立 Role 运行服务。

原生普通模型请求依次组装 Host 指令、Session 的 `role.instructions` 与 `instructions`、工作目录、静态协作上下文、历史和本次允许取入的输入。空白指令层省略；Role 与 Agent 指令分别加标签，均非空时以 `\n\n` 连接为同一条 System 消息。顶层与委派会话的 `<workspace_context>` 都只提供工作目录，不自动注入 `AGENTS.md`；Agent 根据实际项目和任务范围主动读取适用规则。指令不反复写入历史；用户任务、同伴消息和工具结果保留各自来源、关联及顺序，临时分工作为任务输入。通过 `agent(action:"create")` 传入顶层 `instructions` 时，在目标 Agent 原有 `instructions` 之后以 `\n\n` 接续追加而不覆盖；`Role.name` 与 `Role.description` 用于 `available_agents` 能力说明，不拼入指令正文；工具声明仍由 tools 字段传递。上下文压缩使用 `HostConfig.prompts.effective_compaction()` 与 `effective_compaction_continuation()`。`host-provider` 仅复用兼容的原生 replay；异源记录回退到规范历史，不将 Responses 私有摘要带入其他协议，跨波次工具调用与结果按可移植表示降级。

原生普通请求选用内置 `agent` 工具时，`<session_context>` 包含 `host_id`、`agent_id`、`session_id`。顶层会话和 `allow_delegation:true` 的子会话还包含 `available_models` 与 `available_agents`（`agent` 选择器为文件声明的 `key` 或动态 Agent 的 `agent_id`）。委派会话另含 `delegation`（`self`、`parent`、`allow_delegation`），随后附加非空的 `<subagent_protocol>`。这些只读上下文不写入历史，不授予权限，摘要请求不添加。实时成员与目录通过 `agent(action:"inspect", target:"team")` 按需获取。

外部 Agent 的 `source` 与模型提供方的 `api` 必须使用相同的 `ExternalAgentId`（如 `agy`）。标识开放，匹配 `[a-z0-9_-]{1,64}`，拒绝保留名 `native`、`chat_completions`、`responses`。合法标识可独立于驱动注册解析；缺失驱动时仍可读取已保存的 Session 历史，但创建、派生 Session、消息入队和手动压缩均在受理前以 `SessionResourceMissing` 拒绝。

Agent 和 Session 的可选 `external_agent` 配置仅适用于外部源；更新时可整体替换或用 `null` 清空。`OrderedJsonObject` 保留外层键的编码顺序、拒绝外层重名键，语义相等比较忽略键序。应用候选配置前由对应驱动纯校验并按规范顺序编码，不解析环境变量或访问文件。持久化外部会话引用使用 `{external_agent, session_id, resume_domain?}`，其中 `external_agent` 为源标识。恢复域策略与严格进程驱动的配置检查见[进程协议](#本机进程协议与权限)。旧键 `harness` 不再接受。

AGY 独立通过 ACP 传递工作目录；支持 `systemPrompt.append` 时追加非空的 Host、Role、Agent 指令及适用的协作上下文，不拼入原生 `<workspace_context>`。Host 直接向外部驱动传递工具声明 `tool_specs`，不再把会话上下文拼入 MCP `agent` 工具描述。

mode 只规定数据是否持久化，不等同于“Turn 结束即销毁”。SessionRecord.parent 和 delegation_root 在首条委派消息实际受理时记录历史关联，供用量等历史查询使用；不改变 Session 归属，不承担恢复执行的作用。活动委派关联由工具适配层的根协作范围持有，包含原直接父 Session、实际子执行、任务消息和发起调用的引用；启动 ToolCall 返回后该关联可以继续存在，重启不从 parent 或历史重建它。

当前 Turn、队列、暂停、取消令牌和连接句柄属于运行状态，不放入可复制的 AgentConfig。日志输出、目录、级别和轮转属于应用运行配置；访问密钥属于 Host 私有接入配置，均不进入 Agent／Session 默认值。

Agent 的可变业务配置包括 Role、instructions，以及 SessionDefaults 中的 model、reasoning、tools、workspace 和已支持的 execution 参数；名称是独立可更新元数据。Agent 选择当前 Host 已配置的模型和已注册的工具，不在 AgentConfig 中安装工具、定义连接密钥或配置网络监听。ID、所属 Host 和 mode 不进入普通配置更新。模型工具的直接配置、可选来源复制及更新参数见第 7 章。

### 模型协议与基础显示元数据

每个有效模型保留 MiniCore 选择名、上游模型 ID 和能力声明。HTTP 提供商按 `chat_completions` 或 `responses` 协议绑定准确 endpoint 和凭证来源，扩展模型及外部驱动按第 7 章绑定。文件声明由引用的渠道提供连接配置。资源装配不猜测、不探测或切换 API 协议；Responses 的流传输按第 5 章选择。普通 Turn 与压缩调用复用同一模型能力；变化遵守既有完整候选校验、热更与本轮绑定规则。

`ProviderApi::uses_http()` 决定提供商是否使用 Host 的 HTTP 传输。非 HTTP 提供商拒绝配置 `network` 或 `request_timeout_ms`。`provider.list` 与 `host.config.get` 共用 `ProviderDescription`：`default_network` 和 `active_network` 均为 `Option<String>`，`request_timeout_ms` 为 `Option<u64>`。HTTP 提供商的默认网络依次取提供商配置、Host 默认、`direct`；只有显式运行期覆盖才有 `active_network`，即使与默认同名也保留。非 HTTP 提供商的三项均为 `None`。缺省项在 JSON 中省略。

目录加载器将含认证信息的 `proxy` 原值保存在私有凭据区，仅供准备出站传输。公开配置和网络描述中的字面 URL 必须去掉用户名和密码，环境变量引用仅保留引用名。程序化构造的公开网络配置若仍含代理凭据，校验失败。

Session 所有者在创建时记录 `created_at`，并维护 `last_activity_at`：它是实际接受输入或完整历史、终态、压缩等业务事实时所捕获时间的最大值；查询、订阅、token 回调与 UI 选择不推进该值。会话详情及列表提供这些真实时间与界面需要的工作区、模型、reasoning 等基本摘要，不以随机 ID、查询时间或文件修改时间代替业务活动。排序由调用方根据这些事实完成，不新增通用排序或统计接口。

会话详情及目录摘要可返回 `first_user_preview`，它是首条已接受用户来源输入的单行预览，合并空白与控制字符，最多 160 个 Unicode 字符（含截断省略号）。不使用 Agent 消息、委派结果或模型提示包装生成预览。明确设置的 `title` 独立保存；改名或清空标题不修改预览或会话身份。缺少预览的旧记录在正常读取历史时恢复，不为目录查询加载历史。

输入在实际接受边界记录原 `received_at`，延后绑定与保存不改写该时间。新 Host 历史封装在原逻辑位置旁保留所有者接受记录时的 `recorded_at`，原生 Runtime 正文保持原样；Turn 终态记录保留真实结束时间、请求次数、工具轮数和模型尝试次数。时间采用 UTC RFC3339，记录顺序仍由逻辑位置及真实关联确定，不依靠墙钟排序。元数据沿既有 Session 记录所有者与历史保存边界提交，不逐 token 写入，不建立另一份正文或结果仓库；保存失败保留原候选与真实阻塞事实。

本次新封装使用明确的存储格式版本；不支持的旧 Host 格式明确拒绝，不迁移、回填时间或补造未保存的执行事实。重启后的活动与历史显示只使用实际持久记录，不能把已排队但未保存的输入重建为旧执行。

## 创建与更新的生效边界

创建 Session 时，目标 Agent 在自己的管理边界选定一个 AgentConfig 版本，Role、Agent instructions 与默认值取自同一版本，再应用调用方明确提交且接口允许的覆盖，形成独立的有效配置并记录来源版本。跨 Agent 创建不隐式继承发送方的模型、工具、工作目录或 Role。创建工作开始后沿用已选定的配置版本，不因执行期间默认值更新而改变。 Session 的 agent_config_revision 仅记录创建来源；创建完成后持有独立有效配置，不持续继承 Agent 后续默认值。

允许通过 session.update 显式修改本 Session 有效配置中的 Role 与 instructions，沿用普通配置更新、校验与保存规则，下一 Turn 生效。当前 Turn 的所有模型请求继续使用原绑定；历史保留，Agent 默认配置和其他 Session 不变。单独修改 Role 不改变 Session 身份、归属、模型、工具或工作目录，也不授予权限。一次性分工仍作为普通任务消息，不自动改写 Role。

| 变化 | 生效范围 |
| --- | --- |
| 更新 Agent 的 Role、instructions 或 SessionDefaults | 新 Session 使用新值；已有 Session 仅在压缩成功后同步未显式覆盖的 Role 和 instructions |
| 显式更新已有 Session 的 Role、instructions 或其他允许执行配置 | 下一 Turn 使用；当前 Turn 的模型调用、重试、工具与压缩沿用原绑定 |
| 配置更新与 Turn 认领并发 | 由 SessionController 的短时串行边界裁定；先提交配置则新 Turn 用新版本，先绑定 Turn 则本轮继续旧版本 |
| Host 执行配置热更 | 成功发布后供后续资源绑定使用，已开始的 Turn 保持原配置与实际资源 |
| 移除仍被会话引用的可热更模型或工具定义 | 允许更新 Host 资源列表；当前 Turn 保留原绑定，已有会话配置不被代改；后续使用前由所属 Session 检查资源是否仍存在 |
| Host 访问密钥热更 | 属于接入变化，按“客户端接入与 TUI 对接”立即改变认证资格，不等待旧 Turn 结束 |
| 实体 mode 或归属 | 创建时确定，不通过普通更新隐式转换 |

agent.update、session.update 采用明确字段的部分更新。SessionOverrides 在创建时省略字段表示使用本次选定的 Agent 默认值；SessionConfigPatch 在更新时省略字段表示保留本 Session 当前值。提供具体值则替换对应字段，数组整体替换，空数组表示明确清空；null 仅用于允许清空的字段，清空不表示重新继承默认值。结构化字段提交完整值，确有必要的小结构单独定义更新字段，不做任意递归合并。先形成完整候选并校验字段、资源引用和支持参数，再按配置版本及适用保存规则整体提交；失败保留原有效配置。

配置准备与资源解析在状态锁外完成，返回后由直接所有者核对配置版本和必要对象状态再提交。配置版本独立于 Controller 的业务 revision，普通收件或输出不使合法配置更新失效。 Session 查询返回已提交配置及 config_revision，Turn 查询返回本轮绑定配置及其来源 Session 配置版本；二者可以不同。展示元数据和下轮执行配置的生效范围分别表达，不把更新已提交解释为当前 Turn 已切换。

## JSON 配置目录与客户端边界

Host 与内嵌 Host 的 TUI 统一使用 `--config-dir`。未提供时使用用户主目录下的 `.minicore/config`，数据默认位于 `.minicore/data`；`--config-dir` 仅覆盖配置目录，`--data-root` 仅覆盖数据目录，二者互不推导。显式相对路径按启动工作目录转为绝对路径；主目录按平台原生机制取得，不能确定必需默认路径时明确报错，不退回可执行文件目录或 cwd。TUI 将同一个已解析目录值传给 Host 的 Rust 启动接口，不拼接子进程命令或自行解析 Host 业务配置。配置目录在该 Host 实例启动时绑定，运行中不通过重载请求切换目录。初始化样例日志使用 `.minicore/logs/host.log` 的绝对路径；自定义日志位置仍由 host.json.logging 指定，不新增根目录或日志路径命令行选项。

配置声明使用 UTF-8 标准 JSON，Host、Agent 与 Role 可显式引用配置目录内的 UTF-8 Markdown 提示词；不读取旧 TOML、`agent-defaults.json`、旧单文件启动参数或旧 `MINICORE_HOME` 路径规则，不自动转换或兼容旧文件。目录管理 Host 与 Agent 的配置正文唯一保存在配置目录；数据目录只为它们保存稳定身份、来源、已应用配置摘要、版本与管理事实，不再重复保存名称、提示词、模型或 Role 正文。独立程序化 Host 和动态 Agent 没有文件声明，继续持久保存自身配置。Session 保留独立的 effective_config 和历史，不用 Session 配置反推 Agent 默认值。

| 路径 | 内容与所有者 |
| --- | --- |
| `<config-dir>/host.json` | 必须存在；包含 providers、models、工具、workspace_roots、network、remote、logging 与可选 `prompts`（`host`、`subagent`、`compaction`、`compaction_continuation` 外部 `.md` 引用） |
| `<config-dir>/extensions.json` | 可选；扩展声明与依赖见第 7 章，`ui` 由前端解释 |
| `<config-dir>/prompts/*.md` | 可选外部 UTF-8 Markdown 提示词文件（初始化默认生成 `host.md`、`subagent.md`、`compaction.md`、`compaction-continuation.md`、`roles/coding.md`） |
| `<config-dir>/agents/*.json` | 每文件一个 Agent 声明；字段为 key、name、role、可省略的 instructions 或 instructions_file、完整 session_defaults |
| `<config-dir>/roles/*.json` | 每文件一个 Role 声明；name、description 与可省略的 instructions 或 instructions_file |
| `<config-dir>/tui.json` | TUI 自行读取、校验、应用及保存的界面配置，包含 ui.theme/editor/bell |
| Web 部署目录的 `web.json` | Web 自己的界面与 Host 连接配置；不属于任何 Host 配置目录，本次不实施 Web 多 Host 界面 |

文件中的 `providers` 按名声明 `baseurl`、`api`、`api_key` 和可选 `stream`、`request_timeout_ms`。每项 `models` 声明 MiniCore 选择名 `name`、上游模型 ID `model`、`reasoning` 等能力，并以 `provider` 精确引用一个渠道。Host 在加载时展开为有效模型目录，Agent、Session 与公开模型目录仍用原选择名。基础 URL 不含方法后缀；按所选 API 追加 `/responses` 或 `/chat/completions`，不推测 `/v1`。模型密钥为字面值或整个值为 `$变量名` 的 Host 环境引用；不执行命令，密钥值不进入客户端配置查询、诊断或数据记录。

TUI 文件选择器可复用第 8 章的 `workspace.list` 取得规范路径，不读取文件正文。

Host 只读取 host.json、extensions.json、agents/roles 下的 JSON 以及这些声明显式引用的 Markdown，不解释 tui.json 或提供前端配置文件读写接口。TUI 的输入召回保存在 `<data-root>/tui/history.jsonl`，命令模板放 `<config-dir>/commands/`；不搜索旧 prompt/commands 路径。界面配置的错误与刷新不参与 Host 业务配置的校验、版本或重载。Web 独立维护其连接入口与偏好，向各 Host 查询该 Host 的实际业务状态。

Agent 声明的 `key` 在一个 Host 内唯一、非空且不含 NUL，是稳定配置标识；`name` 是可修改且不要求唯一的显示名。文件名通常与 key 一致，但重命名文件不改变实体身份。`role` 精确引用 `roles/<role>.json` 的文件 stem；只允许单个名称，不接受绝对路径、目录穿越或多处搜索。Role name 不参与文件定位。缺失的 agents/roles 目录表示没有相应声明；角色文件被引用但不存在、JSON 错误、重复 key 或非法资源声明必须明确报错，不替换角色、模型或工具。

`host.json` 的 `prompts.{host, subagent, compaction, compaction_continuation}`，以及 Agent 和 Role 的 `instructions_file` 均以配置根目录 `<config-dir>` 为起点，使用 `/` 分隔的相对 `.md` 路径（例如 `prompts/compaction.md`、`prompts/roles/coding.md`），且规范化后的目标文件必须位于配置目录内。`host.json` 的 `prompts` 仅接受文件路径引用（省略或 `null` 回退内置默认；`compaction` 与 `compaction_continuation` 文件内容不可空白，`subagent` 指向空文件视为显式禁用）；Agent 与 Role 的 `instructions_file` 与内联 `instructions` 互斥。启动与重载时原样展开 UTF-8 正文，缺失、不可读或无效时拒绝该配置。协议、动态配置与 Session 仍使用纯文本。

`crates/host-core` 的 `config` 模块承载纯 Host 配置值、目录路径解析、文件加载、Role 引用展开与初始化样例。该模块依赖现有 protocol 值类型，不依赖 Runtime、UI 或运行资源。Host 使用其结果；资源准备、对象身份、版本、回执、持久化与正式发布仍由原所有者负责。已解析候选只包含 HostConfig 及 {key,name,config:AgentConfig}，文件引用不进入 Session 或 Runtime。初始样例通过 create_new 生成，不覆盖用户文件，不包含真实凭据；默认本地工具 Agent 明确保存初始化时选定的绝对工作区。TUI 以缺少 host.json 作为首次初始化入口，空 agents/roles 目录不阻止生成缺失样例；生成后说明路径并退出，不在该次调用中启动 Host，也不声称恢复了旧配置。已有 host.json 时不因声明目录为空而注入示例 Agent。

### 文件声明 Agent 与动态 Agent

Agent owner 的运行查询以可空 `configuration_source: {key}` 表达文件管理来源，不放进可复制的 AgentConfig；存在来源即由文件管理，不保留 managed=false 状态。新 key 通过标准创建流程创建 persistent Agent 与初始 Session，不投递任务；来源 key 与 Agent 的首次记录一起保存，不能先发布一个无关联 Agent 再补写关联。已有 key 复用原 AgentId，仅更新声明配置，不重复创建初始 Session。创建与更新均按真实保存结果推进。

已保存文件来源的 Agent 必须能在本次完整候选中找到同 key 声明。声明缺失时，在启动写入或 reload 发布前明确报错；启动失败，运行中失败的 reload 保留此前有效内存配置和所有原记录，不自动解除管理、删除实体、生成替代文件或恢复旧默认值。声明文件改名但同 key 仍存在不属于缺失。版本号、摘要、现有 Session 与历史均不能替代声明正文。动态 Agent 继续使用原 memory/persistent 机制并独立保存配置；复制不复制来源 key，目录加载不清理动态 Agent。本版不新增脱离文件或配置恢复接口。

文件管理 Agent 的普通 agent.update 不允许修改 name/config；这些配置通过编辑声明并重载变更。显式 agent.delete 统一遵守既有停止、子 Session 确认范围与逐层删除规则，允许删除文件管理实体，但不修改配置目录。永久移除时，在同一运行实例中移除声明并显式完成 Agent 删除后再 reload；声明仍存在时，下次启动或 reload 会按该声明创建新实体。Agent start/stop和 Session 自身配置接口保持各自语义。TUI 不维护全局新 Agent 模板；`/agent-new <name>` 明确复制当前选中 Agent 的原生配置创建动态 Agent，不复制来源、Session 覆盖或历史。没有可选 Agent 时要求先新增 agents 文件并重载，不猜测默认模型。旧 `/agent-defaults` 流程删除。

### 启动、目录重载与部分结果

目录启动先取得数据根目录独占权，在接受客户端业务前完整读取、解析并验证候选以及已有文件 Agent 的来源完整性；Host 与文件声明 Agent 的完整配置只从本次目录解析。准备失败不改写已有身份或配置记录；合法启动沿用 HostId、AgentId、Session 与历史，日志、网络和 provider 以本次有效 HostConfig 初始化。Host 记录的文件/独立来源必须与目录/非目录构造方式匹配，不静默转换或用另一种方式恢复缺失文件。现有非目录程序化能力仍可供嵌入与测试使用，不是旧配置文件的兼容或启动回退路径。

外部 `host.reload` 请求为 `{operation_id, expected_revision}`，重读已绑定目录，不携带 candidate 或任意文件路径；`host.info` 的 `capabilities.configuration_reload` 与 `Host::reload` 共用判定：必须同时绑定配置目录和应用配置准备器，缺任一项返回 `HostMethodUnavailable`。文件读取、候选准备在锁外完成；配置操作权、版本核对、已接受工作和退出屏障沿用现有规则。先完整校验文件、引用及资源，再比较 Host 需重启项；任一需重启项变化时，本次 Host 与 Agent 变更都不应用。

重载时，网络覆盖只保留仍存在的 HTTP 提供商和仍可用的网络。保存前通过 `validate_network_overrides` 只读校验，失败时保留旧配置与覆盖，复用同一解析器也不得提前修改其状态。发布时在配置锁内重读并发完成的 `network.select`；若覆盖已变化且候选不接受新值，使用保存前已通过校验的整份覆盖。候选代激活后以不可失败的 `apply_network_overrides` 提交，并同步更新配置快照和查询所见的覆盖。

可热更时，Host 自身配置字段按原规则整份提交，然后逐层更新声明 Agent。不引入跨所有 Agent 的原子事务或补偿回滚：运行期保存失败必须保留已完成事实，`host.reload` 等待全部更新完成并直接返回终态 `HostReloadResult`（`applied`、`partially_applied`、`restart_required`、`failed`），报告各 key 的创建、更新、未变化或失败，不再有解绑结果或滞留轮询回执；新建 Agent 复用原 AgentCreateReceipt 的分阶段结果。密钥发布导致调用连接断开时，已接受的后续 owner 工作仍继续。发布后，已有 Session 保留自身原有模型设置，重载不会改写或自动迁移缺失模型的 Session；后续 Turn 绑定资源时如模型仍缺失，由所属 Session 明确返回 `SessionResourceMissing`。`HostReloadResult::PartiallyApplied` 线格式保留 `session_error: Option<Fault>` 字段，当前重载流程返回 `None`。

`host.reload` 成功应用或 Host 重启后，新 Session 使用最新提示词。重载保留已有 Session 已绑定的静态前缀，跨 Turn 复用；下一次自动或手动压缩成功后，按最新 Host 指令、所属 Agent 的 Role 与 instructions 及协作目录重建前缀。会话显式覆盖的 Role 和 instructions 分别保留，重启后再压缩也不覆盖。Role/Agent 的 `instructions` 省略使用空串，显式空串清空，`null` 拒绝；Session patch 省略保持已有值。历史和新输入按请求组装。初始化后的文件不自动监控，业务重载与 UI 设置保存相互独立。

## 资源装配与 Host 重载

ModelRef、ToolBinding、WorkspaceRef 是当前 Host 能解析的选择或绑定，不是模型客户端、工具进程或进程全局工作目录。Host 装配实际能力，Agent 与 Session 决定自己的选择；资源未配置、工具不存在、参数不支持或目录绑定无效时明确失败；启动和重载保留已有 Session 的模型设置，不做隐式迁移。校验不额外运行模型请求或业务工具来证明外部服务持续可用，执行故障仍走既定错误出口。

新 Turn 绑定前，由 SessionController 通过执行适配解析本轮所需资源。引用的模型或工具已被移除时，明确报告缺失项，不启动本轮；已经接受的输入保持 queued，启动错误按接收回执与后续状态的时间边界报告。会话原配置与历史保留，修正配置后再继续处理原输入，无需重新发送。配置引用失效不等于历史损坏；Turn 绑定时不自动改选模型或删减工具。

当前 Turn 持有确认后的配置与实际资源绑定。热更不能原地改写旧 Turn 正在使用的共享客户端或工具集合，也不能提前释放仍被使用的旧资源。工作目录按执行参数传入，不改变进程全局目录；配置更新不改历史、不移动产物、不迁移已启动工具。

host.reload 比较实际变更后分类：Host 自身配置全部可热更，且候选准备、完整校验与配置版本核对成功，才整份发布；有任一实际变更需要重启，则本次 Host 与声明 Agent 全部不应用，并指出对应项目。目录组合操作的逐对象结果遵守前节的部分结果规则。未变化的重启项不阻止其他合法重载。日志后端等只初始化一次的设施不因 reload 重新安装。密钥更新的认证失效行为在客户端章节集中定义。

对支持热更的模型和工具定义，允许从 Host 的可用资源列表移除，即使已有 Agent 或 Session 仍引用它。Host 校验自身候选配置，不以所有存量会话都已改用其他资源作为发布条件，发布后保留已有 Session 的模型与工具引用，不做自动迁移或替换。已经开始的 Turn 继续持有原绑定，旧资源在实际使用结束后释放；后续使用由所属 Session 按前述资源检查处理。需要重启的配置仍遵守整次不应用的规则。

persistent 只保存配置值、版本和资源引用；重启重新解析资源，不恢复旧客户端句柄、工具进程或 Turn 绑定。首版不引入配置深度合并、多层继承、SchedulingConfig 或模型、工具及 Session 并发额度。

例如，S1 已采用模型 A 执行；将 Agent 默认模型改为 B，只影响之后创建的 S2。再显式把 S1 更新为 B，S1 当前 Turn 仍用 A，下一 Turn 才使用 B。B 未配置或更新发生版本冲突时，保留原配置。

# 3. 生命周期与控制

## 状态归属与模式

Host、Agent、Session、Turn 各自维护自己的生命周期。Role 和配置是版本化的值，不另设运行状态机。Session 是一次工作持续使用的上下文，可以经历多个 Turn；首版不另建通用 Task 实体。运行、排队和等待由已有状态组合得到，不在各层重复维护另一份业务状态。

| 对象 | persistent | memory |
| --- | --- | --- |
| Agent | 保留身份、配置与必要元数据，没有活动 Session 时也可以保留 | 身份仅存在于当前运行；所属 Session、在途创建及直接持有的通用工作全部结清后回收 |
| Session | 按历史规则保存 JSONL；Turn 结束后可以保持 open／idle | 不保存自己的 JSONL；普通会话由持有者明确关闭，临时子会话由委派范围按完成规则释放 |
| 运行规则 | 两种模式使用相同的消息、队列、执行、查询、订阅和控制接口 | memory 可以有多个 Turn，运行中可以接收补充输入 |

首版支持 persistent Agent 下的 persistent 或 memory Session，以及 memory Agent 下的 memory Session；拒绝 memory Agent 下的 persistent Session。不静默提升模式，不支持运行中转换 mode。

创建 Agent 时，初始 Session 继承 Agent.mode；已有 Agent 下新建 Session，省略 mode 时继承目标 Agent。agent 工具为临时委派选用 memory 时由工具适配明确填入，核心不按调用来源猜测。持久化目录和重启初始化见《存储与初始化》。

## Host 生命周期

| 状态 | 行为 |
| --- | --- |
| starting | 先取得数据根目录独占使用权，再读取持久记录并逐层初始化；不接受普通业务写入 |
| running | 受理本层请求，路由到 Agent；下层继续检查自己的归属与状态 |
| draining | 拒绝新的对象创建请求、根任务入口和新委派，逐层传达排空要求；已接受工作继续，必要回复、子结果和交互回答按已登记关联及可信来源处理 |
| stopping | 封闭新的业务接收与调度，要求 Agent 逐层停止；实际所有者接手真实执行结果、完成必要数据交接、保存和资源清理，内部收尾回调继续处理 |
| stopped | 本次实例的执行与必要保存、清理均已结束，不再执行或写入，释放数据目录使用权 |

host.shutdown 仅支持 graceful、force 两种策略，均作用于本 Host，并遵守当前操作资格。force 是通过接口发起的受控停止：立即停止业务执行，再完成必要记录保存与清理后退出；复用 stopping → stopped，不新增生命周期状态。Host 接手退出并更新状态后返回当前事实，实际退出仍由 Host 跟踪至结束；具体请求与统一回执见第 6 章。普通 Turn、Session 的取消能力保持原职责。

| strategy | 行为 |
| --- | --- |
| graceful | 先进入 draining，拒绝新的对象创建请求、根输入和新委派；按原规则完成已接受的剩余工作，排空后进入 stopping，完成必要保存与资源清理后退出 |
| force | 立即进入 stopping，停止继续消费队列输入、启动新 Turn、模型请求及工具步骤，逐层中止本 Host 正在执行的工作；取得真实结束结果并完成必要保存与资源清理后退出 |

graceful 不设置 Host 排空期限，不自动切换为 force；已有模型、工具等执行仍遵守各自既定期限。待办受显式暂停或阻塞影响时，保持 draining 并反映原因，不自动解除暂停；没有剩余工作的空闲或暂停 Session 本身不阻止退出。force 可以直接选择，也可在 graceful 退出过程中明确请求，该控制入口不被原 shutdown 调用的等待阻塞。客户端调用等待超时不改变实际退出策略，必要查询、控制和收尾继续按当前状态处理。

draining 拒绝新的独立委派，不因使用新 Agent、新 Session 或复用已有 Session 而改变规则；新建空对象和新的根输入也不再接受。进入退出前已接受的队列输入、Turn、普通模型／工具步骤、子执行和必要保存继续，直至按原规则完成剩余工作。已登记工作的必要回复、子完成通知及已有交互回答仍可处理，父方可按原双队列、暂停与阻塞规则开启下一 Turn 完成收尾。退出资格由各直接所有者在实际接收边界检查，工具适配层提供可信的既有委派关联；正文或任意 in_reply_to 不能自行证明请求属于旧工作。

模型在 draining 中发起新委派时，agent 工具将明确拒绝作为普通工具结果返回，例如“Host 正在退出，未接受此子任务。”不伪造受理、不自动重试，也不一律将父 Turn 判为 failed。已有子结果可用于总结，但不能据此再次扩展委派。

force 沿 Host → Session 及实际执行所有者逐层落实中止，范围包含本 Host 的模型调用、普通工具及受管工具进程、子执行和可取消的压缩计算；不等待这些工作正常完成，也不承诺撤销已有外部副作用。Runtime 和工具沿原结束路径交出实际 partial、结果及取消或失败事实；必要的执行结果接手、数据交接、写入和同步不得随业务执行一并丢弃。同进程嵌入只停止目标 Host，不退出共享进程或关闭其他 Host 仍使用的设施；独立 Host 进程也须在必要保存与清理完成后退出。仅发出取消信号、丢弃 future 或直接杀掉 Host 进程不能代替本接口的收尾。

两种策略的退出屏障都包含已经接受的创建工作：由直接所有者明确提交或中止，保留真实部分结果，并完成实际已提交数据的必要保存；不补造成功或回滚。graceful 按原接收边界完成，force 停止后续业务步骤，进入 stopping 后不能因创建完成而启动新 Turn。只有相关执行已终止、必要结果已按原规则处置、保存确认和资源清理均已完成，且旧工作不再可能执行或写入，才能报告 stopped 并释放目录使用权。

两种策略都按既定范围保存已消费输入、实际输出、ToolResult、必要 partial 与真实结束事实，完成原保存范围的写入和同步确认；已确认记录不重复追加。force 不为保存未消费消息或子完成通知启动新 Turn、请求模型总结，也不修改已结束异步启动工具的旧 ToolResult；必要结果交接或投递终止仍由原工具和范围所有者处理。退出不扩大持久化范围，memory 不新增自身 JSONL，也不把所有 persistent Session 改成业务 closed。进入 stopping 后，必要保存失败沿既定存储 Fault 与原范围核对规则处理，保持 stopping，不伪报退出完成。退出不等待客户端收到回执、终态事件或通知；崩溃、外部强杀或断电属于非受控退出，只保证此前已确认的保存范围。重启沿用 HostId、生成新运行编号，只从有效文件初始化，不恢复旧执行、队列、等待或工具现场；初始化与文件校验规则见《存储与初始化》。

## Agent 生命周期与会话绑定

Agent 的正常路径为 creating → active → stopping → stopped；stopped 可经 start 恢复 active。最终移除经过 retiring → retired，retiring 后不再允许 start 或创建。创建确认未提交且终止时，也经清理后退役。

creating 持有在途创建登记，组合创建中暂时没有 Session 不能触发 memory 回收。active 只表示具备接收和调度资格，busy、idle、waiting 由所属 Session 汇总。stopping 封闭该 Agent 的新业务接收与调度，取消所属活动执行，保留已接受队列；stopped 拒绝普通输入和新建 Session，但保留未关闭任务的上下文。

同一 Host 运行内，agent.start 恢复 Agent 调度资格，不清除 Session 的手动暂停、执行错误或当前依赖阻塞。memory Agent 已停止但仍有未关闭任务时继续保留；放弃这些任务须明确 close。persistent Agent 可以没有任何 Session。

memory Agent 回收同时要求：创建已提交、所属 Session 全部关闭且收尾完成、没有未结清的 Session 创建、直接持有的通用工作已经完成或完成明确的所有权移交。最后一个 Session 移除、新创建的接受和 Agent 退役认领由同一个 Agent 边界裁定。Agent 完成自身收尾后，由 Host 移除其登记。

`agent.create` 同时创建初始 Session，后续消息必须明确指定 Session。Host 在 `sessions` 注册表中按稳定 `SessionId` 定位会话，Agent 归属由当前绑定确定。Agent、模型和工作区可独立选择；切换 Agent 时保留未覆盖的模型与工作区，模型不兼容时须显式选择兼容模型。

删除 Agent 默认要求 stopped 且没有仍保留的所属 Session。级联关闭或删除须明确范围，并由直接所有者逐层完成。根协作范围的执行收尾与实体目录删除分开：前者可经标准控制收尾登记的后代，后者仍只删除请求明确包含且属于本方的数据，不删除其他接收方历史或工作区产物。

## Session 生命周期与控制

Session 保存三个正交维度：

| 维度 | 状态 | 含义 |
| --- | --- | --- |
| lifecycle | open、closing、closed | 是否仍可收件和继续工作 |
| scheduling | auto、paused，并保留暂停原因 | 是否允许消费尚未绑定的输入 |
| residency | unloaded、loading、loaded、unloading | Runner 的驻留情况，不代表唯一历史上下文已被销毁 |

SessionController 管理活动 Turn、next-step 与 next-turn、交互、保存与收尾、暂停及阻塞。普通 ToolCall 归当前 Turn；独立委派归工具适配层明确持有的运行范围，不伪装为原 ToolCall 的继续执行。Session 的权威状态不复制整个委派树；范围所有者通过正常接口接收消息、查询和收尾。open、paused、loaded 可以与一个活动 Turn 同时存在。

| 操作 | 接收与执行效果 | 保留边界 |
| --- | --- | --- |
| session.load | 加载 open Session 的内存上下文或校验 persistent 历史 | 不清除显式暂停或硬阻塞；closed 不重开 |
| session.unload | 无活动 Turn、交互、压缩及待收尾工具时释放 Runner；有队列时先暂停 | Controller 保留两队列及必要上下文；有效委派通知不绑定旧 LoadId，正常加载后仍可接收 |
| session.pause | 阻止两队列的未绑定输入消费，在安全步骤边界（模型请求或工具批次前）暂停活动 Turn，并向未关闭的委派子树级联 `parent_paused` | 已发出的模型/工具步骤完成后停在安全边界；仍可收件和回答已有交互；新建委派自动继承父暂停 |
| session.resume | 校验必要历史后清除允许解除的暂停（对子孙会话清除 `parent_paused` 且保留其独立 `explicit` 暂停；直接恢复 `parent_paused` 子会话可单独放行），调度本次运行中的输入 | 不重放旧 bound 输入，不重建上次运行的队列或委派 |
| turn.cancel | 核对指定活动 Turn 后取消本轮，默认清除当时两队列的未绑定输入；keep_inbox=true 时保留 | 不自动设置 Session 暂停，不取消已独立受理的子执行；未成功认领取消不清队列；该 Turn 已在取消或收尾时不再清队列 |
| session.cancel | 取消本 Session 当时的活动执行，默认清除已有两队列；keep_inbox=true 时保留 | 不封闭收件、不自动暂停；取消后新到的 waking 输入留给下一 Turn，显式暂停仍然有效 |
| session.close | 封闭接收和新 Turn，取消自身活动并明确处置未消费输入 | 普通成员关闭只处理自身；若为根协作范围持有者，先封闭并收尾该范围再 closed |
| agent.stop | 封闭 Agent 接收与调度，处理在途创建并取消所属活动执行 | 明确使用 keep_inbox 保留约定上下文与队列；start 不清除显式暂停，范围关闭仍按实际所有者执行 |
| delete | 在关闭或停止后删除请求明确包含的数据 | 与执行取消、范围收尾及停止分开；不扩大到其他接收方数据 |

加载失败回到 unloaded 并报告原因；卸载失败报告真实驻留状态。memory 释放 Runner 后，如还允许继续，唯一必要历史仍须由 Controller 在内存中持有。persistent 历史的读取、损坏处理与保存确认见《存储与初始化》。

open → closing 在本 Session 入口内封闭新输入并固定原因。closing → closed 要求自身执行、工具及必要操作收尾，未消费输入明确处置，唯一必要结果已交给通知所有者或交付已明确终止。若本 Session 持有根协作范围，先禁止该范围新委派和通知唤醒，再经目标所有者收尾范围内子执行。中间成员的关闭不自动升级为整树关闭；等待模型阅读、主方落盘或 UI 确认不构成保留子方的理由。

closed 对两种 mode 都是终态。普通会话无论 persistent 或 memory，单次 final 都不直接关闭 Session；显式关闭后要继续工作，创建新 Session。关闭原因与既往 Turn outcome 分开，管理性 close 不改写历史执行结果。显示端如何组合状态由客户端决定。

## 普通会话、临时子会话与根协作范围

会话保留由创建它的使用范围决定，mode 只决定存储。普通 TUI／SDK 会话无论 persistent 或 memory，Turn 结束都可以保持 open／idle，直到持有者明确关闭。工具临时创建并拥有的子 Session，由委派范围依据本次执行事实主动调用标准 close；复用的普通会话不因此变成临时对象。

- 临时子执行自身已到达完成或失败／取消边界，不再有活动 Turn、未结普通工具、交互或本方必要操作。

- 自然收尾要求本次活动的 next-step、next-turn 及正在认领的输入均已处理。普通失败或 keep_inbox 取消后，如仍有保留输入，临时成员继续驻留，直到输入被处理、明确移除或显式关闭；不能只凭 failed／cancelled 或 paused 自动回收。默认取消可按已定规则清队列。

- 必要输出、实际 outcome 和关联已交给根范围的通知所有者；子方释放不等待父模型阅读、父方落盘或客户端确认。

- 通知目标仍是原直接父 Session。父方已关闭、已释放或范围正在终止时，明确结束投递，不恢复父方、不改投其他会话。

中间临时子方完成自身执行后可以释放，其已启动后代继续由原根协作范围管理，不要求中间方等待整棵树。中间方需要汇总自己的子结果时，应使用普通等待能力保持自身执行，得到所需输入后再结束；不能先释放上下文再承诺处理后来通知。该规则不恢复已释放 memory 对象。

根协作范围由工具适配层的明确持有者管理。交互式根 Session 可以在多个 Turn 之间 idle；一次性根运行若要等待整体完成，由入口反复等待根方空闲、范围内正在推进的子执行和数据交接，再检查新通知是否已触发根方继续。该等待不保留旧 Turn，也不把所有临时父方都变成长驻对象；暂停／故障的驻留成员须如实报告，不能算作成功。

输入接受、绑定和进入 closing 由同一 Session 边界裁定。接受先成立，输入按其队列规则保留和处置；closing 先成立，后来输入明确拒绝。普通会话不能因刚结束一个 Turn 就丢弃已接受通知；临时子方回收与收件也必须遵守同一先后，不按点击时间或跨设备时钟决定。

临时子方的收尾顺序为：固定本次结果并将必要数据交给范围所有者，结束自身执行与资源，按契约通知仍可接收的直接父 Session，再移除本次委派登记。范围所有者只暂存当前交付需要的数据，不建立结束后的子结果仓库。工具收尾根协作范围时先封闭该团队的新委派与通知，再通过实际所有者收尾团队后代，不关闭根 Session、不取消根当前 Turn 或清除其用户队列；旧团队清理成功后根可建立新团队。用户明确关闭根 Session 才同时收尾根方；物理目录与历史删除另按存储规则处理。

显式暂停时，通知可以接收但不消费。普通取消不自动暂停或取消独立后代；普通失败或取消若留下未消费输入，按实际暂停／阻塞状态驻留，Turn 结果仍可观察，但尚不发布整个委派的最终通知。若运行故障使正常结束事实无法提交，且没有后来的有效结束事实覆盖该故障，范围所有者按真实错误终止委派并明确处置剩余输入；这不是把所有 failed 结果或持久化失败都当作强制回收条件。实际委派结束并交出必要结果后，才按真实原因通知一次。沿用已明确的执行期限，不新增 memory TTL、全局委派名额或通用任务期限。

## Turn 生命周期与终态

Turn 的生命周期为 starting、running、cancelling、finalizing、finished，活动可描述为 preparing、model、tools、interaction。同一 Session 每次只执行一个 Turn；一轮可包含多次模型请求，均由同一 Session 驱动任务在原 TurnId 下推进，同一时刻最多一个普通模型请求。普通工具批次可并行执行，当前批次结清后才推进下一次模型请求；独立子 Session 可与父模型并行，不靠未闭合的启动 ToolCall 实现。TurnId 在输入绑定执行尝试时产生，直到 finished 不变；finished 不重新进入 running。

模型无后续工具调用的正常输出只形成 Turn 的完成候选。SessionController 接手并保存该完整响应，在本轮结束边界检查是否有可消费的 next-step：有则绑定给原 Turn，在同一驱动任务中准备下一模型请求；没有且本轮普通工具已经结清，才认领正常结束并进入 finalizing。不结束或重启一个中间循环，也不另建接续生命周期。next-turn 不阻止本轮结束；独立子执行也不阻止父 Turn 结束。进入 finalizing 后的新输入留给下一 Turn，不重新打开旧轮。

SessionController 依据 Runtime 和工具执行事实完成 finalizing：结束本轮交互，确认本轮实际持有的 ToolCalls 已完成或取消并收尾，固定输出与用量，保存本轮尚未保存的内容、必要 partial 和真实结束事实，完成适用保存同步与必要数据交接，再发布 finished。模型响应和工具批次已经按各自边界保存的记录不重复追加。已返回启动结果的委派 ToolCall 不再持有子执行；子方最终结果走新的消息投递。业务 outcome（completed、failed、cancelled）保持独立，写入或同步失败通过 `set_len` 回滚尾部并设置会话 `block_reason`，不改写执行结果或重跑工具。

正常结果和取消竞争同一个终态认领点。结果已进入 finalizing 后，迟到取消不能覆盖结果；失败已经认领后，为清理而取消子工具不能把 failed 改成 cancelled。清理或必要交接尚未完成时，如实保持 cancelling/finalizing 与阻塞原因；控制 accepted 不能代替实际停止。

turn.cancel／session.cancel 仅结束被认领的活动，不自动设置持久暂停；默认清除取消时已经排队的输入，可明确 keep_inbox=true 保留。当前执行已认领取消但尚未结束时到达的新 waking 输入不绑定该 Turn，待收尾后按新 Turn 处理；显式 pause、Agent.stop 和真实硬阻塞仍阻止消费。普通执行失败保留真实失败和必要上下文，是否阻塞由错误类型与已定错误规则决定。completed 但保存失败仍按存储规则核对，Host 重启不恢复任何旧现场。

# 4. 存储与初始化

## 保存对象与目录归属

persistent 保存身份、配置、会话历史和已提交的持久管理事实；memory 不创建自己的身份恢复文件、JSONL 或结束后的结果库。启动工具的 ToolResult 与子执行后来发送的完成消息是两份独立历史事实，主 Session 按实际接收、消费及 mode 保存，不回填旧 ToolResult。Host 不代存已结束 memory 子方正文，文件产物按其自身归属管理。

每个 Host 使用独立数据根目录；Agent 文件与 Session 目录分别集中存放，物理布局不改变直接业务归属。下表路径相对 data-root，用于 persistent 对象；A1、S1 表示完整稳定 ID，对象记录采用下述基本外形，具体载荷复用各对象的持久字段与既有历史类型。

| 相对 Host 根目录的路径 | 内容 | 业务所有者 |
| --- | --- | --- |
| host.json | Host 身份、配置来源或独立配置、配置版本 | Host |
| agents/A1.json | Agent 身份、host_id、配置来源或独立配置、版本 | Agent A1 |
| sessions/S1/session.json | Session 身份、agent_id、binding_revision、独立有效配置及必要元数据 | Session S1 |
| sessions/S1/history.jsonl | 会话历史及本 Session 实际接收的工具结果或消息 | Session S1 |

存储适配一次扫描 Session 元数据，由 Host 校验记录中的 Agent 绑定并按稳定 SessionId 装配，不建立第二份持久所有权索引。各对象读写自己的记录，SessionController 在 resume 或相应加载入口读取本 Session 的 JSONL。存储适配可复用文件定位、读写和同步能力，不接管业务所有权。这是内部存储加载；公开历史查询供客户端查看已保留内容，不承担逐个查询 Turn／ToolCall 来重建执行上下文的流程。

persistent SessionId 在同一 data-root 内唯一。创建时以实际存储准入拒绝同 ID 已有目录或记录，不覆盖、改号重试或引入统一发号服务；持久写入、历史读取和删除继续校验记录的 agent_id。共享存储基础（数据根、公共会话目录或独占租约）不可信时拒绝 Host 初始化；单 Session 故障隔离，不加载、运行或覆盖原件。可信归属已知时由直接 Agent/Session 报告；归属不可信、与目录身份冲突或所属 Agent 不存在时由 Host 报告实际失败，不猜测归属、不向无权限方泄漏异常对象，不因此阻断其他健康会话。无法确定归属时不得基于不完整列表宣称 Agent 为空并删除。日志路径保护同时覆盖 host.json、agents/ 与 sessions/。

消息和工具协作关联使用稳定 ID 与实体引用。目录用于定位，记录中的 host_id、agent_id 用于校验归属；两者冲突时明确失败，不自动覆盖。索引仅用于可重建的查找，不能成为另一份可独立修改的所有权清单。显示名称变化只更新元数据；委派关系不改变目标 Session 的目录，也不创建额外父子文件夹层次。

`usage/index.json` 只读写当前 v7 格式，按稳定 `SessionId` 统计，切换 Agent 不拆分会话。读取时校验会话身份、重复键和汇总引用；不支持的版本或无效索引明确报错并保留原文件，旧数据由用户自行迁移。

重绑仅原子替换 `sessions/<session_id>/session.json`。`Confirmed` 确认发布后递增绑定版本并通知 `SessionMembershipChanged`；`NotPublished` 保留原绑定；`UncertainSync` 表示发布后的同步未确认，须经 `session.reconcile` 对账，不能直接重试。协作资格以实时团队状态为准，历史委派记录不授予权限。

## 持久对象记录

```typescript
type StoredObject<D> = {
  schema_version: number;
  id: Id;
  data: D;
};
```

Host 记录使用基本外形，Agent 记录在外层增加 host_id，Session 记录在外层增加 agent_id；data 不重复外层身份。对象文件已确定类型，无须再添加 kind。schema_version 表示存储格式，独立于 spec 版本；不支持的格式明确失败并保留原文件，不迁移或改写。

`session.json` 使用 `SESSION_SCHEMA_VERSION = 4`，必填 `data.origin`；Host、Agent 与历史记录保持 v3。**旧 v3 Session 不兼容读取、不自动迁移，须由用户手动迁移**。未迁移的会话逐个隔离并登记为 `SessionHistoryLoadFailed`，不阻止 Host 与持久 Agent 启动。即使版本号相同，也拒绝旧字段、未知字段、缺少必需字段的记录及旧嵌套布局。

`SessionOrigin` 在创建时确定且不可变，取 `{kind:"user"}`、`{kind:"agent"}` 或 `{kind:"automation", automation_id:ExtensionId}`。有委派 `parent` 的 Session 必须为 `agent` 来源。创建来源独立于当前 Agent 绑定和逐条消息的 `MessageSource`，不授予访问权。

Host/Agent 的 data.configuration 使用互斥分支，禁止引用和正文同时存在：

| 记录 | configuration 形状 |
| --- | --- |
| 目录管理 Host | `{source:"file", fingerprint}`；正文来自已绑定目录的 host.json、可选 extensions.json 及声明引用的提示词，不保存绝对配置路径 |
| 独立 Host | `{source:"inline", config:HostConfig}` |
| 文件管理 Agent | `{source:"file", key, fingerprint}`；name 与完整 AgentConfig 从声明及 Role 文件解析 |
| 动态 Agent | `{source:"inline", name, config:AgentConfig}` |

Host data 另保存 config_revision；Agent data 另保存 mode、config_revision。fingerprint 是完整已应用类型值确定性 JSON 编码的 SHA-256 小写十六进制摘要：Host 覆盖 HostConfig，Agent 覆盖 `[name, resolved AgentConfig]`，包括展开后的 Role 正文。源码 JSON 排版或字段顺序不改变摘要；配置实际值变化按 owner 原规则递增版本，未变化的配置重启不增加版本。摘要只用于比较，不提供正文恢复，不新增配置版本库。

Session 的 `data` 必须显式保存 `binding_revision`、`external_continuity` 和 `prompt_inheritance`，读取时不补默认值。历史执行来源只取自记录本身，不根据 Agent 绑定推断或补写。

Session data 还保留当前 Agent、独立 effective_config、适用配置版本、可选的 `title` 与 `first_user_preview` 等元数据及已提交管理事实，例如 persistent Session 已明确 closed 的事实。`remote_generation` 是同一 Host incarnation 内按 Session 单调递增的内存代际，不写入 `session.json`。`prompt_inheritance` 分别记录 `role`、`instructions` 是否随 Agent 刷新。创建或更新时显式指定的字段即使与默认值相同也停止继承；fork 沿用来源会话的设置。Host 运行编号、LoadId、当前操作端、活动 Turn、两队列和运行期等待等不作为可恢复现场保存。各对象继续读写自己的记录，重启初始化与 JSONL resume 分别按本章规则处理。

## 数据根目录的独占使用

同一实际目录同时只允许一个 Host 运行实例管理，同进程和跨进程均适用。Host 在初始化可执行对象、接受业务之前取得目录使用权，持有到本实例相关执行已结束、必要业务写入与同步确认及资源清理均完成，旧工作不再可能继续写入；graceful 与 force 均遵守此释放条件。重复启动明确失败，不停止原实例、不先创建另一批运行对象；无法安全确认目录使用权时也明确失败。不同路径指向同一实际目录仍视为同一目录，具体识别与占用机制按支持平台落实。

目录使用权只阻止第二个管理实例，不是逐次业务请求的全局状态锁，不串行本 Host 内的 Sessions，也不为工具工作区提供文件隔离。不同 Host 可以使用各自目录并行运行，多个客户端可以连接同一个已有 Host。

graceful 与 force 均在必要保存和清理完成后正常释放目录使用权。初始化失败或崩溃、外部杀进程等异常退出后，按实际占用状态重新取得；残留标记不代表旧实例仍存活，也不能仅凭超时或无响应解除活实例的使用权。重新取得目录不证明文件完整，仍须执行下述格式与完整性校验。

## 重启初始化与同次运行内 resume

| 场景 | 处理 |
| --- | --- |
| Host 启动 | 取得目录使用权，读取身份和配置；沿用 HostId，生成新的 host_incarnation，装配直接所属 Agent |
| persistent Agent 初始化 | 读取 Agent 记录；Host 单独装配 Session 元数据，不续接旧调度现场 |
| persistent Session resume | 读取并校验 JSONL，成功后建立可用上下文；后续执行使用新 Turn，不重建旧执行、队列、工具、交互或等待 |
| 同一 Host 运行中的 pause/resume | 沿用当前仍有效的上下文、队列及普通工作归属；只清除允许解除的暂停，不能绕过硬阻塞或重开 closed Session |
| memory 实体 | 仅由当前运行中的明确请求创建；进程退出后不重建旧实例，已交给其他所有者的数据按其实际保存事实读取 |

正常退出与意外退出采用同一初始化原则。已保存历史、结果和明确关闭事实继续有效；读取历史不要求核对上次任务，也不生成“中断”“待核对”或必须先解除旧关系的恢复状态。历史中的未完成工具调用和委派记录不形成新的活动关系，不据此补造成功、失败或取消结果。客户端断线重连与同次运行内的保存核对，分别按观察和当前工作规则处理，均不扩大为跨重启现场恢复。

## 历史加载与格式校验

历史加载成功并通过本版支持的存储格式校验后，才能作为可执行上下文使用。允许分段读取，但不能用尚未确认完整的已读前缀启动模型。中途失败不以半加载内容覆盖已有有效内存上下文；保留内存副本也不代表可以绕过文件故障继续执行或追加。

| 数据情况 | 处理 |
| --- | --- |
| 受支持且完整的记录 | 正常读取 |
| 尾部半条记录、完整行内损坏或其他格式不完整 | 返回 SESSION_HISTORY_LOAD_FAILED，附可确定的错误位置与原因；保留原文件并阻止该 Session 用残缺历史执行 |
| 最后一条完整且符合格式，但没有末尾换行 | 正常读取 |
| 格式有效但包含未完成的旧任务或旧工具关联 | 仍作为历史处理，不因此认定损坏，不重建运行关系 |
| 不支持的记录格式或存储版本 | 明确返回格式不支持；不转换、改写、覆盖或删除原数据 |

历史格式有效与模型输入满足提供方协议是两项检查。resume 加载和输入适配不改写原 JSONL；完整的调用与结果继续作为正常历史使用。旧 ToolCall 没有对应结果记录，不证明工具未执行、执行失败或仍在运行，不据此恢复旧工具、等待关系或自动重做任务。启动 ToolCall 已有受理结果、但没有后续子完成通知时，该 ToolCall 已闭合；通知缺失不构成缺 ToolResult，也不触发子执行恢复或补造消息。

Session 在准备完整模型请求时复用已有历史处理能力；Runtime 模型调用原语只消费准备好的请求。确因当前模型输入要求而需要转换时，只在本次模型上下文中将未闭合部分表达为普通历史说明，保留原调用身份、已记录内容及“当前历史没有对应结果记录”的事实；不补造成功、失败或取消的 ToolResult，不把所有旧调用一律转成文字。具体编码与混合多工具记录的处理须结合实际原生类型和提供方适配核对并验证。

后续用户输入在新 Turn 中处理，由模型根据历史事实与当前任务决定下一步。Host 不增加历史修复或执行恢复逻辑，UI 不因此增加中断、待核对等恢复状态。

首版不自动截尾、跳过损坏记录、猜测补齐或继续向已知损坏的历史追加，也不提供旧配置、实体记录或历史的数据迁移、回退、双写和恢复续作。代码重构与已有能力适配继续进行，受支持格式的正常读取和持久化继续保留。

文件读取与校验由存储适配提供，SessionController 决定本 Session 的上下文是否可执行并报告阻塞。单个 Session 的文件故障只阻塞该 Session；公共存储故障按实际共享范围处理。加载失败不清空客户端已经接收的正文、主方已接收结果或独立产物，也不重判旧任务 outcome。

## 保存确认与失败核对

对外声明“已保存”必须有指定记录完整写入及必要持久化同步成功的事实。仅进入内存或写入队列、普通写入返回、当前能读回、客户端已显示、日志 write/flush 成功，都不能单独作为保存确认。

元信息更新（`session.update`、`agent.update`）采用直接原子写入：接受后由直接所有者持有保存任务，调用方停止等待不撤销该任务；先在磁盘完成临时文件写入、`fsync` 与原子重命名，成功后再提交本次元数据字段并返回 `Committed`。提交保留并发变化的生命周期等运行状态；若磁盘写入失败，向仍在等待的调用方返回 `Err(Fault)`，并保持原有元数据与 `config_revision` 不变。保存任务纳入停止与资源释放屏障，不维护配置补写或两阶段半提交状态机。

历史批次追加采用原子批写与尾部回滚：每次追加完整记录批次并完成同步；若写入或同步失败，通过 `set_len` 将日志文件回滚到本批写入前长度，保留既有真实执行 outcome，在会话状态上设置 `block_reason`（`SESSION_HISTORY_WRITE_FAILED`）直至显式 `session.resume`，不保留半提交待重放状态，也不自动重跑模型或工具。

确认绑定原记录、Turn 或配置版本及实际覆盖范围，不能把后续新增数据一并标成已保存。创建或替换文件时，读取这些记录所必需的文件及目录元数据也纳入必要确认。不引入通用多文件事务，也不以单个文件确认推断整个组合操作完成。

JSONL 按记录类型保存本 Session 已消费的输入和实际执行内容，优先复用 Runtime 适配所用的历史、模型响应、ToolResult 与压缩类型，不另包一套观察 Event／Snapshot。沿用会话记录的顺序和位置，不新增 RecordId 或全局流水；公开读取游标由读取适配生成，不固定为物理行号。

persistent Session 的历史按实际消费和产生顺序追加，在以下边界保存；一个 Turn 可以多次完成部分历史的保存确认，不等待整轮结束才保存已产生的内容。

| 内容或边界 | 追加与保存确认规则 |
| --- | --- |
| 用户消息、steer、follow_up、子完成通知 | 保存实际消费的 text、MessageId、来源及适用的 in_reply_to，保留与消费 Turn 的关联；仅 accepted 或仍在队列中不作为恢复队列保存。已入历史的输入纳入随后对应批次或收尾的保存范围 |
| 一次完整模型响应 | 追加真实完整响应，包括其中的工具调用，保留所属 Turn 以及用于对应 response_index 的轮内响应顺序；将本次尚未确认的相关完整记录合批写入并完成保存确认 |
| 一批普通工具执行结束 | 复用标准 ToolResult，按原 ToolCallId 与所属 Turn 保存实际结果，完成该批保存确认；agent 启动回执属于本批，独立子任务的后来通知另作输入处理 |
| Turn 正常结束、失败或取消（含 Host force） | 保存剩余内容、模型调用原语返回的实际 partial、真实 outcome 与结束原因，明确未完成内容；完整记录不重复接手，尚未确认的保存范围继续按原规则完成，已确认记录不重复追加；不因 Turn 失败而把完整响应改成 partial |
| 压缩等已有独立保存操作 | 保存实际提交的压缩内容或历史变化，继续遵循其提交与保存边界，不等下一次 Turn 结束才确认 |
| memory Session | 不创建自身 JSONL，必要结果按既定所有权交接 |

流式片段先用于当前执行和观察，不逐 token 同步磁盘。可控失败或取消（包括 host.shutdown 的 force）时，persistent Session 保存 模型调用原语正式交出的必要 partial 与真实结束事实，并明确未完成属性；完整记录按已接手范围处理，不能伪造完整模型响应或依赖公共观察事件拼接保存。memory 仍按既定内存与必要结果交接规则处理。正常模型响应和工具批次的确认可以合并本边界涉及的完整记录，但不得统一延后到整个 Turn 结束。崩溃、外部强杀或断电等非受控退出只保证此前已经确认的保存范围；重启仍只读取实际有效历史，不恢复旧执行或未消费队列。具体 JSONL 字段、记录编码及平台同步调用由工程规格落实。

Host、Agent 和 SessionController 各自持有本方保存工作。存储适配只提供写入和同步事实，不裁定业务完成。SessionController 直接接手模型调用和工具批次的实际结果，追加本批新增完整记录并按上述边界组织本方历史保存；Runtime 不拥有另一份历史，不通过完整记录回调或最终报告再次交付相同记录。耗时 I/O 在业务状态保护之外进行，完成后核对原记录或版本；客户端断线或停止等待不撤销已接受保存，Host force 也不丢弃必要保存及其完成回调。message.send 的 accepted、数据已交给接收方、当前可读与持久化完成分别表达，不为保存标记额外持久化排队输入、所有中间工具输出或 memory 上下文。

写入或同步失败保留真实执行 outcome、内存中未确认的原始历史尾部和已有可读数据，回滚本次未确认追加的尾部字节（`set_len`），使用 `SESSION_HISTORY_WRITE_FAILED` 等既定错误设置会话 `block_reason` 直至显式 `session.resume`。确认可以重试时，Resume 只补存原始尾部；需要重开日志时先核对已确认前缀，写入状态不确定时保持阻塞。Load 不覆盖未确认尾部；Close 和受控 Shutdown 也不能把仍有必要历史未保存的会话报告为完成。恢复不调用模型、不重跑工具、不生成第二份业务结果，也不跨重启恢复旧保存工作。

## 删除与独立数据边界

stop、unload、close 和运行实例回收不隐式删除 persistent 历史。删除 Agent 默认要求已停止且没有仍保留的所属 Session；显式级联由直接所有者逐层完成所需关闭、收尾与本方 Session 目录删除，再移除该 Agent 的记录文件。共享 sessions 目录不能整体删除，也不能依据显示名扩大范围；文件声明的管理与显式实体删除关系见第 2 章。

删除子 Session 或 Agent，不删除主方已接收的启动 ToolResult、完成消息、其他接收方数据或独立产物。引用不证明正文已复制，也不延长其生命周期。必要数据已交接后，主方保存失败由主方处理，不让子方重新驻留、保留副本或重做任务。

# 5. 输入调度与 Runtime 执行

## 端到端主流程

同一 Host 内是普通进程内方法调用，不要求每一层序列化、排独立队列或经过网络。客户端经 Host 入口建立可信连接上下文，并按连接顺序确定操作资格；本 Host 内部模型工具沿已经登记的可信执行上下文调用，该资格不跨 Host 自动继承。

| 阶段 | 负责方 | 处理与交接 |
| --- | --- | --- |
| 1 接入请求 | TUI → Host | 将任务和路径组织为 text；核对接入认证与当前连接操作权 |
| 2 选择接收者 | Host | 按稳定 SessionId 定位 SessionController，由其校验绑定 |
| 3 接收入队 | SessionController | 核对接收条件和接受时的操作资格；steer 入 next-step，follow_up 入 next-turn，接收后返回 accepted 和实际队列，不等待加载或 Turn 启动 |
| 4 绑定本轮 | SessionController | 新 Turn 先取当前 next-step，再取一个 next-turn；认领输入并绑定 TurnId、配置、资源和执行身份，由既有 Session 任务直接驱动 |
| 5 模型与工具 | SessionController → Runtime 原语与能力适配 | Session 准备完整 ModelRequest，并直接等待单次模型调用及工具批次；完整响应和实际工具结果由 Session 按原顺序追加并完成保存屏障，再推进后继工作。压缩按本方明确边界执行；agent 启动工具受理后返回，独立子执行归其 Session 与委派范围 |
| 6 输出与通知 | 执行所有者／委派范围 | 状态和输出走观察设施；子完成通知另经标准 message.send 进入父方两队列，不当作旧 ToolResult |
| 7 判断继续与收尾 | SessionController | 无工具的完整响应保存后，有可消费 next-step 则在原 Turn 准备下一请求，否则认领 finalizing 并保存收尾；失败或取消按原 Turn 收尾，独立子执行可继续 |
| 8 后续推进 | SessionController | 当前 Turn finished 后，按两队列规则开启下一 Turn 或 idle；显式暂停和实际阻塞继续生效 |

普通 ToolResult 通过标准工具执行通道完成原调用，不入消息队列。异步委派的启动 ToolResult 也遵守此规则；子方后来完成时，由仍有效的委派范围发出新的文本消息，使用独立 MessageId 和原委派关联，不再次完成原 ToolCall。

## 调度权与并发边界

SessionController 是本 Session 的业务权威，负责队列、历史、本轮配置、完整 Turn 驱动，以及直接持有的保存与收尾操作。它在既有驱动任务中准备请求、等待模型和工具、确认保存并决定下一步。Runtime 原语只交付本次实际执行结果，不另起完整循环任务，不读队列、不维护会话历史，也不决定下一步或下一 Turn。Host 和 Agent 管理直属对象并汇总公开状态，不复制 Session 的调度表。

同一 Session 最多一个活动 Turn；一个 Turn 的模型请求串行，工具批次可以并行但在继续模型前结清。并行子 Session 不占据父 Turn 的未完成 ToolCall：启动调用返回后，父方可以继续工作或正常结束。所有等待和 I/O 均在业务状态锁外进行，收件、查询、取消和独立子执行继续可处理；不增加全局调度器、执行名额或每层 actor。

状态修改由直接所有者短时串行完成。耗时工作先登记身份和必要状态，在锁外执行，返回后核对原工作再提交；上层不持有自己的状态锁等待下层。模型、网络、工具、存储与日志 I/O 均不占住他方推进所需的状态锁。

已接受工作及句柄始终有明确所有者，负责结果、错误、取消和清理；请求 future 被取消、调用超时或客户端断线不撤销已经接受的工作。需要转交时明确接管者和接管完成边界，不丢弃仍需观察的句柄。

异步提交按其实际所有者核对身份：普通工具回调核对原运行、Turn、ToolCall 和适用 Load；子完成新消息核对有效委派来源、目标 Session 与 MessageId，不要求父方旧 Turn／ToolCall 仍活动，也不绑定父方旧 LoadId。普通收件导致 revision 增加，不使有效旧工作失效；全局 revision 相等不能代替操作真正依赖的状态条件。

## next-step、next-turn 与模型请求边界

SessionController 通过同一 `InputLanes` 抽象分别持有 User 通道（`next_step` / `next_turn`）与 Agent 通道（`agent_next_step` / `agent_next_turn`）共四条独立队列：`steer` 入对应通道的 `next_step`，`follow_up` 入对应通道的 `next_turn`。每条队列内部按本目标实际接受顺序排列；队列之间不按全局 FIFO 交错，消费保持 `next_step` 优先于 `next_turn` 且人工优先于 Agent。

| 输入或边界 | 消费规则 |
| --- | --- |
| follow_up | 立即接收入对应通道 `next_turn`；仅在新 Turn 绑定时消费，不加入正在执行的 Turn |
| steer | 立即接收入对应通道 `next_step`；本轮下一次允许的模型请求按先全部 `user next_step`、再全部 `agent next_step` 取当前已就绪的一批，可先于 `next_turn`；不修改已发出的请求 |
| 无活动 Turn 且可调度 | 先取当前已就绪的 `user next_step`（全部）与 `agent next_step`（全部）；再优先取 1 条 `user next_turn`；若上述均为空，则一次性合并取全部 `agent next_turn` 作为新 Turn 初始输入 |
| 模型形成正常结束候选 | 仅检查可消费的 `user next_step`；有则原 Turn 继续（同时带出就绪的 `agent next_step`）；若只有 `agent next_step`，则当前 Turn 正常结束以保护已产出的最终答复，`agent next_step` 紧接着驱动下一 Turn（优先于 `next_turn`） |
| 当前 Turn 失败或取消收尾后 | 原 Turn 按既定结果保存结清（不重跑已绑定输入），随后在同一调度边界重新核对四条队列；仅在未暂停、无存储/资源阻塞且未关闭时推进未绑定输入 |
| 已进入 finalizing／finished | 后来输入只用于后续 Turn，不重新打开旧轮 |
| 普通 ToolResult | 完成当前调用，按正常工具循环推进，不入上述队列 |
| 控制和现有交互回答 | 进入直接管理入口或已有接收口，不依赖模型从消息队列解释；手动压缩不进入消息队列 |

SessionController 在准备每个模型请求时，在短时串行边界检查队列、暂停与原执行身份并认领允许的消息；异步准备完成、请求正式交给模型调用原语前再核对可消费输入。普通 text 由 Session 记入标准历史，同时保留 MessageId、来源与顺序；每条已绑定输入只入历史和本次上下文一次。准备期间新认领的输入并入原请求，必要时更新请求投影；已发请求保持原样。Runtime 不回调取输入、不复制两队列或长期历史。取批次以当前已就绪条目为准，不新增等待窗口或容量上限。

输入从 queued 经内部认领，再确认 bound 到执行尝试。绑定前准备失败可退回原队列的原顺序；绑定后即使启动失败、请求失败或取消，也不自动重排。bound 只表示归属一次尝试，不保证模型已收到。input.remove 与认领在同一入口裁定，只移除尚未绑定的条目。本次接受的实际目标与队列随该输入保留，不因之后的绑定或运行状态变化而迁移。

本轮继续与正常结束由同一 Session 边界裁定。可消费 next-step 的绑定先成立，则原 Turn 继续；结束先认领，则尚未绑定及后来到达的输入留给新 Turn。收件与驱动退出必须再次核对两队列，不能出现 accepted 后需另一条消息才唤醒的空档。显式 pause 阻止两队列的新输入消费；取消不自动 pause，当前活动已取消但尚未结束时，新到的 waking 输入进入 next-turn，避免绑定已取消执行。

普通输入在 Session 开放、可执行且未显式暂停时触发相应调度；follow_up 不打断活动 Turn，steer 请求在下一允许边界继续，空闲时两者均可启动新 Turn。message.send 不新增 passive／wake 参数；范围关闭中的内部结束记录如需保留，只由实际所有者处理，不作为新的模型唤醒消息绕过关闭。

## 内部 Runtime 与依赖方向

Runtime 位于同一 Host workspace 的 `crates/host-runtime`，与 Host 使用同一锁文件、验证和发布。它是下层内部 crate，不是 Host 根对象的一部分；`host-core` 及模型、工具、存储和压缩适配可以依赖它，Runtime 不反向依赖这些 crate 或持有 Host 控制接口。提供方客户端、HTTP/SSE 与提供方编码继续由 `host-provider` 实现。原生历史、模型和工具值类型继续复用，已有存储与公开载荷不因搬动代码而改格式。

SessionController 沿用既有驱动任务唯一管理整个 Turn，不再另起完整 Runtime 循环及控制句柄。删除被替代的独立 AgentLoop 启停、运行中配置更新、LoopInputs、完整历史回调和 LoopReport 对账接口；不以别名或兼容外壳保留第二套生命周期。模型／工具原语保留实际异步调用及普通工具并发所需的机制，但不取得队列消费、历史追加、Turn 结束或下一步决策权。

Session 在调用任何原语前确认公共 TurnId 与以下 ExecutionRef 的绑定，使极快返回的输出仍归属原执行：

```typescript
type ExecutionRef = TurnRef & {
  load_id: LoadId;
};
```

TurnRef 已包含 session_id 与 turn_id。原 Host 运行与 Agent 归属来自已绑定的可信上下文，Runtime 不必理解管理层级。普通模型请求直接使用同一 Turn 内连续的 response_index，重试保持该序号；工具继续使用原 tool_call_id。原生类型及持久记录中的 LoopId 可保留为内部关联字段，不表示独立循环，不建立多 Loop 到 Turn 的映射或公开实体，也不因此迁移、重写旧记录。独立子完成通知使用新的 MessageId 和有效委派来源，不冒用旧父调用或旧 LoadId。

| 接口边界 | 负责内容 |
| --- | --- |
| 请求准备 | Session 认领输入、组织有效历史、框架与 Role 提示词、工具声明、模型参数及必要压缩，形成完整 ModelRequest；Runtime 不回调获取历史、输入或 Prompt |
| 模型调用 | Runtime 共享 ModelDriver 执行一次逻辑请求，管理流式组装、协议校验、有限重试、取消和期限，直接返回真实完整响应或结构化失败及可选 partial |
| 工具执行 | Runtime 原语按已绑定声明、策略与原 ToolCallId 执行普通工具，提供实时进度与交互并返回实际标准结果；实际工具及受管进程清理由具体工具所有者确认，Session 持有并等待其清理句柄，原语返回不等于实际停止；不决定下一模型请求 |
| 压缩 | Session／压缩能力准备无工具请求，调用同一模型原语；候选及模型上下文投影的替换由 Session 核对原工作、版本和取消状态后提交，原始历史保持不变 |
| 记录与保存 | Session 从本次结果追加新增标准记录，直接完成适用保存屏障；Runtime 不持有完整会话历史，也不在最终结果中重复交付历史 |
| 继续与结束 | Session 在同一 Turn 驱动中决定运行工具、处理 next-step 或认领 finalizing；普通工具、必要保存和数据交接未完成前不发布 turn.finished |

公共观察只分发原语与 Session 已有的真实状态和载荷，不参与记录接手、保存确认或结束认领。输出与重试进度的内部接收口绑定原请求，不是完整历史回调，也不把观察流升级为权威结果。Host 和 Agent 不逐片重新调度正文。

### 提供方解码与模型响应组装

`host-provider` 负责上游流传输和提供方消息格式，普通有效消息直接解码为具体结构，不先构建整份通用 JSON 对象。明确的提供方错误单独识别，保留既有错误分类优先级、首条消息识别、delivery 和重试下限；具体消息结构和错误帧外层中已识别字段的重复，以及不支持的结构明确报错，不自动修复或改走旧解码路径。整帧校验 UTF-8，实际消费的字段保持类型和内容检查；未消费的扩展字段沿所用 JSON 库的跳过规则处理，不为它们构建通用对象或额外校验平台。Provider 校验提供方索引、编号与名称片段、消息顺序、结束原因及流结束条件，向 Runtime 交出统一的文字、工具开始、原始参数片段和工具结束事实。

工具参数由 Runtime 单一累计，在对应工具结束时按原文解析并构造标准 ToolCall。参数不套用回答或思考文本的字符清理，不补齐、截断或修复 JSON；对象形状、嵌套安全、本次声明中的工具和调用编号校验继续保留。验证成功后释放原始参数缓冲；失败时保留原文。Provider 不另存已交接参数的累计副本，不重复解析整份参数；尚无法形成有效工具开始消息的原始编号、名称和参数片段，仍由 Provider 保留为不可执行的部分内容。

Provider 在协议结束条件成立后，先交出实际结束原因和用量等原生重放信息，再交出各工具结束和响应结束事实。重放信息描述已收到的提供方数据，其格式标签不代表 Runtime 已确认完整响应；已到提供方终点的信息也可保存在 ModelPartial 中。若前一工具已通过校验、后一工具参数失败，partial 分别保留前一已验证调用及其余原始片段，整个模型调用仍失败，不执行其中任何工具。完整响应与 partial 沿现有类型和返回结果区分，持久记录结构不变，不把 partial 投影为可执行或可重放的完整历史。

普通文字只在 Runtime 累计为完整回答，Provider 不另存完整正文。提供方错误继续作为流错误交接，不包装成普通模型事件；唯一重试者仍为 ModelDriver，已经开始生成或观察到模型事件后不得自动重试。普通请求与压缩共同遵循这些约定。

### Responses 提供方

Responses 适配使用显式完整输入、`store=false` 与必要的原生推理重放数据，不依赖 `previous_response_id` 或提供方持有的隐式会话。普通 Turn 通过 `ModelCallContext.session_id` 传递所属 Session ID（截断至 64 字符，一次性摘要压缩省略），在 Responses（SSE 与 WSS）请求体发送 `prompt_cache_key`，并在 SSE 请求与 WSS 握手附带 `session-id` 和 `x-client-request-id` 请求头（`openrouter.ai` 使用 `x-session-id`；用户自定义请求头优先级更高；Chat Completions SSE 同步附带会话亲和请求头，且仅在 `api.openai.com` 发送 `prompt_cache_key`）。Responses 的传输选择依次取 `models[].stream`、`providers.<key>.stream`、默认 `sse`。模型省略该字段或设为 `null` 时继承渠道配置；显式指定 `sse` 或 `wss` 时覆盖渠道配置。Chat Completions、扩展模型提供商和外部驱动拒绝显式的模型传输配置。生效值为 `sse` 时直接使用 HTTP/SSE（`stream=true`）；`"stream":"wss"` 在同 Session 内复用长连接 WebSocket 池（5 分钟空闲过期、45 分钟最大连接寿命、并发占用时退化为临时连接、发送前非阻塞探活、出错/取消/中断即驱逐关闭，无 `session_id` 时使用临时连接）并发送 `response.create`。失败不切换传输；如果普通模型请求符合重试条件，在同一配置的传输上重试。明文只允许字面回环地址。两种传输共享 Responses 解码、终态和错误规则，不影响 Host 接入层的 JSON-RPC WSS。

`web_search` 是 Responses 模型的可选设置：省略关闭，`live` 允许上游实时联网，`cached` 禁止上游外部访问。Session 配置可以用 `off`、`live` 或 `cached` 覆盖选定模型的默认值；省略时继承模型默认值，已绑定的 Turn 不受后续配置变更影响。内部摘要压缩不启用搜索。上游在原模型请求内执行搜索，Provider 保留其返回的搜索项、来源及 URL 引用，并通过 `model.web_search` 活动事件实时上报搜索阶段与动作变化、在 `AssistantPart::WebSearch` 中持久留存最终记录，不生成本地 ToolCall 或增加 `tool_rounds`。

保留文字、思考摘要、原工具调用 ID、真实 usage、消息 phase 与完成推理项中的必要原生元数据，包括提供方实际返回的加密推理内容；构造后续请求时复用原生身份与顺序，不把展示文本伪装成加密推理记录。凭证与 endpoint 仍只在 Host 私有装配中使用。

Provider 逐帧核对 Responses 的输出项、内容部件、工具调用关联与终态，只有真实 `response.completed` 可形成成功完成条件；`response.failed`、`response.incomplete`、错误事件或缺少完成终态的 EOF 保留已收到部分内容并沿既有错误路径退出。已开始响应不得自动重试。提供方重复发送的完成快照不得再次追加文字或工具参数；必要一致性检查不建立第二份累计正文或参数缓冲。Runtime 仍唯一累计、解析完整工具参数，原生完成信息先于工具结束交接，失败的整个模型调用不执行其中任何工具。

Responses 思考文字保留提供方已校验的部件与输出项边界。同一部件的连续非空 delta 原样衔接；切换到不同的非空思考部件或 reasoning 输出项时，若前段末尾与后段开头都没有 CR／LF，由 Provider 经既有思考增量插入一个 LF。空 delta、空部件和完成快照不单独生成空行；已提供的换行及跨 delta 的 CRLF 沿原文字归一化规则处理。仅完成项携带思考内容时使用同一分段规则。分段依据原生身份与生命周期，不根据大小写、Markdown 标记或文字内容猜测。流式观察、完整响应、失败部分内容及持久历史保持同一显示文字；原生重放校验纳入实际交出的分隔符，同时保持原始完成项、加密内容与原始部件校验不变。此修复不改变普通输出文字、工具参数、公开事件类型或存储格式。

本次不增加工具参数生成过程的公开观察接口；现有文字、思考、真实工具开始、输出和完成观察继续工作。

### 本轮绑定与完整模型请求

SessionController 在状态锁外准备历史、配置与实际资源；进入短时串行边界后，核对本 Session 仍可执行、原 Load、适用历史与配置版本，按两队列规则认领全部初始输入并登记 Turn。配置更新先提交时须使用新版本；普通收件引起的业务 revision 变化不单独使准备失效。既有 Session 任务持有执行、取消及收尾责任，启动回执或客户端请求结束不释放它。

初始输入按当前 next-step 批次、一个 next-turn 的顺序整体绑定，逐条保留 MessageId、来源、模式与顺序；不再拆成单一首项和首次回调交付的余项。已绑定项各记入历史一次，先于后来允许认领的输入。pause 只阻止新队列消费，不撤销已绑定批次。运行中的 follow_up 留给下一 Turn，本轮配置和实际资源从绑定至结束保持固定。

每次普通模型请求由 Session 选定原 Turn 与 response_index，在锁外准备完整 ModelRequest。请求包含实际模型所需的提示词、有效消息、工具声明及参数；旧工具历史按第 4 章适配。准备包含异步提示词或压缩时，在发出请求前再次核对原执行、取消、历史提交及可消费 next-step；新认领输入按真实顺序加入本方历史，并更新本次请求投影。请求交给模型原语后不再修改；后来输入留给下一允许边界。请求编号来自明确登记，不从回调次数、事件或最近状态推算。

历史由 Session 单一持有。请求准备和压缩使用共享的不可变历史视图、已确认前缀与新增后缀；不在每步深复制完整历史，不在 Runtime 另存一份累计记录。对模型必要的上下文投影和提供方请求编码在实际请求边界完成，只缓存有明确用途的共享数据，不为合仓增加快照平台、复制队列或全量对账。

提示词准备、普通模型调用、工具策略、工具执行和压缩模型调用分别使用明确的期限；适用上级绝对截止点优先。准备期间的新输入、重试及同轮继续不重置已有操作期限。Runtime 模型原语沿用已有流协议校验、完成与 EOF 条件、用量组装、panic 隔离、取消、partial 和安全重试判定；Session 与提供方适配不追加隐式重试。

绑定前准备失败保留有效输入及原顺序；绑定后失败记录原 Turn 结果，不自动回队或重发，bound 不等于模型已收到。普通输入、取消和实际失败按原所有者边界认领，不用预期请求结果代替接受事实。

### 新增完整记录与保存屏障

Session 直接等待原语结果，在本方历史中追加实际新增记录；完整模型响应、普通工具结果、已绑定输入分别沿既有类型表达。模型和工具原语不交付历史前缀、累计 appended 或结束时的历史副本。普通工具可以并行完成，批次记录仍按原调用顺序组织，不让完成先后改变历史关联。

| 执行边界 | Session 接手及追加的内容 | 继续执行的条件 |
| --- | --- | --- |
| 完整模型响应形成 | 实际完整响应与此前已消费但尚未确认保存的输入 | 完成本边界适用保存确认后，才执行响应中的工具或判断正常完成候选 |
| 普通工具批次结清 | 本批实际标准结果，包括真实失败或取消结果；具体工具所有者另行确认实际清理，Session 等待相应句柄 | 确认本批工具实际清理并完成适用保存确认后，才准备下一模型请求；原语返回不代替清理确认 |
| Turn 收尾 | 尚未保存的实际内容、必要 partial 与原 Turn 真实结束事实 | 所属工具清理、必要交接及适用保存处理结束后，才发布公共 finished |

接手记录与确认保存是两个事实。Session 先登记本次新增范围并持有对应保存工作，在状态锁外编码、写入和同步，完成后核对原范围；沿用 pending／persisted／failed／not_applicable，不另建两阶段回执。已追加位置与已确认保存范围分别维护，保存失败不撤销已经接手的内容。

保存失败沿既定 Fault、阻塞与原范围核对规则处理，阻止越过该保存边界的新模型或工具执行；不把存储错误当作模型可重试错误或普通工具业务结果，不重跑已完成工具，也不覆盖已确认的业务结果。普通取消、Host force 或等待者结束均不丢弃必要保存。原范围恢复确认也不重新追加记录或调用模型。

按实际生命周期使用借用、共享所有权及必要的新增记录副本，只处理本批增量，不反复复制或序列化整份历史。按已定边界合批，不逐 token 写盘，也不新增合批等待窗口。memory 只保留本方运行所需内容和必要结果交接，不创建自身 JSONL；观察事件不承担保存确认。

### 未完成输出与真实停止

可控失败或取消（包括 Host force）时，模型调用原语从实际流组装及失败／取消返回路径直接交出原请求的结构化原因、实际用量和可选 partial。Session 按已登记的 Turn 与 response_index 接手一次，不经过独立循环 join，不读取公共流式观察或显示缓存来重建结果。

| 本次模型调用的结果 | 接手约束 |
| --- | --- |
| 完整响应 | 保留实际内容、finish_reason 和用量；即使后续工具或保存失败，也不改成 partial |
| 失败或取消及可选 partial | 只保留该请求实际已有且尚未形成完整响应的内容及原原因；不伪造完整响应、空回答或未知用量 |
| 未完成工具名称或参数 | 保留为未完成内容，不补齐、不创建可执行 ToolCall，不伪造 ToolResult |
| 没有模型 partial | 如实省略；工具阶段失败或 Turn 取消本身不证明模型有未完成输出 |

同一 Turn 同时最多一个普通模型请求，所需 partial 来自该请求实际返回值；不预建通用片段仓库。同一请求已经交接完整响应时，不再保存相同内容的 partial。正文观察及必要补读继续沿原 Turn、response_index、channel 和输出范围衔接，不追加成第二份聊天回答。

Session 在受控收尾中保存必要 partial、实际结果和真实结束事实；memory 只按原生命周期及必要结果交接处理。后续模型请求按历史适配规则使用实际内容，不把 partial 冒充完整 AssistantHistory，也不自动续跑旧任务。

取消和 Host force 向原模型与工具执行传递信号；Session 驱动仍等待实际返回、普通工具及受管进程清理，完成必要保存与交接。不能通过丢弃 future、终止驱动任务或只观察取消事件冒充完成。失败先认领时，后续清理取消不覆盖 failed；取消先认领时保留 cancelled，后续问题作为清理事实。进程崩溃、外部强杀或确实无法取得结果时只处理实际已有内容，不补造输出、保存确认或干净终态。

### 同一 Turn 内继续与结束

完整模型响应保存后，包含工具调用时由原 Turn 执行并结清该批，保存工具结果后再准备下一请求；无工具调用时，SessionController 在同一短时状态边界核对原 Turn、取消、正常结束认领及可消费 next-step。有输入则绑定到原 Turn，由同一驱动任务继续；无输入且普通工具已结清才认领 finalizing。next-turn 不阻止当前 Turn 完成。

准备后续请求时保留 TurnId、LoadId、active_turn_id、配置与实际资源绑定，公共 Turn 保持 running，活动可以为 preparing；不重复启动或发布 Turn，不把一次模型调用结束映射成 Session idle。原绝对期限不变。取消、关闭或 finalizing 已认领时不得发起后继模型或工具；已经绑定的输入沿用不自动回队规则。

输出、状态和实际结果按原 Turn 与 response_index 处理。迟到进度不能覆盖新请求状态或重复追加结果，也不能再次推动调度；已完成原请求的真实输出仍归原响应保留。请求数、工具批次数及用量由 Session 按实际结果累计，runner_revision 在同一 LoadId 内连续。无需独立 Loop 关联表、累计报告去重或报告补齐路径；公共 turn.finished 只在本轮最终收尾和适用保存处理完成后发布。

## 工具句柄、交互与压缩

普通工具在完成或取消收尾前归原 Turn，使用同一执行、进度、结果及清理机制。agent 启动工具在目标受理且范围所有者接管后即完成，不能把它留为 running 等子结果。需同步等待新输入时，使用独立的普通等待工具；它只等待可消费的 next-step 输入，不消费消息，也不替子任务宣告成功。显式暂停期间仅排队不唤醒此等待；resume 后重新检查，取消或期限仍可结束等待，避免队列非空却无法消费时反复空转。收到消息后仍由 SessionController 在正常请求边界绑定输入。

运行交互复用 Runtime／工具已有的请求与答复类型，执行关联固定到原等待点。共用部分如下，具体 kind 必须对应已登记的请求载荷与合法答复类型：

```typescript
type InteractionRef = ExecutionRef & {
  interaction_id: InteractionId;
};

type InteractionRequest<K, D> = InteractionRef & {
  request: { kind: K; data: D };
};

type InteractionAnswer<A> = InteractionRef & {
  operation_id: OperationId;
  answer: A;
};
```

工具发起的请求在对应分支另带原 tool_call_id。请求内容供内部接口、首次订阅快照与 interaction.requested 事件复用；公共事件的身份只放外层一次，不嵌套整份带身份的请求。Event.kind 标识事件，request.kind 标识交互种类。interaction.answer 复用统一 Receipt；answered 只表示原等待点已接受有效答复，不表示工具或 Turn 已完成。interaction.resolved 发布实际结算状态。

交互从 pending 进入 answered、cancelled、expired 或 superseded。回答须核对当前操作资格、原 Session／Turn／Load 和交互身份，并按已登记请求校验答复；校验通过后由原等待点结算一次。取消、过期或替换先结算，则拒绝后来回答；回答先接受后工具再取消，保留 answered 事实，工具按自身结果收尾。新操作端可回答仍 pending 的原交互，迟到回答不能改投新执行。

Session 的 pending_interactions 是当前待回答请求列表，没有待回答项时为 []；并行工具可以各有交互，客户端决定展示方式。interaction.answer 解决已有等待，不生成普通 Message，也不进入 next-step／next-turn。pause 后仍可回答，回答、Agent start、重新订阅或连接恢复均不自动清除 Session 暂停。Host 重启不重建旧交互等待。

手动 session.compact 由目标 SessionController 直接接收，在 Session 开放、上下文可用，且没有活动 Turn、已认领的启动工作或另一项压缩时开始。否则按实际原因返回忙碌或不可执行，不自动取消当前任务，也不保存待执行的压缩命令。压缩与新 Turn 启动在同一 Session 管理边界裁定先后：启动先认领则压缩返回忙碌；压缩先认领则暂不启动新 Turn。手动压缩复用已有压缩能力，不新建对话 Turn，不进入两条消息队列，也不把命令文本交给模型解释。

手动压缩期间，用户消息和子完成通知照常进入原有 next-step／next-turn 队列，暂不消费。压缩及必要保存、收尾结束后重新检查队列，按当时的暂停、阻塞与调度规则继续；不因压缩结束清除用户暂停，不改变两队列的顺序规则，也不阻塞其他 Session。自动压缩由 Session 驱动在准备普通模型请求的明确边界触发，历史提交也归 Session 所有者，不受手动压缩仅在空闲时开始的限制。

压缩经历 preparing、summarizing、merging、committing、finished。压缩提交与其他历史写入共用 Session 写入边界；提交前取消保留原历史，提交先完成则不能宣称已回滚。失败保留可用原历史，提交不确定时核对实际记录，不因取消或报错就假定未写入。手动压缩的操作关联与取消回执按第 6 章处理；实际压缩类型、提交版本核对和取消信号由 Session 与压缩能力接口落实。

原生普通请求和压缩共用 Runtime 模型调用原语；压缩只提交无工具的完整 ModelRequest，不创建对话 Turn，不取得工具执行权限。每次压缩模型调用初期只尝试一次，真实请求次数和用量单独记入该压缩工作，不计入普通响应序号。

外部手动压缩复用 SessionController 的受理、互斥、取消和保存边界。受理前拒绝与当前源不符的外部会话引用；无已确认引用（含仅有恢复身份）时以 `unchanged` 结束。有已确认引用时使用同一资源快照预检配置、外部模型、工作目录、外部会话来源与驱动压缩能力；预检失败保留原上下文占用。核对绑定代次、会话引用、活动操作及取消状态后，先撤销连续性确认并清除旧占用，保留恢复身份（持久会话须先保存），再调用驱动。ACP 仅复用存活、启动指纹匹配且会话 ID 一致的连接，否则关闭旧连接并恢复原会话。压缩使用空提示追加及空 MCP 工具声明，不授予普通 Turn 的工具执行权。

AGY 的 ACP 驱动等待会话命令目录明确包含 `compact` 后，通过 `session/prompt` 发送裸 `/compact`，不附加正文、协作状态或可执行工具，也不创建普通 Turn。取消发给原 ACP 会话并等待其真实终结；超时或协议失败关闭该连接，禁止旧请求串入下一次执行。只有带后端 `compactionId` 的 `compaction_update(status=completed)` 确认压缩完成，普通摘要、token 降幅或 `end_turn` 不能单独作为成功证明。

外部成功结果为 `external_compacted`，携带后端检查点 ID、可选摘要和实际已知的压缩前后上下文计数，不伪造原生 `covered_items`。后端 ID 只是观测事实，Host 操作关联仍使用既有 `operation_id`。后端已完成、Host 正在保存观测时阶段为 `committing_external`，不再认领撤销该变化的取消。确认事实作为 `external_compaction` 记录追加到原 Host 历史，原用户、模型和工具记录保持不变；保存失败如实返回故障，不声称后端变化被撤销。后端不提供确认事件时明确报告结果未确认，不自动重发压缩。普通 Turn 内确认的自动压缩事件触发下一个 Turn 的固定前缀刷新，不能由 token 使用量的经验阈值猜测。

AGY 的 `persistent`／`memory` 只决定 Host 侧保存方式，不控制 AGY 自身落盘。业务提示和 Steer 共用 `external_agent.prompt_idle_timeout_ms` 空闲预算。有效模型输出、工具进展、Steer 派发和提示回复重置计时，审批等待及 Host MCP 工具执行期间暂停。最新提示回复后，早先未返回的请求共用一次不可续期的确认期限。建连和压缩保留独立预算，Host 监督见[进程协议](#本机进程协议与权限)。

压缩的模型调用期限、所属压缩操作及原 Turn 的适用绝对期限明确传入并取最早截止点；提示词准备与压缩分别计时，不用外层 prompt_timeout 隐式截断压缩，也不因分块调用、重试或新输入重置原操作期限。

自动压缩发生在 Turn 的工具循环中途（来源历史以工具结果结尾）且被覆盖前缀包含最近一条用户输入、保留部分没有用户输入时，摘要正文末尾附加该输入原文，并说明对话已在执行中被压缩、应从中断处继续当前工作并沿用请求的语言。空闲时的手动压缩不附加此说明。

新输入与正常收尾、工具完成与取消、保存和关闭都由相应直接所有者裁定一次。执行结果、必要数据交接、保存确认和客户端观察是不同事实；最终 Session 完成条件见《生命周期与控制》，数据可读性见《输出观察与读取》。

# 6. 消息投递与回执

## 地址、归属与标准路径

对象引用使用扁平字段：AgentRef 包含 host_id、agent_id，SessionRef 包含 agent_id、session_id，TurnRef 包含 session_id、turn_id，ToolCallRef 包含 turn_id、tool_call_id。调用入口或客户端连接先确定 Host；host_id 只标识和校验归属，不用于连接或转发其他 Host。

会话内操作复用已确定的 Session 调用上下文，只指定本 Session 内的 TurnId 或 ToolCallRef。例如 session.turn_result(turn_id)、session.toolcall({ turn_id, tool_call_id }) 表达已绑定目标的调用语义；具体 typed service 签名在工程规格中落实。跨公共调用边界时，适配层从该上下文携带必要目标信息；没有已有上下文的独立调用明确提供目标。S1、S2 可共用连接并发调用，各请求的目标分别确定。

上下文是调用方对地址与引用的封装，不新增注册流程、服务端当前 Session 或全局工具执行注册表。外部调用仍经 Host 标准入口，由直接所有者处理；后续操作按原契约核对权限和适用运行身份。上下文不固定 Runner 驻留，也不延长 memory 对象或结果寿命；数据读取遵守实际可用范围。

| 调用来源与目标 | 本版路径 |
| --- | --- |
| TUI、Web、SDK 等外部客户端，含后续远程工具的接入实例 | 先进入所连接 Host，建立可信客户端上下文并核对操作资格，再由 Host 交目标 SessionController |
| 本 Host 内部工具访问 Session | 按可信执行身份和实时协作范围校验权限，经 Host 定位目标 Session |

请求目标只在当前 Host 内查找。绑定不符或目标不存在时明确拒绝。SessionController 决定是否接收及实际入队位置；普通工具返回沿该 Turn 的执行机制处理；独立子执行的完成消息沿同一标准消息入口投递。

来源由可信调用上下文绑定。客户端不能在正文中自称内部工具，模型不能自行声明发送 Agent／Session；Role 不是消息身份或认证凭据。来源、MessageId 和回复关联随输入及历史保留，重发、复制或编辑不把其他 Agent 消息改写成用户消息。TUI 当前选中项不代替工具的真实来源。外部请求携带的源 Host／Agent／Session 关联只表达业务来源，不代替本 Host 对当前连接的认证和操作资格检查，也不授予内部调用资格。

## 消息与接收目标

普通消息正文为必填 text: string。MessageInput 统一消息编号、调度方式、文本与回复关联；SendMessage 追加目标。创建时的 initial_message 复用 MessageInput，目标由新 Session 确定。以下字段及其语义已定，接收回执采用本章的统一结构。

```typescript
type AgentRef = { host_id: HostId; agent_id: AgentId };
type SessionRef = { agent_id: AgentId; session_id: SessionId };
type TurnRef = { session_id: SessionId; turn_id: TurnId };
type ToolCallRef = { turn_id: TurnId; tool_call_id: ToolCallId };

type SessionTarget = { session_id: SessionId };
type BindingExpectation = { mode: "current" }
  | { mode: "revision"; binding_revision: BindingRevision };

type InputQueue = "next-step" | "next-turn";

type MessageInput = {
  message_id: MessageId;
  mode: "follow_up" | "steer";
  text: string;
  in_reply_to?: MessageId;
};

type SendMessage = MessageInput & { target: SessionTarget; binding: BindingExpectation;
  history_scope?: HistoryScope };
```

message.send 向明确 Session 投递 text，steer 对应 next-step，follow_up 对应 next-turn；返回实际接收队列。当前活动已取消但尚未结束时到达的 waking 输入留给 next-turn，原请求 mode 和实际队列分别保留。普通工具进度与 ToolResult 仍用标准工具接口；独立子任务最终结果是新的普通消息，不补回启动 ToolCall，也不另设工具邮箱。

ToolCallRef 用于定位调用或追溯委派起因，不授予权限。普通执行回调仍核对原运行和有效调用；子完成消息的发送资格来自当前有效的子执行／委派范围，不来自已结束调用的历史 ID。in_reply_to 只表达消息关联，不能自称内部来源、直接完成 ToolCall 或绕过操作资格。

普通消息正文固定为必填 text: string；客户端或工具将任务、文件／图片路径和必要说明写入文本，组合创建中的初始消息也采用此约定。Host／Agent 按原文投递，不定义文件／图片类型或附件，不解析路径、检查文件或搬运文件。

接收方模型按任务、系统提示词及已有上下文调用读取工具；路径由读取工具在目标执行环境中解释，实际读取错误由工具报告。accepted 只确认消息接收，保存路径文本不等于保存文件或延长其寿命。此约定只约束普通消息正文，Runtime、ToolResult 与其他接口保留各自结构；主动工作区读取及持久化读写仍按原职责处理。

## 目标与绑定校验

`SessionTarget` 仅含稳定的 `session_id`。`SessionRef` 记录事件或历史发生时的 Agent 和 Session 身份。`BindingExpectation` 的 `revision` 要求绑定版本相同，`current` 明确接受当前绑定；基于快照的发送和变更应携带已观察的版本。`history_scope` 仅影响本次发送。0.26.11 移除 `BootstrapFitPolicy` 与 `message.send.bootstrap_fit`，客户端须省略该字段。

目标已关闭或回收时明确拒绝；与关闭发生竞争时以该 Session 的接受决定为准，不改投其他 Session。

## 接受、执行与结果事实

accepted 表示目标 SessionController 已接手输入和正文，不保证执行、业务完成、入模或持久化。目标接受后即可返回，不为等待 Runner 加载、执行准备或 Turn 启动而延后；回执不强制携带 TurnId 或 LoadId。

接收回执只表达形成时已知的事实。start_error 只报告当时已知的、输入已接受但 Turn 尚未绑定的启动错误；省略只表示本回执未报告该错误，不表示已经成功启动。load_id 仅在当时实际存在时提供，不表示本消息已绑定该加载实例中的执行。回执形成后的加载或准备失败由 Session 状态、既有事件与查询报告，不修改原回执，也不为原调用追加第二次返回；输入继续按实际队列和阻塞规则处理。

对于职责为启动／投递的 agent ToolCall，取得真实受理事实并完成委派接管后即可返回启动结果；该结果不宣称子任务已经完成。

| 已知事实 | 接口返回与后续处理 |
| --- | --- |
| 发送前已经确认失败 | 返回实际错误，不宣称目标已接收 |
| 目标在接收前明确拒绝 | 返回拒绝与 Fault，不新增输入 |
| 输入已入队，回执形成时已知绑定前加载或准备失败 | 返回 result.delivery=accepted 并附 result.start_error；输入保持 queued，由原目标按既定规则处理 |
| 接收回执已形成，随后才发现绑定前加载或准备失败 | 原回执保持不变；通过 Session 状态、事件或查询报告，输入保持 queued，不补发原调用返回 |
| 已绑定 Turn 后执行准备或首次请求失败 | 保留 accepted，记录该 Turn 的 failed；输入保持 bound，不退回队列 |
| 组合创建部分成功 | 外层返回已经发布的对象 ID，result.steps 保留各步骤事实；因前置失败而跳过的步骤才写 not_attempted |
| 调用超时或连接中断，未收到完整返回 | 报告本次调用未得到确认，不据此断言未接收，也不自动补投 |
| 现有进度或结果查不到 | 只表示当前不可查询，不证明未接收或未执行 |

agent.create 由 Host 认领并创建 Agent，按 Agent 配置创建初始 Session，初始输入由 SessionController 接受；session.create 经目标 Agent 准入后由 Host 登记会话。上层组合各阶段事实，不跨层修改状态。回执外层保留实际对象身份，result.steps 分别表达 Agent 创建、Session 创建，以及本次确实请求的初始消息投递；步骤内只保留状态与适用 Fault，不重复身份。未请求初始消息时省略对应部分。未发布的临时创建登记可以清理；已经发布且可能执行的对象，或已接受工作，不能因组合调用后续失败隐式撤销。这里的创建登记是工作归属，不是资源名额。

## 核心创建请求

agent.create 在当前连接的 Host 内执行；session.create 指向已明确的 Agent。公共请求使用完整工程字段，模型工具只暴露使用意图所需参数，由适配层生成编号、整理配置及文本；AgentConfig 与 SessionOverrides 复用第 2 章的配置及覆盖规则。

```typescript
type StorageMode = "persistent" | "memory";

type SessionOptions = {
  mode?: StorageMode;
  overrides?: SessionOverrides;
};

type AgentCreate = {
  operation_id: OperationId;
  name: string;
  mode: StorageMode;
  config: AgentConfig;
  initial_message?: MessageInput;
};

type SessionCreate = SessionOptions & {
  operation_id: OperationId;
  target: AgentRef;
  initial_message?: MessageInput;
};
```

`agent.create` 不接收额外 Session 选项。`session.create` 中，Session 的 mode 省略时继承所属 Agent，memory Agent 下不能创建 persistent Session。initial_message 省略时只创建空对象；提供时复用 MessageInput，不再附一个可能与新 Session 不同的目标。消息 mode 在核心接口中明确填写；模型工具的首条消息同样使用 text，由适配器构造 initial_message 并采用 follow_up。首条消息的 MessageId 与创建 operation_id 分开生成，均逐层贯穿。

创建配置在目标 Agent 的边界选定版本并形成独立 Session 配置。带任务的委派在首次输入接受前完成范围接管及必要观察；工具可在一次模型调用内部组合空对象创建、登记、订阅与 send。创建或投递回执不等待 Runner 加载、Turn 启动或子任务完成，实际受理后的工作继续归直接所有者。

## 统一业务回执

核心创建、投递与控制回执共用外层身份格式：`host_id` 与 `host_incarnation` 标明当前 Host 及运行，适用对象 ID、`operation_id` 和 `message_id` 各放一次，`result` 是该方法的结果分支。除保留独立定义的 `MessageAccepted` 外，各具体控制回执（`AgentCreateReceipt`、`SessionCreateReceipt`、`HostShutdownReceipt`、`AgentStartReceipt`、`AgentStopReceipt`、`AgentSetDefaultSessionReceipt`、`AgentUpdateReceipt`、`SessionUpdateReceipt`、`AgentDeleteReceipt`、`SessionDeleteReceipt`、`SessionControlReceipt`、`SessionCancelReceipt`、`TurnCancelReceipt`、`InputRemoveReceipt`、`CompactReceipt`、`CompactCancelReceipt`、`DirectoryMkdirReceipt`、`InteractionAnswerReceipt`）由具体方法返回值区分功能，不携带冗余 `.kind` 包装字段，也不设服务端 `Receipt` 轮询索引库；`host.reload` 直接等待完成并返回终态 `HostReloadResult`。独立实体记录和 Ref 的直接归属结构不变。

```typescript
type ControlReceiptBase<R> = {
  host_id: HostId;
  host_incarnation: HostIncarnation;
  operation_id: OperationId;
  result: R;
};

type MessageAcceptedFacts = {
  delivery: "accepted";
  queue: InputQueue;
  controller_revision: Revision;
  load_id?: LoadId;
  start_error?: Fault;
};

type MessageAccepted = {
  kind: "message.send";
  host_id: HostId;
  host_incarnation: HostIncarnation;
  result: MessageAcceptedFacts;
} & SessionRef & { message_id: MessageId };
```

`ControlReceiptBase` 是共享编译期结构模板，不是运行期实体或滞留缓存。每个已支持方法登记自己的具体回执类型，校验器检查必填字段、结果类型与字段间关系；不把全部功能字段设为可选。同进程、stdio、WSS 与工具复用这些定义，不要求每层重新序列化或再套一层对外回执。操作资格及业务是否生效仍由直接所有者裁定，结构校验不能替代身份、归属与状态检查。

控制回执在直接所有者已确定本次操作的接受或生效事实、接管后续工作并登记实际状态后形成；耗时停止、加载、校验与保存继续归原所有者，不要求等到全部结束才返回。立即生效的控制先落实状态，再返回对应事实；接受前拒绝沿用 Fault。回执仅表达形成时已知的结果，后续完成或失败通过既有状态（`session.state`／`SessionStateData.owned_work`）、事件和查询报告，不修改已经返回的回执或追加第二次调用返回。控制回执中的状态字段复用权威状态，不作为独立状态副本，也不以部分回执覆盖完整状态快照。

| 方法 | 外层操作与对象字段 | result 的事实 |
| --- | --- | --- |
| agent.create | operation_id 必需；agent_id、session_id 仅在相应对象已发布时出现；请求了初始消息才有 message_id | steps.agent、steps.session，以及适用的 steps.message；消息接受时再包含 MessageAcceptedFacts |
| session.create | operation_id、已有目标 agent_id 必需；session_id 仅在发布后出现；请求了初始消息才有 message_id | steps.session 及适用的 steps.message，不虚构 Agent 创建步骤；消息接受时包含 MessageAcceptedFacts |
| message.send | message_id、实际接收方 agent_id 与 session_id 必需（带 `kind: "message.send"`） | MessageAcceptedFacts；不强制提供 TurnId |
| host.shutdown | operation_id 必需；不填写 Agent／Session ID | 实际生效的 strategy 与 lifecycle，不能以受理代替退出完成 |
| workspace.mkdir | operation_id 必需；只含 Host 身份，不填写 Agent／Session ID | `status` 为 `created` 或 `failed`；`created` 必含实际 path，`failed` 必含 error |
| agent.stop | operation_id、agent_id 必需 | 实际 lifecycle：stopping／stopped |
| session.pause／session.resume | operation_id、agent_id、session_id 必需 | SessionControlFacts：实际调度、暂停原因、阻塞与驻留状态及 Controller 版本 |
| session.load／session.unload | operation_id、agent_id、session_id 必需 | 同一 SessionControlFacts；loading／unloading 不表示已完成，load_id 只在实际适用时存在 |
| turn.cancel | operation_id、所属 agent_id、session_id、明确 turn_id 必需 | cancel_claimed、turn_state、controller_revision |
| session.close | operation_id、agent_id、session_id 必需 | lifecycle、controller_revision |
| session.compact | operation_id、agent_id、session_id 必需 | 原压缩的实际阶段、可确认结果与 controller_revision；受理不等于结束 |
| session.compact.cancel | 本次 operation_id、target_operation_id、agent_id、session_id 必需 | cancel_claimed、目标原压缩的实际阶段、可确认结果与 controller_revision |

普通 message.send 的实际接收方直接由外层 agent_id、session_id 表达，不再重复嵌套 receiver。`MessageAcceptedFacts` 在 message.send 回执中直接放在 `result`。`AgentCreateResult` 与 `SessionCreateResult` 仅在初始消息已接受时通过 `result.accepted` 返回同一结构，其他情况省略该字段。load_id 只是回执形成时实际存在的加载编号；start_error 只报告当时已知的绑定前启动错误，省略两者都不能推导任务已开始。

## 创建回执的字段约束

```typescript
type CreateStep =
  | { status: "pending" | "running" | "succeeded" | "not_attempted" }
  | { status: "failed"; error: Fault };
```

创建回执的 result.steps 按上述 kind 表列出实际涉及的步骤，步骤内只放状态与适用 Fault。pending／running 用于查询仍在进行的创建进度；正常创建调用返回已成功、失败或因前置失败跳过的阶段事实，不为进度另设通用操作生命周期。对象步骤 succeeded 表示实际已发布，消息步骤 succeeded 表示输入已被目标接受。

| 条件 | 必须成立的字段关系 |
| --- | --- |
| 对象未发布 | 不返回该新对象的 ID；已生成但未发布的临时编号不能作为可用对象引用 |
| 对象已发布 | 保留该对象真实 ID，后一步失败不自动回滚 |
| 没有 initial_message | 省略 message_id、steps.message 和 result.accepted |
| 请求了初始消息，但前置创建失败 | 保留请求的 message_id，steps.message 为 not_attempted，不填 accepted 或接收队列 |
| 消息明确未接受 | steps.message 为 failed 并附 Fault，省略 result.accepted |
| 消息已接受 | steps.message 为 succeeded；result.accepted 包含 delivery=accepted、实际 queue、controller_revision，外层 agent_id/session_id/message_id 必有 |
| 已接受且回执形成时知道绑定前启动错误 | 保留上述接受事实，另附 result.accepted.start_error；不把 message 步骤改为 failed |
| 仍在等待或执行某一步 | 如实报告 pending／running，不写成因前置失败而跳过的 not_attempted |

上表是创建回执有效组合的定义，实际类型及校验须限制这些组合；不能把示例中暂未出现的字段一律视为无条件可选。不增加笼统 success 或 completed 字段来替代创建步骤、delivery、Turn 状态或保存事实。

例如 persistent Agent 已发布，随后公共存储不可用导致初始 Session 创建失败，初始消息没有投递。返回保留 A2 和 M1，不虚构 S2；所有短 ID 仅为示意：

```json
{
  "operation_id": "O1",
  "host_id": "H1",
  "host_incarnation": "R1",
  "agent_id": "A2",
  "message_id": "M1",
  "result": {
    "steps": {
      "agent": {
        "status": "succeeded"
      },
      "session": {
        "status": "failed",
        "error": {
          "type": "HOST_STORAGE_UNAVAILABLE",
          "code": 1101,
          "message": "公共存储不可用，初始 Session 未创建"
        }
      },
      "message": {
        "status": "not_attempted"
      }
    }
  }
}
```

## Host 退出请求与回执

请求作用于当前连接的 Host，可信调用上下文与当前操作资格沿用第 10 章，不在请求中自报权限。operation_id 由调用方代码生成，strategy 必填；返回复用 ControlReceiptBase。

```typescript
type HostShutdownStrategy = "graceful" | "force";

type HostShutdownRequest = {
  operation_id: OperationId;
  strategy: HostShutdownStrategy;
};

type HostShutdownResult =
  | {
      strategy: "graceful";
      lifecycle: "draining" | "stopping" | "stopped";
    }
  | {
      strategy: "force";
      lifecycle: "stopping" | "stopped";
    };

type HostShutdownReceipt = ControlReceiptBase<HostShutdownResult>;
```

Host 在本层接受退出、固定实际策略并封闭相应的新业务入口后，返回形成时的状态；已接管的逐层排空或停止、必要保存与清理由 Host 继续跟踪。draining 表示完成剩余工作中，stopping 表示停止及收尾中，只有第 3 章的退出屏障全部满足才可写 stopped；force 与 draining 不是有效组合。回执不等待整个退出完成，也不为等待客户端接收或确认而延迟实际退出。

result.strategy 表示当时实际生效的策略。已有 graceful 可由明确 force 请求升级；force 生效后，再请求 graceful 仍返回 force 和真实状态，不降级或恢复执行。同策略再次请求也只返回当前事实，不重开退出流程；每次独立调用仍使用自己的 operation_id，不引入请求防重或回执重放。目标已停止且当前入口仍能合法访问时可返回 stopped；原入口或对象已不可访问时沿用实际调用错误，不伪造可达回执。

后续进度通过已有 host.info、host.state 及所属对象查询观察，沿用同一份实际退出策略、生命周期和必要阻塞原因，不新增退出事件通道。保存失败保持实际状态及 Fault，不能用连接断开推断保存成功或退出完成；最后一条回执或终态事件不保证送达，重启也不追补旧退出操作。

例如模型正在输出时请求 force，Host 接手并开始中止执行，先返回下列形成时事实。Session 随后经原结束路径接手实际 partial 和工具结果，完成必要 JSONL 保存与清理后 Host 才 stopped。短 ID 仅为示意。

```json
{
  "operation_id": "O1",
  "host_id": "H1",
  "host_incarnation": "R1",
  "result": {
    "strategy": "force",
    "lifecycle": "stopping"
  }
}
```

## 取消与关闭的请求回执

以下请求复用已经确定的 Session 调用上下文；跨公共调用边界时，适配层携带 SessionTarget 和适用的 BindingExpectation，无须为每次控制重新查询或登记当前 Session。独立调用仍明确提供目标。

```typescript
type TurnCancelRequest = {
  target: SessionTarget;
  binding: BindingExpectation;
  operation_id: OperationId;
  turn_id: TurnId;
  keep_inbox?: boolean; // 默认 false
};

type SessionCloseRequest = {
  target: SessionTarget;
  binding: BindingExpectation;
  operation_id: OperationId;
};

type TurnCancelReceipt = ControlReceiptBase<{
  cancel_claimed: boolean;
  turn_state: "cancelling" | "finalizing" | "finished";
  controller_revision: Revision;
}> & SessionRef & { turn_id: TurnId };

type SessionCloseReceipt = ControlReceiptBase<{
  lifecycle: "closing" | "closed";
  controller_revision: Revision;
}> & SessionRef;
```

cancel_claimed 只表示本次请求是否首次认领指定 Turn 的取消。true 时按 keep_inbox 处理认领边界已有的队列，仍以 turn_state 说明实际收尾进度；它不代表执行已经停止。此前已在 cancelling、finalizing 或 finished 时返回 false 和真实状态，不再次清除后来输入。指定 T1 的请求不改投当前 T2；目标已不存在时明确报告错误。

session.close 返回 closing 表示已封闭收件和新 Turn、正在完成规定收尾，closed 才表示生命周期已结束。根协作范围持有者须完成既定范围收尾；普通成员仍只关闭自身。再次关闭时返回真实状态，不增加重复关闭状态。需要等待实际结束时沿用现有事件或等待接口，调用等待期限不改变这些状态含义。

## 其他常用控制回执

agent.stop 与 Session 的 pause、resume、load、unload 继续使用既有对象调用上下文和 operation_id；跨公共边界时由适配器携带必要目标。以下分支只复用已有状态字段，SessionControlFacts 是第 9 章权威状态的控制相关部分，不新增控制任务实体或状态版本。

```typescript
type AgentStopReceipt = ControlReceiptBase<{
  lifecycle: "stopping" | "stopped";
}> & {
  agent_id: AgentId;
};

type SessionControlFacts = Pick<
  SessionStateData,
  "scheduling" | "pause_reasons" | "block_reason"
  | "residency" | "load_id" | "controller_revision"
>;

type SessionControlReceipt = ControlReceiptBase<SessionControlFacts> & SessionRef;
```

agent.stop 在目标 Agent 已封闭本方接收与调度、接管逐层停止工作后返回 stopping 或实际 stopped；下层取消仍按原 keep_inbox 语义保留约定队列，不借用普通取消的默认清队列行为。Agent 不因回执新增独立 revision，stopped 也不表示所属 Session 已 closed。

session.pause 先落实暂停再返回，scheduling 必须反映 paused，并在安全步骤边界暂停活动 Turn 同时向未关闭的委派子孙级联 `parent_paused`（在暂停期间新登记的子委派自动继承 `parent_paused`）。session.resume 保留历史校验、可解除暂停及真实硬阻塞要求：尚在加载或校验时返回真实驻留、暂停或阻塞事实，不声称已经恢复执行；条件满足后才按原边界解除相应暂停，并对委派子孙仅清除 `parent_paused` 而不覆盖其独立 `explicit` 暂停（直接对 `parent_paused` 子会话调用 `session.resume` 可单独解除其暂停）。后续状态变化与失败沿用 Session 状态、事件和查询，不另返回第二份原调用结果。

session.load 不解除暂停，加载中如实返回 loading，失败沿既有 Fault 与 unloaded 状态处理。session.unload 仍先核对无活动 Turn、交互、压缩及待收尾工具等前置条件；有队列时先暂停，回执共同带出真实 scheduling、pause_reasons 和 residency。unloading 不等于 unloaded，load_id 按实际驻留适用性保留；唯一必要上下文仍由 Controller 持有。提前返回不放宽这些检查，不把状态字段当成已经完成或可以立即执行后续业务的保证。

## 手动压缩的请求与回执

手动压缩与取消复用已有 Session 调用上下文；独立调用明确提供目标。SDK、TUI 或工具适配层按既定规则生成 operation_id，沿标准分层接口交目标 SessionController。以下只列操作关联字段，其余压缩参数和实际阶段、结果类型复用既有压缩能力。

```typescript
type CompactRequest = {
  operation_id: OperationId;
};

type CompactCancelRequest = {
  operation_id: OperationId;        // 本次取消请求
  target_operation_id: OperationId; // 要取消的原手动压缩
};
```

启动请求的 operation_id 贯穿其回执、活动手动压缩状态和既有查询。取消请求使用自己的 operation_id，同时以必填 target_operation_id 定位本 Session 的原手动压缩；不新增 CompactionId、通用任务实体或另一套操作生命周期。自动压缩继续按实际 Session／Turn 归属处理，不为套用本结构虚构手动操作编号。

取消由目标 SessionController 核对当前操作资格、适用运行及原操作身份，并与压缩提交按原边界裁定。回执直接返回 `CompactReceipt` / `CompactCancelReceipt`（不含冗余 `.kind` 包装字段），`cancel_claimed` 只表示本次是否认领原压缩的取消，不表示执行已经停止；原操作已在取消或已结束时返回 false 和仍可确认的真实状态。已提交的历史不承诺回滚。session.compact.cancel 不清除两条输入队列，也不取消后来的 Turn 或另一项压缩；实际收尾后按第 5 章的暂停、阻塞及调度规则继续。

原压缩已无法查询时返回明确 Fault，不把缺失解释为未执行，不改投当前压缩。查询只读取直接所有者仍保留的数据，不为取消另建结果缓存或延长保留期限。调用超时或断线仍只表示未得到确认，不自动重发。

例如 S1 的压缩 O1 已结束，随后 O3 开始；取消请求 O2 延迟到达且 target_operation_id=O1。O2 只返回或处理 O1 的实际事实，O3 继续运行。

## 请求编号与关联

| 操作 | 编号 | 用途与处理所有者 |
| --- | --- | --- |
| 创建 Agent | operation_id | 关联 Host 所有的创建进度、初始 Session 与消息投递结果 |
| 创建 Session | operation_id | 关联目标 Agent 所有的创建进度与结果 |
| 控制操作 | operation_id | 关联直接所有者处理的操作与返回事实；目标和适用执行身份另行校验 |
| 普通消息及子完成通知 | MessageId | 标识消息，关联接收队列、后续执行、历史和查询；由目标 SessionController 接收 |
| 纯查询 | 不新增业务编号 | 按现有引用读取；RPC request ID 只关联本次传输的请求与响应 |

调用方代码在每次独立的创建或业务控制调用发起前生成 operation_id，在每条新消息发出前生成 MessageId；TUI、SDK 和工具适配层复用第 2 章的本地生成函数，模型不负责填写这些编号。接收方沿用调用方提供的编号，回复可以通过 in_reply_to 关联原消息。

同一请求在 Host → Session 逐层交办时沿用原 operation_id 或 MessageId，不因经过一层额外生成业务编号。一次创建附带首条消息时，创建 operation_id 与该消息的 MessageId 分别生成、分别关联；后续独立调用或新消息使用各自的新编号。

对外输入不另增 InputId，RPC request ID 不替代消息或操作编号。纯查询不新增业务编号。本版不把这些编号作为防重键，也不比较重复请求或重放旧回执。

控制请求核对可信调用上下文、当前操作资格、明确目标及适用执行身份和版本条件。turn.cancel(T1) 只作用于 T1，不能重新绑定当前其他 Turn；只有成功认领该 Turn 的取消时才执行附带的队列清除，已在取消或收尾时不再清除后来输入。各操作核对真正依赖的状态，不把整体 Controller revision 未变化作为所有异步完成的通用要求。

普通工具的迟到／重复回调仍按原调用状态处理，不能再次结算已结束的 ToolCall。独立子完成通知是新的普通消息，其来源须属于本次有效委派；父 Turn 已 finished 不构成拒收理由，也不能把旧执行回调伪装成新通知。这些执行身份与状态检查不依赖消息防重机制。

## 直接回执与协作关联

不设独立的 `Receipt` 轮询存储或额外回执/消息查询接口：创建、投递与业务控制直接返回各自回执（`host.reload` 直接等待完成并返回终态 `HostReloadResult`），后续阶段与状态通过 `session.state`（`SessionStateData.owned_work`）、`input.list`、`turn.result`、`events.subscribe` 观察，不为重试另存请求或回执，也不新增通用 Operation 实体。

协作读取区分启动 ToolResult、实际子执行和后来通知消息。委派关联可以把原调用、子 Session、任务 MessageId 和通知 MessageId 对应起来，但不证明一条输入独占整轮输出，也不使基础消息层生成请求 Completion。源 memory 已释放后只读实际接收方保留的数据；回执存在、正文可读和业务 outcome 分别表达。

子完成通知使用新的 MessageId，经 message.send 交原直接父 Session。投递时父方仍在执行则选择 steer，空闲则选择 follow_up；两队列规则处理此后的状态变化。消息包含真实结束事实、必要结果和委派关联，不覆盖原启动 ToolResult。客户端观察事件不自动变成通知或父模型输入，通知发布由委派范围所有者负责。

# 7. 工具架构与 agent 协作流程

## 客户端无关的工具边界

普通执行型工具可在没有界面的情况下执行。工具执行模块位于 Host 侧运行环境，由 Session 绑定执行资源，Runtime 沿既有工具接口调用；“Host 侧”表示部署位置，Host 对象仍只处理直属职责。工具通过必要的窄接口组合 Host、Agent、Session 能力，不依赖 TUI、GUI、Web 对象或其显示状态。

| 组成 | 要求 | 职责 |
| --- | --- | --- |
| 工具声明 | 必需 | 工具名称、说明和模型参数格式；外置时另有包名称、版本与入口说明 |
| 执行模块 | 必需 | 实际业务、结果与必要清理；复用 Runtime 现有工具接口和对象标准能力 |
| 标准结果与观察信息 | 必需 | 提供实际结果、错误及必要关联；输入、状态和实际产生的流式输出沿公共执行与事件设施提供 |
| 专属展示适配 | 可选 | 为支持的客户端提供更合适的卡片或视图；通用展示由客户端统一实现 |

执行侧提供可序列化的数据和真实关联，公共事件设施负责封装与分发，客户端负责订阅、显示缓存和绘制。观察复用 events.subscribe 与既有读取接口，不新增工具专用通道，也不把界面布局或渲染对象放入业务结果。工具没有产生流式输出时不伪造进度；关联由执行侧明确提供，客户端不靠解析正文猜测子 Session。数据来源与公共结构的映射统一见第 9 章。

以 agent 工具为例，执行侧委派范围维护原 ToolCall 与子 Session 的关联。启动调用完成后，客户端仍可按子方真实来源订阅输出并组合展示，不能将子输出重新记为旧 ToolCall 的执行进度。折叠卡片、停止观察或客户端断线不决定子任务结束；Host 仍运行时按既定执行与生命周期规则处理，完成通知与必要保存不依赖界面。

## 工具模块登记与 Session 绑定

工具模块直接复用 Runtime 的 Tool 接口。工具定义、一次调用和执行结果使用现有类型；包名称、版本、模块入口等信息按本章的工具包边界组织，不进入每次模型调用。

```rust
pub trait Tool: Send + Sync + 'static {
    fn spec(&self) -> &ToolSpec;
    fn execute<'a>(
        &'a self,
        invocation: ToolInvocation,
        context: ToolContext,
    ) -> ToolFuture<'a>;
}
```

| 现有类型 | 最小内容与用途 |
| --- | --- |
| ToolSpec | name、description、input_schema；提供模型可见的名称、说明与参数格式 |
| ToolInvocation | tool_call_id、tool_name、arguments；Rust 端通过 `arguments()` 借用参数或通过 `shared_arguments()` 取得共享的 `Arc<Value>`，JSON 仍为对象 |
| ToolContext | cancellation、deadline、output_sink；承接本次调用的取消、期限与实时输出出口 |
| ToolFuture | 返回 Result<ToolExecutionOutcome, ToolError>，沿标准工具机制完成或失败 |
| ToolExecutionOutcome | Completed(ToolOutput) 或 Failed(ToolOutput)；审批通过同步 `ToolPolicy`（`ApprovalRisk`／`ApprovalDecision`）由 `ToolBatchHost` 交互入口裁定 |
| ToolSet | 同时持有所选工具的声明和实现，交入本轮 ExecutionConfig |

Host 运行环境的装配代码登记可用工具模块，复用同一声明供 tool.list 查询；内置模块可静态登记，外置模块加载后接入相同约定。登记表示工具可被选择，不自动加入所有会话。Agent 的 tools 提供创建默认值；SessionConfig.tools 确定本会话的实际选择，允许在当前 Host 可用工具中覆盖 Agent 默认列表，默认列表不是额外权限上限。

新 Turn 准备时，Session 执行适配解析所选工具，为需要会话能力的实现完成绑定，再通过 ToolSetBuilder 的 register／register_arc 和 build 形成实际 ToolSet。该集合同时用于模型工具声明与执行查找；不能只过滤给模型看的说明，却仍绑定全部执行器。名称冲突、所选工具缺失或绑定失败按既有校验与启动错误规则处理，不静默删减、改名或替换工具。

需要对象能力的工具，通过后端构造函数或薄包装器获得必要的窄接口及可信调用上下文。来源 Session、当前 Turn／执行关联和内部调用资格由后端绑定，不能由模型参数自报；目标对象仍使用工具 action 的业务参数。agent 工具据此组合标准对象接口，按实际拥有的协作范围处理委派；不向普通 ToolContext 增加整份 Host、Agent、Session 或 UI 对象，也不要求所有工具使用统一的业务上下文大结构。

本轮工具声明和实现保持同一绑定，范围包含该公共 Turn 内的所有模型请求、工具调用和同轮继续。session.update 修改 tools 从下一 Turn 生效；Agent 默认值更新仅影响新 Session。资源更新、缺失处理及旧资源释放统一遵守第 2 章，普通调用与独立子执行的结束、取消和清理遵守本章及第 5 章既有所有权规则。

例如同一 Agent 下，S1 选择 read，S2 选择 read、edit、bash；两者各自构造 ToolSet，Runtime 只收到对应集合。S1 后续显式加入 agent 工具，从下一 Turn 起才可发起委派。进度、过程正文、结果与子执行关联采用第 9 章统一的公共观察映射。

## 工具包与加载范围

扩展包以 `ExtensionId` 唯一标识。内置包随 Host 构建，修改其代码须重新构建并重启；外置包由 Host 启动本机进程，无需重编译 Host。两者复用同一登记、声明、执行及观察契约。每包独立收集工具、Hook、命令、外部 Agent 驱动和模型提供商，校验后整体登记。驱动 ID 与包 ID 一致；包 ID 或全局工具名冲突、占用保留工具名均拒绝登记。命令按包寻址。

| 包信息 | 职责 |
| --- | --- |
| 包名称、版本 | 标识发行包，不替代模型使用的工具名称，也不作为新增运行期实体 |
| 后端模块入口 | 构建期登记的内置模块或本机进程启动配置 |
| 必要配置与实际依赖 | 仅声明真实运行条件，缺失按既有配置或启动错误处理 |
| 可选客户端适配入口 | 区分适用的 TUI、GUI、Web 部分，由对应客户端处理；没有专属适配时使用通用展示 |

上述内容确定工具包的最小信息边界。工具名称、说明和参数格式仍以 ToolSpec 为单一来源，不在包信息中维护第二份声明。Host 校验已配置的包依赖与加载顺序，不下载依赖或解析发行版本。

### 配置与代际切换

`<config-dir>/extensions.json` 仅含顶层 `extensions` 对象，以包 ID 为键；缺文件等同于 `{"extensions":{}}`。`host.json` 拒绝旧扩展字段。Host 单轮解码，拒绝重复顶层键、重复包 ID 及以位置数组替代声明或后端配置对象。每项可含 `enabled`、`depends_on`、`backend` 与 `ui`；Host 跳过 `ui`，不计入配置指纹。无 `backend` 时不登记后端；与已登记内置包同名时明确报歧义错误，使用 `backend: {}` 选取内置默认值。

`depends_on` 为依赖包 ID 数组，可引用已声明项或未列出的已登记内置包。拒绝重复依赖、自依赖、缺失依赖和环；启用项不得依赖禁用项。进程按拓扑层级启动，同层按 ID 排序。

`enabled` 默认 true，未列出的已登记内置包默认启用；贡献模型提供商的内置包必须显式列出，启用时须授予 `model_provider`。`backend` 下的 `kind` 默认 `builtin`，只能引用已登记包；`process` 不得与内置包同名。启用进程包必须配置 `backend.process.command`，可指定 `args`、`cwd`、`env`、启动／调用／退出超时和并发上限；`backend.settings` 为交给进程插件的对象。内置包不接受 `process` 或非空 `settings`，文件解码与程序化配置校验均拒绝非空内置设置。配置示例见[接入指南](docs/guide.md#configure-packages)。

`backend.grants` 指定能力上限，显式 `null` 无效。省略整个对象时内置包默认允许 `tools`、`commands`、`hooks_before_prompt`、`hooks_before_toolcall`、`hooks_observe`、`driver`，进程包默认全拒绝。`hooks_observe_payload`、`driver_approval`、`model_provider` 均须独立显式授权；显式对象中的布尔授权仅在值为 true 时生效。`backend.required` 指定必须实际登记的工具名、命令名、各类 Hook ID 数组及驱动布尔要求，观察负载仅作授权。禁用包不得保留非空要求。超权、缺项、握手失败均使候选配置整体失败，保留原发布结果。

仅进程包可配置 `backend.grants.automation` 对象，`agents` 必须为非空、无重复的 AgentId 数组。`allow_steer`、`allow_message_events`、`allow_output_events` 默认均为 false。最多同时启用 16 个带此授权的包。

`host.reload` 可切换已静态登记包的启用状态、装配进程包，并将资源和 Hook 一起发布。Turn 固定使用接纳时取得的一代资源，命令与外部压缩也持有代际租约。旧代停止接纳后等待在途工作结束，各代在自身租约排空后回收该代进程实例；强制关闭先发取消再等待回收。禁用包仍可发现，贡献不再供新工作使用。目录中禁用来源的 Agent 可保留，不能启动该驱动执行。已知的停用工具可保留选择但不参与执行；进程工具名称只在本次 Host 运行中记忆，禁用后冷启动须同步清理 `tools` 引用。未知工具仍报错。包市场、安装更新与客户端代码分发不属于 Host 职责。

### 本机进程协议与权限

进程通过 stdin/stdout 交换逐行 JSON-RPC 2.0，常规帧上限 4 MiB。协议 v4（`EXT_PROTOCOL_VERSION = 4`）的 `ext.initialize` 请求包含 `ext_protocol_version`、`extension_id`、进程实例 `instance_id`、`logging` 模式、`host_capabilities`、`settings` 和授权名称数组 `grants`。Host 能力声明不授予权限；Hook 授权使用点分名称，`driver_approval` 和 `model_provider` 分别映射为 `driver.approval` 和 `model.provider`。Host 先核对回复版本，再解码 `tools`、`hooks`、`commands` 和三个独立可选对象 `driver?: DriverCaps`、`model_provider?: ModelProviderCaps`、`automation?: AutomationCaps`。`driver` 下声明 `system_prompt_append`、`dynamic_prompt_fragments`、`compaction`、`approval`、`resume_capability`、`separate_session_prepare`、`structured_history_replay`、`chunked_history_import` 和可选 `resume_domain`；`model_provider` 当前使用 `{}`。Host 发出的请求按数字 ID 对应唯一 `result` 或 `error`。取消发 `$/cancelRequest`，正常退出通知为 `ext.shutdown`。

`host_capabilities` 是字符串数组，新增 `driver.strict_recovery`、`driver.idle_timeout`、`driver.host_tool_cancel`。`DriverCaps` 中新增 `strict_recovery` 和 `idle_timeout`，缺省均为 `false`，旧 v4 驱动沿用原流程。严格恢复要求 `resume_capability: "durable"`，拒绝同时启用 `separate_session_prepare` 或 `structured_history_replay`。依赖新语义的扩展须先核对 Host 能力。

常规帧按完整 JSON 编码（含信封和转义，不含行尾 LF）计量。发送方须将流式文本、推理和观察工具输出按 UTF-8 字符边界有序分片；不可拆的当前输入、工具参数、最终结果等超限须显式失败，禁止截断或发出半帧。正常关闭、异常退出和强制终止均须确认进程树回收：Unix 检查独立进程组消失，Windows 检查 Job Object 活动进程归零。仅根进程退出或管道 EOF 不足以确认，无法确认须报告清理失败。

环境隔离分两层。Host 对直属扩展进程以 `env_remove` 排除候选配置及已发布历史中的凭据变量名，禁止配置 `env` 重注入；其他变量可继承。启动下游 CLI 的驱动须在每次启动前用当前准备、Turn 或压缩请求的 `callback_token` 请求 `driver.env_exclusions`，按回复 `excluded_env_vars` 动态复核，查询失败不得启动。驱动对下游进程先 `env_clear`，再仅传入白名单中通过复核的环境变量。排除列表只传名称，启动快照不能取代实时复核。

Automation 分两阶段激活：经授权的进程在 `ext.initialize` 结果中声明 `automation: {}`；配置发布后，须等到 `ext.host_ready` 通知才可发起控制请求。通知参数含 `host_id`、`host_incarnation` 和 `automation: {id, agents, permissions}`，其中 `permissions` 给出上述三个布尔开关。Host 为该代进程实例分配独立受限连接，不占用人工 Operator。授权按 Agent 共享，覆盖其绑定的会话，不按创建来源隔离；仅约束直接 RPC，不提供传递性的工具、委派或 OS 沙箱。越权返回 `1004 / HOST_ACCESS_FORBIDDEN`。

Automation 请求 ID 为非空字符串（最多 128 字节），双向帧各限 1 MiB。每连接最多 8 个在途请求和 4 个订阅，出站事件队列满时终止受影响的订阅并通知 `events.resync_required`。

允许的方法仅为 `agent.get`、`session.list`、`session.get`、`session.state`、`session.context`、`session.history.read`、`turn.result`、`session.create`、`message.send`、`turn.cancel`、`session.close`、`events.subscribe`、`events.unsubscribe`。事件允许状态与完成，消息与输出须分别授权，禁止交互事件。Host 以扩展 ID 填写 `MessageSource::Automation`，输入与 User 共用队列，受 Session 输入限额约束；`steer` 须单独授权。

仅运行可信程序：进程继承宿主账号权限，Host 排除已知凭据环境变量并禁止经 `env` 重注入，不提供 OS 沙箱。`backend.process.logging` 为对象，`kind` 取 `none`（默认关闭）、`own`（插件自管）或 `host`；三者的子进程 stderr 均接 null。仅 `host` 模式接受限速的 `ext.log` 通知，参数限标准 `level`、有符号 64 位整数 `event_code` 与可选同类型 `detail_code`。Host 补齐包和实例身份后复用标准诊断管线，非法或超额日志丢弃。

扩展返回规范 JSON-RPC `error` 时，Host 按 UTF-8 边界保留 `message` 前 2048 字节，将控制字符和行、段分隔符替换为空格，前置 `[ext:<extension_id>] ` 来源标记；插件须自行避免在正文中写入敏感信息。畸形结果、非法协议帧、超时或异常退出等非业务错误只使用安全静态摘要，不回显原始帧。

Host 按调用场景校验 `error.data.fault_kind`，上游详情和重试提示按叶子定义接纳。`driver.config.inspect` 可报告 `HOST_CONFIG_INVALID`、`AGENT_CONFIG_INVALID`、`SESSION_CONFIG_INVALID`、`SESSION_CONFIG_CONFLICT`；缺失或越界时，`validate` 默认 `AGENT_CONFIG_INVALID`，`runtime` 默认 `SESSION_CONFIG_INVALID`。Driver Turn 允许上述四种配置错误、`FaultClass::TurnModel` 下的错误及 `TURN_EXTERNAL_SESSION_NOT_FOUND`，其他情况回落到 `TurnModelRequestFailed`。远端压缩错误固定为 `SessionCompactionFailed`（`3702`）。

- `tools.call` 接收 `call_id`、`name`、`arguments`、`workspace` 和只读 `context`（`host_id`、`agent_id`、`session_id`、`turn_id`），返回 `status`（`completed` 或 `failed`）与 `output`。身份投影不授予调用权。`tool.output` 通知以本次 RPC 请求 ID 作为 `invocation_id`，附 `stream` 和 `chunk`；跨 Turn 可重复的模型 `call_id` 不能用于路由。
- `hook.before_prompt`、`hook.before_toolcall` 和 `hook.observe` 按声明的 `scope` 匹配：`"all"`（默认）、`{"agent":"..."}` 或 `{"session":"..."}`。不得以局部作用域满足 `backend.required` 中全局要求的 Hook ID。`turn.finished` 观察包含 `outcome`；观察负载另行授权。
- `command.call` 只接收获准命令的上下文，无通用 Host 调用权限。`scope` 为 `host` 时省略 `session` 键；为 `session` 时仅投影 `session`（`SessionRef`）、`session_config_revision` 与 `workspace_root`（无工作区时为 `null`）。Agent ID 仅在会话引用中提供。命令结果对象只接受 `data`；业务结果见第 8 章。

#### 扩展模型提供商

原生 Agent 可通过 `ProviderApi::Extension(ExtensionId)` 选择扩展模型，`providers.<key>.api` 必须使用 `{"kind":"extension","extension_id":"..."}`。除内置 HTTP API 名外，裸字符串仍仅表示 `External` 驱动 ID，两种语法互斥。扩展模型不使用 Host HTTP 端点、密钥、请求头或传输选择。`ModelProvider` SPI 为候选资源中的每个配置模型绑定 Runtime `Model`，工具执行、重试与用量归属沿用原生 Turn 路径。

进程 `model.request.start` 传递 `provider`、`model`、`request` 和 `stream_token`（当前连接内请求 ID 的规范十进制字符串）。按接收顺序处理 `model.event` 通知中的同令牌 `event`，支持文本、推理、工具开始／参数片段／结束及至多一次用量。终态回复封闭队列，已接纳事件先交付；成功结果严格为 `{"finish_reason":...}`。首个接纳事件即确定交付已开始，后续错误不得降级为未开始。仅首事件前明确 `delivery_state: "not_started"` 且 `retryable: true` 的瞬时错误可进入 Runtime 重试策略；等待提示超过 30 秒则停止重试。超过 4 MiB 的请求本地拒绝，不发送；P1 进程模型不支持 opaque replay 或托管 `web_search`。

#### 外部 Agent 进程驱动

- `remote_generation` 隔离同一 Session 的远端会话代。`ExternalContinuity` 只取 `None` 或 `Confirmed`；持久会话在派发前先持久化失效屏障，结算后才可确认连续性。非严格驱动的 `driver.session.prepare` 独立探测恢复，不投递用户输入；其独立 `callback_token` 仅允许请求 `driver.env_exclusions`，拒绝业务回调，准备结束即失效。
- 返回 `Some(recovery_scope)` 的驱动（AGY）使用严格恢复，须支持 `Durable` 且作用域非空白。远端 ID 一经绑定即随 Host Session 终身保留。配置更新、切换 `source`、`session.rebind`、撤销连续性确认或隔离旧执行代均保留创建记录及绑定。新建、fork 或复制所得的新 Session ID 独立建立远端身份，不继承这两项记录。
- 首次 `session/new` 前，驱动须等待 Host sink 的 `begin_remote_creation` 成功。Host 先记录 `Creating`，持久 Session 写入 `session.json` 顶层 `external_creation`（`source`、`scope`、`turn_id`）。仅明确未创建时可用 `abort_remote_creation` 撤销。超时、断线等导致结果未知时保留记录，拒绝再次创建（`3402`），持久 Session 重启后仍生效。
- 创建成功取得 ID 后立即调用 `persist_recovery`，成功后才可投递业务输入。Host 同次保存清除 `external_creation` 并写入 `external_recovery`（`reference`、`scope`）；`memory` Session 仅在内存维护这些状态。迟到的创建结果可结算原记录，但不能授权旧执行代派发。复用或 `session/resume` 原 ID 无需再次调用 `persist_recovery`。
- AGY 的 `scope` 由实际配置目录和应用数据子目录确定。恢复和压缩须核对来源、恢复域与作用域；身份不兼容时拒绝使用并保留原记录。恢复失败禁止改用 `session/new` 或 `TextBootstrap`。未声明严格恢复的驱动沿用各自的连续性、恢复和历史引导规则。
- 恢复身份独立于交付和历史覆盖。仅凭恢复身份续接时覆盖为 `Unknown`；首轮或后续派发中断后保留 `uncertain_or_interrupted`，仅投递新输入，禁止自动重发。
- 结构化分批导入须支持结构化回放：`driver.history.import.begin` 和 `driver.history.import.batch` 暂存，再由 `driver.history.import.commit` 提交。
- 不支持结构化回放的外部 Agent 首轮需要历史引导时，Host 统一生成单一格式的精简交接包。历史软预算只约束历史内容；传输硬预算按实际序列化的完整帧核算，不得为适配预算截断当前输入。`ExternalHistoryCoverage::CompactHandoff`（`kind: compact_handoff`）记录省略的 Turn 数 `omitted_turns` 和截断的条目数 `truncated_items`。已持久化的 `ExplicitTrimmed` 检查点仍可读取。

- Host 仅向严格驱动发送 `driver.config.inspect`，传入 `mode` 与可选 `external_agent`。两种模式的 `result` 顶层均须为 JSON 对象，拒绝按字段位置编码的数组。`validate` 仅作纯校验，必须显式返回 `normalized_config` 键（对象保留外层键顺序，`null` 表示清空），不得返回运行时字段、启动下游进程或解析运行环境。加载或 reload 校验失败须回收候选代并保留原发布。`runtime` 按实际运行环境和 `excluded_env_vars` 解析非空 `recovery_scope`、可选 `profile_name`（用于用量 `key_profile`）和可选 `idle_timeout_ms`（1–86,400,000 ms）。
- `driver.turn.start` 使用当前 Turn 专属 `callback_token`，并发额度与工具及 Hook 分开；伪造或过期令牌无效。声明动态片段后可接收 `prompt_fragments`。严格驱动核对 `expected_recovery_scope`。普通驱动用 `turn.remote_session` 登记远端引用。进程驱动声明的 `resume_domain` 不得为空白、含控制字符或超过 128 字节；普通 durable 驱动必须声明域，严格驱动可省略。`ExternalAgentDriver::resume_domain_policy()` 在驱动代内保持稳定。`Unscoped` 只接受无域引用，`Required(Some(domain))` 要求完全匹配，`Required(None)` 禁止恢复。
- 严格驱动通过 `turn.remote_creation` 请求依次确认 `action: "begin"` 和 `action: "bind"`（带 `remote_session_id`），明确未创建时用 `action: "abort"`。复用原 ID 跳过创建。业务输入派发前必须取得 `turn.dispatched` 成功回复；仅写出 start 控制帧后失败为 `NotDispatched`，获准后断线为 `UncertainOrInterrupted`。获准前禁止工具、审批、波次等业务回调。
- `driver.turn.start` 成功回复必须显式携带 `delivery`；获准派发后禁止回退到 `not_dispatched`，`uncertain_or_interrupted` 可与 Turn 成功并存，只有 `delivered` 允许 `continuity_confirmed: true`。
- 严格 Turn 取消进入 10 秒 Settle-Only 窗口，仅允许原创建记录的迟到 `bind` 或 `abort`，不得开始新创建或派发。迟到的 `bind` ACK 仅确认绑定已保存，业务派发须独立授权。须等终态回复或进程树回收才可跨代复用该会话。正常 `/reload` 仅停止旧代新准入，已接纳的 Turn 持原代租约自然排空，仍可正常派发和回调。
- `idle_timeout` 监督分三阶段：Host 采用检查结果或默认 `model_timeout_ms`，通过 `effective_idle_timeout_ms` 下发有效空闲预算。准备阶段预算为 `max(model_timeout, effective_idle_timeout, 60s)`；`turn.dispatched` 获准后切换为 `effective_idle_timeout`。非空增量、观察工具开始／非空输出／结束、波次提交和实际领取引导重置空闲预算；活跃 Host 工具或审批暂停计时，全部结束后刷新。取消后进入独立、有界的结算期，进展不能续期。未声明该能力时整个 Turn 共享模型超时预算，等待审批暂停，回调不续期。
- 启用 `idle_timeout` 的驱动在派发后可用 `turn.progress` 报告活动工具状态推进（`kind: "tool_state_advanced"`，带 `call_id`）或提示回复结算（`kind: "prompt_reply_settled"`），禁止用作心跳；进入 `awaiting_older: true` 等待旧回复后，确认期限固定，不再延展。
- `driver.session.close` 是携带 `session_id` 和 `remote_generation` 的通知，使用独立的 64 项有界队列。写端先检查停止信号，再按取消通知、回调回复、会话关闭、普通请求、过期回调拒绝回复的顺序选择就绪帧。取出普通请求后、标记发送前再次检查关闭队列。队列满时记录告警并放弃本次入队，不终止共享进程或其他会话的工作。
- `turn.delta` 投递增量，`turn.wave_finish` 结清本波；`turn.context_usage`、`turn.title`、`turn.external_compaction` 分别报告上下文用量、标题和外部压缩。Producer 侧单槽合并 steering 唤醒，`driver.turn.steer_available` 只提示有引导，正文由 `turn.claim_steering` 领取。`turn.try_complete` 由 Host 检查待处理引导并裁定完成；尚有活动观察工具时不得领取或完成。
- 三段式观察取代旧一步式 `turn.observed_tool`：`turn.observed_tool_start` 登记 Turn 内唯一 `call_id`，仅活动调用可发送零到多次 `turn.observed_tool_output` 和一次 `turn.observed_tool_finish`。观察不授权执行。独立 `turn.request_approval` 要求 `driver`、`driver_approval` 授权及 `driver.approval` 声明，返回 `approved`；`turn.execute_host_tool` 仍由 Host 绑定身份并执行门控与审批。
- 严格驱动的多个 `turn.execute_host_tool` 请求可并发。驱动以 `$/cancelRequest` 通知携带该请求的 `id` 和 `callback_token`，由传输层单独取消排队或执行中的调用，不取消其他工具或 Turn；省略令牌时仅唯一匹配的请求可取消。初始帧及工具、领取引导、尝试完成的回复按需附带 `team_snapshot`。
- 驱动以 Request 发送 `turn.wave_finish`，携带实际 `usage` 和 `finish_reason`，等待 Host 提交并 ACK 后再发送终态；即使随后返回 Turn 错误，也须保留已确认波次的用量和结束原因（如 `length`）。
- `driver.session.compact` 请求含 `reasoning`、`model_timeout_ms`、`expected_recovery_scope` 和独立 `callback_token`，仅允许 `driver.env_exclusions` 回调。回复的 `outcome` 四态互斥：`compacted` 必须携带有效 `compaction: {compaction_id, summary?, context_tokens?}`，`unchanged`、`cancelled`、`failed` 不得携带压缩结果。`failed` 可报告脱敏的 `reason`；可选 `context: {used_tokens, window_tokens?}` 与 `usage` 独立报告，失败或取消仍保留已确认的检查点和实际用量。

### 内置只读历史工具 `find_history`

`supports_tools: true` 的 Agent 默认获得 `find_history`，即使配置的工具列表为空。Host 不改写持久化的 `SessionConfig.tools`。声明支持工具的 ACP Agent 须支持 HTTP MCP；无 MCP 能力的纯聊天 ACP 对端应配置 `supports_tools: false`。

工具只读当前 Session 在本 Turn 开始前的活跃路由，不接受跨 Session 目标。`from_position` 与 `to_position` 使用从零开始的闭区间；可按 `query` 做大小写不敏感的子串搜索，或按 `call_id` 精确匹配，两者互斥。`limit` 默认 10，范围 1–50。Host 返回的 JSON 上限为 24 KiB，历史内容标记为不可信。条目截断时 `next_position` 保持当前路由位置，续读用 `char_offset` 传入 `next_char_offset`（Unicode 标量偏移）。

### 内置本地工具边界（`read`、`write`、`edit`、`apply_patch`、`bash`）

内置工作区工具固定为 `read`、`write`、`edit`、`apply_patch`、`bash` 五项。本地工具的业务失败（路径不存在或越界、编辑无匹配或多处匹配、参数无效等）以 `ToolExecutionOutcome::Failed` 返回，结构化正文不变，模型与各前端看到同一结果；参数解析失败给出缺失字段或类型约束等具体原因，未知字段只说明期望的字段名，不回显模型提供的名称或取值。`read` 省略 `limit` 时按 2000 行或目录项读取，并以 `next_offset` 明确剩余范围；接受工作区外路径（`ask` 模式下需审批）。`bash` 的完整字节输出仍进入工具记录与观察；交给模型的结果中，单个输出流超过 16 KiB 时保留首尾 8 KiB 头 + 8 KiB 尾并自动落盘保存完整原始日志供 `read` 按页读取。超时的 `bash` 返回带部分输出与 `timed_out` 状态的 failed 结果；工具内部异常、panic 或无效交互契约则通过现有执行停止出口映射为 `TURN_INTERNAL_UNEXPECTED`，不再请求模型继续。当前调用保存真实失败结果，尚未执行的后续调用按取消结清。审批策略异常同样禁止执行并报告实际故障，不能伪装成用户或策略的明确拒绝。

文件编辑与写入在实际 Workspace 与工具调用归属下解析、检查路径并执行，复用现有文件变更锁、原子替换、权限与同步规则。保留原有换行与无末尾换行语义，不做模糊修复、不加入字节或匹配工作量配额。实际 worker 持有资源直到解析、文件工作、前后内容记录和清理完成，取消或截止点不使后台文件写入脱离所有者。执行策略按修改类工具处理，变更记录及结果报告真实效果，不把无法核实的结果报告为已应用，也不假称回滚。

原生 Agent 和 AGY 均可显式绑定 `apply_patch({patch})`。补丁只接受单一文本格式的新增、修改和删除；修改基于原文件逐段、有序、唯一、精确匹配。禁止重复目标、移动、模糊匹配和 Shell 回退。原生 `ask` 一次列出所有操作和路径，包含删除或工作区外路径时标为高风险。AGY 与 `edit` 一样通过 MCP 调用，审批取决于外部 Agent 发起的 ACP 权限请求。执行前统一预检，任一冲突均不写入；提交时逐文件复核并记录，同一 ToolCall 下每个实际操作有独立的变更记录。磁盘错误时停止并报告已应用、失败和未尝试的文件，不承诺跨文件事务。格式见[使用指南](docs/guide.md#multi-file-patches)。

## 客户端展示与交互边界

首版完成通用工具卡片、公共观察层和已有标准运行交互的 TUI 对接。Host 提供标准数据与操作接口，卡片布局、绘制、折叠及滚动由客户端负责；专属展示适配及其插件加载留到客户端后续规格。

| 场景 | 处理约定 |
| --- | --- |
| 工具没有专属展示，或该展示缺失、失效、不适用于当前客户端 | 使用同一标准数据的通用卡片，工具继续按真实状态执行，不重跑或改判失败 |
| 工具使用现有标准运行交互 | 沿原请求、答复、取消和期限规则处理；答复及其他控制遵守唯一操作端与原执行关联检查 |
| 标准交互暂时无人回答或客户端断线 | 保留真实等待，按原 pending、取消和期限处理；连接恢复不自动答复或解除暂停，新的有效操作端可回答仍未结算的原请求 |
| 工具必须依赖新增特殊客户端能力 | 作为后续工具接入范围，届时明确所需能力及不可用反馈；不以通用卡片代替完成任务所必需的交互 |

专属展示消费与通用展示相同的状态、正文、结果及子执行关联；展示内的业务操作仍调用现有标准接口并核对当前操作资格。展示适配不持有执行或委派生命周期，缺失、关闭或失效不改变工具结果、必要保存及子执行收尾。

具体展示入口、渲染回调和加载形式由对应客户端后续设计；需要新特殊交互的工具随其接入一并确定依赖声明与不可用行为。首版不增加能力协商平台、展示专用 Host 方法或工具调用协议，也不向客户端自动分发展示代码；已有运行交互能力继续保留。

## agent 工具承担的职责

本 Host 内通过一个扁平 schema 的 `agent` 工具薄封装 `create`、`send`、`inspect`、`wait`、`control` 五项团队协作原语。启动子成员后先返回受理事实；根协作范围接管子执行登记、最终数据交接、一次完成通知和范围清理。该范围属于工具适配，不是 Host 通用任务平台；Host、Agent、SessionController 仍各自处理直属对象，Runtime 仍只执行本轮标准工具。

| action | 工具层语义 | 使用的基础能力 |
| --- | --- | --- |
| create | 必填 `member` 与非空 `text`，启动委派子 Session；省略 `agent` 时沿用调用方 Agent，省略 `mode` 默认 `memory`；先核对委派权限并预留名额再受理 | `session.create`，标准文本投递、运行期关联及通用结果交接 |
| send | 默认以 `steer` 投递，显式 `follow_up` 留给下一 Turn；`target` 支持 `"parent"`、`"children"` 或 `"<member>"`（亦可用 `member` 字段）；返回接收事实，不等待任务完成 | `message.send`；仅限当前协作范围成员间协作，不允许任意 `session_id` 劫持 |
| inspect | 默认 `target:"team"`（返回实时成员列表、容量与 `available_agents`／`available_models`），也支持 `"parent"`、`"self"` 或 `"<member>"`（含可选 `cursor`／`limit` 分页历史） | 既有查询与读取，不从旧启动回执虚构最终结果 |
| wait | 等待活跃子成员或可消费的 `next-step` 输入；暂停仅排队，不消费消息、不代表指定子任务成功 | 标准工具等待、输入可用通知与取消；不轮询模型或生成伪结果 |
| control | `command:"cancel"`（指定 `member`，可选 `keep_inbox`）或 `command:"close"`（指定 `member` 或在根会话传 `scope:true` 收尾团队成员，不关闭根 Session） | 既有对象控制与工具范围收尾，交实际所有者执行 |

各 action 共用单层扁平 JSON 对象 schema（无 `oneOf`/`anyOf`/`allOf`/`$defs`/`$ref`），工具层按 `action` 校验必填字段与有效组合，不提供 `update`、`create(agent)` 或跨协作域 `session_id` 直接控制，也不把完整 Host 方法目录暴露为模型转发器。host.shutdown、访问密钥和删除历史等管理能力不暴露给模型。

## 模型工具参数

以下参数描述模型调用 `agent` 工具的业务输入，适配器生成新的 `operation_id`／`MessageId` 并沿既有上下文补齐运行关联。模型通过 `member` 句柄在当前协作范围内寻址，不能自行声明内部身份或权限。

| 调用分支 | 必填参数 | 可选参数与默认行为 |
| --- | --- | --- |
| create | 非空 `member`、非空 `text` | `agent`（来自 `inspect(target:"team").available_agents` 的配置 key 或 20 位 AgentId，省略时用调用方 Agent）、`model`（来自 `available_models`）、`reasoning`、`instructions`（追加到目标 Agent 基础指令之后）、`workspace`（默认继承调用方）、`mode`（`"memory"` 默认或 `"persistent"`）、`allow_delegation`（仅根会话可设 `true`，默认 `false`） |
| send | 非空 `text`，以及 `target` 或 `member` | `target` 支持 `"parent"`、`"children"` 或成员句柄；`mode` 默认 `"steer"`，可设为 `"follow_up"`；`in_reply_to` 可引用实际 `MessageId`（不可用于 `"children"` 广播） |
| inspect | 无 | `target` 省略时默认 `"team"`；可设为 `"parent"`、`"self"` 或成员句柄（或传入 `member`）；查看 `"self"`／`"parent"`／成员时支持 `cursor` 与正整数 `limit`（默认 6）读取有界历史 |
| wait | 无额外必填业务参数 | `members`（指定等待的成员句柄数组）、`timeout_ms`（默认与上限均为 `120000`） |
| control | `command`（`"cancel"` 或 `"close"`） | `cancel` 需 `member` 与可选 `keep_inbox`（默认 `false`）；`close` 需 `member` 或在根会话设 `scope:true` |

`create` 必须携带有效首条 `text` 与当前会话协作域活跃期唯一的短句柄 `member`（`^[A-Za-z0-9][A-Za-z0-9._-]{0,59}$`），不接受空对象创建；`member` 同时写入 `DelegationAssociation.name` 与子会话标题；不同主会话的协作域完全隔离，允许使用相同的 `member`，同一主会话内前序 `member` 结算后也可复用。`root` 保留为根会话的显示名，不可作为新成员句柄，也不新增同名投递入口；`parent` 始终指向直属父方。按句柄查找时优先命中当前活跃成员，其次命中最近结算的成员；名单保留历史条目，但旧同名条目与自身不标记为可发送。`inspect(target:"team")` 返回实时成员花名册、`delegation_capacity: { used, limit }`、`available_agents` 与 `available_models`（静态 `[System 4]` 前缀在 Turn 内保持不变以保护上游 Prefix Prompt Cache）；查看已回收的 `memory` 成员时返回已结算摘要。

`wait.timeout_ms` 指本次工具等待的可选业务期限，默认与上限均为 `120000` ms（2 分钟），并与已有执行期限取更早者，仍服从取消。显式传入 `members` 时执行队内成员核对：仅承认本委派范围内活跃或确已结算的成员，不认识、跨团队或调用方自身直接报错；省略 `members` 时，根会话同时监听当前委派域，非根成员仅等待可消费输入。只要当前 Session 有可消费的 `next_step`（`steer`，包括人工或 Agent）输入，`wait` 立即报告 `input_available`；关注的成员中任一原先运行中的成员结算时报告 `child_settled`，全部已结算时报告 `all_settled`（不等同于全部成功），并附带 `members` 状态快照。`wait` 不消费消息，被唤醒后是立即答复处理还是继续 `wait`，交由 Agent 自主判断。

返回沿标准 `ToolResult` 编码，ID 与关联按既定结构各出现一次；不增加 `stream` 动作、`wait_mode` 或迟到旧 `ToolResult`。

## 委派继承与协作上限

`agent(create)` 从调用方当前 Session 继承未显式覆盖的 `workspace` 与执行设置（审批模式、`execution` 参数）；目标为调用方自身 Agent 时同时沿用调用方当前的 `model` 与 `reasoning`。若显式指定 `agent`、`model`、`reasoning`、`workspace` 或 `instructions`，按参数覆盖或追加；创建并附带 `text` 的委派 Session 以任务首行（至多 60 字符）作为初始标题。参数解析失败时，未知字段诊断只列出该 `action` 分支接受的字段名，不回显模型提供的字段名或取值。

不处于活动成员关系的 Session 可作为根方启动新委派；活动成员默认不能启动 `create`。根方可在 `create` 时以 `allow_delegation:true` 授权该子成员派发直属子任务（默认 `false`，不接受向下转授，不写入持久化配置）。根方与所有获授权成员共用本协作范围的 `max_active_team_members`（默认 `12`），在创建前预留名额，满额直接拒绝；正常结算或启动失败后归还名额，已结算的保留成员或普通 `send` 消息不占名额。对已结算但仍打开的成员，原直接父方发送 `send(member)` 会沿用同一 Session 续接新任务并重新预留名额与建立完成交接；队友向其发送仅为普通消息，不新建委派、不改父方、不自动交接。

## 选择参与者或任务上下文

`subagent` 是使用层对受委派单元的称呼，不强制创建新 Agent。执行单位始终是 Session，同 Agent 下的 Sessions 拥有各自独立的历史与上下文；创建或切换不同角色/模型配置的 Agent 通过配置文件（`agents/*.json` + `host.reload`）或公共 RPC `agent.create` 完成，不由模型工具在运行期临时造 Agent 实体。

| 需求 | 选择 |
| --- | --- |
| 相同或已配置 Agent 下的独立并行子任务 | `agent(action:"create", member, text, agent?)`（默认 `memory`） |
| 希望跨重启保留子任务历史 | `agent(action:"create", member, text, mode:"persistent")`（需目标 Agent 为 `persistent`） |
| 调整后续轮次模型、Role 或工具 | 通过客户端／RPC `session.update` 修改，下一 Turn 生效 |
| 继续向活跃或已结算的保留成员发送指示 | `agent(action:"send", target:"<member>", text)` |

同 Agent 的 Sessions 也有独立历史。启动结果按原 ToolCall 返回；子完成通知固定投向原直接父 Session，不改投其他会话。需要背景时传摘要、结果或文件路径，不合并双方历史；同一活动中的追加输入不会重新指定父方，也不为每条消息承诺一份独占的最终结果。

## 派发与接收的建立顺序

主 Session 通过 Runtime 工具原语按普通 ToolCall 机制调用 `agent` 工具实现。工具根据目标 Agent 在其边界由 `session.create` 创建子 Session；同 Agent 和跨 Agent 均由 Host 按 SessionId 定位。

工具取得目标 Session 后，登记本次 Host 运行、`root`/`parent`/`child` `SessionRef`、任务 `MessageId` 和发起 `ToolCallRef`，准备通用结果接收，再投递首条消息；任何带初始消息的委派都须在目标实际接受任务前完成该登记与接收准备，不能先接受任务、再补建委派。

需要从任务开始观察时，调用方或客户端可使用 `events.subscribe` 订阅相应范围和类别；已有覆盖范围可复用。观察不等待 GUI／TUI 确认或在线，晚订阅只补读实际仍保留的数据，不因此延长 `memory` 生命周期。

范围所有者在原启动 ToolCall 返回前接管已接受子执行。子任务极快完成时，通知可以先被父方排队，但不作为启动工具的 ToolResult，也不破坏该次模型工具调用与启动结果的配对顺序。

结果交接须让范围所有者取得必要正文和结束事实，而非只留下结束事件或即将失效的源引用。不能在 `memory` 子方释放后再靠观察事件补查结果；复用已有执行返回、结果流和生命周期能力，在派发前建立接收。只保留当前执行和投递需要的关联，不建立永久任务表、单独回传地址或可靠消息平台。

## 启动即返回、完成另行通知

| 事实 | 所有者与结束边界 | 主方看到什么 |
| --- | --- | --- |
| 启动工具调用 | 归发起 Turn；创建／投递受理并完成接管后返回 | 标准 ToolResult：适用的 Host／Agent／Session／Message ID、`member`、真实创建步骤与接收状态 |
| 独立子执行 | 归目标 Session；根协作范围持有运行期关联和收尾责任 | 可独立观察子状态及输出，父 Turn 可先结束 |
| 子执行完成通知 | 由范围所有者在子方完成且队列为空时投递其最终 Assistant 答复；只发布本次实际结束一次 | 原父方 busy 时 `steer`，idle 时 `follow_up`；实际结果不补写旧 ToolResult |
| 显式 wait 调用 | 归当前 Turn，等待 `next-step` 可消费、目标结算或取消／期限；显式暂停不因队列非空反复唤醒 | 返回等待原因与成员状态快照；之后由正常模型请求边界消费输入 |

启动结果中的“完成”只表示该次创建／投递工具已完成，不能标为“子任务已完成”。任务最终成功、失败或取消由后续执行事实和通知表达。普通工具仍按调用契约返回自己的最终结果，不能任意把未完成工具丢给后台。

Session 等待 Runtime 工具原语按标准工具协议结清当前工具批次，完成保存屏障后再准备后续请求，不需要支持未闭合 ToolCall 跨过后续模型请求的特殊编码。父方无当前工具续跑且无可消费 `next-step` 时，可正常结束 Turn；独立子任务稍后完成，以新消息继续当前允许的下一步或开启新 Turn，不重开 `finished`。

## 子任务完成与数据交接

子执行的成功、失败、取消与 Session 的存储／保留模式分别表达。临时子 Session 只在本次活动真正收尾后关闭；普通 Turn `failed`/`cancelled` 后若还有保留输入，仍可驻留，不能提前发委派最终通知。队列已结清或被明确处置、必要工作完成并交出结果后，才通知真实结束原因；`persistent` 或复用的普通 Session 可继续 open。单个 final、暂停、管理性 close 或断线不证明业务成功，Turn 错误可独立及时观察。

| 阶段 | 真实状态与数据归属 |
| --- | --- |
| 子方已接受任务 | 启动 ToolCall 返回受理结果，子执行继续 |
| 子方执行中 | 目标 Session 负责执行；范围所有者负责关联、结果接收和范围收尾 |
| 子方本次执行结束 | 固定结果和原因，必要数据交给通知所有者，临时子方可释放 |
| 最终消息已接收 | 主 Session 的队列接手文本及关联；入模时按实际消费顺序进入历史 |
| 主方保存完成 | 只对实际写入并同步的记录声明 `persisted`，不反过来延长子方生命 |

`memory` 子方释放前，必须把必要结果交给根协作范围的通知所有者，由后者持有所需文本并调用标准 `message.send`。父方接收后由其队列接手；调用失败或未得到确认时，如实报告该次调用问题并结束本次通知处理，不自动补投或为重试保留正文。父方已关闭／释放或根范围正在关闭时，停止通知唤醒，不复活父方、不改投其他会话，也不为未来读者建立源方缓存。

启动 ToolResult 和最终通知分别记录。范围所有者通过标准 `message.send` 交出通知，主 SessionController 按自己的输入与历史规则管理；不跨层写主方文件，不回填旧 ToolResult，不在旧历史中间插入新结果。主方 `persistent` 时，启动回执随原工具批次保存，最终通知在实际消费后作为新输入按相应模型响应或收尾批次保存；`memory` 的结果随实际保留范围存在。通知仅排队时不增加恢复记录；接受、入模和落盘三个事实分开。

子方全部历史、中间流式片段和内部工具过程不自动复制到主方。需要进一步细节时，接收方可通过 `inspect(member, cursor?, limit?)` 按需分页读取，或读取子方已写入工作区的文件。`memory` 子方和 Host 不另建结束后的正文仓库。

## 等待、取消、退出与迟到结果

启动调用未受理前取消，按已发生的创建和投递事实清理；目标已受理并被范围接管后，父 ToolCall 或父 Turn 的结束／取消不自动撤销子执行。独立 `wait` 超时只结束本次等待，不证明子方已取消或已成功。真正取消子方时，通过 `control(command:"cancel", member)` 或公共 `session.cancel` 执行。

`turn.cancel`／`session.cancel` 默认取消当前父活动并清除当时两队列，`keep_inbox=true` 可保留；不自动设置显式暂停，也不取消已独立受理的子方。之后到达的有效完成通知可启动新 Turn，除非父方已暂停、阻塞或关闭。单个成员 close 只结束指定成员，不能以团队工具关闭调用者自身或根方；根协作范围工具 close 先停止该团队新委派与通知，再收尾后代，不关闭根方及其当前工作。显式 session.close 根 Session 仍收尾团队。TUI 切换和断线不等于上述取消或关闭。

普通工具的迟到返回仍按原运行、Turn、ToolCall 拒绝重复结算；异步子执行的完成通知则是新消息，父 Turn `finished`、启动 ToolCall 已结束或父 Runner 已换 `LoadId` 都不自动使它失效。其有效性来自本次仍存活的委派范围和原目标 Session 的接收资格。Host 重启后旧范围失效，不从历史重建通知、不自动恢复中间父方。

## 查询与工具调用示例

`inspect` 默认返回当前团队状态（`target:"team"`），包括成员状态、容量与 `available_agents`/`available_models`；传 `target:"self"`、`target:"parent"` 或 `member:"<name>"` 可读取对应会话的状态与有界历史（`cursor`／`limit`）。子方仍存在时也可按需读取其输出；关联复用 Session、任务消息、通知 MessageId 和发起 ToolCallRef，不建立独立持久任务结果库。

根方或有权且未达到上限的委派成员可用简写启动同 Agent 的并行工作，创建工具在受理后返回，不等待子任务完成：

```javascript
agent({ action: "create", member: "review", text: "Review /repo/app 的本次改动" })
agent({ action: "inspect", target: "team" })
agent({ action: "wait", members: ["review"], timeout_ms: 120000 })
```

根方需要 Lead 带队时可调用 `agent({action:"create", member:"lead", text:"协调两项复核", allow_delegation:true})`。Lead 使用团队的剩余名额；同组沟通仍用普通 `send`（`target:"parent"`／`"children"`／`"<member>"`），不必为发消息开启委派。

完成通知采用新的普通文本 Message，说明实际来源、任务关联、结束原因和必要结果，关联继续复用原任务消息、子执行及发起 ToolCall。失败或取消时据实说明，不把接受回执或某次 final 当成成功；流式过程仍走标准观察，不逐片注入主模型。

# 8. 首版公共接口目录

## 范围与交互标记

以下 60 项本地资源方法全部属于首版，完整方法目录只在本章维护（与 `crates/host-protocol/src/catalog.rs` 及 `crates/host/src/operations.rs` 严格一致）。它们只操作当前入口对应 Host 的资源；引用中的 `host_id` 仅校验归属，不按其连接或转发其他 Host，不接收代转发地址，也不预留 Host 间管理方法。异属目标明确拒绝，不能剥离限定后改投本地对象。Host、TUI 与 Runtime 的实际对接要求见“实现路线与验收”。

已列名方法的数量表示首版功能范围。创建、投递、执行控制、存储、配置提交、认证／操作权及实时事件衔接按正文完整契约实现；对象列表、模型和工具列表、配置查看、工作区／差异读取与诊断摘要只需基本功能，满足当前 TUI 和工具使用即可。列表提供明确顺序、实际需要的筛选与基础分页，长内容按需分段；不为辅助接口提前开发通用查询包装、复杂统计、注册平台或额外生命周期。

同进程 API、RPC 与模型工具复用同一业务实现；`persistent`／`memory` 区分保存方式；保留与释放由使用范围及生命周期契约决定，不新增 `self.*`、`memory.*` 或 `remote.agent.*` 方法族。不设置独立 Role CRUD，也不向模型暴露任意方法字符串转发器；方法可供管理客户端使用，不代表全部成为模型工具。

| 标记 | 交互方式 | 返回含义 |
| --- | --- | --- |
| Q | 查询 | 当前数据或快照 |
| C | 控制命令 | 操作或启动结果 |
| D | 业务投递 | 接收事实，不等待业务完成 |
| S | 订阅 | 持续观察事件 |

标记描述交互形式，不决定客户端操作权限。例如 `events.unsubscribe` 属于 C，但取消自己的观察不修改业务执行，不需要取得 Host 操作权；业务写入按实际效果遵守统一操作权规则。

客户端认证、连接初始化、首条有效连接取得操作权及当前控制状态读取也属于首版。60 只统计下表已列名的资源方法。接入初始化沿既有认证与可信连接建立流程返回第 10 章的 `ConnectionInfo`，不新增独立连接业务方法或额外查询步骤；不再设置客户端身份登记或接管入口。

## Host 管理 6 项

| 接口 | 类型 | 职责 |
| --- | --- | --- |
| host.info | Q | Host 身份、当前运行、服务状态、能力与资源、control 字段复用客户端操作权状态，以及轻量日志健康信息 |
| host.config.get | Q | 返回脱敏、不含凭证明文的 `HostConfigDescription` 只读配置与资源视图 |
| host.extensions | Q | 参数 `{}`；`HostExtensionsSnapshot` 返回 `host_incarnation`、`config_revision` 和 `packages`。包描述含 `id`、`kind`、`enabled`、`health`、`tools`、`hook_points`、`commands`、布尔值 `model_provider` 和可选 `external_agent`。命令描述含 `name`、`description` 与 `scope`；`external_agent` 含 `id` 和 `supports_compaction`。不探测实时对端，不返回启动配置或私有设置。 |
| extension.call | C | 需操作权，以 `operation_id`、`extension_id`、`command` 调用已启用命令。可提供 `args` 和 `expected_revision`。`scope` 为 `host` 时拒绝 `session` 和 `expected_session_revision`；为 `session` 时必须提供 `session: {session_id, binding}`，可指定 `expected_session_revision`。校验指定的 Host 和 Session 配置版本；会话上下文不扩大权限。 |
| host.reload | C | 重读启动时绑定的配置目录，等待全部应用完成并直接返回终态 `HostReloadResult`；需重启或准备失败时整次不应用；请求只含 `operation_id` 与 `expected_revision` |
| host.shutdown | C | graceful 完成剩余工作，force 立即停止业务并完成必要保存与清理；接手后返回实际策略与退出状态，后续由 Host 持有；允许升级 force，不降级 |

`host.info` 同时承担轻量健康读取，不另设同义 `ping`／`health`／`describe`。日志健康不增加 Host 生命周期。

`extension.call` 返回 `host_incarnation`、`config_revision`、`operation_id`、`extension_id`、`command` 和业务 `data`。命令如需分页或业务版本校验，由插件在 `args` 与 `data` 内定义；请求和结果均拒绝额外的顶层字段。Host 不定义展示或交互动作，界面由前端负责。

## Agent 管理 7 项

| 接口 | 类型 | 职责 |
| --- | --- | --- |
| agent.create | C，可带 D | 组合创建 Agent 与初始 Session，可带初始文本消息；省略消息时只创建对象 |
| agent.get | Q | 身份、mode、配置与运行汇总；操作归属从 Host 读取 |
| agent.list | Q | 查询本 Host 的 Agent 摘要，支持基础分页 |
| agent.update | C | 部分更新明确配置与元数据，默认值仅影响之后新建的 Session |
| agent.start | C | 启用已有 Agent 的服务与调度 |
| agent.stop | C | 停止其接收与执行，保留约定数据 |
| agent.delete | C | 按生命周期前置条件和明确级联范围删除 Agent 及约定数据 |

`agent.create` 使用 `AgentCreate`，返回 `AgentCreateReceipt`，按步骤报告 Agent、初始 Session 和可选消息的实际结果。初始 Session 继承新 Agent 的模式和配置。

创建 Agent 不建立另一份客户端操作归属。`agent.update` 不隐式改 ID、归属或 mode，不遍历更新已有 Sessions；调整已有 Session 要明确调用其更新接口。

## Session 与团队管理 16 项

| 接口 | 类型 | 职责 |
| --- | --- | --- |
| session.create | C，可带 D | 创建绑定指定 Agent 的会话，可带初始文本消息 |
| session.rebind.preview | Q | 预览模型兼容性、工具与审批差异、历史范围、容量、跨后端披露与阻塞原因 |
| session.rebind | C | 依预览校验运行实例、配置、绑定、路线和历史位置，提交指定 Agent 与覆盖项 |
| session.reconcile | C | 对账尚未确认的绑定变更 |
| team.retire_scope | C | 显式退役阻塞切换的协作范围 |
| session.get | Q | 身份、归属、mode、元数据与仍可读取的有效配置 |
| session.list | Q | 查询指定 Agent 的会话摘要，提供实际需要的简单筛选与分页 |
| session.update | C | 更新允许的标题、本会话 Role 及其他配置；Role 与执行配置供下一 Turn 使用，保留历史 |
| session.state | Q | 小型权威快照；结束后只读实际仍存在的终态元信息 |
| session.load | C | 加载仍有的内存上下文，或读取并校验 persistent JSONL |
| session.unload | C | 释放执行资源，不丢弃仍需继续的唯一上下文 |
| session.pause | C | 暂停后续自动推进 |
| session.resume | C | 必要时读取并校验 JSONL，继续当前运行内允许恢复的消费 |
| session.cancel | C | 取消当前推进，默认清除已有两队列，可明确 `keep_inbox`；不自动暂停 |
| session.close | C | 封闭接收并按规则处理未消费输入和收尾，进入不可 reopen 的 `closed` |
| session.delete | C | 按生命周期前置条件和明确范围删除数据 |

`session.state` 返回轻量权威状态，不携带完整 Role、正文或历史；`session.get` 返回对象元数据和有效配置。对象回收后只返回实际仍存在的记录，找不到目标沿用统一错误；不为终态查询补建 memory 上下文或新增保留缓存。

load／unload 管驻留，resume 管允许的后续消费；关闭后的两种 mode 都不能 reopen。损坏或不完整 JSONL 返回 `SESSION_HISTORY_LOAD_FAILED`，保持加载或执行阻塞；再次 resume 必须重新通过校验，不能清除错误后使用残缺上下文或向已知损坏历史追加。读取历史不重派旧输入，也不恢复旧 Turn、队列或等待关系。

不设置外部 `turn.start`；SessionController 认领输入、绑定 Turn 与配置后，由既有驱动任务调用模型和工具原语。控制语义、模式回收和删除范围由生命周期章节统一定义。

## 消息与输入 3 项

| 接口 | 类型 | 职责 |
| --- | --- | --- |
| message.send | D | 标准逐层投递 text，目标接收后返回，不等待加载或 Turn 启动；普通输入和子完成通知使用相同两队列规则，普通 ToolResult 仍沿原调用返回 |
| input.list | Q | 分别查询 `next-step`、`next-turn`（含 user 与 agent 通道）及其队内顺序，不暗示全局 FIFO。`QueuedInputRecord` 保留 `delegations`，为空时省略 |
| input.remove | C | 按 MessageId 移除队列中尚未绑定的指定输入 |

`input.remove` 用 `SessionTarget`、`BindingExpectation` 与 `MessageId` 定位，按需携带 Controller 前置条件；已绑定输入不能作为排队条目撤回。消息回执不表示委派业务完成：启动事实读原 ToolResult，最终结果读实际通知消息或仍保留的子执行数据。输入被明确移除或取消清除后不自动重投；缺失不证明未执行。

## Turn 3 项

| 接口 | 类型 | 职责 |
| --- | --- | --- |
| turn.cancel | C | 取消精确指定的 Turn |
| turn.result | Q | `TurnResultSnapshot` 顶层包含 Session 身份、`turn_id`、字符串 `origin` 和按 `position` 严格递增的 `records`（`record` 为 `item` 或 `partial`）。`origin: "retained"` 另含 `load_id`、`info`、`config`；`origin: "saved"` 另含 `terminal`，其位置必须晚于全部记录。拒绝顶层缺失、混用或未知字段 |
| turn.output.read | Q | 读取该 Turn 当前实际可用范围的正文投影 |

`turn.cancel` 先核对指定执行，仅成功认领取消时才执行附带的队列清除；已认领正常结束或其他终态时，不得清除等待下一轮的输入。默认仅清除该认领边界之前已排队的输入，`keep_inbox=true` 明确保留；指定 Turn 已在 `cancelling`、`finalizing` 或 `finished` 时，不再执行该次取消附带的队列清除。Agent.stop 等承诺保留队列的操作复用取消入口时，须明确使用保留选项。

## 数据与运行交互 23 项

| 接口 | 类型 | 职责 |
| --- | --- | --- |
| provider.list | Q | 查询用户已配置的提供商只读描述（协议、流模式、超时、默认出口网络、显式覆盖与自定义 Header 数量） |
| model.list | Q | 查询用户已配置、当前 Host 可提供的模型选项与必要描述 |
| network.list | Q | 查询内置 `direct` 与用户已配置的命名出口网络配置及当前可用性（脱敏，不含凭据或宿主机绝对路径） |
| network.select | C | 指定单个 HTTP 提供商或省略 `provider` 批量选择全部 HTTP 提供商；指定非 HTTP 提供商返回 `HostConfigInvalid`。`network: null` 清除覆盖。只影响后续资源绑定，不写入 Session 配置或切换活动 Turn |
| tool.list | Q | 查询现有已注册工具，必要时按 Agent／Session 的配置查看启用集合 |
| usage.query | Q | 查询跨会话及按根会话/单会话（`root_session`/`session`）筛选的 Token、消息、按工具统计、速率、模型、Key 环境变量配置与按天/按小时活跃用量统计（基于单账本事件推送的 `usage/index.json` schema v7 紧凑按小时聚合索引；`session.delete`、`agent.delete` 或临时 `memory` 子方回收后累计用量原地保留在 `usage/index.json` 并抹除标题/成员名等标签，不再单独维护 `usage/ephemeral.jsonl`，只记录实际绑定的非敏感凭证来源） |
| session.history.read | Q | 按范围读取活动或已保存历史 |
| session.tree.get | Q | 查询会话的已结束回合树和当前选中的节点 |
| session.tree.select | C | 切换当前会话的后续上下文路线，不删除或重跑旧回合 |
| session.fork | C | 复制选定路线到新的独立会话；placement 选择子级或同级 |
| session.context | Q | 上下文权威占用（`occupancy` 及来源 `external_reported`／`last_request`／`unknown`）、带作用域（`single_request`／`turn_aggregate`／`unknown`）的最近响应计数、压缩与相关执行信息 |
| session.compact | C | 以 operation_id 关联本次手动压缩，空闲时直接开始；已有活动 Turn、启动或压缩工作时返回忙碌，不进入消息队列 |
| session.compact.cancel | C | 以 target_operation_id 指定原手动压缩；取消请求使用独立 operation_id，不清消息队列，不改投后来的压缩 |
| workspace.roots | Q | 读取当前 Host 显式配置且已规范化的可选目录根，不要求 Session |
| workspace.list | Q | 在允许根内分页列目录；显式启用时也可列文件或解析文件路径，允许附带 Session 工作区 |
| workspace.mkdir | C | 当前操作连接在可选目录根内新建一个真实直接子目录，不要求 Session |
| workspace.files | Q | 浏览指定 Session 已绑定工作区的目录与文件 |
| workspace.status | Q | 查询工作区状态 |
| changes.list | Q | 查询变更集合 |
| changes.diff | Q | 读取变更差异 |
| toolcall.get | Q | 具体工具调用的名称、实际输入、状态与执行关联 |
| toolcall.output.read | Q | 读取该工具调用实际持有的输出与结果 |
| interaction.answer | C | 同步策略审批回答（`ApprovalDecision`: `"allow_once" \| "deny"`） |

model.list 主要供 TUI 和管理客户端展示用户已有的自定义模型配置；模型地址、名称和相关参数仍按原配置方式定义。tool.list 从已有内置工具及实际注册信息读取名称、说明和必要参数，复用原工具声明；Host 提供查询，工具继续由原实现执行。选择引用沿用现有配置定义，不另生成 ModelId／ToolId；同名模型保留可准确定位的完整引用。两个接口已经确定返回类型，无须每项再加 kind；调用方已知道选择值时可直接指定，模型执行和工具调用不以前置 list 查询为条件。公共描述不带密钥、句柄或执行器，未知能力不伪装为明确不支持；本项不要求新增插件或工具热更新能力。

tool.list 描述可选或已启用工具，toolcall.* 描述一次实际执行；当前 Turn 的工具声明和执行器来自同一次绑定，沿用第 2 章既定生效边界。workspace.*、changes.* 首版复用已有文件与 Git 差异读取能力，按指定目标和必要范围返回实际结果，字段满足当前 TUI 使用即可；文件内容读取使用模型工具 `read`。工作区读取须由调用方明确请求，不表示消息层自动代读、打包或复制文件；接口不依赖客户端当前打开的页面。

### 会话路线与派生会话

- 记录按原有物理顺序追加。未分支的会话自然形成线性路线；选择旧的已结束回合（或根）不删除、反做或重新执行后续回合。活动回合和未结算的会话工作不允许切换路线。
- `session.tree.get` 按完成顺序分页（`offset`、`limit`，最多 256 个节点），返回实际起点 `start_offset`、父节点、深度、短预览和选中节点。省略 `offset` 时返回包含当前选中节点的一页。既有节点的序位不因新回合而改变。客户端按导航请求读取其他页，不要求预取完整树。
- 持久化会话的树浏览使用可重建的派生索引，不以索引作为正文、续聊、Fork 或 Duplicate 的数据来源。缺失或与当前历史不匹配的索引从权威历史重建。模型上下文和普通历史查询使用当前路线；历史分页不混入切换后的路线。
- `session.tree` 按当前日志分页投影已保存的用户、助手正文和失败/取消信息；没有 final 不截断浏览。部分输出仅供查看。消息锚点以 Session 本地日志位置表示；整回合锚点仍可表示已完成的回合边界。
- `session.tree.select` 与 `session.fork` 以消息或已完成回合决定后续路线。选择用户消息截取该消息之前的上下文，可返回原文草稿，不自动投递；助手消息为其自身的切点。旧分支和原日志保留。已关联远端或远端创建未决的 Session 仍禁止原地换线（`3304`），仅允许读取用户草稿（选线回执 `read_only: true`，当前分支不变）；独立路线用 `/fork`。
- `session.fork` 从选定的消息或已结束回合复制该路线到独立 Session。子级派生挂在来源会话下，同级派生保留来源会话的树形父级；来源引用和树形父级独立于委派关系。已复制历史不计入新用量，也不恢复旧工具副作用、待审批、排队输入或委派资格。没有回滚工作区或创建 Git 分支的语义。

### 目录选择与文件引用

`workspace.roots`、`workspace.list`、`workspace.mkdir` 直接归 Host；已有 `workspace.files`／`workspace.status` 仍使用明确 Session 的已提交工作区。默认只使用 `workspace_roots`。`workspace.list` 的文件模式可通过 `workspace_session` 读取指定 Session 的已提交工作区，并仅为本次查询加入该根；不改变 Host 根或 Session 配置、文件内容读取与工具执行的权限。可选目录路径可作为现有 `WorkspaceRef.path`，查询或创建目录本身不创建 Agent／Session。

同进程、stdio 与 WSS 使用以下相同业务形状，不新增 `filesystem.*` 别名或旧 Web 远程协议：

```typescript
type DirectoryEntry = { name: string; path: string; is_file?: boolean };
type DirectoryCursor = { scope: string; after_name: string };
// workspace.roots: params {} -> { roots: DirectoryEntry[] }
// workspace.list:
type DirectoryListRequest = {
  path: string;
  hidden?: boolean; // 默认 false
  include_files?: boolean; // 默认 false
  workspace_session?: SessionId; // 仅文件模式使用
  cursor?: DirectoryCursor | null;
  limit: number; // 调用方要求的正整数页大小，不是服务端容量上限
};
type DirectoryListResult = {
  path: string;
  is_file?: boolean;
  parent: string | null;
  entries: DirectoryEntry[];
  next_cursor: DirectoryCursor | null;
};
// workspace.mkdir:
type DirectoryMkdirRequest = { operation_id: OperationId; parent: string; name: string };
type DirectoryMkdirResult =
  | { status: "created"; path: string }
  | { status: "failed"; error: Fault };
```

结果 `path` 是 Host 平台规范绝对路径，Windows 保留驱动器和 UNC 语义；不把非 UTF-8 名称替换为不存在的路径。默认列直接子目录，`include_files` 为 true 时也列常规文件。`is_file` 仅为 true 时发送。直接请求允许范围内的绝对文件路径只返回规范路径、`is_file: true`、空 `entries`、空 `parent` 与 `next_cursor`，不读取正文。

目录项按名称排序，`hidden` 控制点前缀项。游标绑定实际允许根、规范化目录、`hidden` 与 `include_files`，有下一页才返回，不做固定条目截断。路径按规范化后的根包含关系检查，越界符号链接不列出，越界请求或 `..` 路径组件明确失败。向上导航使用允许范围内才返回的 `parent`。

roots/list 需要有效读取资格；mkdir 在真实受理边界核对当前连接操作权及 Host 运行状态。name 只能是一个有效平台路径组件，不接受绝对路径、`.`、`..` 或路径分隔符。mkdir 不递归建父目录，已存在明确失败，不覆盖、不自动重试。调用直接返回 `DirectoryMkdirReceipt`（`created` 或 `failed`），operation_id 仍只用于关联、不去重。常见路径、未找到、已存在、游标、范围与 I/O 错误使用 HOST_ 域登记，不伪装 Session 故障，不泄露原始 OS 错误正文。

interaction.answer 必须核对 Host 操作权与原 Session、Turn、交互身份，以及适用的 LoadId；新操作端可回答尚未结算的原交互（`ApprovalDecision`: `"allow_once"` | `"deny"`），不能把迟到回答应用到新执行。保留既有交互能力不等于引入 Role 权限系统。

## 事件订阅 2 项

| 接口 | 类型 | 职责 |
| --- | --- | --- |
| events.subscribe | S | 接收 scope 与 categories，返回 subscription_id、所需初始状态及输出位置；持续覆盖当前 Host 内选定范围和后来创建的所属对象 |
| events.unsubscribe | C | 按 subscription_id 取消本客户端的相应观察，不取消业务任务或关闭其他订阅共用的连接 |

订阅请求、建立结果、推送外壳和取消参数按第 9 章“订阅请求与返回”执行；持续归属范围、身份、快照水位、正文范围及缺口衔接沿同章规则。订阅与工具必要结果交接互相独立；两项接口均属于观察管理，不取得 Host 业务操作权。

## 契约的已定与待补范围

普通消息、调用上下文、生命周期、逐层接受、操作权、调用返回、保存归属和错误分类采用正文已确认规则。第 6、10 章定义核心请求／回执、可信调用边界及 MessageClient／MessageService 的统一签名与 RPC 映射模板；第 2、4、5、9、11 章分别补齐配置复用、持久记录、Runtime 交接与运行交互、事件／快照／范围读取和类型化 Fault。各方法的实际 Rust 签名与序列化按统一模板落实，版本与时间编码、其余业务期限及尚缺核心分支继续按第 15 章补齐。辅助查询字段、简单筛选和分页随对应模块与 TUI 对接完成，不以完整通用查询结构作为核心开发前置。

本地 Host 与 Agent 随同编译、按兼容接口配套使用；外部客户端与所连接 Host 的兼容由使用者保证，不增加多版本协商、转换或自动降级。版本及能力信息只描述当前实现，不替代接入认证或方法资格。不存在的方法、未支持能力和实际故障沿用统一错误出口，已接受或部分完成的事实不能被错误响应覆盖。

# 9. 输出观察与读取

## 日常观察与按需读取

正常对话由持续事件流更新客户端，提供小型运行快照、模型和工具输出、完成事实及实际结果。状态与正文可以分别到达，按原身份关联；当前可读、执行结束与保存确认分别说明。日志只供诊断，不参与正文补齐或任务完成判断。

公开查询用于首次打开已有会话时加载历史、连接恢复后的必要补读，以及 TUI／工具主动查看指定对象。Host 重启后的逐层初始化和 Session load／resume 的 JSONL 加载按第 4 章由内部完成，不依赖客户端逐个查询 Turn／ToolCall。

查询按现有对象状态、实际内容和统一错误表达结果。状态接口保持轻量，内容接口返回请求目标的实际内容及必要范围；对象不存在或读取失败沿用 Fault，部分可读时说明实际范围，不把缺失伪装成完整空结果。本章状态与会话内容查询的响应沿用 Host 身份、运行编号和实际目标关联，内容放在 data；方法已确定返回类型时不另加 kind，不在载荷中重复外层 ID。首版不新增统一 availability 状态或单独的结果可用性流程。

## 基础内容读取结构

```typescript
type TextRangeData = {
  channel: string;
  start: number;
  end: number;
  text: string;
  has_more: boolean;
};

type HistoryReadRequest = {
  cursor?: string;
  limit: number;
  direction?: "forward" | "backward"; // 省略时为 forward
};

type HistoryPageData<T> = {
  items: T[];
  next_cursor: string | null;
  upper_bound: number; // 本次固定读取范围的逻辑位置上界，不含该位置
};
```

文本读取与 OutputDelta 共用 UTF-8 字节位置和左闭右开区间 [start, end)，返回位置必须落在字符边界，text 对应这一实际范围。模型文本同时定位原 Turn 内的 response_index，工具文本定位原 ToolCall；按各自 channel 计数。下一段从 end 开始，不再附加另一套文本 cursor。has_more 只表示本次读取范围内当前仍有未返回的内容，不表示执行是否结束；有效的非尾部读取必须推进位置。

历史首次读取在实际所有者边界固定排他 `upper_bound`。forward 从范围起点向后读；backward 首次从该上界取最新窗口，再按游标向前翻页。每页 items 均按原记录从旧到新排列，next_cursor 指向所选方向的下一窗口，null 表示该固定范围在所选方向已读完。游标携带原 Session、Host 运行、方向、下一边界及固定上界，调用方原样传回；新记录不进入已经捕获的窗口，Host 重启或目标／方向不符明确拒绝。不增加全局游标注册表，也不以扫描全部历史再截尾作为已驻留历史的分页实现。

每个公共历史记录复用原 Session 内逻辑 `position`、原 `recorded_at`、实际适用的 TurnId 与 response_index，并附原内容投影；位置不是物理 JSONL 行号、MessageId、state revision 或新的对象 ID。原用户输入的 received_at、来源和关联保留；完整响应、工具结果、partial、摘要、压缩覆盖标记和真实 TurnFinished 分别表达。终态包含实际保存的 outcome／reason 与基础请求统计，不伪造原 LoadId、配置、结构化 Fault 或旧活动执行。

同一条记录在内存读取、冷历史、已保存 Turn 结果与相应完成／绑定事件中使用同一逻辑位置；按 Turn 过滤后不得重新编号。只有已经接受为历史的事件才带相应记录位置，未绑定输入不补造位置。客户端可据此关联重叠页、完成结果和实时事件，不能按正文相等或 MessageId 唯一性去重。历史可读范围与已持久化范围继续分别表达，读取不成为保存确认。

公共历史项由 Session 适配原生记录，客户端不解析原始 JSONL。结构化 ToolResult 沿用自身类型，不强制转换成 TextRangeData；已保存 Turn 的读取沿用真实记录身份，不恢复执行或另建历史 Turn 注册表。

真实空结果与源数据已释放、对象缺失或游标无效分别处理，后者沿用 Fault。执行中的工具当前输出到 100 字节，从 100 读取可返回 start=end=100、text=""、has_more=false，后续新增输出仍通过订阅到达；这不表示工具完成。每次补读都有固定终点：建立或重建订阅时补到所取得的初始水位；运行中新发现正文缺段时，补到本次已知缺段终点。终点后的增长由事件接续，不追着增长的尾部反复读取。

## 状态与版本

状态查询、订阅初始快照和相应 state 事件共用同一套状态载荷及校验规则。查询已确定对象类型时无需 kind；状态事件在相同外形上增加对应事件 kind。Session 的身份和状态字段如下。

```typescript
type Snapshot<D> = {
  host_id: HostId;
  host_incarnation: HostIncarnation;
  data: D;
};

type SessionSnapshot = Snapshot<SessionStateData> & SessionRef;
type SessionStateEvent = SessionSnapshot & { kind: "session.state" };
```

快照返回适用的完整状态，不引入字段补丁协议。没有当前对象的指针用 null，空集合用 []；按状态分支不适用的字段可以省略，但省略不表示保留客户端旧值。读取失败沿用 Fault，不能伪装成空状态。状态载荷不夹带完整会话历史或长过程正文，也不用于恢复重启前的执行现场。

| 字段组 | 含义 |
| --- | --- |
| 公共身份 | 外层 host_id、host_incarnation、agent_id、session_id，各出现一次 |
| mode、controller_revision | 持久化模式与 SessionController 状态版本 |
| status、last_outcome | Host 权威派生的统一运行生命周期状态（`idle`／`running`／`waiting_input`／`paused`／`compacting`／`blocked`／`closing`／`closed`）与最近一次已结算 Turn 的正交结果（`completed`／`failed`／`cancelled`；尚未执行过 Turn 时为 `null`）；`last_outcome` 随持久会话写入 `session.json` 并在重启后恢复，主会话与委派子会话完全一致 |
| lifecycle、scheduling、pause_reasons | open／closing／closed，auto／paused 及真实暂停原因 |
| residency、适用的 load_id 与 runner_revision | 驻留状态和当前 Runner 身份 |
| active_turn_id | 当前活动 Turn；子 Session 运行不等于父方有活动 Turn |
| next_step、next_turn | 两队列各自的输入摘要、MessageId、队内顺序、原 mode 和实际队列归属 |
| owned_work | `SessionStateData.owned_work` 作为唯一权威进行中工作汇总（包含 `model`、`tools`、`preparing`、`compaction`、`tool_cleanup`、`scope_cleanup`、`result_handoff`，不设顶层重复 `preparing`/`compaction`/`saving`/`metadata_saving` 字段，也不再包含 `history_save`/`metadata_save`）；不复制整个子执行调度表 |
| pending_reconcile_operation_id | `SessionInfo` 和 `SessionStateData` 在重绑落盘结果不确定时共同返回原重绑操作的 `OperationId`。重新连接的调用方用该值作为 `session.reconcile` 的 `reconcile_operation_id` 并传入当前 Host incarnation；无待对账操作或对账成功后省略此字段。 |
| pending_interactions、block_reason | 待回答交互列表及其必要请求内容、实际阻塞；无待回答交互时为 [] |
| last_result、end_reason | 既有结果引用或必要摘要与关闭原因，不另建 Result 实体，不据引用存在推定正文可读 |

先核对当前入口对应的 Host 身份与权威运行编号。Controller 所属字段只在同一 Host、incarnation、SessionId 内比较 controller_revision，另以 `binding_revision` 隔离绑定变化，该版本跨 Runner 重载连续；Runner 所属字段只在原 LoadId 内比较 runner_revision。两组字段分别判断，不能用一个较新版本覆盖全部状态，也不能因一组未变化而丢弃另一组有效更新；不同运行或驻留重新取得权威基线。完整状态允许合并中间版本，revision 跳号本身不表示数据缺口，也不因此补读或重新订阅。Session 已进入 T2 不使 T1 的真实终态失效，终态仍按原对象关联接收。正文位置属于各自输出来源，不能用状态 revision 代替；依赖当前驻留的读取另核对 LoadId，最终结果绑定实际所有者与原 ToolCall 或输入身份。

`SessionStateData` 与 `SessionSummary` 共同暴露 Host 权威的 `status: SessionStatus` 与 `last_outcome: Option<TurnOutcome>`；协作范围快照 `agent(inspect, target:"team")` 与 `wait` 统一使用单一 `members` 数组及 `running_count`／`idle_count`／`closed_count`（其中 `inspect(target:"team")` 同时包含 `depth: 0` 的 `root` 与全部委派成员，每个条目均携带 `state`、`last_outcome`、`can_send` 与 `pending_inbox`，并必选返回实时 `available_agents` 与 `available_models` 列表）。客户端直接消费该权威状态，不各自拼装互不一致的状态机。Host／Agent 汇总只引用必要摘要，不复制整份状态，也不以一个 busy 标志代替任务事实。实例回收后，仅在原元信息仍存在时可查询真实终态；Session 关闭事实与 Agent 退役事实分别表达，不新增含义不明的 Session retired 状态。

### 模型重试进度

TurnStateData 增加 model_retry，状态查询、订阅初始快照及 turn.state 使用同一完整载荷。重试时 Turn 仍为 running、model 阶段；没有重试时 model_retry 为 null。沿用 state 订阅类别，不新增 model.retry 事件、重试对象、retry_id 或独立状态版本。

```typescript
type ModelRetryProgress = {
  response_index: number;
  attempt: number;
  max_attempts: number;
  fault: Fault;
} & (
  | { phase: "waiting"; retry_at: string } // 源端 UTC RFC 3339 时间
  | { phase: "requesting" }
);

// TurnStateData.model_retry: ModelRetryProgress | null
```

attempt 与 max_attempts 均为包含首次请求的总尝试口径；重试进度中的 attempt 从 2 开始且不超过 max_attempts。waiting 表示准备进行该次尝试，requesting 表示该次尝试已实际发起；等待中取消不能计为已请求。fault 是引发本次重试的上一尝试错误，复用统一 Fault。retry_at 仅供界面估算倒计时，实际等待和期限使用 Runtime 的单调时钟；不因客户端计时或墙钟调整而提前重试，也不每秒发布状态。

模型重试保持原 Turn、ExecutionRef 和 response_index，用 attempt 区分内部尝试，实际已发起次数由 Runtime 记录；后续新的逻辑模型请求才使用新的 response_index。Host 身份及运行编号、Agent／Session／Turn 身份、LoadId 沿用原事件外层与执行关联，各出现一次。model_retry 随所属 Turn 的完整状态使用既有 runner_revision，不单独比较其他 Session 的版本，也不能用相同的请求序号或尝试编号合并不同会话。

| 实际变化 | 观察与收尾 |
| --- | --- |
| 决定重试并进入等待 | 更新完整 turn.state，model_retry 为 waiting；不提前认领 Turn 失败 |
| 等待结束且实际发起下一尝试 | 更新完整 turn.state，model_retry 为 requesting |
| 返回正常模型输出 | 继续发送原 response_index 的 model.output.delta，不拼接另一份从头生成 |
| 模型响应实际完成 | 沿用 model.response.finished 及实际结果；正常 turn.state 将 model_retry 清空，后续工具或模型按原流程推进 |
| 最终失败、取消或离开当前模型请求 | 先按真实状态清空 model_retry，进入适用收尾；公共 turn.finished 在 Session 完成既定收尾后发布，不为单次尝试伪造响应或 Turn 完成 |

Runtime 模型调用原语在安排、实际开始与结束重试时，直接向原请求的内部接收口提供真实进度；Session 核对原 Turn 与 response_index，登记可查询状态后，再派生完整 turn.state。不能从可能丢弃的公共输出事件拼出权威重试状态；没有订阅、慢消费或断线不改变重试与结束判定。成功、失败、取消及离开该请求时，清空进度也必须发布正常状态更新，使只订阅 state 的客户端可以正确收起提示；初始快照或补查取得当前值，不承诺重放每个中间阶段。

## 标准事件分发与订阅衔接

公共事件采用共享外形，具体 kind 决定必需关联与 data 类型；由同一份类型定义校验，不使用全部字段可选的大结构。

```typescript
type EventBase<K extends string, D> = {
  kind: K;
  host_id: HostId;
  host_incarnation: HostIncarnation;
  data: D;
};

type OutputDelta = {
  channel: string;
  start: number;
  end: number;
  text: string;
};
```

适用的 agent_id、session_id、turn_id、tool_call_id 放在事件外层，各出现一次；Message 事件带原 message_id，交互事件带原交互身份及适用 LoadId。operation_id 只在确有对应操作时附带。不存在的身份不补造，已有上下文不重复嵌套整份对象。

| 订阅类别 | 已确认的事件 kind | 主要事实 |
| --- | --- | --- |
| state | host.state、session.state、turn.state、toolcall.state | 对应对象的完整适用状态；turn.state 包含 model_retry |
| output | model.output.delta、model.web_search、toolcall.started、toolcall.output.delta | 对应来源和通道的新增输出，以及模型托管联网搜索阶段/动作更新与本地工具开始 |
| completion | model.response.finished、toolcall.finished、turn.finished、session.closed | 各自完成事实及该类型实际结果 |
| message | message.accepted、message.bound | 接受及绑定事实、实际队列和适用关联 |
| interaction | interaction.requested、interaction.resolved | 原交互请求及实际结算事实 |

事件类别由 kind 的固定映射确定，只作为订阅筛选，不在每条事件中重复保存 category。其他必要事件也须在类型定义中登记其载荷和关联，不能接受任意 kind。

OutputDelta 使用对应输出来源的 UTF-8 字节区间 [start, end)，text 的字节数等于 end-start，边界不能截断字符。模型输出以原 Turn、该 Turn 内的 response_index 和 channel 区分；工具输出以原 Turn、原 tool_call_id 和 channel 区分。response_index 同样用于模型响应完成及读取，避免把一轮内多次模型响应拼在一起；不增加全局 StreamId、event_id 或全局事件序号。

执行所有者发布真实状态与输出，Host 共享事件设施按订阅范围分发。业务消息仍走标准分层入口；观察事件的公共分发不接收业务写操作，也不构成另一条 Session fast path。Agent 和父 Session 无需逐片段转发子输出，父模型不会自动收到每个流式片段。

events.subscribe 选择一个 Host、Agent、Session 或 Turn 范围，并独立指定 state、output、completion、message、interaction 等事件类别。范围在订阅有效期间持续生效，不固化为建立时的对象清单；事件类别只决定观察内容，不改变执行和保存职责。

Session 范围在所选事件类别内持续提供模型正文增量、ToolCall 名称与实际输入、开始／执行／结束状态，以及工具实际产生的输出和最终结果；后续 Turn 和 ToolCall 自动纳入。正常显示不要求每个 ToolCall 结束后再查询结果。toolcall.get、toolcall.output.read 等接口用于补读当前客户端尚未取得的内容或主动查询。工具没有过程输出时，只发送真实状态与最终结果；状态与正文保留同一调用关联。

| 订阅范围 | 持续覆盖的对象 |
| --- | --- |
| Host | 本 Host，以及其现有和后来创建的 Agent、Session、Turn、ToolCall |
| Agent | 该 Agent，以及其现有和后来创建的 Session、Turn、ToolCall |
| Session | 该 Session，以及其现有和后来创建的 Turn、ToolCall |
| Turn | 该 Turn，以及其现有和后来创建的 ToolCall |

范围只沿实际所属关系展开，不沿工具委派关系扩展。S1 委派 S2 时，S1 的 Session 订阅不自动包含 S2。新增所属对象无需重建原订阅，仍按原选定类别筛选；只订阅 state 仍会得到相应终态状态，但不混入输出正文或完整结果载荷。客户端优先复用已经覆盖目标和所需类别的订阅，切换显示不重复建立订阅；同一客户端的重叠订阅可能分别收到同一状态，按既有身份和适用状态版本更新同一对象，不据此重复执行业务或追加正文。不同客户端各自收到通知属于正常分发，不增加跨订阅防重或恰好一次交付保证。

completion 分别表达模型响应、普通工具、Turn、Session 等对象的结束；模型响应结束和启动调用完成均不等于子任务完成。toolcall.finished 携带标准 ToolResult，正常展示不必再查询同一结果。模型响应和工具完成事件同时给出对应输出通道的实际结束位置；终态先于最后正文片段到达时，客户端仍按原来源和位置接收有效尾部正文，不重复结算。后续业务结论来自实际子结果及通知消息，不由 Session 为每条 send 生成独占 Completion，也不由观察事件代替通知交付。

建立订阅时，各实际所有者在自身登记边界提供一致快照和各输出来源水位，形成下述 SubscribeResult；跨对象订阅不要求 Host 全局冻结。客户端先按 subscription_id 缓存早于订阅响应到达的推送，取得基线后按对象身份、各自状态版本及正文位置衔接。快照、事件和补读响应使用相同关联及位置规则，覆盖新对象在登记前后创建、正文与终态交错、读取期间对象结束或删除。业务执行和回收不等待客户端确认快照、尾部正文或完成事件。

### 订阅请求与返回

events.subscribe 沿用现有接口，以一个明确 scope 和非空 categories 集合选择观察内容。范围复用已有引用，Host 身份只核对当前入口，不连接其他 Host；类别来自已登记集合，重复类别按集合处理。已覆盖目标和类别的订阅可以复用，切换显示不要求重新建立。

```typescript
type EventCategory =
  | "state"
  | "output"
  | "completion"
  | "message"
  | "interaction";

type SubscriptionScope =
  | { kind: "host"; host_id: HostId }
  | ({ kind: "agent" } & AgentRef)
  | ({ kind: "session" } & SessionTarget)
  | ({ kind: "turn" } & TurnRef);

type SubscribeRequest = {
  scope: SubscriptionScope;
  categories: EventCategory[];
};

type SubscriptionPush<E> = {
  subscription_id: SubscriptionId;
  event: E;
};

type UnsubscribeRequest = {
  subscription_id: SubscriptionId;
};
```

| SubscribeResult 字段 | 类型与约束 |
| --- | --- |
| subscription_id | Host 观察设施生成的 SubscriptionId，沿用已有统一 ID 规则；绑定原可信调用上下文、观察通道和本次 Host 运行；外部订阅归原有效连接 |
| initial_states | 所选范围内所需的完整状态列表；复用已登记 state 分支及其 kind，数据和校验与原 Snapshot 相同 |
| output_positions | 所需输出来源的固定水位列表；每项复用原来源身份与适用关联，并提供 channel 与 end |

initial_states 的混合列表使用既有 host.state、session.state、turn.state、toolcall.state 分支区分对象；这些条目是初始快照，不表示业务变化重新发生。Agent 是可选订阅范围，其所属对象按已有分支提供状态，Agent 自身基础查询仍使用 agent.get，不为此新增 agent.state。类别只选择所需观察内容；返回某个状态时仍返回完整适用载荷，不建立字段补丁。initial_states 随 state 类别返回，未选择 state 时为 []；output_positions 随 output 类别返回，未选择 output 时为 []。两者一旦返回，仍使用既有完整状态载荷和实际输出来源关联；没有对应内容的列表为 []，不夹带长历史或正文。仅订阅其他类别时观察其后续事件，需要当前状态时明确选择 state。

output_positions 的每项以原输出的模型／工具来源分支区分：模型沿用原 Turn 和 response_index，工具沿用原 Turn 和 tool_call_id，均保留原来源的 Host 运行与 Agent／Session 关联。LoadId 只按原来源的适用规则携带，不为历史来源补造当前驻留身份。channel 与 end 沿用 OutputDelta 的定义，end 是源端登记时的 UTF-8 字节位置，不是正文、执行结束或保存确认，也不承诺此前全部内容仍可读取；不增加另一套正文 cursor 或 StreamId。

后续普通业务事件通过 SubscriptionPush 关联到对应订阅：subscription_id 位于传输外层，event 使用原已登记类型与完整业务关联，不把订阅编号加入 EventBase 或 event.data。stdio、WSS 和同进程适配共用这组语义；共享通道上多个订阅和多个 Session 仍分别按订阅编号及原业务身份处理，订阅编号本身不授予权限或代替业务对象身份。

首次建立或重新建立订阅时，先登记本次观察，各直接所有者在自身登记边界取得一致快照和固定输出水位；不以跨对象全局冻结换取基线。早于 SubscribeResult 到达的推送按本次 subscription_id 暂存，返回后按原对象身份、状态版本和输出位置衔接。此时缺失的正文只按已有读取能力补到本次初始固定水位，水位后的内容由事件继续；已有本地内容直接复用。合批片段跨过水位时按实际字节范围衔接，不整段丢弃或重复追加。完成、交互及消息事实按其原关联处理，不能仅因状态基线较新而一律丢弃；不引入全局事件序号、ACK 或永久重放。

events.unsubscribe 接收 UnsubscribeRequest，沿既有命令返回与错误约定报告实际处理结果；只读客户端也可以管理自己的订阅。必须核对原可信调用上下文和观察通道；外部调用按原有效连接绑定检查，不凭编号取消其他连接的观察。重复或迟到取消按实际存在／已结束情况处理，不保留取消墓碑，不改投另一订阅，也不取消 Session 工作。已知建立失败时清理本次临时观察登记；通道关闭、认证失效或本地订阅句柄释放时按原接入规则回收观察，其他仍有效的订阅和业务工作不受影响。订阅不持久化，重连重新建立当前基线，不恢复旧订阅或执行现场。

### 缺口发现与重新同步

resync_required 是某一订阅的结束通知，不是可调用接口。Host 观察设施沿原观察通道传递 subscription_id 与实际原因，错误信息复用 Fault；该通知属于订阅控制，不放入 SubscriptionPush.event 或业务 EventBase，不受所选业务事件类别筛选。stdio、WSS 和同进程适配沿用相同含义，具体通知编码由既有适配器落实，不增加 resync 方法或新的事件类别。

| 发现方 | 发现依据 | 处理职责 |
| --- | --- | --- |
| 客户端订阅与数据层，可由共享 SDK 封装 | 同一原输出来源中，后续片段 start 超过已取得的连续位置，或已知水位／实际结束位置表明仍缺正文 | 暂存后续片段，按已有读取接口补缺失范围；不以界面已绘制多少判断缺口 |
| Host 共享观察设施 | 自身确知发生分发遗漏或当前订阅基线已失效 | 发出 resync_required 并结束受影响订阅；没有客户端 ACK，不推断客户端已经接收或处理全部事件 |
| 客户端连接层 | 连接或观察通道断开 | 按现有重连流程重新建立订阅；通道已断时不等待可能无法送达的 resync_required |

客户端发现可定位的正文缺段时，原有效订阅继续接收，只调用现有 turn.output.read 或 toolcall.output.read。读取沿标准 Host → Session／实际所有者路径执行，始终关联原 Host 运行、Session、Turn、模型 response_index 或 ToolCall、channel 及适用 LoadId，不改查当前另一项执行。例如连续取得 [0,100)，随后收到 [120,140)，先暂存后段，补读 [100,120)，再按实际字节范围衔接。若补读期间迟到事件补齐了同一范围，直接复用已取得内容，不重复追加；完成事件与尾部正文交错也按相同规则处理。

收到 resync_required 后，客户端订阅与数据层将原订阅标记为结束，再调用现有 events.subscribe，以原需观察的范围和类别取得新订阅编号及当前基线；所需状态仍通过 state 类别取得，缺失正文只从实际保留数据补齐。Host 结束旧订阅后不再向其分发新的业务事件；其他订阅、共享连接与 Session 执行继续。客户端自己确认原基线失效时，可以先用 events.unsubscribe 结束旧观察再重订阅，无需先请求 Host 发通知。结束通知先于 SubscribeResult 到达时，客户端在本次建立过程中按 subscription_id 记录该结束，随后响应不得把旧订阅重新标为有效。旧订阅的迟到通知只作用于原 subscription_id，不结束新订阅；已在途内容仍按原来源、版本和位置核对。

重新订阅取得当前状态和输出水位，不恢复旧订阅，也不保证重放全部历史事件。仅有界面绘制滞后、完整状态版本跳号或普通慢消费不构成重建理由；本版不引入 ACK、全局事件序号、永久重放或按容量丢弃机制。业务执行不等待补读、通知送达或客户端确认。

补读按实际所有者仍持有的内容返回；源数据已释放、对象缺失或读取期间结束／删除时，按实际范围和既有 Fault 如实处理，不能静默遗漏后声称完整或伪装成空成功。已不存在的源数据不得凭引用重建；客户端保留已取得内容并说明仍有缺失，不为找回旧内容反复重订阅，不新建源 memory 缓存或重新执行任务。订阅与读取只是观察，既不替工具完成必要交接，也不决定执行或回收。

## 发送与运行的独立性

发送前按订阅范围与类别筛选。小型状态快照可合并短时间的中间版本，但完成、失败和交互等关键事实仍须可核对。正文只发送新增片段，可短时合批，保持原顺序、内容完整和末尾片段；不反复传输整段历史。

网络发送在业务状态锁外进行，发送期间发生的新变化留到后续发送。慢客户端不阻塞业务执行或 memory 回收；本版不设置应用层发送缓冲上限、容量丢弃或固定刷新周期，具体合批与刷新节奏按实际测试调整。客户端自行决定绘制、折叠、滚动与暂存方式。

客户端可同时保留多个 Session 的调用上下文、有效订阅和已收内容。切换当前会话只改变展示和普通输入目标，其他有效订阅继续接收；切回时直接展示已有内容，只有实际缺少数据才补读。多个订阅共享连接，结束单个观察范围不关闭其他 Session 使用的连接。调用上下文及订阅不持有 Runner 阻止回收，也不延长 memory 对象或结果寿命；不承诺全部原始事件可重放或所有工具输出永久可查。

## 工具观察数据映射

工具观察复用本章事件、状态、输出和读取结构。工具提供实际产生的数据与必要关联，Session 的公共执行适配统一补齐来源并形成观察载荷，Host 共享设施负责分发；客户端公共观察层复用订阅和数据，专属展示只消费这些事实。

| 数据 | 实际来源 | 公共观察映射 |
| --- | --- | --- |
| 工具名称与完整参数 | Runtime 与 Session 执行适配取得的真实调用记录 | 沿原 ToolCall 的调用信息、适用事件和读取提供；每次进度更新不重复发送长参数 |
| 运行状态 | 公共执行层取得的真实执行事实 | 映射为 toolcall.state，查询与初始快照共用载荷；普通工具不重复维护另一份生命周期 |
| 实际过程正文 | 工具或其执行适配在输出产生处交出的文本与通道 | 形成原工具来源的 OutputDelta，发布 toolcall.output.delta；按同一实际范围提供所需补读 |
| 最终结果与错误 | 标准工具机制交回的真实 ToolResult | Session 接手后形成携带该结果的 toolcall.finished；结果内容不从进度或结束提示重建 |
| 子执行关联 | agent 工具的实际创建／投递回执与委派范围登记 | 投影到原 ToolCall 状态及查询载荷的委派适用分支，复用已有引用；子方输出仍属于子方 |

进度仅表示工具主动报告的当前提示或计数，不构成完整过程记录，也不用于确认业务完成。工具未提供进度或过程正文时，只呈现已有状态和真实结果；不把重复进度提示拼成完整日志，不把最终结果再伪装为此前逐步产生的输出。

需要提供过程正文的工具，在绑定时取得窄的内部输出能力，并在实际产生处提交文本与通道。Session 执行适配依据可信调用绑定确定原 Host 运行、Session、Turn、ToolCall 及适用 LoadId，维护对应来源的 UTF-8 字节位置和实际可读范围；工具不自行生成公共身份、事件编号或另一套正文游标。正文沿已有读取与生命周期规则保留，公共推送不成为唯一正文来源，也不因此新增永久输出库或延长 memory 寿命。

Runtime 的实时进度和 ToolFinished 是观察信号，不替代完整结果交接；ToolFinished 中的 outcome 与 output_bytes 不能构造缺失的结果正文。Session 通过第 5 章的原语返回值及实际工具收尾取得结果后，沿本章既有完成事件提供；事件是否送达不决定工具结果、必要保存或委派收尾。实际工具结果由原语返回，实时观察按现有类型适配，不增加完整历史回调或工具专用公共 RPC。

## 工具与子执行的观察关联

Task 119 fixes one agent card to the original accepted startup ToolCall. A later
send to the same active delegation references that original card; a later
delegation reusing the same child Session has a new first task MessageId and a
new card. Targetless wait reports only its own waiting fact. Creating or sending
returns acceptance while independent child execution continues.

An agent operation returning a business Fault uses the existing failed tool
outcome while retaining its unchanged `{error: Fault}` result body for the model.
This is an ordinary tool failure, not a failure of the whole Turn. Partial
creation receipts retain their typed step facts; already accepted child work
is never rewritten as rejected or not executed.

The serializable `DelegationAssociation` contains `root`, `parent`, `origin`,
`child`, `name`, `task_message_id`, `outcome`, and optional `terminal_turn_id`. `parent` is the original
parent `SessionRef` and `origin` its original `ToolCallRef`; a bare
`ToolCallId` is never globally unique. `root` records the root scope
`SessionRef`, `name` records the member handle, and `outcome` records the
settled `TurnOutcome` once the child settles at the handoff boundary (without
retaining `inputs`, `completion`, or child output bodies). Acceptance and
handoff update the original retained ToolCall association using normal state
revisions; they neither reopen the ToolCall nor replace its immutable result.
No new task entity, execution loop or event family is added.

`terminal_turn_id` identifies the last finished Turn of the settled task,
including follow-ups consumed before handoff. Together with `task_message_id`
it bounds historical previews when the same child Session executes another task.
It remains absent while the task is active, when no Turn executed, and in older
records. Clients must not infer a missing endpoint from the child's latest history.
The endpoint is a recorded fact, not permission to restore or resume execution.

Native history records may carry `delegations` metadata alongside the existing
unaltered Runtime value. Startup ToolResult records save the facts known at
that boundary. A final notification carries the settled association through
its actual parent message event and, when consumed, its native input record.
The public HistoryRecordData and TurnHistoryItemData expose the same metadata. Reopening reads only
these recorded anchor facts; older rows without them remain unlinked. This
never restores scheduling, a delegation, an inbox or a missing child body.

Clients observing a Host or Agent before dispatch can retain genuine fast-child
events that arrive before startup acceptance. They reuse native child sources
and subscriptions, with bounded presentation previews and truthful missing-data
indicators. SDK clients may explicitly discard already observed output prefixes
at UTF-8 boundaries while retaining absolute source offsets. A finish fact does
not fill a missing tail, and preview retention does not change backend storage,
output availability, execution or memory reclamation.

启动调用首先关联父 Session、Turn 和 ToolCall。工具适配从实际创建／投递回执与委派登记取得子 Session、任务 MessageId 和实际执行范围，写入原 ToolCall 状态及查询载荷的适用分支；尚未产生的执行身份不补造，后续按真实事实补全。来源身份沿已有外层关联，子目标与任务使用已有引用，不在每项中复制整套父方身份。ToolOutput 保持现有文本结果，结构化观察关联由执行侧提供，客户端不解析结果正文猜测。

关联仅是已有委派事实的观察投影，不持有新的调度所有权，不复制子执行内容，也不用于重启恢复。ToolCall 已完成后补全真实子执行关联，不重开原调用、不改写原 ToolResult；关联和内容只能按实际仍保留的记录查询。

工具已完成后，客户端公共观察层按实际子来源与所需类别复用 Host／Agent 订阅，未覆盖时再订阅子 Session；缺少内容时沿既有范围补读。子方事件保留自己的 Session、Turn 和 ToolCall 身份，父卡片仅组合展示，不将子正文改记为旧 ToolCall 进度，也不逐片注入父模型。多个输入共同影响一段输出时保留真实共同范围，不伪造逐消息切分或延伸到无关后续任务。

启动 ToolCall 完成、子模型输出结束、子 Turn finished、临时 Session closed、通知接收和主方落盘是不同事实。子方把必要数据交给通知所有者后可按契约释放；父方尚未入模或尚未保存，不表示子方仍须驻留。通知接收失败也不反转已经发生的子执行 outcome。

| 实际阶段 | 正常展示与按需查询 |
| --- | --- |
| 启动工具完成 | 正常工具结果事件提供启动回执；主动查询可取得同一实际结果 |
| 子 Session 仍在执行 | 覆盖子方的订阅持续提供状态和实际输出；旧启动调用保持 finished |
| 子执行已结束，通知在途 | 观察真实子结束与投递事实，不伪造旧工具仍在运行 |
| 父 Session 已接收最终消息 | 正常消息事件提供文本及关联；以后按需读取父方保留的消息或历史，入模和保存分别说明 |
| 子 memory 已释放 | 客户端已收内容可继续展示；补读仅取得实际仍保留的数据，缺失按普通读取规则报告，不补建源缓存 |

子方可能先于启动回执返回而输出或完成。观察仍按真实来源和水位衔接，最终消息可以先入父方队列；模型请求必须在启动工具结果结清后按正常边界消费它。每次完成只发布对应通知一次，不能把观察 completion 再自动转换成第二条父模型输入。

## 保存归属与可读范围

接收方保存启动 ToolResult 和后续通知两份事实；最终业务正文来自实际通知消息，并按主方历史规则保存，不补写旧工具结果。查询只读取实际保留的数据，读取成功不代表已落盘。完整子历史和中间流式输出不因保存最终通知而自动长期保留；源 memory 释放后不补建源方正文。

客户端已收到的流式内容可由客户端继续展示；晚连接或重开只能取得当时仍存在的数据。文件、图片和产物由发送方提供路径、接收方按需读取；保存路径不等于复制文件正文或延长文件寿命。明确产物按文件的实际所有者和规则管理。

操作进度、调用结果和必要终态元信息只随实际持有者及现有数据保留，不夹带独立 memory 子方正文，也不为重试延长保存。查询返回实际仍存在的记录和内容，找不到目标或读取失败沿用统一错误；缺失不证明未执行，内容可读也不代替执行 outcome 或保存确认。

## 客户端重连与 Host 重启

同次 Host 运行中，客户端断线结束原连接及其观察；若原连接持有操作权，同时释放该操作权，已经接受的业务工作继续。重连通过一致快照与必要补读核对父方两队列、活动 Turn、启动调用、仍存活子执行及已接收通知，不把一类事实当成另一类。已由快照、事件或本地保留内容提供的信息无需逐项重复查询；正文与历史按原身份和水位衔接。重连不触发通知重发，父 Runner 曾卸载也不使有效新消息失效。

Host 运行编号变化后，以新初始化的对象为准；persistent Session 只读取实际已保存历史，resume 从 JSONL 初始化上下文。旧 Turn、工具、两队列、委派范围、待发通知和 memory 子方不恢复，也不生成上次执行的“中断”或“待核对”恢复状态。

重连按新连接参与接入，依第 10 章先连接规则取得本次操作或只读资格，不识别原实例或保留旧操作权。重连不自动重发用户输入；既有内容可以显示，不等于原执行仍存在。

# 10. 客户端接入与 TUI 对接

## 接入方式与调用路径

| 接入方式 | 首版绑定与可信来源 |
| --- | --- |
| 同进程嵌入 | Typed Rust API；由受信嵌入入口建立客户端上下文 |
| 本地独立进程 | stdio RPC；由可信启动及通道关系建立客户端上下文 |
| 网络客户端访问同一个 Host | WSS RPC 与事件；入口验证 Host 访问密钥后建立客户端上下文 |

同进程 API 直接调用，stdio／WSS 由传输适配负责协议编解码，复用同一分层业务实现。采用 JSON-RPC 的 message.send 必须是可返回接收回执的请求，不能使用无响应 notification。控制、回执、状态与正文可复用连接；可优先发送控制及回执，但不改变目标 Session 的两队列投递与消费规则。发送不占用业务锁，本版不增加应用层帧大小或发送缓冲上限。

外部客户端先经 Host 可信入口建立来源，再按业务效果核对当前操作资格，请求随后交给对象的直接所有者接受。Host 路由或早先认证通过均不等于业务已经接受；实际接受须与当前认证、操作权及对象状态形成确定先后。Host 不因此跨层管理 Session 队列或持锁等待下层耗时执行。

客户端跨设备连接一个 Host 属于首版，不要求任何 Host 间连接或管理能力。HTTP RPC 加 SSE 和新增独立 GUI／移动产品按后续需要扩展；独立 minicore-web 直接复用本 Host WSS 与既有认证、操作权和事件契约。后续 SSE 仅承担输出，自动重连不代表事件全量重放或业务输入重发。

## 可信调用上下文与等待选项

CallerContext 由可信接入适配器或内部执行适配器建立，作为业务方法的上下文传入，不由业务 JSON 自行构造。外部调用绑定当前 Host 运行中的实际连接及其认证；内部调用绑定本 Host 已登记的有效执行或委派范围。连接上下文只在本次接入存活期间有效，不生成公开客户端身份或重连凭据；旧 ToolCallId 或自报 internal 字段都不能获得内部资格。

```typescript
type CallOptions = {
  wait_timeout_ms?: number;
};
```

Host 只持当前操作连接的内部引用，Agent 不复制另一份操作端。外部写请求由直接所有者在真正接受时，通过 Host 窄接口核对原连接仍有效、认证仍有效且仍是当前操作连接，并与连接失效形成确定先后；各层继续校验自己的目标、对象状态及实际需要的业务版本条件。尚未接受的旧连接请求不能借新连接取得资格，也不能被适配器重新绑定或自动代投。纯查询、订阅及取消原连接自己的观察只需相应读取资格。

组合工作一旦已经被业务所有者接受，内部后续步骤沿已接受工作的可信关联继续，不因原连接结束、操作连接变化或密钥热更重新当成外部新调用拒绝；目标的生命周期等业务条件仍照常核对。调用方随后发起的新外部请求按当前资格处理。

CallOptions.wait_timeout_ms 只限定本次调用最多等回复多久，属于调用选项，不写入任务文本、对象配置或执行期限。普通回执等待省略配置时统一采用 30000 ms（30 秒），同进程、stdio 与 WSS 使用相同默认值；调用方可按既定 CallOptions 规则显式调整为正整数毫秒。由调用端 SDK／接入适配器使用本端单调时钟，从发起本次调用到取得完整返回一次计时，不受系统日期或时钟校正影响；Host、Agent、Session 的逐层处理不重新计时，也不逐层新增等待期限。

| 调用场景 | 本次调用等待规则 |
| --- | --- |
| 普通创建、投递、查询和控制 | 默认等回复 30 秒，可由调用方调整；投递回执仍只表示实际接受事实；`host.reload` 需等待完成，调用方可设置更长的 `wait_timeout_ms` |
| events.subscribe | 只对取得建立响应计时；成功建立后的持续事件流不受此 30 秒期限限制 |
| host.shutdown、stop／close | 等待直接所有者形成实际接受或生效回执，不等待全部执行和保存结束；未取得回执的调用等待超时不改变实际 draining、stopping 或 closing，不自动升级 force |
| 模型请求及 agent 工具的 wait | 沿用各自执行或等待参数，不由客户端调用的默认 30 秒统一限制 |

调用等待超时只结束本次等待，不主动关闭共享连接或影响其他有效订阅。超时或断线表示未取得完整返回；已经接受的创建、投递和控制仍由原所有者处理，不自动撤销或重发。同进程适配也只结束等待者，不得因丢弃包住整段业务的调用 future 而丢弃已被直接所有者接管的执行、错误处理或必要保存；已接受工作须始终由原所有者跟踪至相应交接或收尾边界。已观察到的 accepted、创建进度、running 或真实终态继续保留，不因超时一律改成未知或失败。后续按已有状态、事件或查询核对；迟到返回沿原调用及适用订阅关联处理，不当成新的请求或第二次业务执行。端侧错误统一反馈见第 11 章。

## 公共方法与 RPC 映射

同进程、stdio 与 WSS 共用业务请求、结果和同一分层业务实现。以 message.send 固定调用模板；MessageClient 表示持有有效接入句柄的客户端适配，MessageService 表示既有分层入口的业务处理职责。以下签名确定参数位置及返回语义，实际 Typed Rust API 的借用方式与模块组织按实现选择。

```text
MessageClient.send(
  request: SendMessage,
  options?: CallOptions
) -> Result<MessageAccepted, CallError>

MessageService.send(
  caller: CallerContext,
  request: SendMessage
) -> Result<MessageAccepted, Fault>
```

CallError 表示既有客户端调用错误出口，保留业务 Fault、本端等待超时及实际连接或协议错误，不新增另一套业务错误编号。Result 表示本地返回或错误，不再序列化为额外的业务包装。其余方法复用相同的参数分工和错误映射；纯查询、订阅建立和显式等待仍返回各自已经定义的数据，控制与投递使用对应的统一业务回执。

| 内容 | 同进程调用 | stdio／WSS 的 JSON-RPC 接入 |
| --- | --- | --- |
| 业务请求 | 直接传入原有请求类型，不作 JSON 往返转换 | method 使用目录中的方法全名；params 直接承载该方法的业务请求 |
| CallerContext | 可信接入适配器从已登记的当前接入句柄提供 | 服务端适配器从实际有效连接提供；不读取 params 中自报的来源或权限 |
| CallOptions | 调用端按本端单调时钟执行等待期限 | 同样留在调用端，不写入 params，也不交下层重新计时 |
| 正常业务返回 | 返回该方法已有的具体结果或回执 | 顶层 result 承载完整结果或回执；回执内部自己的 result 保持原结构 |
| 业务方法返回 Fault | 通过客户端调用错误出口保留该 Fault | 顶层 error 的结构化 data 保留完整 Fault；协议码与业务 Fault.code 分别表达 |
| 传输请求 ID | 不增加替代业务编号的字段 | JSON-RPC id 只关联本次传输，与 MessageId、operation_id 分别保留 |

客户端方法自动使用本接入的可信上下文，调用方只提供业务请求和本次调用选项。内部工具仍由可信执行适配器提供本 Host 的有效执行关联，按原同 Agent／跨 Agent 路径交办；此模板不改变逐层管理，也不让同进程客户端获得内部工具资格。接入时的认证通过不代替直接所有者在实际接受时的权限与状态检查。

正常回执中的 accepted 加 start_error，以及组合创建的部分成功，仍放在 RPC result 中，完整保留已发生事实；接受前明确拒绝走 Fault 错误出口。方法不存在、报文或参数不合法等协议错误沿用对应协议错误处理。等待超时、断线或响应解析失败由调用端报告实际调用错误，不伪造 Host 的业务回执；本地与 RPC 的具体错误映射沿用第 11 章。

请求在各直接所有者边界完成真实接管后，其后续工作不依赖客户端等待 future 存活；结果、错误与清理由实际所有者接收。实现采用各对象已有并发和所有权机制，不要求每一层新增队列、独立 spawn 或通用任务表。若原连接已失效且工作尚未接受，仍按原连接规则拒绝；已经接受的组合步骤沿原可信工作关联继续。

例如客户端向 S1 投递首条 review 消息，普通回执最多等待默认的 30 秒。调用端可以省略 options，或明确使用 { wait_timeout_ms: 30000 }；该选项不进入下面的 RPC params。同进程直接传递相同 SendMessage。短 ID 仅作示意，rpc-1 是本次传输编号。

```json
{
  "jsonrpc": "2.0",
  "id": "rpc-1",
  "method": "message.send",
  "params": {
    "message_id": "M1",
    "mode": "follow_up",
    "text": "Review /repo/app 的本次改动，检查逻辑错误",
    "target": {
      "kind": "session",
      "agent_id": "A1",
      "session_id": "S1"
    }
  }
}
```

若 S1 已接受消息，形成下列回执时尚无需要报告的加载编号或启动错误，RPC 返回完整 MessageAccepted。同进程方法直接返回同一份 MessageAccepted，不附加 jsonrpc 和传输 id；接受仍不等于已经入模、执行完成或持久化。

```json
{
  "jsonrpc": "2.0",
  "id": "rpc-1",
  "result": {
    "kind": "message.send",
    "host_id": "H1",
    "host_incarnation": "R1",
    "agent_id": "A1",
    "session_id": "S1",
    "message_id": "M1",
    "result": {
      "delivery": "accepted",
      "queue": "next-turn",
      "controller_revision": 12
    }
  }
}
```

从调用发起到取得完整返回只计一次等待期限。30 秒内未取得完整返回时，客户端按第 11 章反馈等待超时；S1 已接手的消息继续，已观察到的事实保留，不自动重发。订阅建立后的持续事件流及模型／工具执行期限继续遵守本章各自规则。

## 接入认证与连接生命周期

首版面向本人可信设备，不引入多用户账号或访客权限体系。Host 网络入口须明确启用且配置可用访问密钥；验证前仅处理认证必需的交互与失败响应，不开放业务读取、历史、订阅或操作。启用入口但密钥无效时报告配置错误，不降级为匿名访问。访问本机网络地址也必须验证；任意请求自称本机来源不能获得信任。

WSS、stdio、同进程接入和后续远程工具均按本次实际连接处理。WSS 以该已认证连接为边界，stdio 以可信通道为边界，同进程以接入句柄为边界；同机、同程序或共享密钥不合并连接。Host 不识别客户端是否为原实例，短暂断线重连和关闭重开均重新接入；客户端可在同一有效连接上复用多个 Session 上下文和订阅。

Host 访问密钥用于网络接入认证，当前连接用于判定操作资格，host_incarnation 标明当前 Host 运行；这些事实各有职责。访问密钥不进入 Role、Agent／Session 默认值、模型上下文、普通工具参数、会话历史或普通日志；业务配置查询不返回密钥明文，认证错误不回显密钥或原始认证报文。

## 接入初始化响应与操作权状态

```typescript
type ControlStateData = {
  occupied: boolean;
  revision: number;
};

type ConnectionInfo = {
  host_id: HostId;
  host_incarnation: HostIncarnation;
  can_operate: boolean;
  control: ControlStateData;
};
```

ConnectionInfo 是已有接入初始化成功响应的数据。WSS 完成所需认证后登记有效连接，stdio 在原可信初始化中登记，同进程入口建立接入句柄时登记；Host 在同一短时登记边界决定该连接是否取得空闲操作权，再返回上述信息，不增加独立连接业务接口或额外调用。认证失败或初始化失败不占操作权；正常接入无须再查询 host.info 才能取得这些基本信息。

can_operate 只表示本次连接是否为操作连接，由 Host 返回，不能由请求自行声明。control.occupied 表示当前 Host 是否存在有效操作连接，不表示读取该状态的每条连接都可写；control.revision 只排序这份共享状态的变化。两者与本次连接资格在初始化登记边界一致取得，客户端断开后不再沿用原 can_operate。

host.info 与 host.state 的 control 字段复用 ControlStateData，不包含面向某条连接的 can_operate。初始化响应是取得时的状态基线，后续通过既有 Host 状态订阅更新共享占用状态；初始化与订阅建立之间的变化按第 9 章一致快照及事件衔接处理。普通业务回执不改变连接资格，不另建握手事件通道或接管回执。

control.revision 在本次 Host 运行中随操作连接取得或释放而递增，只用于同一 host_incarnation 内的状态新旧比较，不作为客户端身份或写请求授权条件。迟到的查询、状态或原连接初始化响应不能回退当前共享状态，也不能改变新连接的 can_operate；Host 运行变化后重新建立基线。客户端按需补查实际缺失信息，不要求每次写入前查询，也不自动重发未获确认的写操作。

## Host 唯一操作权

同一 Host 同一时刻至多一条有效外部连接可以提交业务修改，覆盖 Host 管理、全部 Agent 和全部 Session。其他通过认证或可信初始化的连接可以查看。切换目标对象、客户端形式或设备不产生另一份操作权；操作权保持到原操作连接失效。

| 行为 | 操作权规则 |
| --- | --- |
| Host 尚无操作连接，新连接完成认证或可信初始化 | 首条完成登记的连接取得操作权；并发建立由 Host 登记边界确定先后 |
| 已有操作连接时建立其他连接 | 新连接只读，原操作连接继续持有；不提供主动接管 |
| 读取状态、历史、输出和结果，订阅或取消本连接的观察，切换本地视图 | 按读取资格执行，不改变连接已确定的操作或只读角色；首连接即使只查看，也已取得操作权 |
| 提交业务写请求或回答运行交互 | 仅当前有效操作连接可提交；交互另匹配原 Session、Turn、交互身份及适用 LoadId，至多结算一次 |
| 操作连接断开、认证失效或接入句柄关闭 | 释放该连接的操作权；已存在的只读连接不自动升级，下一条完成初始化的新连接取得空闲操作权 |
| 本 Host 已接受任务中的模型、工具及内部 Agent 协作 | 按可信执行关联继续，不随外部连接结束或变化取消；此资格不代替对其他 Host 的接入与操作资格 |

操作权在有效连接登记时取得，不等待首个写请求。初始化登记、操作连接释放及直接所有者的接受资格检查须有确定先后，不以网络报文抵达时间绕过认证。接入失败时清理本次登记；普通调用超时、业务请求被拒绝、执行失败或回执丢失都不关闭仍有效的连接，也不因此释放操作权。

连接结束以接入层确认关闭、认证失效或接入句柄关闭为准，不能仅凭暂时无消息或一次调用超时判定。原连接上下文一旦失效就不再激活，在途请求持有旧引用也不延长其有效性。释放操作权时只清除仍指向原连接的持有引用，旧连接的迟到清理不能释放后来连接的操作权。重新接入建立新的连接上下文，Host 重启不恢复旧连接或旧操作权；需要由另一端操作时，先结束原操作连接，再按新连接先到规则取得，不设置接管队列、租约或身份恢复。

内部工具或子完成通知的来源，只能由本 Host 中已登记的 Session、有效执行或委派范围建立。已结束 ToolCall 的历史 ID 不是发送资格，子执行也不冒用旧父 Turn。外部 API、SDK、脚本、stdio、嵌入客户端及远程工具继续遵守当前连接的认证和操作权，不得通过自报工具名或来源绕过后端检查。

## 访问密钥热更

host.reload 遵守“对象身份与配置”的整体提交规则，并受 Host 操作权约束。只有实际密钥改变且整次配置发布成功时，新密钥生效、旧认证资格失效，旧认证网络连接及其订阅结束；受信嵌入和直接 stdio 通道不受该密钥更换影响。

配置发布与旧认证失效使用同一业务边界，网络断开的实际完成不能延后失效。未接受的旧认证请求不得在该边界之后进入业务；此前已由本 Host 的直接所有者接受的工作继续，其内部后续步骤不重新当成客户端新请求；外部调用者随后发起的新请求仍检查当前资格。密钥未变、校验失败、配置冲突或实际变更含需重启项时，不提前切换密钥或撤销旧连接。

密钥更新若使当前操作连接的认证失效，同时释放该连接的操作权；未受影响的可信 stdio 或同进程操作连接继续持有。已接受业务及 Agent／Session 执行继续。使用新密钥重新连接时按新连接先到规则确定资格，不恢复旧关系。发起 reload 的连接也可能断开、未收到回执；已接受更新仍由 Host 管理，之后可按原 operation_id 查询仍存在的操作事实，或读取当前配置状态，不能将断线当作更新失败或自动重做。

嵌入端按需启动的网络入口使用运行时密钥覆盖。关闭该入口并撤销覆盖时，应立即撤销现有网络连接及其操作权，即使底层配置密钥相同。这是停止接入，不是同密钥重载。嵌入端通过环境变量读取密钥时，在接受 Turn 前将变量名加入 Host 的本地工具环境排除集合，重载后仍然有效。

## TUI 的对象选择与接入职责

TUI 使用标准 Host 接口完成日常会话、工具、配置和控制；前端不再充当 Agent 必经的后端消息路由。文件选择等客户端操作将路径和必要说明加入 text 后提交；具体界面和文本组织由 GUI／TUI 等客户端负责，Host 的普通消息正文只接收文本。TUI current_session_id 只决定当前查看和普通输入目标。客户端可同时保留多个 Session 调用上下文；展示切换、订阅和实际数据更新按《输出观察与读取》的边界处理。

以下命令是 TUI 对接示例，精确交互参数归客户端规格：

| 操作 | 对接语义 |
| --- | --- |
| 启动 | 读取 Host 目录；仅在明确指定会话或要求继续时打开既有 Session |
| /new | 在当前 Agent 下创建 Session，只切换当前查看对象；旧任务继续 |
| /agent new | Host 创建 Agent，再由 Agent 创建初始 Session；不产生独立客户端操作权 |
| /agents | 选择 Agent；已有活动会话时预览并确认切换，或另建会话 |
| 模型工具创建子任务 | 启动工具返回受理结果，委派范围管理后续通知；TUI 保持当前主会话，分别观察启动调用和子执行 |

省略 mode 时采用目标 Agent 的默认模式；日常预设可以明确提交 persistent，但不能在 memory Agent 下隐式创建不支持的 persistent Session。输入使用选中 Session 的明确地址；选择或切换不改变连接资格。撤回输入按当前连接操作权、具体 MessageId 和未绑定事实处理，不增加发送客户端身份校验；成功移除符合条件的用户输入后，TUI 可恢复为本地草稿，再发送使用新 MessageId，不能把同伴来源改成用户来源。

首版 TUI 对接通用工具卡片、公共观察逻辑及既有标准运行交互，按标准关联订阅实际输出；专属展示与展示插件加载归客户端后续规格，边界见第 7 章。卡片行数、摘要、收起展开与滚动遵循 [MiniCore 客户端工具卡片展示约定](https://chatgpt.com/space/page_f9ffb6a554ec81918d6e37eff619a66c)。Host 通过标准事件提供正常显示所需的工具名称、输入、状态与结果、子执行引用及实际输出、完成消息的内容和关联；查询用于必要补读或主动查看。卡片不增加专用通道，也不延长临时子方生命周期。

嵌入和独立服务可共享同一个 Host 实现；创建 Host 对象不自动监听网络。部署方式不改变同一数据目录单运行实例的存储约束，多个客户端连接同一实例仍受唯一操作端规则约束；目录管理的具体规则见存储章节。

### TUI 本地编辑与 Session 选择

Find、Sessions、Models、Agents 的查询框接收终端粘贴，追加到现有查询，并沿键入文字的同一路径刷新匹配、重置选中项；Session 筛选变化同时解除待确认删除。单行查询把 CRLF、单独 CR 和 LF 各换成一个空格，TAB 展开为四个空格；沿用客户端终端净化，去掉 ANSI／OSC 序列与 BOM，其他控制符与双向控制符使用既有可见转义，保留普通 Unicode。净化后为空的粘贴不改变查询或选择。粘贴只编辑当前查询，不接受选项、触发命令或改动底层草稿。其他编辑框、只读界面、运行交互和错误状态仍沿原输入边界处理；本项不扩展 Session 重命名编辑能力。

草稿中的物理 Delete 和非空 Ctrl+D 对每次实际向前删除建立独立、完整的撤销步骤，并使已放弃的重做分支失效；末尾无可删内容时不新增步骤、不破坏有效重做。撤销与重做原子恢复文本、字素／粘贴块、光标与选择信息；已有选区删除保持一个步骤。空草稿 Ctrl+D 的退出语义不变。

Sessions 选择器每行始终显示由原生 SessionId 前六位得到的稳定短 ID，独立于标题是否相同；布局优先保留短 ID，再裁剪标题及其他详情，使长标题被裁成相同文字时仍可辨认对应行。名称、状态、排序、筛选及重新打开列表不改变短 ID。短 ID 只用于显示，查询与操作仍使用完整的 `(AgentId, SessionId)`；不新增碰撞登记、后端字段、名称同步或持久化逻辑。三项修复全部归 TUI，Host → SessionController 的业务归属保持不变。

### TUI 思考分行与可见内容间距

TUI 将 Host 提供的思考换行保留为可见硬换行，流式与完成内容使用一致的展示规则。相邻实际可见内容块之间由布局层添加一个分隔空行；渲染结果为零行的块不占屏幕行，也不生成分隔行。工具专用响应中的空 Assistant 投影仍保留其原生历史身份、位置和完成事实，供重放抑制与后续观察核对，不为了消除间距而删除业务记录。隐藏思考所显示的既有提示行仍属于可见内容。

该规则只处理块之间的布局分隔，不压缩工具输出、代码块或正文内部有意义的空白。折叠／展开、隐藏／显示思考、宽度变化、增量追加及历史重开后，分隔、滚动锚点、命中区域、查找与选择保持对应的实际行位置；复用未变正文的缓存，不为零行块新增领域状态或通用布局框架。

# 11. 异常与错误处理

## 错误与执行事实分开

首版建立统一错误结构、传播出口和所有者收尾规则，重点完善 Turn 与 Session，以及当前 Host／Agent 和客户端传输的常规失败处理。没有专门恢复策略时，仍必须返回或发布明确错误和已知执行事实。

Fault 表达原因；Receipt 表达操作已经做到哪里；Turn outcome、Session 关闭事实和工具业务结果表达各自实际结论；persistence 表达保存事实，查询按现有对象状态返回实际内容或错误。当前能读到不代表已经保存。错误传播不得覆盖已发生的事实；保存失败、交付失败或数据正常清理不反转已认领的执行结果，也不触发自动重做。

## Fault 结构与错误登记

错误类型使用大写分层名称。TURN_MODEL_UPSTREAM_RATE_LIMITED 的登记继承关系是 TURN、TURN_MODEL、TURN_MODEL_UPSTREAM 和具体叶子；不按每个下划线机械生成父类。数字码第一位固定错误域，后三位稳定登记，可预留子域号段；可发出的叶子 type 与 code 一一对应，分类父节点不必分配可发出的码。类型和数字码由同一份定义生成，调用处不分别手填。 同一份登记同时确定附加字段及其必填规则，生成构造、类型和校验；Fault 沿用 type，不增加同义 kind。

| 错误码范围 | 类型前缀 | 语义归属 |
| --- | --- | --- |
| 1000 至 1999 | HOST_ | Host 服务、公共依赖、客户端接入与接收控制 |
| 2000 至 2999 | AGENT_ | Agent 配置、生命周期与调度约束 |
| 3000 至 3999 | SESSION_ | Session 输入、上下文、历史、生命周期与结果移交 |
| 4000 至 4999 | TURN_ | Turn 执行、模型调用与工具执行 |

```typescript
type FaultCommon = {
  message: string;
  diagnostic_id?: string;
};

// 展示两个已登记分支；其余叶子按同一登记生成。
type FaultExamples = FaultCommon & (
  | {
      type: "SESSION_LIFECYCLE_CLOSED";
      code: 3101;
    }
  | {
      type: "SESSION_HISTORY_WRITE_FAILED";
      code: 3301;
      details?: { stage: "write" | "sync" };
    }
);
```

完整 Fault 是全部已登记叶子的明确联合；仅确有等待提示的分支可带 retry_after_ms，表示等待提示而非重试授权。details 按错误类型定义，只填写实际掌握的信息，不保留任意 Record 字段作为未经约束的扩展入口。

type、code、message 必需；message 供阅读，不用于程序分支。回执中的 error／start_error、事件和查询的错误位置共用 Fault；每个载体继续表达自己的实际业务结论。对象身份、Host 运行编号、MessageId 和 operation_id 复用所属回执、事件或调用上下文；LoadId 等适用事实复用原结果或事件载荷，不在 Fault 重复。提供方原始 type/code 只放入该分支约定且清理后的来源字段，与 MiniCore 规范化 type/code 分开；不接收任意递归异常对象。

错误域按失败操作的语义归属判断，不按模块目录、途经路由层或日志 scope 判断。单个 Session 保存失败属于 SESSION_HISTORY_WRITE_FAILED；公共存储依赖不可用才属于 HOST_STORAGE_UNAVAILABLE。HOST_ 类型也不自动意味着停止整个 Host。

以下保留核心代表错误登记表；全部已登记叶子码（`1xxx–4xxx`）、`FaultDetails` 结构约束、端侧 `CallError` 映射与新增维护规则见 [docs/error-codes.md](docs/error-codes.md)，已发布的映射不得重新赋予其他含义。

| code | type | 使用范围 |
| --- | --- | --- |
| 1101 | HOST_STORAGE_UNAVAILABLE | Host 公共存储依赖不可用 |
| 1801 | HOST_CLIENT_WAIT_TIMEOUT | 客户端等待回复超时，未取得完整操作确认 |
| 1802 | HOST_CLIENT_CONNECTION_FAILED | 客户端实际连接失败或断开，不推断业务终态 |
| 1803 | HOST_CLIENT_PROTOCOL_FAILED | 本地协议校验失败或收到实际 JSON-RPC 协议错误；实际 RPC 码另行保留 |
| 2101 | AGENT_CONFIG_INVALID | 配置校验失败，原配置保持有效 |
| 3101 | SESSION_LIFECYCLE_CLOSED | 对 closed Session 执行不允许的操作 |
| 3301 | SESSION_HISTORY_WRITE_FAILED | 原历史记录写入或必要持久化同步确认失败，不据此推断原记录完全未写入 |
| 3302 | SESSION_HISTORY_LOAD_FAILED | 会话历史读取或格式校验失败，包括不完整与损坏记录；附能够确定的错误位置 |
| 4201 | TURN_MODEL_UPSTREAM_RATE_LIMITED | 已识别的短期限流 |
| 4202 | TURN_MODEL_UPSTREAM_OVERLOADED | 已识别的暂时过载 |
| 4203 | TURN_MODEL_UPSTREAM_QUOTA_EXHAUSTED | 额度、余额或消费上限耗尽 |
| 4204 | TURN_MODEL_UPSTREAM_AUTHENTICATION_FAILED | 上游认证失败 |
| 4205 | TURN_MODEL_RESPONSE_REJECTED | 模型明确拒答或内容被过滤 |
| 4206 | TURN_MODEL_OUTPUT_LIMIT | 模型输出达到限制而终止 |
| 4210 | TURN_MODEL_STREAM_INTERRUPTED | 输出流未正常结束 |
| 4211 | TURN_MODEL_REQUEST_FAILED | 模型请求、连接或等待失败，包括 AGY 本地断线和超时 |
| 4299 | TURN_MODEL_UPSTREAM_UNCLASSIFIED | 未分类上游错误；AGY 明确返回的 ACP 错误保留脱敏后的消息原文，不按文本重新分类或推断交付状态 |
| 1999 | HOST_INTERNAL_UNEXPECTED | Host 所属操作的非预期内部异常 |
| 2999 | AGENT_INTERNAL_UNEXPECTED | Agent 所属操作的非预期内部异常 |
| 3999 | SESSION_INTERNAL_UNEXPECTED | Session 所属操作的非预期内部异常 |
| 4999 | TURN_INTERNAL_UNEXPECTED | Turn 所属执行的非预期内部异常 |

HTTP 状态码、JSON-RPC 标准错误码与这组业务码分别保留。第 10 章的本地 Result 与 JSON-RPC 映射使用同一业务结论；JSON-RPC 的顶层 result/error 互斥。核心操作正常返回时，RPC result 承载整份具体业务回执（无需外层冗余 `.kind` 标签或额外包裹本地 Result）；查询等方法仍返回各自已有数据。接受前明确拒绝沿用 Fault 错误出口；业务 Fault 放入 RPC error 的结构化 data 或该方法回执的失败步骤。accepted 加 start_error 属于正常业务回执，部分提交必须保留已完成步骤；收到顶层 error 不能推断没有副作用。调用等待超时由调用端使用统一等待超时错误分支，反馈“等待回复超时，尚未取得操作确认”；断线保留实际连接错误及未取得完整确认的事实。这些端侧错误复用现有调用错误出口与原调用关联，不伪造服务端 Receipt、业务 Fault 来源或执行终态，也不覆盖已经观察到的接受与执行事实。 `CallError` 的本端等待、连接和协议分支分别使用同一登记表的 1801、1802、1803，保留端侧来源，不转成 `Business` 分支；实际 JSON-RPC 协议错误保留独立的 `rpc_code`，本地校验或断线不猜测 RPC 码。独立 CLI 保留安全的原始 Fault 类型、数字码和原因，不替换为笼统启动失败。具体类型名和数字编码按既有错误定义统一登记，所有接入适配使用同一语义，无需新增回执类型。客户端未识别某个叶子类型时仍保留 message、code 和实际终态，不丢弃错误或默认重试。

## 分类与传播出口

| 情况 | 处理 |
| --- | --- |
| 已识别原因，但没有自动恢复策略 | 保留原 type/code，交直接所有者返回失败、暂停或阻塞 |
| 第三方原因尚未适配 | 使用所属依赖的未分类或操作失败类型，保留必要上游信息；模型边界使用 4299，默认不自动重试 |
| 内部不变量破坏、非预期异常或无法解释的任务退出 | 使用所属层 INTERNAL_UNEXPECTED，由直接所有者隔离并收尾 |
| 普通工具业务失败 | 通过结构化工具结果返回，不能一律转换为 Turn 失败 |

内置 agent 参数解析与字段校验失败须保留具体的安全校验原因，并与真实 read_only 或审批拒绝区分。无效参数不会执行、请求审批或被改成隐式默认目标；普通工具结果向模型提供可修正的字段信息。校验错误不回显完整参数或任意用户内容，不通过通用策略拒绝摘要掩盖。

自有错误类型尽量穷举匹配，统一出口用于外部开放错误域和真实执行异常，不以宽泛默认分支隐藏自有遗漏。层间传播保留原类型和诊断关联，只补必要上下文；不得吞异常、返回空成功、默认换模型、丢弃历史或重跑任务。

| 发生阶段 | 必须保留的处理与事实 |
| --- | --- |
| 接受前 | 返回拒绝、未发送或实际部分提交事实 |
| 输入已接受，绑定 Turn 前加载或准备失败 | 输入留在队列，报告真实错误与阻塞；回执形成时已知则附 start_error，之后发现则由状态事件与查询反映，不补写原回执 |
| 已绑定 Turn 后执行准备或首次请求失败 | 该 Turn 按 failed 收尾，原输入保持 bound，不自动重新入队 |
| 活动执行发生最终故障 | 保留 partial，认领失败并真实收尾；按错误类别保留所需暂停或硬阻塞；临时子方如仍有保留输入则驻留，实际委派结束后才完成收尾与最终通知 |
| 已认领完成或取消后又有问题 | 沿用原 outcome，附保存、交付或 cleanup 问题，不再认领第二个结果 |
| 调用者断线或不再等待 | 原所有者继续管理已接受工作；观察订阅可以结束，不据此取消执行 |

Rust 的“抛出”落实为 Result::Err 及明确持有的异步任务在 join 边界的失败转换，不把业务错误变成 panic。只有运行模式支持捕获且能够隔离时，panic 才进入异常收尾；panic=abort、进程被杀或严重内存耗尽等不能承诺发出终态。重新连接或启动后仅按当前状态和实际保存数据核对，不据此恢复旧执行现场。

错误不能只写日志。只要 Host 仍能维持该对象状态，就必须通过回执、快照、执行结果或关闭阻塞查询到原因。推送失败保留权威状态，不承诺永久重放所有事件。若连业务共享状态或结果登记也无法维持，才扩大隔离范围并受控停止。

## Turn 与 Session 的处理边界

| 故障 | 行为 |
| --- | --- |
| 可安全重试的模型尝试失败 | 在唯一模型调用边界有限重试，Turn 保持 running |
| 模型最终失败、生成流未完整结束、Runtime 执行故障 | 保留部分输出，认领 failed，真实收尾后 finished，Session 暂停 |
| 文件不存在、可修正参数、测试命令非零退出等工具业务失败 | 工具结果保留原因、退出码、必要输出或引用，交模型决定后续工作 |
| 工具契约损坏、所有权失控或内部异常 | 由所属执行边界按故障收尾，不伪装成普通工具输出 |
| turn.cancel／session.cancel 或所属执行期限触发取消 | 按精确活动认领并收尾，默认清除已有两队列，可明确保留；不自动设置显式暂停或取消独立子执行 |
| 原上下文可用的独立压缩失败 | 压缩操作失败，保留原上下文；不无条件终止 Session |
| 当前执行所需上下文不可用 | 阻止启动或结束所属 Turn；确认不可恢复时按生命周期规则关闭 |
| 历史加载、写入、同步失败或提交不确定 | 按存储契约阻塞与核对，保留原文件和有效内存上下文，不盲目追加或修复 |
| 必要数据仍在交接，且无明确接手者 | 保留实际 closing/finalizing 及唯一必要数据，按当前工作收尾 |
| 委派范围已接手必要子结果 | 子方正常释放，通知所有者完成当前投递，主方负责接收后的保存；不补写启动工具结果或建立源方缓存 |

失败先被认领时，后续取消模型或工具只是清理，outcome 仍是 failed；取消先被认领时，保留 cancelled，后续问题列为 cleanup issues。保留 primary fault，不用后来的回收或保存失败覆盖原始原因。有限重试中的单次尝试失败不提前认领整个 Turn 失败。

工具启动后的超时或非零退出不能证明没有副作用。首版不透明重跑 bash、文件写入或远端动作。工具进程和执行句柄由所属 Turn 的标准工具机制持有并收尾，保存等独立 I/O 仍由自己的直接所有者管理；控制等待超时、丢弃 future 或仅发出强制停止请求，不能冒充实际执行结束和收尾完成。

普通会话失败时保留真实错误、必要上下文和适用阻塞；取消不自动设置 Session 暂停。两种 mode 的普通会话都不因一个 Turn 结束而自动销毁。工具临时子方依队列与结束规则决定驻留或收尾，不因单个 failed／cancelled 提前回收；实际委派结束后报告真实原因，不永久等待成功 final。finished 不恢复，后续输入使用新 TurnId，resume 不重排旧 bound 输入，不设置默认任务 TTL。

block_reason 至少包含可理解的原因和解除条件。resume 可以核对当前依赖及同次运行中的原保存操作，但不能仅清除 last_error 后绕过硬故障、修复未知损坏或复活 closed Session。保存核对的完整规则集中在“存储与初始化”；主方保存失败不能延长或恢复已经完成交接的 memory 子方。

## 有限重试与期限

模型适配通过 ModelError 的 kind、delivery、retry_hint 与诊断表达分类。HTTP 429 视为拒绝；临时限流、过载、408／425／500／502／503／504／529 和发送前连接故障可在确认未开始交付时授权重试。已识别的硬配额、认证、请求无效和上下文超限等永久错误禁止重试。Session 将结构化原因映射到统一 Fault，Fault.retry_after_ms 仅为等待建议，不授权上层重试。

Runtime 的 ModelDriver 是模型自动重试的唯一负责人。只有 `NotStarted` 且 `Retryable` 的暂时故障，在没有部分结果并且尝试次数与期限允许时才重发当前请求。`Unknown`、`Started` 或 `Never` 不得凭 HTTP 状态重新授权。已收到文字、思考、工具输出或用量后不自动重发。有状态请求及上游工具必须由适配器提供可安全重复的依据。重试保持原 Turn、当前请求及其上下文，不重新运行已经完成的业务工具；流中断保留真实 partial，不拼接新的生成。

总尝试次数包含首次请求。整次模型调用的期限在首次尝试前确定，取本轮绝对 deadline 与 model_timeout 的更早者；每次尝试和退避等待共同使用该期限，重试不重置它。等待与请求都响应原执行取消。沿用指数退避及当前 30 秒单次重试等待上限；有效 Retry-After 是等待下限，超过该上限或剩余时间不足时停止自动重试，不向下截断后提前请求。次数耗尽或不能继续时保留实际结构化原因，补充实际尝试事实与停止原因，不统一改成 RETRY_FAILED；期限和取消仍按既有真实结果收尾。等待属于原 Turn 的 model 阶段，不新增 retrying 生命周期。

有限重试与单次操作期限不属于资源配额。首版复用现有 Runtime 配置及合法范围，不增加模型并发额度、整 Turn 执行名额、共享冷却、熔断服务或新的重试配置平台。提供方分类依据参见 [OpenAI 错误码](https://developers.openai.com/api/docs/guides/error-codes)、[OpenAI 限流](https://developers.openai.com/api/docs/guides/rate-limits)、[Claude API 错误](https://platform.claude.com/docs/en/api/errors) 和 [Claude 限额](https://platform.claude.com/docs/en/api/rate-limits)；实际适配遵守本节的结构化错误和安全重试约束。

| Turn 绑定的模型调用配置 | 沿用的默认值与含义 |
| --- | --- |
| host.json 顶层 model_retries | 0–3，首次以外允许的重试次数；省略为 1，设为 0 不自动重试 |
| model_retry_base_delay | 100 ms，作为既有指数退避的基础等待 |
| model_timeout | 10 分钟，覆盖一次逻辑模型调用的全部尝试与等待 |
| deadline | 沿用本轮已有可选绝对期限；存在更早期限时优先，不因重试或同轮后续请求延长 |

这些值在原执行配置绑定边界确定。model_retries 仅由 Host 配置，不可由 Agent 或 Session 覆盖；成功 reload 在下一 Turn 生效，当前 Turn 继续使用原配置。共享模型调用原语直接返回真实尝试数和停止原因；requests 仍表示普通逻辑模型请求数，不能代替内部尝试次数，waiting.attempt 也不是已发送计数。压缩复用相同的流组装、错误、取消和期限机制，但每个 utility 摘要块固定只尝试一次，不读取 Host 的重试次数；其调用期限显式受原压缩操作和适用 Turn 截止点约束，不混入提示词准备超时。请求进度由内部接收口更新，不从文本增量或尽力提供的观察事件倒推。

最终失败由 Session 从模型调用返回值取得原结构化错误，映射为现有 Fault，连同 failed 结果及可读错误摘要通过正常状态、turn.finished 和结果查询表达。公共完成仍受既定真实收尾与适用保存边界约束；诊断细节按现有查询与日志规则获取。ModelError 保留的 Retryable 提示不授权上层重新开启原 Turn，推送失败也不触发重做。

RPC 或控制等待超时只结束本次等待，stop／close 保留真实 stopping／closing。普通 `wait` 工具报告新输入可用、成员结算或已定义的等待期限（默认/上限 120000 ms），不据此宣告子方成功或已停止。子 Session 明确执行期限由直接所有者执行；父 Turn 取消不默认取消独立子执行，根范围关闭按范围收尾。

客户端的纯读取和连接建立可在一个边界有界重试；同一次调用内的尝试和等待共同使用第 10 章的原调用等待期限，重试不重新获得一份 30 秒。create、message.send 和控制写操作直接调用，不自动重发或补投。调用超时或断线按普通接口错误报告；未收到返回不等于未接受，也不因此创建可靠投递任务。

## 对外上报与维护边界

Fault 表达原因，执行事件表达真实进度与终态。启动 ToolCall 按创建／接收回执报告真实阶段及其中已知的 start_error；回执之后发现的加载或准备失败由 Session 状态事件与查询报告。受理后 Turn 失败可先观察，整个子执行实际结束后由完成消息报告最终原因；通知交付失败由通知所有者报告，各阶段不相互改写。子执行失败、连接中断或投递未获确认都不能推定成功，也不追加第二份启动 ToolResult。普通工具业务错误仍可交模型；基础设施重试进度不自动成为模型消息。

公开 message/details 只包含按类型约定的安全信息和必要关联，不原样暴露 panic payload、请求对象、认证信息或整份上游响应体。模型提供方从已知 HTTP／SSE 错误结构提取上游 message，在构造 ModelError 前遮盖本次请求实际绑定的凭证；保留普通文字、Unicode 和换行，将其他控制字符变成可读转义。确实没有可用 message 时才使用本地原因摘要。顶层 error、response.failed、错误 envelope 及 response.incomplete 已取得的具体原因均通过同一模型错误出口处理，不以成功 HTTP 状态掩盖流内失败。

ModelError 的 diagnostic.message、Fault.message 与历史 TurnFinished.reason 传递同一安全可读原因，不新增同义 provider_message。原生模型错误可带固定的 upstream 来源结构：http_status、provider_type、provider_code、request_id，字段均可省略且只填写实际取得并清理后的值。Host 在既有模型错误转换处映射到 UpstreamDetails；4201—4206、4210—4211、4299 及包含模型原因的 3702 可使用该结构，其余类型保持登记的 details 约束。未知上游原因使用 4299，明确识别的过载才使用 4202，不根据 message 文本决定分类或重试。Runtime 交付状态归一化及序列化保留来源字段；原生 ModelUpstreamDetails 还保留上游 Retry-After 的剩余等待量，供已许可的重试使用，不凭该字段授权重试或把未知交付改为未开始。压缩仍以 SESSION_COMPACTION_FAILED 表达所属操作，并保留模型原因及来源。

现有历史格式继续保存完整可读 reason，重启后不从字符串重建结构化 Fault。TUI、同进程与 WSS 结果保留同一安全 message，客户端统一处理终端控制序列。失败详情可以折叠预览并展开、复制、导出全文；启动、配置重载、关闭及普通操作错误同样保留实际原因。预览限制作用于展示分配，不截断 Host 业务结果或历史。diagnostic_id 只关联同一故障，已产生后随传播保留；没有日志落盘或永久可查保证。日志继续只记录约定元数据，不因公开错误原文而放开正文记录；日志失败不覆盖业务 Fault，不延迟 Turn/Session 完成和 memory 回收。

参数校验、配置更新失败保留原值、实际依赖资源不足、已提交资源和局部隔离仍由直接所有者处理；资源不足指真实执行故障，不引入本地配额准入。实现集中在错误定义、公开转换、模型边界、SessionController、存储适配和 join 位置，不另设 ErrorStore、恢复任务服务或通用策略语言。

# 12. 统一运行日志

## 诊断与业务存储分开

日志用于解释执行、定位故障和分析耗时。Host、Agent、Session、Turn、Runtime 和客户端共用同一 LogRecord，用 scope、component、event 和上下文区分来源；不为每层建立独立结构、文件或服务。

history.jsonl 属于 Session 业务持久化，其加载、追加、校验和保存按存储契约执行。日志可以记录这些操作的阶段、耗时与失败，但不复制历史正文。业务查询、Receipt、完成事实和结果可读性不依赖日志；日志存在不证明提交，缺失也不证明未执行。日志轮转只管理诊断输出，不删除历史或工具结果，也不用于补齐订阅正文。

## 统一记录结构

所有模块使用相同字段、类型和时间格式。缺失上下文时省略可选字段，事件专属属性放入受约束的 attributes，不新增模块专属顶层格式。

```typescript
type LogLevel = "TRACE" | "DEBUG" | "INFO" | "WARN" | "ERROR";
type LogScope = "HOST" | "AGENT" | "SESSION" | "TURN" | "RUNTIME" | "CLIENT";
type LogScalar = string | number | boolean | null;
type LogValue = LogScalar | LogScalar[];

interface LogRecord {
  schema_version: 1;
  timestamp: string;              // 源端 UTC 时间
  level: LogLevel;
  scope: LogScope;
  service: string;                // 当前应用名称，由应用入口确定
  component: string;              // 稳定模块名，如 session.controller、client.rpc
  event: string;                  // 稳定事件名
  message: string;                // 可读摘要，不用于程序分支
  service_version?: string;

  host_id?: HostId;               // 本地执行 Host，不冒用远端身份
  host_incarnation?: string;
  agent_id?: AgentId;
  session_id?: SessionId;
  turn_id?: TurnId;
  tool_call_id?: ToolCallId;       // 所属 Turn 内的原工具调用
  load_id?: LoadId;

  operation_id?: string;
  message_id?: MessageId;
  in_reply_to?: MessageId;

  diagnostic_id?: string;
  fault_type?: string;
  fault_code?: number;

  attributes?: Record<string, LogValue>;
}
```

scope 表示运行域，level 表示严重程度，service/component 表示产生位置，不构成新的实体层级，也不决定 Fault 类型。Runtime 内部事件可用 RUNTIME，Turn 所有者的终态用 TURN，客户端用 CLIENT。

本地 host/agent/session/turn/tool_call 字段按实际可得信息填写，必须属于同一执行链。独立 TUI/Web 没有本地执行 Host 时省略本地链；观察连接的 Host 及其对象时，把实际获得的 target_host_id、target_host_incarnation、target_agent_id、target_session_id、target_turn_id、target_tool_call_id 放入 attributes。嵌入应用只在事件确属本地执行上下文时填写本地链；内部 Runtime 测试或 Host 身份尚未建立时也不伪造 ID。客户端记录 Host 返回的 Fault 时保留其 type/code 与 diagnostic_id，来源用对应 target_* 属性关联。独立子执行和通知填写自己的实际执行链；发起关系可用 attributes 中的 origin_session_id、origin_turn_id、origin_tool_call_id 追溯，不把已结束父 Turn 冒作当前 Turn。

| 字段 | 约束 |
| --- | --- |
| schema_version | 全模块共用日志模式版本 |
| timestamp | 源端 UTC 时间；不能仅凭墙钟时间推断业务因果顺序 |
| event 与 message | 前者为稳定事件名，后者为可读摘要；不解析 message 恢复状态或判断错误 |
| 业务身份 | 复用现有 ID、Host 运行编号与关联，不另建日志业务身份 |
| fault_type 与 fault_code | 成对复用业务 Fault 映射，不按 scope 改码 |
| attributes | 只含事件约定的标量或标量数组，不接受任意配置、请求、会话或异常对象 |

duration_ms 用单调时钟计算。attempt、retry_after_ms、next_step_len、next_turn_len、outcome、delivered、上游状态与请求编号、用量计数等只记录实际获得的值；未知不填零。Controller/Runner revision 各保留自身有效范围。

下面的 `turn.finished` 记录执行失败（不设 `persistence` 属性，写入失败另记 `session.history_write_failed`）：

```json
{
  "schema_version": 1,
  "timestamp": "2026-11-04T10:15:30.120Z",
  "level": "INFO",
  "scope": "TURN",
  "service": "minicore-host",
  "component": "turn.owner",
  "event": "turn.finished",
  "message": "Turn finished after its original save and cleanup barriers",
  "host_id": "h_local",
  "host_incarnation": "boot_07",
  "agent_id": "a_default",
  "session_id": "s_42",
  "turn_id": "t_9",
  "message_id": "m_108",
  "diagnostic_id": "d_62f9",
  "fault_type": "TURN_MODEL_UPSTREAM_RATE_LIMITED",
  "fault_code": 4201,
  "attributes": {
    "outcome": "failed",
    "attempt": 3,
    "upstream_status": 429,
    "duration_ms": 8200
  }
}
```

## 配置与输出归属

沿用 tracing、tracing-subscriber，以小型 diagnostics 模块统一字段、格式化、过滤和基础健康摘要。各模块产生结构化事件和短期 span；应用启动入口安装一次 subscriber 并管理输出生命周期。Host::new、Agent 和 Session 构造不重复安装全局设施，也不层层传递大型 Logger 对象。同进程多个 Host 共享管线，以已有身份区分；单个 Host.shutdown 不关闭其他 Host 仍在使用的 worker。[subscriber 约束](https://docs.rs/tracing/latest/tracing/subscriber/fn.set_global_default.html)

日志配置属于 Host 所在应用，不进入 Role、AgentConfig 或 SessionConfig。应用选择输出后端、目录、级别和轮转方式；host.reload 按实际变更比较，只要含不能热更项就整次不应用并说明需重启，不部分生效或再次安装 subscriber。配置、输出无法初始化时明确失败，只使用应用已明确允许的降级，不偷偷换目录或忽略配置。

| 运行方式 | 输出 |
| --- | --- |
| stdio RPC | stdout 仅承载 RPC，诊断走 stderr 或已配置文件 |
| 独立 Host | 结构化 stderr 交外部管理器，或输出到本地轮转文件 |
| Host 嵌入 TUI | 应用配置文件或专用诊断显示，避免原始输出破坏终端 |
| 独立客户端 | 自身诊断使用相同结构，不复制全部 Host 日志 |

机器消费采用统一 JSONL，文本视图沿用同一字段语义。纳入采集的第三方诊断也须经过字段与内容适配。每进程共用输出管线，不按 Agent/Session 创建 writer 或轮转线程；不同进程不能无协调地共写同一组文件。JSON 格式器显式控制当前 span 和 span 列表，避免重复身份字段。[JSON 格式器](https://docs.rs/tracing-subscriber/latest/tracing_subscriber/fmt/format/struct.Json.html)

## 事件、级别与异步关联

事件在实际事实发生处记录，收到关闭请求、接受关闭意图和完成关闭分别表达。首版重点覆盖以下边界：

| 范围 | 事件与必要内容 |
| --- | --- |
| Host／Agent／接入 | 启动与就绪、启动恢复单条失败、配置热重载、网络选路、连接开关与鉴权拒绝、操作控制权变更、创建/停止/删除与关闭失败、实际资源拒绝，记录身份、mode 和阶段 |
| Session | 输入接受与绑定、实际队列、暂停/恢复状态迁移与调度变化、配置更新/派生/分支切换/模型迁移、关闭、准备失败及历史读写失败，关联 message_id、turn_id 与 Controller revision |
| Turn 与交互 | started（含规范模型名、reasoning 与工具数）、步边界暂停/恢复、交互请求与结算、取消认领、finalizing 问题、finished，关联 outcome、耗时与 Fault |
| 模型与工具 | 传输尝试（API、流方式、规范模型、provider、网络档位、首字耗时与 HTTP 响应头请求编号）、有限重试、恢复、最终失败和调用完成摘要；工具按原 turn_id、tool_call_id 记录启停、耗时及进程退出状态 |
| 委派、观察与用量 | 委派启动/续派/结算/容量拒绝/临时会话 LRU 回收与等待（关联 delegation_name 与 delegated_by）、消息与结果移交、RPC 异常帧与订阅重同步、用量查询及保留落盘重试 |

采用 host.started、host.ready、host.reload_applied、transport.connection_opened、agent.created、session.input_accepted、session.input_bound、session.paused、session.scheduling_changed、model.transport_finished、model.retry_scheduled、tool.started、interaction.requested、turn.finished、session.history_write_failed、delegation.started、delegation.settled、message.send_error、observation.resync_required、session.closed 等稳定名称。日志可描述与业务事件相同的事实，但不成为 events.subscribe 的新增通道，不复制完整业务事件对象。

| 情况 | 级别 |
| --- | --- |
| 正常生命周期、Turn 汇总和用户取消 | INFO |
| 高频调度、模型与工具内部细节 | DEBUG；更细内部诊断可用 TRACE |
| 可安全恢复的临时限流或过载 | 首次或重要变化 WARN，重复尝试降为 DEBUG 或合并统计 |
| 重试后恢复 | INFO，附实际次数和等待耗时 |
| 最终失败、重试耗尽、未适配异常、历史写入失败 | ERROR，保留 Fault 和原执行事实 |
| 参数拒绝或普通工具业务失败 | 按接口及工具结果语义记录，不自动升级为基础设施 ERROR |

级别不决定用户是否看到、是否重试或销毁哪个对象。负责裁定业务影响的直接所有者记录一次主要原因；中间层保留 type/code/diagnostic_id，不逐层重复完整 ERROR。终态摘要可引用同一诊断编号；后来独立发生的故障分别记录。

diagnostic_id 表示同一次故障关联，不是日志落盘确认、永久查询凭证或 RPC 身份。已生成的编号不因 writer 失败重生成或删除；尚无关联时可省略，公共 Fault 和业务事实照常返回。仅写 tracing::error! 不能替代状态认领、收尾和对外上报。

RPC、Turn、模型及工具调用建立短期 span，不以实体整个寿命作为一个永不结束的性能 span。消息在排队时保留关联，在绑定 Turn 后建立执行上下文；派生任务显式传播上下文。Rust async 使用 instrument 或 in_current_span，不跨 await 持有 Span::enter guard；局部 span 被过滤时仍保留有效父上下文。Runtime 可继承 span，不因此依赖 Host 注册表。[异步 span](https://docs.rs/tracing/latest/tracing/struct.Span.html)、[Instrument](https://docs.rs/tracing/latest/tracing/instrument/trait.Instrument.html)

同一 Host 内部调用直接传递已有身份，不为日志序列化或绕经 WSS。客户端请求和 Host 接收处理复用 operation_id、MessageId、ToolCallRef、实体引用与 in_reply_to 等实际关联；等待超时和缺失日志不能证明请求未执行。当前规格不新增分布式追踪协议。

## 内容与性能边界

persistent 与 memory 使用相同规则。所有级别默认不记录 prompt、完整指令、模型正文、工具参数与脚本、stdout/stderr、文件内容、认证信息或原始上游响应。DEBUG/TRACE 只增加元数据，不解禁正文；任意 Debug dump、panic payload、自动参数记录或路径也可能包含不该记录的内容，只选约定字段与诊断摘要，不靠事后正则允许任意对象输出。Host 访问密钥不得出现在普通请求诊断、错误回显或原始连接与配置记录中。

memory 可以留下 ID、状态、计数、耗时和受控错误摘要，但不能形成隐含的会话历史或结果保存来源。首版不提供全量正文采集开关；诊断采集包如有后续需求须单独设计。

首版不新增日志单条、字段、队列、字节、文件容量或保留时长上限，不实现配额、截断或按容量清退。内容仍限约定字段并保持合法 UTF-8、完整 JSON 和正确身份值。沿用后端已有缓冲、轮转及失败行为，不将依赖实际限制变为 MiniCore 配额系统。

INFO 聚焦边界与汇总，不逐 token 记录。重复重试或连接异常可合并统计；昂贵格式化前先过滤，状态锁内只提取必要字段，释放后输出。异步 writer 只转移输出工作，不能据此声称调用线程没有格式化或分配成本。日志工作不持有 Session/Runner 或大正文来延长其寿命，也不在业务状态锁中等待 I/O。

## 输出故障与关闭

日志允许失败或丢失，首版不承诺 ERROR 必达；业务错误依赖 Fault、状态与结果出口。已观察到的底层丢弃、写入、轮转或 flush 失败更新基础健康摘要，不覆盖 primary fault，不成为 Turn finalizing、Session closing 或 memory 回收屏障。

LoggingStatus 是 host.info 的基础诊断摘要，复用后端实际可得信息；记录健康变化仍用 LogRecord，不增加独立统计服务：

```typescript
interface LoggingStatus {
  status: "ok" | "degraded" | "disabled";
  dropped_records?: number; // 后端实际提供时返回
  write_failures?: number;  // 后端实际提供时返回
}
```

无法取得的计数省略，不以零代替未知；丢弃与实际 I/O 失败仍各按真实含义表达。多个 Host 共用进程管线时说明统计范围。健康查询不依赖日志输出，持续故障不向同一坏出口递归报告；write／flush 成功不等于业务持久化同步。

首版复用日志后端已有输出和故障报告能力，额外紧急输出通道留待确有需要时扩展。若同一磁盘故障同时影响 Session 历史，业务保存仍须单独报告 SESSION_HISTORY_WRITE_FAILED，不能以日志允许丢失为由忽略。

通过 graceful 或 force 受控退出时，先完成必要业务保存与清理；应用实际退出时，启动入口再按既定规则关闭共享 worker 并有限时 flush。不逐 Session 等待诊断日志，也不因单个 Host.shutdown 关闭其他 Host 的输出。诊断日志沿用已有的有限刷新和允许尾部缺失边界，不能因此跳过应保存的业务 JSONL；崩溃、abort 或外部强杀不伪造干净终态或未完成的落盘确认。

正常、异常和关闭超时路径都必须保持 stdout 协议隔离。原选型记录指出 tracing-appender 0.2.5 的 WorkerGuard 关闭超时分支存在 stdout 输出风险；采用时需在固定依赖版本核对并处理该路径，或选择已验证满足隔离要求的实现。仅把正常 writer 指向 stderr 不足以完成核验，异步缓冲与关闭等待也不提供绝对持久化保证。[原源码参考](https://docs.rs/tracing-appender/latest/src/tracing_appender/non_blocking.rs.html)

首版不新增 logs.* 公共方法、模型日志工具、日志 WSS、集中检索平台或独立审计服务。后续诊断能力沿已有管理边界扩展，不进入 Agent 业务消息、模型上下文或任务恢复协议。

# 13. 实现路线与验收

## 本次 Host 0.11.1 与独立 Web 对接范围

以 Host dev `32f074c57868533af81b0c6491440bae24b872c8`（0.11.0）为输入，先提交设计基线 v4.10.3，再实现 `workspace.roots/list/mkdir` 三项 Host 目录选择方法及必要配置、回执、鉴权和实际文件系统验证，Host workspace 统一升级为 0.11.1。独立 minicore-web 由原 minicore-tui 网页提取并保留既有界面，直接调用 Host 原生 WSS；两个仓库分别验证和发布，不引入旧协议适配服务器或 Host 网页服务。

第一条有效连接取得操作权、无主动接管、Turn 固定的 allow_once／deny 审批策略、Runtime 归属及原 TUI 的执行行为保持现有契约。目录 API 不需要先创建 Session，不新增通用资源或后台操作管理平台，不迁移旧配置或数据。验收包括真实目录读取和新建、未认证及只读拒绝、越界路径和符号链接、分页及平台路径、调用结束后的实际写入所有权和统一回执，并验证共享调用路径或 WSS 接入。

## 从现有能力到新归属

本版从 Host 0.9.20（685806af4761eaaa75bae11cd70e5d7a7a0177b0）及其实际固定 Runtime 0.10.0（3aa47629929906832dcb309afb7d242c1ae3e53f）重构为 Host 0.10.1；不以 Runtime 其他分支代替该输入基线。历史参考版本与原始链接列于“参考资料”；设计约束不等于实现或运行验证已完成。已有审批等执行控制继续放在相应运行配置中，不因 Role 简化而删除。

| 现有能力 | 目标归属 |
| --- | --- |
| 服务级 Agent、全局 AgentConfig | Host 与 HostConfig |
| Profile 角色指令、模型／reasoning／工具 | 分别进入 Role.instructions 与 AgentConfig.session_defaults |
| 参与者身份与会话绑定 | AgentRecord 保存身份和模式；Session 记录当前 Agent 及绑定版本 |
| Session 队列与执行状态 | Agent 内部的 SessionController，统一接收、Turn 绑定和生命周期 |
| 子任务关联、等待与结果 | agent 启动调用先返回；独立子执行归目标 Session，范围所有者管理通知与清理；最终结果是新消息，显式等待是普通工具 |
| 执行循环 | SessionController 在既有任务中完整驱动 Turn；内部 host-runtime 提供模型调用与工具原语，压缩在 Session 明确边界调用共享模型能力 |
| 状态版本 | Host incarnation、跨 Runner 驻留连续的 Controller revision，以及 LoadId 内的 Runner revision |
| input.push、input.resume | 分别收敛到 message.send、session.resume |
| 原 session.open、卸载式 close | 明确区分 load／unload 与逻辑 close |
| tool.read／output | 区分工具能力目录与一次 toolcall 的读取 |
| 历史、上下文、交互和工作区 | 保留能力，由实际所有者统一查询、控制和保存 |
| 原错误、上游诊断 | 保留结构化原因，统一 Fault type／code 和未适配异常出口 |
| TUI 服务中转 | Host 提供后端服务，TUI 使用客户端接口并管理本地视图 |
| tracing 与应用启动 | 入口安装一次 subscriber；统一 LogRecord 与输出生命周期 |

应用启动入口持有共享设施及退出 guard；每层通过窄接口访问必需能力，不把完整 Host 控制对象交给下层。存储适配只执行所有者提交的读写，不判断业务完成；结果索引定位实际持有者，不建立 memory 子方正文仓库。日志与 Session 历史保持独立，TUI stderr 与 RPC 保持分离。

## 实施顺序与完成标准

| 阶段 | 交付内容与检查点 |
| --- | --- |
| 1. 核心契约与存储 | 补齐核心公共类型、消息与操作回执、执行错误和持久记录格式，明确目录使用权、保存确认和格式校验；辅助查询字段随相应模块实现和 TUI 对接确定 |
| 2. Host 与实体 | 重构服务级 Agent，引入实体 Agent、Role、mode、会话绑定及启停；统一日志装配 |
| 3. Session 与内部 Runtime | 将执行原语纳入 host-runtime；Session 在既有任务中驱动完整 Turn，直接准备 ModelRequest、处理两队列并等待真实结果；保留工具、委派、压缩、取消与保存边界，删除被替代的完整循环及对账接口 |
| 4. 客户端接入 | 同进程 API、stdio、WSS 共用业务语义，落实网络认证、连接初始化、Host 唯一操作连接与接受边界 |
| 5. TUI 实际对接 | 从 TUI 使用 Host 完成多轮输入、创建与切换、工具、流式观察、历史、配置和控制；按独立客户端约定展示 |
| 6. 收敛与清理 | 通过对应功能和边界验证后，移除被替代代码与不再需要的兼容路径 |

首版方法以第 8 章为唯一清单，另包含已明确的认证、连接初始化与操作权规则；辅助接口按该章基础实现范围交付。验收重点是 TUI 发起真实流程，经对象直接所有者处理，再由 SessionController 的执行适配调用 Runtime。核心状态、交接和竞争边界按正文验证，辅助查询验证实际需要的功能与常见错误即可。只有接口声明或模拟通路不足以替代必需的实际对接；尚未实现和环境所限未测分别报告。

网络客户端访问当前 Host 及其认证、连接操作权、回执和重新接入行为仍须验证。远程 Host 的连接与调用由后续 tool/subagent 另行设计，不作为 Host 架构实现和验收的依赖。不增加旧数据迁移验收。本章描述验收要求，本次文档整理未执行代码或性能测试。

## 性能设计与测量

同 Host 默认共进程，角色与配置可共享不可变内容，Session 上下文各自独立。大量 Agent 不等于大量监听服务、端口或持续模型调用；一次性分工可以采用已有 Agent 下的独立 memory Sessions。持久实体数、存活 memory 实体数、已加载 Session、活跃 Turn、模型请求、工具进程和实际持有的数据分别观察。

状态保护保持短临界区，不跨网络、模型、工具、文件或日志 I/O。输出按范围筛选、增量传送和适当合批，状态保持小型；历史和当前客户端尚未取得的大正文按需分段读取，避免反复复制全部历史。日志不逐 token 记录，也不持有 Runner 或正文妨碍释放。这些做法不引入应用层资源配额、发送容量淘汰或保留时限。

可恢复的 persistent 上下文可以卸载执行器；仍要继续的 memory Session 必须保留必要上下文，最终回收后不能 load 复活。Session 上下文隔离不等于文件系统隔离：工作目录、worktree 和同一文件的冲突协调属于执行环境或上层协作，按本轮参数传入 cwd，不改进程全局目录。

性能由实施者根据实际环境测量：区分会话存量、排队、并行执行和输出订阅等负载，记录消息接受耗时、正文显示延迟、控制接受与实际收尾时间、CPU 和内存。把模型、工具与网络等待和框架开销分别说明；可控依赖与真实模型各用于合适的代表性路径。报告包含代码版本、环境、负载、方法、结果及未测范围，不预填通过数字。性能结论结合实际使用规模、测量结果和可比基线；明显退化需定位原因并补充必要验证。测试数量仅描述条件，不成为产品容量上限。

## 常见场景覆盖

实施者根据实际代码和风险选取有区分力的测试，优先复用现有设施；需要复现先后顺序、故障或框架开销时，再使用可控模型、工具、时钟及故障注入。不要求穷举入口与场景的全部组合，完成足以验证剩余风险的检查后停止重复测试。

| 范围 | 主要检查 |
| --- | --- |
| 日常使用 | 创建、加载、切换、多轮输入、两队列独立顺序和 next-step 优先、显式暂停与继续；绑定前后失败分别处理；普通消息来源不因撤回或恢复本地草稿改变 |
| 模式与会话绑定 | P/P、P/M、M/M 可用，M/P 拒绝；两种模式的相同输入保持一致接收、排序和调度语义；mode 继承与覆盖正确，memory Agent 下 /new 不隐式要求 persistent；旧绑定版本不能对新绑定发起变更，关闭后不改投其他会话 |
| 协作与结果 | 同 Agent／跨 Agent 协作；启动调用返回后结束，子执行独立推进，最终消息按父方 busy／idle 选择队列；必要数据在释放前接手，启动与最终结果分别保存，观察不参与结算 |
| 观察衔接 | 多个 Session 上下文与订阅可并存，切换展示不要求重新定位或重建有效订阅；创建回执前输出可按保留范围补读；快照、正文和终态交错不丢关联或覆盖新输出；慢消费不阻止回收，结束单个订阅不关闭共享 WSS |
| 日常流式显示与基础查询 | S1 持续输出时切到 S2，S1 的有效订阅继续接收；S1 工具完成后切回，已有状态和结果直接展示，无每次切换或工具结束后的强制查询；首次打开历史和重连仅按实际缺失补读，缺失不伪装空成功 |
| 订阅范围 | 订阅建立后新建所属 Agent／Session／Turn／ToolCall 自动纳入原范围；只订阅 state 不收到 output 正文；S1 委派 S2 不扩大 S1 的范围，已有更广归属范围覆盖 S2 时可复用 |
| 订阅建立请求与返回 | scope 复用实际引用，categories 选择已登记类别；返回 subscription_id、所需完整 initial_states 和各来源 output_positions，不以水位表示正文已读、任务完成或内容已保存 |
| 首批推送或结束通知先于订阅返回，或正文合批跨过初始水位 | 按订阅编号处理先到内容，已结束订阅不被迟到建立响应重新激活；正文按原对象版本与实际区间衔接，缺失只补到固定水位，不吞掉有效完成事实或重复追加 |
| 同一连接存在多个订阅或多个 Session 同时输出 | 推送外层 subscription_id 对应本次观察，内层 Event 身份对应实际业务；不把订阅编号加入业务事件或用相同响应序号混用会话 |
| 只读端取消自己的订阅，或旧取消指向不存在的观察 | 仅处理原调用绑定下的指定订阅，不要求 Host 业务操作权，不取消 Session、其他订阅或共享连接 |
| 建立失败、观察通道关闭或重连 | 清理本次观察登记，业务工作继续；重连按现有接口取得当前基线，不恢复旧订阅或重放全部事件 |
| 客户端正文连续到 100，后续片段从 120 开始 | 数据层暂存后续片段，沿原来源补读 [100,120)，固定终点；原订阅继续，迟到片段与补读重叠不重复追加 |
| 完成事件先到，尾部正文仍缺失 | 按原来源实际结束位置核对缺段；已有正文直接复用，实际尾部片段与补读按范围衔接，不重结算业务 |
| 界面绘制滞后或完整状态版本跳号 | 以数据层实际已取得的连续内容及对应完整状态为准，不误报正文缺口或强制重订阅 |
| Host 确知某订阅分发失效，或旧失效通知迟到 | resync_required 不受业务类别筛选，只结束原 subscription_id；客户端以现有接口建立新基线，其他订阅、共享连接和任务继续，旧通知不结束新订阅 |
| 观察通道已断，或客户端自行确认原基线失效 | 连接层直接按重连流程处理，或客户端结束旧观察后重订阅；不要求先收到 Host 通知，不保证通知必达 |
| 补读时源 memory 已释放、对象被删除或只能取得部分内容 | 返回实际范围或既有 Fault，保留已取得内容并说明缺失；不伪装空成功，不反复重订阅、保留源缓存或重跑任务 |
| 并发与控制 | 每 Session 单 Turn、不同 Sessions 独立推进；接受、next-step 绑定、final、取消、单成员关闭及根范围关闭有明确先后；不因资源额度拒绝合法工作 |
| 投递与调用返回 | 按 MessageId 关联本次消息、实际接收目标、队列与执行；只经标准接口逐层处理；仅定位、路由或写入内部通道不提前算 accepted；如实报告接受、部分成功及实际错误，不自动补投 |
| ID 生成与贯穿 | 自生成 ID 为指定字符集的 20 位字符串，使用统一安全随机实现；对象由其直接创建者发号，消息和操作由调用方代码发号，逐层交办保持原值；组合创建的操作与首条消息分别编号，上游 ToolCallId 保持原样 |
| 目录与数据 | 扁平 Agent 文件与集中 Session 目录按稳定 ID 定位，记录归属权威，冲突报错、不自动改归属；Session ID 跨 Agent 冲突不覆盖；同一实际目录重复启动拒绝，失败及退出正确释放；停止、关闭不隐式删 persistent 历史，显式删除不越过归属 |
| 重启与持久化 | 从文件初始化及 JSONL 读取，不续跑旧工作；完整性校验、保存确认、部分写入与主方结果保存分开核对 |
| 客户端与操作权 | 未认证网络入口无业务读取或修改；首条有效连接取权、其他连接只读、断开释放、新连接及旧请求接受竞争在所有入口一致 |
| 服务边界 | 仅处理当前 Host 的资源；AgentRef 保留 host_id 并核对归属，不存在、异属或带代转发目标的请求明确拒绝，不剥离限定后改投本地，也不连接或查询其他 Host |
| 模型工具列表与辅助读取 | 模型选项来自用户已有配置，工具信息来自现有注册与声明；TUI 能完成基本选择、查看和所需读取，不依赖新目录平台或插件热更 |
| 工具只提供进度、实际正文或最终结果中的部分信息 | 分别展示已取得事实，不从进度重建完整输出、不伪造过程；完整结果沿标准交接取得 |
| 工具结束提示先到或实时进度缺失 | 不从 outcome／output_bytes 拼造结果，不依赖进度判断完成；真实 ToolResult 接手后仍按原调用提供完成事实 |
| agent 启动调用完成后继续观察子执行 | 结构化关联定位实际子来源，旧 ToolCall 保持完成；多个卡片复用已收数据与订阅，子输出不重复存为父工具输出 |
| 新增、修改或移除工具代码 | 内置代码随 Host 构建并重启；进程包经配置装配，reload 只向新工作发布新一代能力 |
| 工具包信息与模块声明 | 首版可沿现有构建信息组织，名称、说明与参数格式只以 ToolSpec 为准；无专属客户端适配仍可通用观察 |
| 工具与客户端解耦 | 没有专属展示或展示失效时，通用卡片仍显示已有输入、状态、实际输出和结果；不重跑工具、不改写执行状态，agent 子执行按真实关联观察。无界面执行，以及 Host 仍运行时折叠、退订或客户端断线，都不改变已接受工作的归属与收尾 |
| 现有标准交互暂时无人回答或客户端断线 | 按原 pending、答复、取消和期限处理，不直接判工具失败；新的有效操作端可回答仍未结算的原请求，不能将特殊界面依赖误当通用展示替代 |
| 实际对接 | TUI 到 Host 的日常操作及 SessionController 完整驱动中的模型、工具、压缩、取消和输出；共享模型与工具原语实际调用，typed API、stdio、WSS 的同一操作语义一致 |

同一目录的占用验证须覆盖同进程与跨进程、不同路径写法、失败清理与异常退出后的实际可重新取得，不靠残留标记永久阻塞。graceful 与 force 都必须在旧执行实际结束、必要业务保存确认与资源清理完成且不再可能写入之后释放目录使用权。不同 Host 可使用各自目录并行运行，多个客户端连接已有 Host。

## 关键竞争与错误检查

以下检验正文规定的关键边界，不另设行为规则。实施者可合并用例验证，不要求按表逐行建立镜像测试。

### 运行、回执与结束竞争

| 场景 | 必须观察到的事实 |
| --- | --- |
| 回执 kind 与结果字段不匹配，或缺少该分支的必填关联 | 统一结构校验明确失败，不把全部可选字段或空结果当成功；各层仍只判断自己的业务事实 |
| 创建部分成功或未请求首条消息 | 已发布 ID 只出现一次；失败保留 Fault；未请求则省略消息相关字段，前置失败跳过才 not_attempted |
| 对同一 T1 再次取消，或旧取消到达时已有 T2 | 首次认领才 cancel_claimed=true 并执行约定清队列；已有取消／收尾返回真实状态，不再次清后来输入，不改投 T2 |
| 普通 memory 会话与临时子方结束 | 普通会话由持有者关闭；临时子方由范围所有者按真实结果收尾，取消不自动设置暂停，不借旧 final 判定成功 |
| 绑定 Turn 前后分别发生启动故障 | 绑定前输入留队，错误按接收回执与后续状态的时间边界报告；绑定后该 Turn failed，原输入不自动重排 |
| 接收时尚无 Runner 或 Turn，或已有 LoadId | 接收后返回，不等加载或启动；不强制返回 TurnId／LoadId，已有 LoadId 也不证明本消息已执行 |
| 回执形成时已知绑定前准备失败 | 返回 accepted 与 start_error，不误报为未接收；省略 start_error 的其他回执不据此宣称启动成功 |
| accepted 回执返回后才发现绑定前准备失败 | 状态、事件与查询反映真实错误；原消息留队、原回执不变，已结束的启动 ToolCall 不追加第二份结果 |
| Agent 创建途中或有已接受在途创建时 stop/GC | 不提前回收，不越过停止屏障发布无人拥有的任务 |
| 临时子方正常收尾与新输入接受竞争 | 入队先则被纳入后续工作，closing 先则明确拒绝 |
| 专用子 Turn 失败 | 启动回执保持原样，真实错误可观察；仍有保留输入则驻留，实际委派收尾后才发最终通知，不永久等待成功关闭 |
| 普通工具结果、取消与等待期限并发 | 标准工具机制只完成该调用一次，迟到 ToolResult 不二次结算；独立子通知按新 MessageId 单独处理 |
| 子完成通知到达时已有普通输入 | 通知按实际选择进入 next-step／next-turn，队内有序、next-step 可优先，不受旧全局 FIFO 限制；本版无容量预留或满队列拒收 |
| 上游短期限流后成功 | 同一 Turn 继续；只在一个调用边界重试，不重复提交任务或重跑工具 |
| 配额耗尽或没有恢复策略 | 保留具体 Fault，明确结束当前失败执行或阻塞未启动任务，无无限自动重试 |
| 新上游错误码或第三方异常未适配 | 未分类错误出口保留必要来源与执行事实，观察端能收到错误和状态 |
| Turn 所持工具或直接所有者持有的 I/O 异常退出 | 标准执行边界接收完成／join 失败并收尾；不遗留永久 running，不把工作丢成无人观察 future |
| 故障后的取消清理再次失败 | 原始失败为主因，附必要收尾问题，不覆盖成用户 cancelled |
| 业务执行完成但历史写入或同步确认失败 | 保留原执行 outcome，通过 `set_len` 回滚本次未确认尾部字节，设置会话 `block_reason`（`SESSION_HISTORY_WRITE_FAILED`）直至显式 `session.resume`，不盲目追加或重跑工具 |
| 必要数据交接未结清或交付已终止 | 交接中保留真实所有者；范围接手后子方可释放，明确终止不为未来读者缓存结果，交付失败不反转执行 outcome |
| 流中断与订阅丢失 | 模型流不完整时失败且保留 partial；观察订阅断开不取消业务工作 |
| Host 重新启动 | 沿用 HostId，更新运行编号；逐层从文件初始化，Session resume 读取 JSONL，不生成中断或待核对的恢复状态 |
| 父 Session 的历史包含旧子任务等待 | 历史可读，但不重建活动等待、不自动连接或创建子 Session，也不要求先解除旧关系 |
| 模型或工具耗时期间收件、查询与取消 | 管理入口保持可处理，同 Session 不因此启动第二个 Turn，上层不持锁等待下层 |
| 工作 accepted 后调用方断线或停止等待 | 原所有者继续跟踪结果、错误与清理；除非收到明确取消，不因等待者消失而取消工作 |
| 未指定调用等待值，或显式延长 `wait_timeout_ms` | 同进程、stdio 与 WSS 的普通回执等待均默认 30000 ms，显式合法值按原规则覆盖；只限制本次调用等待，不缩短任务、模型或工具的执行期限 |
| 同一业务操作分别通过同进程、stdio 和 WSS 发起 | 使用同一请求、结果及分层实现；同进程直接传原类型，RPC params 承载业务请求，result 承载完整返回，不额外序列化一层本地 Result |
| 同进程调用等待超时，但创建、投递或控制已被接受 | 只结束本次等待；原所有者继续接收执行结果、错误并完成必要收尾，不能随调用 future 被丢弃而失去工作所有权 |
| 回执包含 accepted 加 start_error，或组合创建部分成功 | 本地与 RPC 均保留完整回执及已发生事实，不改为丢失接受或部分提交信息的笼统错误 |
| RPC 传输编号与业务 MessageId／operation_id 不同，或回执迟到 | 按原传输调用和业务编号各自关联，不替代业务身份，不生成第二次业务执行或自动补投 |
| 请求经过多层、同一次纯读取发生有限重试，或系统时间被校正 | 调用端使用单调时钟和同一次等待期限；层间处理与重试不重新计时 |
| 创建／投递回执未返回，但客户端已经观察到 accepted 或 running | 端侧报告等待超时与尚未取得完整确认，保留已知业务事实；不伪造失败回执，不取消或自动重发 |
| 订阅已建立并持续超过 30 秒，或另一调用等待超时 | 原有效事件流继续，共享连接及其他订阅不因一次调用等待结束而关闭 |
| 关闭调用等待先结束，实际停止或保存仍在进行 | 继续保留真实 draining／stopping／closing，由原所有者收尾；调用超时不自动升级 force |
| host.shutdown 已接受，模型或工具停止与 JSONL 保存尚未结束 | 已登记本方退出状态及后续所有权后即可返回实际策略与 draining／stopping；不等待全部结束，也不提前返回 stopped |
| force 已生效后收到 graceful 或相同退出请求 | 回执保留实际 force 与当前状态，不降级、不恢复业务、不重开流程；不把 force 与 draining 组成有效回执 |
| 退出回执已形成，随后保存失败或连接断开 | 原回执保留形成时事实，状态与查询报告实际阻塞及 Fault；不追加第二次原调用返回，不以断线推断保存成功 |
| agent.stop 返回 stopping 后调用方结束等待 | Agent 继续持有逐层停止及收尾，下层按原 keep_inbox 保留队列；回执不表示所属 Session 已 closed |
| Session 暂停或恢复时仍有运行、加载或历史校验 | pause 已生效才返回 paused，当前执行按原规则继续；resume 只报告实际调度、驻留和阻塞，条件未满足时不声称已经恢复 |
| Session 卸载前置条件不满足，或卸载需要先暂停队列 | 忙碌时按原规则拒绝；接受后回执带出真实暂停及驻留事实，不用 unloading 冒充 unloaded，不丢唯一必要上下文 |
| 迟到返回出现在本次调用已经超时之后 | 沿原调用及适用订阅身份核对，不触发第二次业务执行，不改投新请求或新订阅 |
| 普通新输入先到，原工具随后完成 | 输入保留所属队列，普通工具按有效调用交回；Session revision 变化不直接丢弃有效结果，子通知独立校验 |
| 旧取消／旧 ToolResult 与有效子通知 | 旧执行回调不影响新 Turn；有效子通知可作为新消息进入后续执行，父方旧 LoadId 不作为拒收理由；重启后旧委派失效 |
| memory 子方已回收且主方已接收结果 | 启动事实读原 ToolResult，最终正文读实际通知和主方历史；不能据源引用补建子方过程 |
| 原记录已清理或 Host 已重启 | 查询只返回实际仍存在的数据；缺失不证明未执行，不自动补投或恢复旧执行 |
| Host 进入 draining 后父模型新派子任务 | 新建 Agent、新建 Session 和复用已有 Session 建立新委派均拒绝；通过普通工具结果说明未接受，不自动重试，也不一律使父 Turn 失败 |
| draining 中已有子结果或必要回复到达 | 核对真实登记关联与可信来源后按原队列处理；父方可按原暂停／阻塞规则开启下一 Turn 收尾，不允许借回复扩展新委派 |
| 新委派接受与 draining 竞争 | 各直接所有者在实际接收边界判断；已接受工作按原屏障处理，未接受工作不因曾被路由而绕过退出限制 |
| graceful 尚在进行时明确请求 force | 不等待原 shutdown 调用；立即停止后继业务并逐层中止活动执行，再由原所有者完成真实结果接手、必要保存与清理 |
| graceful 的剩余工作超过调用等待时间 | 保留 draining 并继续按原规则完成，不因调用超时取消工作或自动 force；已有模型、工具执行期限不重置 |
| graceful 时显式暂停或阻塞的 Session 尚有已接受待办 | 不偷偷恢复或丢弃待办，保持 draining 并显示原因；无剩余工作的空闲或暂停 Session 本身不阻止退出 |
| force 发生在模型、普通工具、子执行或压缩计算期间 | 立即通过原执行所有者中止，接手实际报告、partial、工具结果和已提交变化；停止后继执行，必要保存与清理完成前不报告 stopped |
| 工具完成或 Turn 已认领终态与 force 竞争 | 保留先确认的真实结果；已完成响应不改成 partial，已完成工具不再改成取消结果，既定失败不被取消覆盖；每份记录只接手保存一次 |
| force 发生在 JSONL 写入或同步期间 | 必要保存及其完成回调继续，由原所有者确认原范围；不中断写入后直接退出，不在确认前释放目录 |
| force 收尾的必要保存失败 | 保留真实业务 outcome、存储 Fault 和 stopping，按原保存范围核对；不重跑模型或工具，不跳过 JSONL 伪报退出成功 |
| force 发生在已接受的组合创建期间 | 由各直接所有者明确提交或中止并保留真实部分结果，完成应保存数据；stopping 后不启动新 Turn，也不伪造回滚 |
| force 时异步 memory 子结果尚未被父方消费 | 按原工具与范围规则交接或明确终止投递，不为通知新开父 Turn，不修改旧启动 ToolResult，不将未消费队列或 memory 上下文新增为持久记录 |
| 同进程存在多个 Host 时强制退出其中一个 | 仅停止目标 Host 的工作，完成其必要保存与清理后释放目录；不退出共享进程或关闭他方设施，不提前释放仍可能被写入的目录 |
| force 完成后重新启动 | 重新取得目录并校验实际文件，从已保存的真实内容初始化；有效 partial 可读取，但不恢复队列、未完成工作或旧委派关系，不补造后续结果 |

### 配置与密钥更新

| 场景 | 必须观察到的事实 |
| --- | --- |
| Agent 默认配置更新时已有 Sessions 正在执行 | 更新本身不改变当前绑定；压缩成功后只同步未显式覆盖的 Role 和 instructions |
| Session 配置更新与新 Turn 绑定竞争 | 同一 Session 管理边界裁定；更新先提交用新配置，Turn 先绑定则本轮继续旧配置 |
| S1 在执行中显式修改自身 Role | 当前 Turn 后续模型请求继续用原 Role，下一 Turn 使用新 Role；保留原历史，不改变 Agent 默认值、其他 Session、所属身份或所选模型与工具 |
| 两次配置更新并发，或校验时收到普通消息 | 更新提交核对配置版本；并发配置冲突保留已生效值，普通业务 revision 变化不误报配置冲突 |
| 同一 Agent 下 S1、S2 选择不同工具 | 各自 ToolSet 的模型声明与执行实现一致，Session 可覆盖 Agent 默认列表；Host 登记不自动暴露给所有会话 |
| 工具模块名称冲突或所选工具绑定失败 | 明确失败，不静默替换或删减；绑定前失败按原规则保留已接受输入 |
| 当前 Turn 执行期间修改 Session 工具列表 | 本轮全部模型请求及同轮继续保持原集合，下一 Turn 才使用新集合；未列入本轮集合的工具不进入执行 |
| 部分字段或工具列表更新 | 未提交字段不变，显式清空仅用于允许字段，数组整体替换；任何校验失败不造成部分更新 |
| Host 重载同时包含可热更与需重启的实际变更 | 整次不应用，明确需重启项目；仅全部可热更且校验成功时整体发布 |
| 实际更换 Host 访问密钥且整次 reload 成功 | 新密钥生效，旧密钥不能接入，旧认证网络连接及订阅失效，若其中包含操作连接则同时释放其操作权；本地可信嵌入与 stdio 不受影响，Session 继续执行 |
| 密钥未变、校验失败、配置冲突或混合需重启项 | 不触发密钥更换所致的连接失效；失败或需重启时保留原有效配置，不先应用其中的新密钥 |
| 密钥发布与旧认证请求接受竞争 | 直接所有者已接受则原工作及内部后续步骤继续；仅到达或路由但尚未接受的请求不能凭失效认证取得接受；失效的操作连接同步释放操作权，未受影响的操作连接继续持有 |
| 发起密钥更新的网络连接未收到回执便结束 | 不撤销已接受的 reload，不自动重发；使用新密钥按新连接规则接入后，按原操作编号查询仍存在的操作事实，或读取当前配置状态 |
| Host 重载后原 Turn 继续调用模型或工具 | 仍使用原配置、工具声明与资源绑定；共享客户端和进程全局工作目录不被原地改写影响旧执行 |
| Host 移除仍被 Agent／Session 引用的可热更模型或工具 | Host 自身候选配置合法时允许发布，不要求先改所有存量会话；当前 Turn 保留原绑定，旧资源不提前释放，Host 不代改下层配置 |
| 下一 Turn 准备时发现所选模型或工具已移除 | 绑定前报告具体缺失项及 start_error，已接受输入保持 queued；原配置与历史保留，不自动替换资源、不当作历史损坏 |
| 修正 Session 的资源选择后继续 | 重新按现有调度规则检查并处理原队列，无需重发任务；此前已经开始的 Turn 仍沿用原绑定 |
| 新配置引用不存在的模型、工具或无效目录 | 明确报告配置问题，保留原配置，不隐式换资源或执行业务请求试错 |
| 配置持久化后 Host 重新启动 | 重新解析配置值和资源引用，不恢复原客户端句柄、工具进程或 Turn 绑定 |

### Runtime 与存储

| 场景 | 必须观察到的事实 |
| --- | --- |
| 新 Turn 绑定多个初始输入 | Session 一次认领并按 next-step 批次、一个 next-turn 的顺序记入历史，均优先于后来输入；每项只进入上下文一次，后续 follow_up 留在 next-turn |
| 初始批次绑定后、首个请求发出前 pause 或取消 | pause 只阻止新队列消费，已绑定批次仍归原 Turn；取消按原执行收尾，未送达项不自动回队，不把 bound 标成模型已收到 |
| Session 异步准备模型请求或压缩时收到 steer | 发出模型请求前由 SessionController 核对并认领可消费 next-step，按顺序更新本次请求投影，可越过更早 next-turn；每项只绑定一次，不修改已发请求 |
| 模型 final 与 next-step 同时发生 | 绑定先成立则原 Turn 继续；正常结束先认领则后续新 Turn 消费，不能丢输入或重开 finished |
| T1 收到无工具的完整响应，next-step 有输入 | 完成本次响应保存后，同一 Session 驱动任务准备下一请求，仍归 T1；配置与资源保持，follow_up 留队，响应序号和统计连续，不出现中间 idle、turn.finished 或第二个循环任务 |
| 后继请求已开始，前一请求的迟到输出或进度才被处理 | 原输出按 Turn 与 response_index 保留；旧进度不覆盖当前状态，不重复追加结果、统计或触发调度，不依赖多 Loop 映射或最终报告对账 |
| 同轮下一请求准备与 turn.cancel 竞争，或准备失败 | 取消先认领则不发出后继请求，原 Turn 按取消收尾；准备失败按原 Turn 失败收尾；已绑定输入不自动回队，后续输入按原规则处理 |
| 委派启动与普通工具批次 | 启动调用受理后返回并完成；普通批次结清后继续模型，不要求未闭合 ToolCall 与模型请求并行，子 Session 独立执行 |
| 父模型 final，独立子执行仍在运行 | 无当前工具续跑或可消费 next-step 时，父 Turn 正常 finished；next-turn 可开启新 Turn，不等待独立子执行 |
| 子完成通知在父方 busy／idle 时到达 | busy 选择 next-step，idle 选择 next-turn；接收与结束竞争由正常队列机制处理，通知可驱动新 Turn，不补旧 ToolResult |
| 同时存在 next-step 与 next-turn | 新 Turn 先取当前 next-step，再取一个 next-turn；同轮后续只取 next-step，各队列内部有序 |
| 普通 wait 工具 | next-step 可消费时结束等待但不消费消息；暂停期间仅排队，resume 后重新检查，避免空转；next-turn 不唤醒本等待，取消与期限仍可结束等待 |
| Turn／Session 取消与 keep_inbox | 成功认领才按约定清除；明确保留选项不清除，指定 Turn 已在取消或收尾时不再次清除后来输入；不自动 pause，取消已认领但未结束时新 waking 输入进 next-turn |
| T1 已认领正常结束后收到 turn.cancel(T1) | 不覆盖原结果，也不清除等待下一 Turn 的输入；Agent.stop 等保留操作使用明确的 keep_inbox |
| 显式 pause 后收到子通知 | 正常接收并排队，不绕过暂停；resume 后按两队列推进 |
| 模型接口与底层 SDK 都具有重试能力 | 由 Runtime ModelDriver 唯一负责，SDK 额外自动重试关闭；只重复当前模型请求，不重跑业务工具 |
| 临时错误可安全重试，随后成功或再次失败 | 沿用同一 Turn 和 response_index；以结构化 delivery、retry_hint 及是否观察到模型事件判断，不以“未收到文字”判定安全 |
| 重试等待中取消，或 Retry-After 超过等待上限／剩余期限 | 不把计划尝试记作实际请求，不截短有效等待后抢先重试；保留真实取消或停止原因，次数及整个调用期限不重置 |
| 重试由 waiting 进入 requesting，随后成功、失败或取消 | 完整 turn.state 的 model_retry 反映实际进度并在离开请求时清空；仅订阅 state 也能收起提示，不新增独立重试完成事件 |
| S1 与 S2 同时进行编号相同的重试，或旧状态迟到 | 原运行、Session、Load、Turn 和响应关联分别处理；既有版本规则防止旧状态覆盖新状态，不以尝试编号串用会话 |
| 没有订阅或公共观察事件被丢弃，重试仍在推进 | 内部交接与权威状态继续更新；快照／补查取得当前值，真实尝试数不从界面事件或 requests 倒推 |
| Runtime 输出或执行结束先于存储及工具收尾 | 输出与执行事实归属原 Turn；SessionController 继续确认收尾，保存失败不覆盖业务 outcome，不受 UI 消费进度影响 |
| 活动 Turn 或压缩尚未结束时请求手动压缩 | 返回忙碌，不取消原工作、不新增对话 Turn、不将压缩命令排入两条消息队列 |
| 手动压缩与新 Turn 启动竞争 | 由同一 Session 边界认领；启动先成立则压缩拒绝，压缩先成立则新输入留队等待 |
| 手动压缩期间收到用户消息或子完成通知 | 正常入原有队列，压缩及必要保存收尾结束后按原暂停／阻塞规则继续；不清除用户暂停，其他 Session 可继续执行 |
| 活动 Turn 内需要自动压缩 | Session 在准备普通模型请求的明确边界调用压缩能力，不受手动空闲条件限制；不新增消息、控制队列或独立循环 |
| 普通响应和压缩分别调用模型 | 共用同一模型驱动的流校验、取消、partial 和用量能力；压缩无工具、不新建 Turn、每次 utility 请求只尝试一次，统计不混入普通响应序号 |
| 压缩时间超过提示词准备预算，或原压缩／Turn deadline 到达 | 压缩按显式模型调用及所属操作期限执行，不被 prompt_timeout 隐式截断；原截止点到达则真实取消，不因分块请求或新输入延长 |
| 压缩计算期间又有新输入或发生取消 | 历史提交由 Session 所有者核对原工作与适用版本，不覆盖后来接受的输入，取消不伪装已提交内容回滚 |
| 压缩 O1 结束、O3 已开始，针对 O1 的取消 O2 才到达 | 按 target_operation_id 只核对 O1；其状态仍可查询则返回已知事实，已不存在则明确错误，都不取消 O3 |
| 手动压缩取消已认领，实际执行与收尾尚未结束 | cancel_claimed 只报告认领事实；原压缩仍由实际所有者收尾，两队列保留，原有暂停与阻塞继续生效 |
| 取消请求的目标压缩不存在或不属于指定 Session | 返回明确 Fault，不据缺失推断未执行，不改投当前工作，也不恢复旧运行的压缩 |
| 历史末尾半条记录或完整行内记录损坏 | 明确返回 SESSION_HISTORY_LOAD_FAILED 及可确定的位置，保留文件、不自动修复或追加、不用已读前缀启动模型；仅 S1 文件有问题时 S2 可正常使用 |
| 最后一条内容完整且符合格式，但无末尾换行 | 正常读取，不将缺少换行误判为记录损坏 |
| 格式有效的历史包含未完成旧任务或工具关联 | 不因未完成业务判为文件损坏，不重建执行或等待，不要求先核对或解除旧关系 |
| resume 历史中有工具调用但没有对应结果记录 | 原 JSONL 保持原样，不推断未执行或失败，不补造 ToolResult、不自动重跑；Session 准备请求时复用原生历史适配，必要时仅在本次模型输入中形成真实历史说明 |
| 同一历史中混有完整与缺结果的工具调用 | 保留完整调用和结果的关联，只按实际适配需要处理未闭合部分；不将所有旧调用一律转成文字，不生成新的 UI 恢复状态 |
| 加载中途失败且已有有效内存上下文 | 不用部分加载内容覆盖有效上下文；保留上下文不表示可以绕过故障继续执行或追加损坏文件 |
| persistent 长 Turn 中已有完整模型响应或工具批次结束 | 对应完整记录完成保存确认，Turn 可以继续；不等待整轮结束才确认，也不逐 token 同步 |
| 完整模型响应包含一个长时间运行的工具调用 | 响应及此前尚未交接的实际输入先进入 Session，并完成本边界的适用保存确认后才执行工具；不等工具结束才取得响应 |
| 既有历史很长，只新增一条响应或一个工具批次 | 交接只覆盖新增标准记录，保持输入、响应和工具结果原顺序，不反复复制或编码整份历史，不逐 token 保存 |
| 长历史下连续准备多次请求，或发生压缩替换 | Session 使用共享历史视图与新增后缀准备实际上下文，不在 Runtime 保存累计副本；只在真实请求边界执行必要投影和提供方编码，压缩提交不复制或覆盖后来输入 |
| 读取既有包含 LoopId 的原生持久记录 | 原生关联字段保持可读且不隐含活动循环，不新增映射表、不重建执行、不迁移或重写旧文件 |
| 记录已追加，随后写入或同步失败并进入收尾 | Session 保持已追加范围，只核对原保存工作；没有最终累计报告再次补齐记录，不重复追加，不因保存失败重试模型或重跑工具 |
| 没有观察订阅，或订阅输出被丢弃、客户端断线 | Session 仍从模型和工具原语的真实返回值取得完整结果，保存确认不依赖 UI 消费；普通取消和 Host force 均不丢弃已接管的必要保存工作 |
| 子代理启动回执已返回，父 Turn 与子执行仍在继续 | 回执随原工具批次保存，后来子完成通知按实际消费顺序另行保存，不改写启动结果 |
| 输入或子完成通知已 accepted，但尚未消费 | 仅留在当前运行队列，不创建恢复队列；已消费后才按实际历史顺序保存 |
| 模型输出中途发生可控失败、普通取消或 Host force | 共享模型调用原语从实际组装与结束路径直接返回原请求的必要 partial；Session 按原规则保存或交接，不伪造完整响应、不重复追加已接手记录 |
| 无客户端订阅，或流式观察缺少部分片段时模型失败 | 模型调用返回值仍交出实际已有内容；必要保存不依赖界面已收到哪些片段，观察端按原输出范围衔接 |
| 完整模型响应已经交接，随后工具执行失败或取消 | 保留完整模型响应与真实工具结果，不因 Turn outcome 改成 failed／cancelled 而另存同内容 partial |
| 模型工具名称或参数尚未完整生成就中断 | 只保留实际未完成片段，不补齐参数、不执行半截工具、不伪造 ToolResult |
| persistent 与 memory 接收同类未完成模型输出 | persistent 按原保存边界记录明确未完成内容；memory 只按原必要交接及生命周期处理，不新增 JSONL |
| 未完成内容随后被查询或进入后续历史适配 | 保留原请求关联和未完成属性，不追加第二份聊天输出，不冒充完整 AssistantHistory，也不自动续跑旧任务 |
| 任意保存边界发生崩溃、外部强杀或断电 | 只承诺此前已确认的范围；下次启动校验实际文件，不恢复旧任务或补造未确认内容 |
| 原记录已完整写入或能读回，但同步尚未确认 | 仍不标记 persisted；保存确认与结果可读性独立 |
| 一批保存确认返回时已有后续新记录 | 只确认该批实际覆盖的原记录或版本，后续数据不被提前标记已保存 |
| 创建或替换持久化文件 | 必需的文件内容及相关元数据按平台要求完成保存确认；不以单个步骤成功推断整个组合操作已持久化 |
| 保存过程中客户端断线或只停止等待 | 已接受保存仍由直接所有者管理，存储 I/O 不持有业务状态锁，确认返回后核对原关联 |
| memory 执行或普通业务消息 accepted | 不为满足保存标记新增 memory JSONL，也不把接收成功自动等同落盘确认 |
| 同一 Turn 的多个普通工具同时请求交互 | pending_interactions 保留各原等待点；回答只结算指定交互，answered 不等于工具或 Turn 完成 |
| 交互答复与取消、操作连接结束或 Host 重启交错 | 依原运行与执行关联、当前操作资格及真实 pending 状态认领；答复已接受后保留事实，已结算交互的迟到答复不作用于新执行 |
| 持久对象的存储版本不支持或已保存 closed 状态 | 不迁移或猜测解释格式；有效关闭事实按记录初始化，不重建旧运行队列与交互 |

### 委派结果、生命周期与文件

| 场景 | 必须观察到的事实 |
| --- | --- |
| `agent(create)` 指定 `member`、`text` 与可选覆盖 | 在目标 Agent 下创建子 Session，省略字段沿用委派继承规则；仅根会话可设 `allow_delegation:true`，先准备委派与名额再接受任务 |
| 未获授权的活动成员尝试 `agent(create)` | 拒绝新委派，不发送任务；普通 `send` 与 `inspect`／`wait` 仍可使用；仅有历史 `delegated_by` 不限制后续根方派发 |
| 根方对新建委派成员授权 | 仅 `allow_delegation:true` 启用；成员不能转授，不另分配直属名额，旧授权不随 Session 复用 |
| 根方和获授权成员并发调用 `agent(create)` | 共用团队上限，创建准备中也计入；满额不先创建对象；委派收尾或启动失败释放名额，普通 `send` 消息不占名额 |
| `inspect` 省略 `target`，或传 `"self"`／`"parent"`／`member` | 省略时查询 `"team"` 花名册与可用 Agent／模型列表；`"self"`／`"parent"`／成员按需分页读取有界历史；显式无效目标仍拒绝 |
| 已有 Session 配置与角色调整 | 通过客户端／RPC `session.update` 显式更新，下一 Turn 生效，当前绑定保持；版本冲突或校验失败不部分提交 |
| 已结算的保留成员再次接受原父方 `send(member)` | 沿用同一 Session 续接新任务并重新预留名额、建立完成交接；队友发送仅作普通消息 |
| 一次 `create` 携带首条任务文本 | 内部完成创建、委派与必要接收准备后再接受消息；模型不必另调 `send` 发送同一首条消息 |
| 新建 Agent 及初始 Session（RPC `agent.create`） | Host 创建 Agent，由新 Agent 创建初始 Session；各层只处理直接所属工作 |
| 显式资源创建不带初始消息，或已请求消息但前一步失败 | 前者只创建空对象并省略消息字段／步骤；后者保留真实失败与未执行步骤，不能混淆为未请求 |
| 给模型的创建回执与部分失败 | 适用 ID 顶层各一次，分步状态／错误不重复引用；保留实际已发布对象及 accepted 事实，缺失对象不伪造 ID，独立对象与引用仍保留直接归属 |
| persistent 主方保存启动回执与最终消息后重启 | 分别读取两份历史事实，不恢复子执行、队列或委派范围 |
| 历史只有启动回执，没有最终通知 | 启动 ToolCall 已闭合，不补 ToolResult、不补通知、不自动重派 |
| memory 接收方结束 | 未明确保存的结果随实际生命周期结束，Host 不代存正文 |
| 主方已接收通知但保存失败 | 主方处理保存错误，子方不重新驻留、保留副本或重跑 |
| 子方极快完成，通知早于启动回执 | 接收关联已先建立，通知先排队；原启动 ToolResult 正常闭合后才按请求边界入模，两份事实均不丢 |
| 启动 C1 已 finished，子方仍执行 | C1 保持完成；客户端按子 Session 订阅模型正文、工具真实状态与实际输出，关联展示不伪造 C1 running 或补写结果 |
| 普通根 memory Session 的 T1 完成 | 会话可保持 open／idle；子通知可启动 T2，不靠保留 T1 等待 |
| 一次性根入口等待整体工作 | 等根方 idle、范围内推进及交接后再次核对新通知；不以某次父 final 代表整项工作成功 |
| 中间临时子方结束，后代仍执行 | 中间方可以释放，后代继续归根范围；直接父方已不存在时通知终止，不恢复父方或改投根 |
| 工具收尾根协作范围 | 先封闭旧团队新委派与通知，再经各实际所有者收尾后代、解除已收尾的团队登记，保留根会话和当前工作；用户显式 session.close 根方时才一并关闭根方。 |
| 单中间成员取消／关闭 | 只处理明确对象，不自动取消其已独立受理后代；根范围仍持有后代责任 |
| 父 Turn 默认取消 | 原活动收尾、已有两队列清除，独立子执行继续；后来有效通知可开启新 Turn，显式暂停／关闭另行生效 |
| 父 Runner 卸载后通知到达 | 本次运行的有效目标可正常接受，旧父 LoadId 不导致错误拒收 |
| 原通知目标已 closing／closed／释放 | 明确拒绝或终止投递，不改投其他会话、不无限保留源数据 |
| 子 Turn 失败或 keep_inbox 取消且仍有保留输入 | 保留临时成员及输入，真实 Turn 结果可观察；不提前发委派最终通知 |
| 子执行实际结束且队列已结清或明确处置 | 生成一次真实结束通知，启动回执不改写；临时子方按契约收尾 |
| 运行故障使正常结束事实无法提交 | 按真实错误终止本次委派并明确处置剩余输入，不当作成功；单纯保存失败不触发该例外 |
| Host 重启后旧通知到达 | 旧委派资格失效，不借历史调用 ID 恢复执行或注入新运行 |
| 复用已有子会话并追加消息 | 每条新消息有独立 MessageId，follow_up／steer 按既定规则入队；明确本次活动和接收方，追加消息不覆盖父方，也不为每条消息制造独占结果 |
| 消息文本含文件／图片路径 | 原文投递，模型按需读取；Host 不解析、搬运或自动展开文件 |
| 内容数组或文件对象替代 text | 请求校验失败，不自动转换或降级 |
| 保存了消息中的文件路径 | 保存的是路径文本，文件仍按实际所有者管理，不代存临时文件正文 |

### 客户端操作权

| 场景 | 必须观察到的事实 |
| --- | --- |
| 两条有效连接同时访问同一 Host 下的不同 Agent | 仍只允许当前操作连接提交修改，不按 Agent 分别分配操作权 |
| 同机 TUI、GUI、网页或独立 SDK 同时接入 | 第一条完成认证或可信初始化登记的连接可操作，其他只读；同进程与 stdio 使用同一规则 |
| 未认证连接先到，另一连接先完成有效接入 | 认证失败或未完成初始化不占权；由先完成有效登记者取得操作权 |
| 第一条有效连接只查看，或其业务请求随后被拒绝 | 操作权已在连接建立时取得，保持到连接失效；不等首次写入，也不因普通业务失败释放 |
| 只读连接尝试 reload、shutdown、创建或其他业务写操作 | 明确拒绝，不因操作连接暂时无请求而放行，不提供主动接管 |
| 操作连接断开，其他只读连接仍在线 | 原操作权释放，只读连接保持只读；下一条完成初始化的新连接取得空闲操作权 |
| 原客户端短暂断线重连，或关闭后重新打开 | 一律作为新连接，不恢复原实例身份；旧连接仍有效时新连接只能只读 |
| 旧写请求已路由但尚未接受时原连接失效 | 直接所有者拒绝原失效上下文，包括交互答复；新连接不能接续旧请求；已接受的内部工作继续 |
| 原操作连接结束后另一端接入，旧端返回或通知迟到 | 新连接资格独立确定；旧初始化响应、业务回执与订阅通知不改变新连接权限，不自动重发写请求 |
| 外部调用携带另一 Host 的 Agent／Session 引用或自称内部工具 | 仍检查本 Host 当前连接资格；业务来源和历史执行引用不授予内部权限 |
| 业务 JSON 自报 CallerContext、发送方或操作权限，或请求来自同进程客户端 | 可信上下文只由实际接入适配器提供，直接所有者核对原有效连接；自报字段和同进程调用均不取得内部工具资格 |
| 接入初始化成功 | 一次返回 Host 身份、运行编号、本连接 can_operate 与共享 control，不包含客户端 ID 或重连凭据，不强制重复查询 host.info |
| 操作连接变化与初始化、查询、状态事件交错 | control.revision 按本次 Host 运行比较，共享 occupied 不回退；该版本不授权写入，也不改变只读连接角色 |
| 连接认证失效、stdio 关闭或同进程接入句柄关闭 | 原上下文失效，所属观察清理；若持操作权则释放；请求仍持旧引用不能继续受理 |
| 仅取消一个订阅、一次调用等待超时或状态读取失败 | 仍有效的连接及操作权保持，不影响其他订阅或已接受工作 |
| Host 重启或旧连接清理迟到 | 新运行重新登记连接；旧上下文和旧清理不能取得或释放新操作连接的权利 |

## 日志检查

| 场景 | 必须观察到的事实 |
| --- | --- |
| 各模块与客户端产生记录 | 通过同一 LogRecord 规范，字段同名同义，仅 scope、component、event 和上下文取值不同 |
| 多 Session 并发与异步任务切换 | 按实际 host／agent／session／turn／tool_call／message 关联区分日志；启动调用、子执行和通知使用各自当前身份，发起关系仅作追溯，不沿用旧父 Turn 冒作新执行；并发数量按实际测试环境选择，记录实测结果，不作为产品上限 |
| 底层输出丢弃、writer 失败或日志关闭 | 未适配异常仍返回 Fault 并落定状态，不伪造成功，不延迟 memory 回收 |
| 同一 Fault 在当前 Host 内跨层传播 | 保留类型、码、diagnostic_id 与本地执行关联；不按日志 scope 改码，不逐层制造根故障 |
| 429 重试成功或重试次数／期限用尽 | 恢复与最终失败分别记录，日志不改变唯一重试者和原 Turn 语义 |
| persistent 与 memory 的各级别日志 | prompt、模型正文、工具脚本和输出不隐式进入诊断记录 |
| 日志轮转、底层丢弃和输出退化 | 只影响诊断设施，记录保持合法结构，不修改 Session 历史与业务结果 |
| stdio 与嵌入式 TUI | stdout 保持纯 RPC，正常和关闭异常路径都符合输出约束，TUI 不受原始日志破坏 |
| 日志队列与退出 flush | 本版不新增单条、队列和文件上限，不在状态锁中等待，不持有实体延长寿命；应用退出仅进行有限时 flush |

# 14. 外部调用与工具边界

## 只处理到达本 Host 的请求

Host 对外提供前文的标准接口，收到请求后核对接入与操作资格，再交给目标的直接所有者；Session 请求沿 Host → SessionController 处理。它只解释自身资源，不登记其他 Host、不替调用方寻找或连接远端，也不持有两边的执行关系；这里不增加新的跨 Host 接口。

| 事项 | 责任归属 |
| --- | --- |
| 本 Host 的认证、连接操作权、内部路由、执行、回执和事件 | 当前 Host 及其直接所有者 |
| 选择另一 Host 的入口与接入凭据，建立连接，发起调用、等待、读取并组织结果 | 后续远程 tool/subagent 或其客户端适配 |
| 返回调用本身的结果，或将独立委派最终结果组织为后续消息 | 后续工具按已明确契约处理；启动回执和最终通知分开，接收 Session 按自身 mode 保存 |

远程工具接入目标 Host 时是外部客户端，沿用“客户端接入与 TUI 对接”的认证和唯一操作权规则。源 Host 的内部工作身份不能替代目标 Host 的操作资格；目标 Host 不因对方运行着 Agent 就建立对等关系。

## 例子与后续范围

例如 A 中的主 Session 通过后续远程工具向 B 的 persistent Session 投递 text：B 只处理收到的标准请求，按自身 Agent／Session 归属执行。工具返回本次投递的实际受理事实；若选择异步委派，由工具自己的有效运行范围接收后续结果并组织为 A 中的新消息，不要求 A／B 的 Host 维护彼此关系。文件路径直接放在 text，由 B 的模型按需读取；Host 不登记远端目录映射。远程范围的重启与兼容细节仍属后续工具设计，不在本版落实。

后续远程工具须自行落实必要结果交接；普通输出订阅不能代替交接。各 Host 沿用已有生命周期和数据保留规则，不因此新增远端断线缓存、结果仓库或执行现场恢复；模型客户端与普通工具的网络能力不受此边界限制。

原待决 08（Peer 协议、身份与连接管理）移出 Host 规格，编号不复用。远程工具的具体协议另行设计；此前“本地重启后如何重新关联仍在运行的远端任务”的二次确认要求保留在该工具议题，不冻结旧 Peer 方案，也不阻塞本 Host 实现。

# 15. 工程规格待补

架构方向、首版范围与方法目录已经确认。下列稳定编号跟踪核心契约落实与模块衔接，不代表每个辅助字段都需要另作架构决策。实施者按正文细化；必须改变既定行为、责任或范围时再提出。原待决 08 已移出 Host 职责，后续远程工具见“外部调用与工具边界”；原待决 10 的首版结论已回填第 7、9、10 章，延期扩展保留在第 7 章。其余编号保持不变，用于跟踪尚未完成的工程规格和实现验证，不表示需要重新选择架构方案。

**当前推进：v4.10.1 已确认 Runtime 纳入 Host workspace、Session 唯一驱动完整 Turn、共享模型调用及工具原语、直接结果保存和删除旧完整循环接口；按第 5、11、13 章落实 Host 0.10.1。** 本章其余条目继续作为工程待落实清单保留；只有实施中发现必须改变既定行为、责任或首版范围时，再提出新的架构决策。

## 维护规则

确认结论先合入对应正文、接口、流程和验收，再移除已解决子项；全部定稿则删除条目，不等待代码完成。延期事项转入后续范围，编号保持稳定，不重排或复用。P0 优先冻结影响身份、接受、调度、控制、保存和权限的核心契约；P1 在相应模块实现或联调前完成。模型和工具列表等辅助接口只需现阶段基本功能，具体字段、简单筛选、分页和摘要由实施者按真实对接落实，不逐项拆成新的架构未决，也不要求预先建设通用平台。未清空本章不阻止骨架开发；已定核心正确性要求始终保留。

## 待决 01：公共数据结构与接口契约

**P0：剩余核心共享契约；辅助查询字段随相应模块实现。** 统一回执、事件、状态、读取、持久记录、Runtime 交接、配置、Fault 与运行交互的约定已回填正文；扁平 schema `agent` 工具五动作的参数与关联约定采用第 7 章。本项只保留其他核心分支、实际类型和接入衔接的剩余工作，不重复讨论已定结构。

- 按第 6 章已定字段、必填关系、有效组合及返回时机落实核心请求／回执；Host 退出、Agent 停止和 Session 常用控制已补具体结果分支，其余方法按各自已定行为补齐实际类型与校验，不另建通用操作状态机。交互请求／答复、Fault、事件与状态按第 5、9、11 章复用。辅助查询按第 8、9 章提供所需数据及基础范围，不要求再定义通用结果实体或可用性协议。

- 落实版本和时间的实际编码、适用配置前置版本及其余明确业务期限。按第 10、11 章已定本地返回与 JSON-RPC params、result/error 映射完成各方法的序列化和错误登记；普通回执等待默认 30000 ms、一次计时及端侧反馈按正文实现，不再另作选择，不新增 Session 自动关闭或 memory TTL。

- 按第 10 章已定 MessageClient／MessageService 调用模板、CallerContext、ConnectionInfo、ControlStateData 和 CallOptions 落实各方法的实际 Rust 签名与既有接入初始化；业务请求、可信上下文、调用端等待及 RPC 映射不再待选。认证、有效连接登记、失效释放和直接所有者接受检查沿对应适配器实现；不新增客户端身份、重连凭据或连接业务接口。已接受工作脱离等待者继续由原所有者持有，组合步骤沿原关联推进。

完成产物：与正文一致的核心公共类型、有效／无效组合样例、本地与 RPC 映射和接入控制契约；agent 工具 schema 按第 7 章生成和校验，辅助方法具备当前使用所需的基本请求、响应及常见错误。已确认的数据结构、工具参数行为与方法范围不再待选。

## 待决 02：存储布局与持久化规格

**P0。回填存储、生命周期和错误章节。**

- 将第 4 章已定对象记录与历史映射落实为最小持久字段、文件格式版本和可重建索引；复用实际 Runtime 历史与 ToolResult 类型。稳定管理事实与运行现场分开，memory 不保存本方对象文件或 JSONL。

- 按已确认的完整模型响应、普通工具批次和 Turn 收尾边界，落实 JSONL 记录映射、批内顺序、记录／版本确认范围、必要文件元数据与平台同步调用。写入失败和确认不确定沿用存储章节的既定阻塞与核对规则；本项不再待选保存时机，不扩展为通用多文件事务。

- 具体化损坏、截断、重复记录、部分提交及不支持格式的判定和错误位置；完整无末尾换行可读，不把旧任务未完成视为损坏，不自动跳过、修复或迁移。按已定规则落实旧工具历史的合法性校验及原文件保持；其模型输入适配在待决 07 核对和验证。

- 按支持平台确定实际目录识别、使用权取得、释放与异常退出后重新取得及错误；不能多实例共写或仅凭残留标记认定占用。

完成产物：持久记录表、目录使用权、读写与保存确认规则，以及不支持格式和损坏数据的响应。

## 待决 03：内部并发与异步任务所有权

**P0。回填生命周期、执行、消息和错误章节。**

- 冻结短时状态保护类型、入口及锁顺序，上层不持锁等待下层。

- 为两队列接受、队内顺序、批次认领、Turn 正常结束、启动调用接管、子结果交接、消息投递、closing 和实体发布定义登记／锁外执行／确认矩阵；保存和压缩继续归直接所有者。

- 区分普通工具回调与子完成新消息的校验：前者核对原 Turn／ToolCall／适用 Load，后者核对当前运行的委派来源、原目标 Session 与 MessageId；父 Turn finished 或 Runner 重载不使有效通知失效，不以全局 revision 相等代替真实前置条件。

- 明确根范围、单中间成员、普通会话和临时子方的持有与释放，避免把 memory mode 当成统一自动关闭策略；启动工具结束后独立子执行归委派范围，不保留原 ToolCall。

- 按已定取消与保留输入、显式 pause、unload、单 Session close、根范围关闭及 Agent.stop 规则落实竞争；Host.shutdown 仅有 graceful／force 两种策略，graceful 完成剩余工作且不自动限时升级，force 立即停止业务执行并完成必要保存与清理。控制在实际接受或生效后返回形成时回执，后续工作仍归直接所有者；force 生效后不降级。落实逐层接收检查、在途创建结算、明确请求 force、真实模型与工具结果、partial、必要结果交接、写入与同步确认及目录释放的统一退出屏障；不引入永久任务表或跨重启恢复。

完成产物：命令处理矩阵、句柄归属和交接位置、执行身份校验及关键竞争判定表。

## 待决 05：结果查询与关联

**P0：创建／控制及委派关联、删除边界；P1：基础查询字段。回填消息、生命周期、协作和读取章节。**

- 按已定 ID 格式、生成责任与逐层贯穿规则，落实 operation_id／MessageId 在现有查询接口中的作用域、定位字段与可信来源；编号用于关联，不承担防重或可靠投递。

- 具体化本次调用的实际 Session、队列及组合创建的分步事实，保留在途、部分成功和真实失败；查询缺失沿用统一错误，不扩展回执生命周期。普通工具回调核对原调用，子通知使用新的 MessageId 调用标准 message.send。

- 查询只读取直接所有者实际仍持有的数据，按已有对象状态返回所需内容或普通错误，必要时给出实际读取范围；不增加统一 availability 状态、独立结果库、重试保留期限或请求比较表。

- 明确启动 ToolCallRef、子 Session／实际执行、任务 MessageId、完成通知 MessageId 与可读结果的关联。原调用只记录启动事实，通知进入实际消费它的 Turn；读取指向实际所有者，不推断单条输入独占整个活动结果。

- 冻结 session.delete、agent.delete 对当前绑定、所属工作、本方历史及已接收数据的明确影响，不因删子方而删主方结果或独立产物。

完成产物：核心关联和删除约定，以及当前 TUI／工具所需的基础查询字段与样例。正常展示由持续事件流驱动，查询用于按需查看或补读；防重与可靠投递不属于本版待补范围。

## 待决 06：配置与资源装配

**P0。回填对象配置、接口和客户端章节。**

- 按第 2 章已定复用结构，落实 HostConfig、SessionDefaults、SessionConfig 的实际参数类型、默认值、校验和允许更新／清空字段；Session 配置与本轮绑定版本分别查询。Host 密钥不进入下层默认值或明文查询。

- 按已定字段替换、显式清空、数组整体替换和 config_revision 冲突规则落实实际更新 DTO；无需再选择深度合并或持续继承方案。

- 复用既有模型选择、工具声明和工作区类型，落实当前 Host 资源准备、引用解析、失败释放、新 Turn 绑定前检查及旧绑定持有。model.list／tool.list 仅提供已有自定义模型配置与已注册工具的基础查询，不为此新增发号、注册服务或工具热更新能力。

- 完成 Host 配置热更／重启分类、实际差异、整体发布与失败回执，落实密钥发布、旧认证失效、业务接受与断连通知的同一边界。

- 固定提供方请求装配，每次框架规则和当前 Turn 已绑定的 Role 各一份，保留历史、任务、同伴消息和工具结果的来源、关联及顺序。

完成产物：配置和更新 DTO、生效矩阵、热更分类、资源绑定接口与模型请求样例。

## 待决 07：Session 与内部 Runtime 的执行落实

**P1：架构已由 v4.10.1 冻结，本项只跟踪实现和验证。** Session 驱动完整 Turn、内部 crate 依赖方向、完整请求、直接结果、保存屏障及无独立循环的边界按第 5 章执行，不再作为未定架构选择。

- 从实际固定 Runtime 导入有用的原生类型、模型驱动与工具机制；不增加新依赖层或兼容外壳。普通请求和压缩共用模型调用能力，提供方留在 host-provider；压缩每次请求初期只尝试一次，显式期限及真实用量独立关联。

- 核对旧工具历史的既有适配能力，覆盖完整、缺结果与混合记录，验证不改原历史、不补造结果、不重跑旧任务。

- 运行交互沿原等待点和实际已有类型对接，落实答复、取消和关闭的原关联与竞争；不新增问卷或审批平台。

- 复用普通工具执行、结果、取消和清理接口，落实当前批次结清后推进模型。对接工具适配层的委派范围、启动即返回、一次完成通知及普通输入等待能力；验证父方 busy／idle／取消／暂停／关闭、极快完成和临时父方释放等场景。必要 memory 结果在释放前交给明确所有者，不用观察事件承担交付。

- 按已确认的手动压缩空闲准入、消息留队、operation_id／target_operation_id 关联及统一回执，落实原操作核对、实际取消信号与压缩提交版本；自动压缩由原 Session／Turn 驱动处理。对接本轮 cwd、文件路径和结果引用，不扩展两队列为控制指令队列，不隐式增加工作区隔离。

完成产物：同 workspace 的内部 host-runtime、Session 唯一整轮驱动、完整模型请求与共享模型调用、真实工具结果和保存屏障；普通工具与双队列、启动／子执行／完成通知、等待输入、取消、压缩和交互均通过原所有权边界验证，删除旧接口及失去用途的映射和包装。

## 待决 09：事件订阅与数据读取契约

**P1，事件适配和客户端联调前落实。** v4.72 已在第 9 章确定 Event／Snapshot 复用、状态版本分域、UTF-8 输出范围、基础读取与订阅衔接规则；剩余工作聚焦实际接口和核心竞争，不为辅助查询继续增加通用协议。

- 按第 9 章已定 kind 分支、实际身份、response_index、标准 ToolResult 与输出范围实现事件映射、持续归属范围和类别筛选；查询与状态事件共用快照载荷，包含已定的 turn.state.model_retry；重试归属和进度规则不再另作架构未决。正常流式显示不依赖每次完成后再查询，基础读取沿用已定范围和分页字段。

- 按第 9 章已定的工具数据来源、标准事件与结构化委派关联，实现公共观察适配和客户端订阅复用；启动调用完成与子方运行分别表达，最终正文来自实际工具结果或通知消息。客户端可保留多会话订阅及已收内容，切换不强制重新查询；未保留的子过程不承诺重取，不从进度或结果文本猜测关联。

- 按第 10 章已定连接接入、操作连接持有／释放及接受边界，落实各入口竞争和原连接失效检查。初始化与 Host 状态事件沿统一衔接规则实现，control.revision 只排序共享状态；不再保留客户端身份、重连凭据或接管入口的待补项。

完成产物：核心事件映射、观察与操作权竞争样例。订阅建立、推送外壳、版本／水位衔接、缺口发现、补读与重新订阅均按第 9 章已定规则实现和验证，不再另作架构选择；已定基础读取结构直接使用，辅助字段随实际对接确定。卡片布局和绘制不属于 Host 待补规格。

# 16. 参考资料

## DSH 行为基线

本次异步委派、双队列、手动压缩和相关生命周期参考 DeepSeek Harness 固定提交 fcc0ad462172522aaf5c93a7b2e01f6b9f0b0159（2026-11-04），依据源码静态核对；未据此宣称 MiniCore 已实现或完成运行验证。对齐启动即返回、独立子执行、最终通知、next-step／next-turn、普通取消、明确范围关闭及手动压缩空闲执行；MiniCore 的存储模式、显式暂停、真实故障阻塞、直接所有者和已有接口继续按本稿实现，不复制 DSH 的冷恢复、配额、跨 Host 提供方或兼容层。消息投递按本文的直接调用原则处理，不因参考 DSH 引入防重或可靠投递机制。

- [AgentLoop：队列入口、取消、Turn／step 边界](https://github.com/deepseek-ai/deepseek-harness/blob/fcc0ad462172522aaf5c93a7b2e01f6b9f0b0159/packages/core/agent-loop/src/agent.ts)

- [Inbox：next-step 批次与每轮一个 next-turn](https://github.com/deepseek-ai/deepseek-harness/blob/fcc0ad462172522aaf5c93a7b2e01f6b9f0b0159/packages/core/agent-loop/src/inbox.ts)

- [subagent 启动工具及模型使用说明](https://github.com/deepseek-ai/deepseek-harness/blob/fcc0ad462172522aaf5c93a7b2e01f6b9f0b0159/packages/subagent/tool-subagent/src/index.ts)

- [委派范围、通知、成员释放与根范围收尾](https://github.com/deepseek-ai/deepseek-harness/blob/fcc0ad462172522aaf5c93a7b2e01f6b9f0b0159/packages/subagent/subagent/src/manager.ts)

- [运行故障与 Turn 结束事实的区分](https://github.com/deepseek-ai/deepseek-harness/blob/fcc0ad462172522aaf5c93a7b2e01f6b9f0b0159/packages/subagent/subagent/src/activation.ts)

- [中间创建者先释放、后代仍由根范围持有的验证](https://github.com/deepseek-ai/deepseek-harness/blob/fcc0ad462172522aaf5c93a7b2e01f6b9f0b0159/packages/subagent/subagent/tests/continuation.spec.ts)

- [一次性根入口等待整体活动](https://github.com/deepseek-ai/deepseek-harness/blob/fcc0ad462172522aaf5c93a7b2e01f6b9f0b0159/packages/bundle/headless/src/index.ts)

- [手动 compact 命令：空闲执行、忙碌拒绝与压缩期间消息排队](https://github.com/deepseek-ai/deepseek-harness/blob/fcc0ad462172522aaf5c93a7b2e01f6b9f0b0159/packages/compaction/command-compact/README.md)

- [压缩后端：手动维护入口与自动执行边界](https://github.com/deepseek-ai/deepseek-harness/blob/fcc0ad462172522aaf5c93a7b2e01f6b9f0b0159/packages/compaction/compaction-basic/src/index.ts)

## 此前审查的固定代码基线

| 项目 | 固定版本 |
| --- | --- |
| minicore-agent | 0.9.5；f36a87366d8e2fe0a1c8216463887902e471c739 |
| minicore-tui | 0.9.9；3beeb1d8a525e58ce6352e05061f242c5580e248 |
| 当时引用的 minicore-runtime | v0.9.0 |

这些是既有审查的定位信息，不声明它们是最新版本，也不表示本次重新进行了代码验证。

此前 Agent 基线中的顶层 Agent 管理 Store、Profiles、Models、Sessions 与事件资源；Profile 混合模型、提示词、工具和执行控制；Session 已保存历史、输入和活动执行。参见 [Agent 实现](https://github.com/zqcli/minicore-agent/blob/f36a87366d8e2fe0a1c8216463887902e471c739/src/agent.rs)、[配置](https://github.com/zqcli/minicore-agent/blob/f36a87366d8e2fe0a1c8216463887902e471c739/src/config.rs)、[Profile](https://github.com/zqcli/minicore-agent/blob/f36a87366d8e2fe0a1c8216463887902e471c739/src/profiles.rs)、[Session](https://github.com/zqcli/minicore-agent/blob/f36a87366d8e2fe0a1c8216463887902e471c739/src/sessions.rs)。

固定基线已依赖 tracing 和 tracing-subscriber，由 CLI 初始化诊断输出；process-wrap 的 tracing 被明确关闭以避免记录脚本文本。沿用这些基础，统一字段与应用入口职责，不为日志改写 Session 历史格式。参见 [依赖配置](https://github.com/zqcli/minicore-agent/blob/f36a87366d8e2fe0a1c8216463887902e471c739/Cargo.toml) 与 [CLI 初始化](https://github.com/zqcli/minicore-agent/blob/f36a87366d8e2fe0a1c8216463887902e471c739/src/cli.rs)。

同一基线的 TUI stderr_task 使用 read_line 和按行数截尾的缓冲；这是现有实现事实，本版不要求新增单行或总字节预算。新设计仍保持 stderr 与 RPC 分离，只转交必要诊断内容。历史保存失败已有独立诊断点，继续保留其业务持久化错误语义。参见 [TUI stderr 读取](https://github.com/zqcli/minicore-tui/blob/3beeb1d8a525e58ce6352e05061f242c5580e248/src/rpc.rs) 与 [执行与历史保存](https://github.com/zqcli/minicore-agent/blob/f36a87366d8e2fe0a1c8216463887902e471c739/src/sessions/active_loop.rs)。

RPC 原能力可从 [分派与方法清单](https://github.com/zqcli/minicore-agent/blob/f36a87366d8e2fe0a1c8216463887902e471c739/src/rpc/server/dispatch.rs) 核对；统一输入接收的重构基础可见 [Session 输入处理](https://github.com/zqcli/minicore-agent/blob/f36a87366d8e2fe0a1c8216463887902e471c739/src/sessions/inputs.rs)。

本版执行重构的直接输入为 Host 0.9.20（685806af4761eaaa75bae11cd70e5d7a7a0177b0）实际固定的 Runtime 0.10.0（3aa47629929906832dcb309afb7d242c1ae3e53f），而不是上表旧 Agent 的依赖或 Runtime 开发分支。原完整循环与输入回调仅为需要拆除的源结构，不是 v4.10.1 的接口约束；新职责见第 5 章。

共享模型调用从该固定 Runtime 的 [ModelDriver](https://github.com/zqcli/minicore-runtime/blob/3aa47629929906832dcb309afb7d242c1ae3e53f/src/model/driver.rs)、[安全重试与等待判定](https://github.com/zqcli/minicore-runtime/blob/3aa47629929906832dcb309afb7d242c1ae3e53f/src/model/driver/failure.rs)、[ModelError](https://github.com/zqcli/minicore-runtime/blob/3aa47629929906832dcb309afb7d242c1ae3e53f/src/model/error.rs) 和实际流组装能力提取。复用完整响应与 partial、协议校验、真实尝试和用量，不保留独立循环报告作为 Session 的结果来源。压缩采用同一驱动，但总尝试数与显式期限按第 5、11 章约束。

工具执行复用该固定基线的 [Tool 声明与执行类型](https://github.com/zqcli/minicore-runtime/blob/3aa47629929906832dcb309afb7d242c1ae3e53f/src/tools/tool.rs)、[ToolContext](https://github.com/zqcli/minicore-runtime/blob/3aa47629929906832dcb309afb7d242c1ae3e53f/src/tools/context.rs)、[ToolSet](https://github.com/zqcli/minicore-runtime/blob/3aa47629929906832dcb309afb7d242c1ae3e53f/src/tools/set.rs) 及实际取消、交互和清理机制。模型声明取自 Session 固定的本轮工具集合；提供方编码仍归 host-provider，不由工具执行原语组装下一请求。

[标准历史类型](https://github.com/zqcli/minicore-runtime/blob/3aa47629929906832dcb309afb7d242c1ae3e53f/src/history.rs)、[模型内容与 partial](https://github.com/zqcli/minicore-runtime/blob/3aa47629929906832dcb309afb7d242c1ae3e53f/src/model/response.rs) 及标准工具结果继续作为原生内容依据。Session 直接接手单次调用结果、追加和保存；流式观察只提供实时显示，不用于重建权威 partial，不因内部化而迁移持久格式。

重试可观察性可对照 DSH 的 [重试插件](https://github.com/deepseek-ai/deepseek-harness/blob/fcc0ad462172522aaf5c93a7b2e01f6b9f0b0159/packages/llm/llm-retry/src/index.ts) 与 Pi 的 [Session 重试事件](https://github.com/earendil-works/pi/blob/ccbb224c28a17abff4a8ef4f1828dc22cfa5bd04/packages/coding-agent/src/core/agent-session.ts)；MiniCore 采用共享 ModelDriver 单一负责人和完整 turn.state，不复制其事件命名或另设重试层。

新增完整记录的交接可对照 DSH 的 [Session 追加](https://github.com/deepseek-ai/deepseek-harness/blob/fcc0ad462172522aaf5c93a7b2e01f6b9f0b0159/packages/core/session/src/index.ts) 与 [保存确认边界](https://github.com/deepseek-ai/deepseek-harness/blob/fcc0ad462172522aaf5c93a7b2e01f6b9f0b0159/packages/session/session-checkpoint-policy/src/index.ts)，以及 Pi 的 [完整消息接收](https://github.com/earendil-works/pi/blob/4b11874f384bf339398d3f388b94868bf69ddf9e/packages/coding-agent/src/core/agent-session.ts) 与 [逐条历史追加](https://github.com/earendil-works/pi/blob/4b11874f384bf339398d3f388b94868bf69ddf9e/packages/coding-agent/src/core/session-manager.ts)。MiniCore 的记录类型、所有权、memory 行为和持久化确认按本文契约实现。

## 协议、SDK 与诊断参考

以下保留此前设计使用的资料入口。不同产品的 Agent、Session 和 subagent 语义不完全相同；MiniCore 的所有权、错误编号和首版范围以本文为准。SDK 重试、提供方错误映射及日志后端能力在实现时按实际依赖版本核验，不从接口名称推导未承诺的行为或保存保证。

### Agent 与执行模型

- [OpenAI Agent definitions](https://developers.openai.com/api/docs/guides/agents/define-agents)

- [OpenAI Running agents](https://developers.openai.com/api/docs/guides/agents/running-agents)

- [OpenAI Configuring Agents](https://developers.openai.com/api/docs/guides/agents-api/configuration)

- [Claude SDK Subagents](https://code.claude.com/docs/en/agent-sdk/subagents)

- [Claude Code Agent teams](https://code.claude.com/docs/en/agent-teams)

- [Codex App Server](https://learn.chatgpt.com/docs/app-server)

- [Claude Agent Loop](https://code.claude.com/docs/en/agent-sdk/agent-loop)

### ID 字符集与生成

- [Crockford Base32 字符集](https://www.crockford.com/base32)：本规格采用该字符集的小写形式。

- [NanoID 安全随机与自定义字符集](https://github.com/ai/nanoid)：作为成熟本地生成实现的参考，不限定语言或库。

### 通信协议

- [JSON-RPC 2.0 Specification](https://www.jsonrpc.org/specification)

- [RFC 6455 WebSocket](https://www.rfc-editor.org/rfc/rfc6455.html)

- [HTML Server-sent events](https://html.spec.whatwg.org/multipage/server-sent-events.html)

### 错误与限流

- [Claude API Errors](https://platform.claude.com/docs/en/api/errors)

- [Claude API Rate Limits](https://platform.claude.com/docs/en/api/rate-limits)

- [OpenAI Error Codes](https://developers.openai.com/api/docs/guides/error-codes)

- [OpenAI Rate Limits](https://developers.openai.com/api/docs/guides/rate-limits)

- [gRPC Status Codes](https://grpc.io/docs/guides/status-codes/)

### 日志与上下文关联

- [tracing Subscriber](https://docs.rs/tracing/latest/tracing/subscriber/fn.set_global_default.html)

- [tracing Async Spans](https://docs.rs/tracing/latest/tracing/struct.Span.html)

- [tracing Instrument](https://docs.rs/tracing/latest/tracing/instrument/trait.Instrument.html)

- [tracing Subscriber JSON](https://docs.rs/tracing-subscriber/latest/tracing_subscriber/fmt/format/struct.Json.html)

- [tracing Appender NonBlocking](https://docs.rs/tracing-appender/latest/tracing_appender/non_blocking/struct.NonBlockingBuilder.html)

- [tracing Appender Rolling](https://docs.rs/tracing-appender/latest/tracing_appender/rolling/struct.Builder.html)

- [tracing Appender Source](https://docs.rs/tracing-appender/latest/src/tracing_appender/non_blocking.rs.html)

- [OpenTelemetry Logs Data Model](https://opentelemetry.io/docs/specs/otel/logs/data-model/)

## 配置目录、引用与三层指令验收（v4.11.1）

- 独立 Host 与 TUI 使用同一 JSON 目录；默认 config/data/logs 分离，两个路径覆盖独立，Linux/macOS/Windows 使用原生 Path 与主目录语义。Host 忽略错误的 tui.json，TUI 自己报告其界面配置错误；无 Host 前端文件读取 API。空 agents/roles 目录不阻止首次样例生成，已有 host.json 不注入样例；生成不覆盖并退出。
- 初始目录有多个 Agent，重启、文件改名和显示名修改保持稳定 key 与 AgentId 关联，不重复初始 Session。文件来源记录没有配置正文；动态 Agent 保留独立配置，现有 Session/effective_config/历史保留。摘要不变的重启保持版本，Role 正文变化影响对应 Agent 摘要。
- 缺 Role、重复 key、坏 JSON、未知字段、非法资源候选或已有文件 Agent 声明缺失，在写入或发布前报错；离线删除声明不能恢复旧默认值，失败 reload 保留原有效状态与记录。Host restart-required 候选不改变任何 Agent。真实保存失败的部分结果可查询，不伪装全成功，不自动重试。
- 文件 Agent 普通模板更新拒绝，显式删除沿用真实生命周期和精确子范围且不改声明；声明仍在则后续按声明新建。Session 更新及动态复制遵守原生接口，不复制来源管理元数据。目录/独立 Host 来源不匹配明确拒绝。
- 集中 Session 存储一次扫描并由 Host 按 SessionId 登记，跨 Agent 同 SessionId 创建冲突不覆盖；恢复、会话绑定、历史读写、锁与级联删除保持正确归属。不能确定归属的坏元数据不静默丢失，日志路径不能覆盖 sessions。旧格式/旧目录拒绝后原文件不变。
- Host/Role/Agent 指令为空时不插入占位 System；原生请求的非空层顺序为 Host→Role→Agent→工作目录→会话上下文→子代理协议→历史，Role name/description 不代替 instructions。Agent/Session patch、复制、重开与同 Turn 冻结均覆盖新字段。
- TUI 只解析 tui.json，--config-dir 通过 Rust 参数交给内嵌 Host；/reload 不读 Host 候选、不携带 candidate；全部/部分完成均展示真实结果，commands 路径统一，旧 TOML、旧模板命令与旧路径参数无兼容分支。
- 所有新增行为通过实际 owner、文件系统与受控模型边界验证；全平台 lint/test/package 保持现有门禁，不将受控模型声明为真实上游验证。


## 错误原文与 agent 上下文验收（v4.11.2）

- 普通 HTTP 错误、Chat SSE error、Responses 顶层 error／response.failed／incomplete 与压缩失败保留实际可读原因、来源和原执行事实；未知原因不冒充过载。
- 状态、完成事件、结果、历史重开和导出保留同一安全 message；原生模型错误的交付归一化、序列化不丢来源，日志无上游正文和认证信息。
- 凭证回显、Unicode、换行及终端控制字符有明确验证；安全文字不因通用脱敏策略被整体删除。
- 使用生产资源绑定和本地受控提供方验证首次 agent 调用；提供方只能从实际出站请求取得当前目标，不从测试侧载对象 ID。
- agent 参数错误可被模型定位和修正，与只读模式或审批拒绝区分；不自动启用工具、不改变必填目标、不引入多工具包装。
- TUI 失败与操作详情可重新查看，折叠、展开、复制、历史、导出一致；长文本和 JSON 的预览先限制额外分配，完整业务内容继续保留。
- 两仓库按现有 Linux、macOS、Windows 检查和打包门禁验证；受控提供方与渲染夹具不声明为线上模型验证。

## TUI 本地功能修复验收（v4.11.3）

- Find、Sessions、Models、Agents 分别覆盖空查询、追加查询、Unicode 与单行粘贴净化；粘贴和等价键入产生相同匹配及选中结果，Find 重算并定位首个匹配，Session 筛选变化解除删除确认。粘贴不选择或提交，Esc 返回原草稿；净化后空文本是无副作用操作。
- 保留普通草稿、Palette、Files、未确认输入编辑、原生交互答复的粘贴路径及只读界面边界；控制序列不执行动作，重命名编辑、主题、F4 与剪贴板能力不在本次修复范围。
- 粘贴及键入的 `abc` 经物理 Delete／非空 Ctrl+D 成为 `bc`，Undo 恢复 `abc`，Redo 恢复 `bc`；存在更早编辑时连续撤销／重做按原顺序逐步经过该删除。预置草稿无更早撤销记录时也可恢复被删文字。
- Undo 后实际删除不能 Redo 到已放弃分支；末尾 Delete 不破坏仍有效的 Redo。中文、emoji、组合字素、完整粘贴块及选区删除覆盖文本、光标、选择和块元信息恢复，空 Ctrl+D 继续沿原退出路径。
- 同 Agent 下两个完整长标题不同、裁剪后相同且短 ID 不同的 Sessions，在空闲／卸载与运行时均显示各自短 ID；精确重名、独特名称、无名称、跨 Agent、窄窗口、重新打开列表和重命名均保持相同身份显示与完整目标操作，不改写存储标题。渲染测试覆盖实际列宽，不能仅断言未裁剪行字符串。
- 以已冻结的长运行、功能和 Session 名称调查作为失败基线；新增编辑器、路由与渲染回归，并将终端实测和源代码／夹具结果分别记录。未运行的新终端复测不能用旧截图冒充通过。按两仓库既有格式、lint、测试、文档与平台打包门禁验证；0.12.4 的实现、提交和通过状态在完成后据实记录。

## 思考分段与工具块间距验收（v4.11.4）

- Responses 的多个 summary 部件、多个 reasoning 项、仅完成项提供的思考内容，在真实已校验边界分行；同一部件的分片保持衔接。空部件、重复完成快照、既有 CR／LF 与跨片 CRLF 不增加多余空行或重复文字；涵盖 Unicode 及相同标题的不同部件。
- 实际思考增量、完整响应、序列化历史和重开结果一致；后续原生重放保持提供方身份、顺序、原始部件和加密内容，校验不因插入分隔符失配。失败的部分输出保留已交出的分段。普通输出文字与 Chat Completions 原有行为不扩大变更。
- 真实工具调用专用响应在两个工具卡片间留下的零行 Assistant 投影不产生额外空行；多个及首尾零行块不改变实际可见块的单个分隔。验证流式、完成历史与重新加载，保留 canonical 身份及迟到输出抑制。
- 实际列宽渲染覆盖折叠／展开、思考显示／隐藏、滚动锚点、命中和选择；工具及代码正文内部空行保持原样，未变正文缓存继续复用。原生终端观察与自动渲染／提供方夹具分别记录。
- 参考原 minicore-agent 的真实思考部件分隔规则及旧 TUI 工具卡片间距修复，按当前 Host／客户端归属实现最小修改。Host/TUI 升为 0.12.5，外部锁定依赖和 schema-3 格式保持原约定；依次完成独立审查、本地门禁和现有跨平台 CI／打包，再据实记录交付结果。
