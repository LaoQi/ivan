# 会话模型与推进策略

> 状态：**P1 已实现**（会话键→实例池、映射持久化、回合驱动、重启恢复）；**P4 已实现**（上下文阈值自动交接、跨进程日预算、暂停开关、记忆/目标按需读取、`ivan cancel`）。目标：会话连续、长任务能自主推进、并发可控可恢复；实现记录见 §9（P1）与 §10（P4）。

## 1 会话键 → agent 实例

- 每个 `SessionKey`（见 `docs/channels.md` §4）对应一个 `*agent.Agent` 实例；实例内维护 history 与当前会话文件。
- **每个会话键有独立的工作区目录** `<data_dir>/agents/<key-slug>/`（P0 探针 R11 结论：tanya 会话 id 为秒级时间戳，多实例共享工作区会互相覆盖）。会话文件落该目录下；`run_shell` 的默认目录另由"项目目录"配置提供，不与会话目录耦合。
- 实例懒创建：首个消息到达时按 `SessionKey` 查映射 → 命中则 `LoadSession(id)` 恢复 → 未命中则 `NewSession()`。
- 实例池上限与闲置回收（如 32 个 / 闲置 30 分钟）：回收前确保无回合在跑；回收只释放内存，会话文件不动。
- 装配纪律（P0 探针 R7 结论）：`tools.ShellConfig.Workspace` 必须是**动态闭包**指向 `agent.Workspace()`，否则 `SwitchWorkspace` 后命令仍跑在启动目录。

## 2 映射持久化

`data/state.json` 记录 `SessionKey → {session_id, workspace, updated_at}`，每次会话创建/交接/切换后原子写。重启后按映射 `LoadSession` 恢复；映射存在但文件消失时，回退新建并记一条 warn（不静默）。

## 3 回合驱动

```
Inbound → runner.dispatch(msg)
           ├─ 查/建 Agent 实例（按 SessionKey）
           ├─ 同 SessionKey 串行（该会话一个回合在跑时，后续消息排队或合并，见 §5）
           ├─ 注入本轮上下文（当前 channel/chatID/messageID，供 schedule 工具与被动回复使用）
           ├─ agent.Ask(ctx, content, sink)   // sink 把事件分流：文本→出站聚合、工具→事件日志
           └─ 回合后结算（见 §4）
```

事件消费：`sink` 只做两件轻活——写有缓冲的事件 channel、累加文本；真正的落盘与出站在独立 goroutine，**绝不在 sink 里阻塞**（tanya 硬性要求）。

## 4 回合结算与自主推进

回合结束后按顺序：

1. 聚合本轮文本 → `OutboundMessage{ReplyTo: inbound.MessageID}` → Bus（回到来源渠道）。
2. `TakeHandoff()`：若有交接 → 更新 `state.json` 的 session 映射 → 若 `Continue` 则立即 `agent.Continue(ctx, sink)` 继续跑（这就是长任务跨会话推进）。
3. 上下文压力（**一条主线 + 两条兜底，判定与文案见 `docs/handoff.md`**）：判据统一为 `contextUsed = max(上报 prompt tokens, 本地估算 Est)`，对比两个绝对阈值——
   - **主线 回合内辅助提示** `handoff_hint_tokens`（默认 180000）：`BeforeRequest` 钩子在**回合内**注入"本阶段收尾后调用 next_session 交接"（建议语气，模型可先把当前步骤做完）；提示随当回合请求带出、**不多发请求**。一次入站消息的推进过程内只提示一次，会话边界（交接/新建/轮换）重新计。
   - **兜底一 回合末下令**（同一阈值）：回合结束仍达阈值且本次推进没交接过 → 往历史末尾写一条命令语气的交接指令并**直接开一回合**（这一回合就是交接回合，配 `handoff_directive` 事件）；一次推进至多一条，暂停/预算命中就不开。
   - **兜底二 强制交接** `handoff_force_tokens`（默认 256000）：**不走钩子**——回合间隙由 runner 调 `agent.ForceHandoff` 直接复位（按 ivan 给的指令取摘要 → 旧会话落地 → 轮转新会话，事件 `handoff_force`）；摘要取不到即停（事件 `handoff_forced`，会话与文件零变化），刚复位过仍超阈值也停并给诊断（不再来第二次）。三处都受暂停与预算闸门。
4. 预算（**已实现**）：`max_turns_per_task`（续跑轮次）、`max_tokens_per_task`（单任务）、`max_tokens_per_day`（**全局日预算**，含用户消息/定时作业/续跑，按本地日累计在 `state.json`，跨进程生效）任一超限 → 停止推进，落 `budget` 事件后安静停下。
5. 失败：回合错误 → 记事件、回错误摘要到来源渠道（**不做**自动重试：重试会把无人值守的成本放大）。
6. 暂停（`state.json: paused`，`ivan pause/resume`）只挡**无人值守路径**：定时作业触发、交接后自动续跑、阈值交接提示；用户主动发来的消息照常处理（人在场时不该被挡住）。

**自主推进是受控能力**（配置项 `auto_continue`，**默认关**）：开启后单次 inbound 触发的自动续跑轮次有上限（默认 8 轮），并受 `max_tokens_per_task` / `max_duration_per_task` 约束；超限即停下并把状态写进会话（下次人工/定时消息可继续）。建议只在指定工作区（低风险、只读或报告类任务）启用。

**per-turn 上下文注入**（`schedule` 等工具需要"当前消息来自哪个通道/会话"）：每个 `Agent` 实例配一套工具实例，runner 在该实例的回合开始前写入当轮上下文（通道/chatID/messageID），回合结束清空；同实例回合串行保证不串号，上下文只由 runner 写入、模型不可伪造。

## 5 并发与背压

- 同 SessionKey **严格按到达顺序**串行；跨 SessionKey 并发上限可配（默认 2，`daemon.max_concurrent`）。
- **取并发槽的顺序是硬约束**：先排队（每会话 FIFO 队列，`runner.session_queue` 默认 8）→ 轮到了再取会话锁 → 最后才取跨会话并发槽。**反了就是缺陷**：同一会话的第二条消息会先抢到并发槽、再阻塞等会话锁，`max_concurrent=2` 时同会话连发两条即可占满两个槽、其他会话全部堵死（2026-10-30 修，见 §11）。
- 队列上限 `runner.session_queue`（默认 8，`0`/负值回落默认）：超限**不静默吞掉**——`DispatchTurn` 返回 `ErrQueueFull`、计 `queue_dropped`（`status` 可见）、人类日志记一行 `busy`，总线层不再重复计丢弃。
- **同会话顺序由队列保证**，不依赖 goroutine 抢锁：旧实现里两条消息谁先进 `DispatchTurn` 取决于调度，顺序不确定。
- 运行中任务的取消（**已实现，有已知缺口**）：`ivan cancel <会话键>` 走 socket → `runner.CancelTurn(key)` 取消该会话当前回合的 ctx（agent 支持 ctx 取消，`run_shell` 子进程按 tanya 既有语义处理）；没有在跑的回合时明确报错。**缺口**：消息还在队列或卡在等并发槽时取消不到（`CancelTurn` 返回 false、报"没有在跑的回合"），但消息确实存在——详见 §11 结尾。
- 停机：SIGTERM → 停止入站 → 等在跑回合收尾（超时则取消）→ 刷出站 → 落状态。

## 6 重启恢复

- 未完成的回合在崩溃后**不自动续跑**（避免半截状态的副作用重复执行）；启动时把相关会话标记为 `interrupted` 并落事件，等下一次消息自然继续（会话历史本身是完整的 append-only 文件）。
- 队列不持久化（首期）；重启丢队列里的待处理消息，但来源通道的消息本身仍在平台上，用户可重发。

## 7 记忆与目标（P4 已实现：按需读取）

- 记忆：`<data_dir>/memory/<key-slug>.md`（每个会话键一份）。**不做每轮注入**：路径写进实例的 system prompt（静态字符串，保 prompt cache 不变性），模型需要背景时自己 `run_shell` 读取、有新结论时追加一条带日期的要点。
- 目标：会话工作区内的 `GOALS.md`，人在场可编辑，路径同样进 system prompt；模型按它推进、完成项自行打勾，不替人删未确认条目。
- 为什么不做注入/工具：注入会吃掉上下文并破坏缓存，专用 `remember` 工具只省一次 shell 调用却多一份维护面；shell + 路径约定足够，且人可以直接编辑同一批文件。
- 记忆文件不自动创建/裁剪（首期）：避免长歪的自动摘要污染；需要时由人清理。

## 7.1 中间态投递（2026-10-22 实现）

回合执行期间由 `runner` 侧的 `streamState` 负责让用户看到"还在跑"，形态是**一条消息原地更新**，不做逐里程碑的进度消息：

- 逻辑消息 id 形如 `<会话键>#<自增序号>`，整条回复只占一条消息（`Stream` 字段，经总线到 `Manager`）。
- 正文就绪前（模型思考/工具执行）用"输入中"（`KindTyping`）覆盖静默期，间隔 45s 一次；正文就绪后按 `stream_every_seconds`（默认 1s）流式跟进，正文变化即时推送（不额外等待节流）。
- 内容达到 `stream_max_chars`（默认 2048）后停流，收尾时把余下内容作为普通消息补发（不丢内容）。
- 回合结束由 `streamState.finish` 投递终局（带原始 `Kind`），失败/取消同样收尾。
- 配置：`runner.stream`（总开关）、`stream_first_seconds`、`stream_every_seconds`、`stream_max_chars`，按通道可用 `channels.<name>.stream` 单独关（默认 cli/qq 都开）。
- 覆盖范围：只对**用户主动消息**生效；定时作业回投走直投路径，不做流式（`direct` 分支）。

## 8 验收

- 同一 QQ 单聊连续对话共享历史；重启 daemon 后继续对话历史不丢。
- 一个多步任务被单条消息触发后，`next_session` 交接 + 自动续跑完成，事件日志里能看到会话 id 的切换。
- 上下文超过阈值时自动交接，不出现"上下文超限"报错。
- 自动续跑轮次/预算超限时安静停下并留下可见状态。
- （P4 验收）在指定工作区开启 `auto_continue` 后，单条消息能跨会话推进，且被轮次/日预算/暂停三处闸门约束住；上下文接近窗口时自动提示交接，不出现超限报错。

## 9 P1 实现记录（2026-10-10）

代码：`runner/`（`runner.go` 回合驱动 + `pool.go` 实例池）、`data/state.go`；测试：`runner/runner_test.go`（假 LLM，9 例）、`daemon/daemon_test.go`（端到端，5 例）。

1. **实例池**：`acquire(key)` 懒建 `instance{key, ws, mu, ag}`，`ag` 首次回合时构造；池上限 `runner.max_agents`（默认 8）满则淘汰最久未用的**空闲**实例（`mutex.TryLock` 失败即视为在跑，跳过）；`runner.idle_timeout_minutes`（默认 30）到期由后台 goroutine 回收。回收只释放内存，会话文件不动。
2. **工作区**：`<data_dir>/agents/<KeySlug>`；`agent.New` 会先按进程 cwd 建会话目录，随后 `SwitchWorkspace(inst.ws)` 并清理空残留目录（`cleanStrayDirs`），因此 cwd 不会污染数据目录。
3. **回合驱动**：`Runner.Run(ctx)` 只做入站消费与并发闸门（`daemon.max_concurrent`，默认 2），每条消息一个 goroutine；`Dispatch(ctx, msg)` 内持 `instance.mu` 保证**同键串行**。事件 sink 只做三件轻活：累加文本、写缓冲事件 channel、渲染前台流；落盘与出站都不在 sink 里阻塞。
4. **出站**：任务级聚合（`auto_continue` 的多轮也合成一条），`Channel/ChatID/ReplyTo` 复制自入站消息 → 回到来源渠道；出错时 `Kind=error` 且失败文本兜底。
5. **映射**：`state.json` 记 `SessionKey → {session_id, workspace, updated_at}`，回合结束与交接后原子写（临时文件 + fsync + rename，0600）；解析失败**拒绝启动**并保留原文件。
6. **交接**：`TakeHandoff()` → 立即更新映射。`auto_continue`（默认**关**）开启时才 `Continue`，且受 `max_turns_per_task` 与 `max_tokens_per_task`（0=不限）双重熔断，超限落 `budget` 日志后安静停下。
7. **重启恢复**：映射恢复走 `LoadSession`；映射存在但会话文件丢失（`SessionDir` 下找不到）时回退新建并记 warn + 清映射。崩溃回合的 `interrupted` 标记已补齐（见 §10.7）。
8. **仍待办（P4）**：上下文阈值自动交接、跨 handoff 的预算累计（tanya `Stats` 在交接后 reset）、`ivan cancel <session>`。（P4 已全部补齐，见 §10）

## 10 P4 实现记录（2026-10-20）

代码：`runner/runner.go`（阈值交接提示、预算/暂停闸门、`CancelTurn`、`Budget`）、`runner/pool.go`（实例回合取消、记忆/目标路径进 prompt）、`prompt/`（`Info` 结构 + 记忆/目标段）、`data/state.go`（`usage` 日累计）、`config`（`runner.max_tokens_per_day`、`MemoryDir`）、`daemon`（暂停/预算接线、`cancel` 控制指令）、`commands.go`（`ivan cancel`、status 的 budget 行）。

1. **两档阈值交接**（**2026-11-26 已迁移到钩子 + `ForceHandoff`，见 §14 与 `docs/handoff.md`**；本节保留 P4 初版实现记录）：`task.pressure()` 返回 `none|hint|force`（绝对值 `handoff_hint_tokens`/`handoff_force_tokens`，默认 180K/256K，配置里强制档必须大于建议档否则启动报错）；建议档注入"收尾后交接"提示，强制档注入"立即交接、本回合别做别的"指令。`hinted`/`forced` 各自每任务只触发一次（事件 `handoff_hint`/`handoff_force`），**每次交接后清零**（并记 `hops`，新会话基线可能仍超阈值）；强制档提示后模型仍不交接 → 停止任务并记 `handoff_forced`（不再发请求），已交接过的任务给出"新会话基线即超阈值"的诊断文案。`auto_continue` 关时只多做提示轮（把上下文安全交出去），交接后仍不续跑；`status` 的 `budget` 行显示两档阈值与 `hints/forced` 计数。
2. **预算熔断**（三处闸门 + 一处持久化）：`max_turns_per_task` / `max_tokens_per_task` / `max_tokens_per_day`，前两者按任务、后者按**本地日**；日用量由 `data.State` 的 `usage{date,tokens}` 记录（原子写，随 `state.json`），`DispatchTurn` 结束时由 `runner.chargeTokens` 累加，`runner.Budget()` 对外暴露给调度器。调度器不再自带计数器（P3 的 `schedule.max_tokens_per_day` 已删除，统一到 runner，避免两个预算口径）。
3. **暂停开关语义**：`paused` 只挡无人值守路径（定时作业、交接续跑、阈值交接提示），用户消息照常处理；事件分别记 `paused`（runner）与 `job_paused`（调度器）。
4. **取消**：实例持当前回合 `context.CancelFunc`，`CancelTurn(key)` 取消并返回是否有在跑回合；`ivan cancel <会话键>` 经 socket 调用。该机制只覆盖**已真正开始执行**的回合，排队与等并发槽阶段覆盖不到（§11 结尾）。
5. **记忆/目标**：`prompt.Info{Workspace,DataDir,Session,Memory,Goals}`；记忆路径 `<data_dir>/memory/<key-slug>.md`、目标 `<workspace>/GOALS.md`；`system_prompt.md` 增"记忆与目标"行为约定（按需读、一行一条追加、不删未确认条目）。
6. **测试**：`runner/p4_test.go`（阈值提示注入到第二轮且首轮不带、每任务只提示一次、未超阈值不提示、暂停不提示、暂停不续跑、正常续跑、日预算停续跑 + 跨进程累计、`CancelTurn` 真取消 httptest 阻塞请求、系统提示含记忆/目标路径）、`data`（日用量累加/跨日清零/重启保留）、`daemon`（`cancel` 参数与空闲报错、`pause/resume` 反映到 `status.runner.paused`）。
7. **P4 遗留的收口（2026-10-21 补齐）**：
   - **崩溃回合 `interrupted` 标记**：`state.json` 增 `running{<会话键>: {session,channel,chat_id,started_at}}`，`DispatchTurn` 开始 `BeginTurn`、结束 `EndTurn`（原子写）。启动时 `recoverInterrupted()` 用 `DrainRunning()` 清残留并逐条记事件 `turn_interrupted`（人类日志同名行）+ `Status.interrupted` 计数；该会话**下一次回合**在 `Ask` 前 `AppendNotice` 注入"上次回合因进程退出中断、结果未知、先核对实际进展"的提示（只注入一次）。进程被 `SIGKILL`/OOM 后重启即可看到，不再靠猜。文件：`data/state.go`、`runner/runner.go`、`runner/recover_test.go`、`data/filetail_test.go`。
   - **记忆文件自动裁剪**：`runner.memory_max_bytes`（默认 **0 = 不裁剪**）。回合结束后按行边界保留最新内容到上限，文件头加一行 `<!-- 记忆已裁剪 <日期>：只保留最近 N 字节（原 M 字节） -->`，`0600` 原子写；裁剪量记事件 `memory_trim`。实现 `data.TrimFileTail`。
   - **按会话的工作区白名单**：**判定不适用**——会话工作区恒为 `<data_dir>/agents/<key-slug>/`，ivan 未向模型暴露任何切换工作区的工具（`tools.Standard` 只有 `run_shell`/`read_image`/内建），"指定低风险工作区"实际靠 `data_dir` 与项目目录配置。若将来暴露工作区切换能力，再补白名单。

## 11 并发槽语义修复（2026-10-30）

**问题**：`Runner.Run` 与 `Runner.TriggerJob` 都是**先抢跨会话并发槽**（`r.sem`），再进 `DispatchTurn` 内部拿会话实例锁（`inst.mu`）。同一会话的第二条消息因此会：

1. 先占住一个并发槽（`max_concurrent` 默认 2，直接吃掉一半额度）；
2. 再阻塞在 `inst.mu` 上等同会话的前一轮跑完。

`max_concurrent=2` 时，同一会话连发两条消息即可把两个槽全占满，**其他所有会话被无限期堵死**。另外同会话的顺序靠 goroutine 抢锁决定，**不保证按到达顺序执行**。

这是早期设计缺陷：把"跨会话并发"与"会话内串行"两层闸门的获取顺序搞反了。会话内排队是逻辑上的第一层，并发槽是第二层。

**修法**（`runner/pool.go`、`runner/runner.go`、`config`）：

| 项 | 变化 |
|---|---|
| 会话内排队 | `instance` 增 FIFO 队列 `queue []queuedTurn` + 单 worker（`drain`）。`enqueue` 只登记并唤醒 worker（`worker` 标志保证每实例最多一个 worker），`dequeue` 取队头 |
| 获取顺序 | `runQueued` 先 `inst.mu.Lock()`，**之后**才 `r.sem <- struct{}{}`；`Run` / `TriggerJob` 外层不再抢槽 |
| 顺序保证 | 同会话严格 FIFO，不再依赖 goroutine 调度 |
| 队列上限 | `runner.session_queue`（默认 8）：超限返回新增的 `ErrQueueFull`、计 `queue_dropped`、日志记 `busy`；`Run` 里对 `ErrQueueFull` 单独分支（不计入 `error`） |
| 可观测 | `Status.QueueDropped`，`ivan status` 的 runner 行末尾 `queue_dropped=N` |
| 停机 | `submit` 等待结果时同时监听 `r.turnCtx`，停机时立即返回而不是等队列 |

**测试**（`runner/queue_test.go`，变异复验三处全部变红）：

- `TestQueuedMessageDoesNotHoldSem`：`max_concurrent=2`，A 会话首回合卡在上游；A 的第二条消息**不得**让 B 会话被堵（新实现下假服务端收到 2 个请求，旧实现只收到 1 个）。
- `TestSameSessionFIFOOrder`：第一条在跑时再顺序投递两条（队列长度 > 1，LIFO 与 FIFO 才会不同），三个请求的 user 文本必须依次为第一、第二、第三问。
- `TestQueueFullDropsAndCounts`：`session_queue=1`，第三条必须**立即**被拒并返回 `ErrQueueFull`、`queue_dropped=1`（无上限时会一直挂起，用例自带 3s 超时判定）。

**顺带修掉的测试基建缺陷**：`internal/fakellm` 的 `Gate/Hold/Release` 此前是**死代码**（`handle` 里从未读 `s.gate`），导致任何想制造"上游卡住"的用例都拿不到阻塞点。现在 `handle` 在写响应前等待 gate，并响应 `r.Context()` 取消。

**跨会话并发槽的公平性：已评估，判定不需要处理**（2026-10-30）。原表述"谁先抢到谁先跑、无 FIFO 保证"**不准确**，实测与运行时实现都证明等待队列天然公平：

1. **运行时依据**：跨会话闸门是 `r.sem chan struct{}`。`runtime/chan.go` 里 `sendq` 是双向链表，`enqueue` 追加到队尾、`dequeue` 从队头取，阻塞在同一 channel 上的 goroutine **严格 FIFO 唤醒**。
2. **单条 vs 积压**：`max_concurrent=1`，A 会话已有 6 条排队时 B 插进来 → B 排第 2 位、只被插队 1 个回合。
3. **15 轮分布统计**：同场景反复跑 → **每轮都被插队恰好 1 个回合，最大 1**，无长尾。
4. **并发洪峰**：`max_concurrent=2`、30 个会话同一瞬间抢槽、Z 挤在中间 → Z 等 370ms，期间 29 个回合完成（Z 是第 30 个来的，前面本就该先跑，属正常排队不是饥饿）。

真正无序的只有"同一瞬间新到达、尚未阻塞进 waitq"的纳秒级窗口，任何调度器都无解、也无实际影响。**结论：不为公平性引入调度器代码。**

**已知缺口：排队/等槽阶段的消息取消不到**（2026-10-30 记录，**未修**）。`runQueued` 是"先拿会话锁、再等并发槽"，因此一条消息可能长时间停在等槽的 `select` 上，此时：

- `CancelTurn(key)` 返回 `false`（`inst.cancelFunc()` 还没被设置），用户会看到"没有在跑的回合"，但消息确实卡着并占着排队位；
- 该实例的会话锁被一个**并未真正执行**的回合持有，期间 `status` 显示 `Running=true`、实例不可被淘汰（`idleLocked()` 判为不空闲）。

实测复现：`max_concurrent=1` 时 B 会话的消息卡在等槽，`CancelTurn("cli:b")` 返回 `false`、`Dispatch` 仍阻塞；C 会话等槽期间 `锁被占=true worker=true 队列=0`，`CancelTurn("cli:c")` 同样返回 `false`。触发条件是并发额度被占满（多来源 `/request` 与用户消息撞车、或多个定时作业同时触发）。**修法方向**：等槽时也把 cancel 登记到实例上，让 `CancelTurn` 覆盖"已出队但未开始执行"的状态。

## 12 实例池上界修复（2026-10-30）

**问题**：`acquire` 在池满时只**尝试**淘汰一个实例，`evictLocked` 返回 0（没有可淘汰的）时**仍然照常插入**新实例——`runner.max_agents` 实际上没有上限，忙会话一多池就无限增长（每个实例 = 一个 `*agent.Agent` + 一个工作区目录 + sessions/，长期跑会把 `data_dir` 撑大）。

**队列化改造后新增的风险**（§11）：原淘汰条件只判 `inst.mu.TryLock()`（即"锁空闲"）。但队列化的实例可能**锁空闲却队列还有活**（worker 正在取下一个任务），淘汰它会话键会再建一个**同工作区**的新实例，两个实例并发写同一批会话文件——正是探针 R11 记录过的覆盖问题。

**修法**（`runner/pool.go`）：

| 项 | 变化 |
|---|---|
| 空闲判定 | 新增 `instance.idleLocked()`：`mu` 可获取 **且** `working()` 为假 **且** `pending() == 0`。队列状态与非队列状态一并纳入 |
| 上限执行 | `acquire` 改为返回 `(*instance, error)`；池满且 `evictLocked(0)` 返回 0 时返回新增的 `ErrPoolFull`，**不再静默超限** |
| 计数 | `Status.PoolFull`（`ivan status` 的 runner 行末尾 `pool_full=N`） |
| 日志 | `Run` 里 `ErrPoolFull` 与 `ErrQueueFull` 同走 `busy` 分支，不计入 `error` |
| 回收 | `evictLocked` 统一改判 `idleLocked()`，`reap`（闲置回收）与 `acquire`（腾位置）共用同一口径 |

**测试**（`runner/pool_limit_test.go`，变异复验三处全部变红）：

- `TestPoolFullRejectsNewSession`：`max_agents=1`，唯一实例卡在回合里时新会话必须返回 `ErrPoolFull`、池大小仍为 1、`pool_full=1`（变异：恢复"淘汰失败也照插" → 报「满池应返回 ErrPoolFull，实际 <nil>」）。
- `TestPoolDoesNotEvictInstanceWithQueuedWork`：A 有排队消息、B 在跑时第三个会话进不来，A 不得被淘汰。
- `TestPoolIdleCheckConsidersQueue`：直接构造「锁空闲 + worker 在 + 队列非空」的状态，断言 `idleLocked()` 为假（变异：只判 `TryLock` → 报「带排队消息（worker 在跑）的实例不应被判为空闲」）。这条是必须的——靠真实回合卡住来验证时 `TryLock` 就先失败了，走不到队列判定。
- `TestReapSkipsInstanceWithQueuedWork`：闲置回收同样不能动带排队任务的实例（变异：`reap` 改回只判锁 → 报「带排队消息的实例不应被闲置回收，实际回收 1 个」）。
- `TestPoolEvictsIdleWithWorkerFlagCleared`：反向条件，回合结束、worker 退出、队列为空的实例可被淘汰腾位。

**行为变化（部署需注意）**：`max_agents`（默认 8）从"软上限"变成**硬上限**。并发活跃会话超过该值时，新会话的消息会被丢弃并回 `busy`（`ErrPoolFull`），而不是继续建实例。多来源并发较大（如多个外部服务同时 `/request`）时应调高它。

## 13 会话轮换 `ivan sessions`（2026-11-02）

**动机**：升级部署后，某个会话键可能带着升级前的旧上下文（旧认知、过期结论）。此前只能靠停机、手改 `state.json`、再起服务——三个硬伤：停机期间 QQ 断连消息丢失；`state.json` 是 daemon 内存的镜像，运行中手改会被下一次写入覆盖；还得人肉知道 `memory/<slug>.md`、`agents/<slug>/`、`workspaces/<workspaceID>/` 三处内部布局。改成一条在线控制指令。

**语义**：把该会话键的 agent **推进到干净的新会话**，**旧的一切原样保留**（不删文件、不删映射历史文件、不归档）。

- 调用库侧 `agent.NewSession()`：清 history / stats / prompt，`store.rotate()` 生成新会话 id；旧 `.jsonl` 文件**不动、不删**，只是不再往里写。
- 与 `next_session` 的区别：`next_session` 带摘要交接（新会话从摘要起步），`ivan sessions new` **不带任何上下文**，就是全新开始。
- **只处理池内有实例的键**：池内没有实例说明当前没有 agent 持着旧会话状态，下一条消息自然建实例、自然读不到映射、自然从干净会话开始——这条路径本来就是对的，因此不动 `state.json`，如实回一句"无需轮换"即可。

| 池内状态 | 动作 |
|---|---|
| 无实例 | 不轮换、不改映射，回 `Reason`（下一条消息自然开新会话） |
| 空闲（`idleLocked()`） | `ag.NewSession()` → 立即 `State.Set` 写回新 id → 记 `session_rotated` 事件与人读日志 |
| 在跑 / 有排队 | 拒绝，提示先 `ivan cancel` 或等回合结束（不在回合中途换会话） |

**命令**：

```
ivan sessions [list] [--json]     列出会话键（映射 id、池内状态、工作区）；daemon 未跑时读 state.json 回退
ivan sessions new <会话键>         轮换该会话（需 daemon 运行）
```

`list` 的状态列：`running` / `queued` / `idle`（池内）/ `-`（仅映射）。

**实现**：`runner/session_rotate.go`（`Sessions()` 合并 state 与池快照、`RotateSession()`）、`channel/cli`（`sessions/list`、`sessions/new` 两个 op）、`daemon.Control` 两个分支、`commands.go`（`cmdSessions`）。

**测试**：`runner/session_rotate_test.go`（列表合并与升序、无实例为 no-op 且映射不变、轮换切新 id 且**旧文件字节不变**、轮换后新会话不带旧回合内容、回合在跑时拒绝、空键拒绝）、`daemon/sessions_test.go`（socket 往返 list→new→list 显示新 id、未知键 no-op、空键报错）。

**变异复验 4 处全部准确变红**：无实例时也标记为已轮换、不写回映射、不调 `NewSession`（旧上下文残留）、跳过忙碌检查。

**顺带修掉的既有竞态**：`channel/cli` 的 `accept()` 在 goroutine 内 `wg.Add(1)`，与 `Stop()` 的 `wg.Wait()` 构成数据竞争（`go test -race -count=30` 在**未改动**的 HEAD 上同样复现）。修法：`Start` 在启动 goroutine **之前**持锁 `wg.Add(1)`，`accept()` 改为 `defer s.wg.Done()`。

## 14 交接迁移：建议档钩子 + 强制档 `ForceHandoff`（2026-11-26；2026-11-27 再次调整，现行形态见 §15）

P4 的两档阈值原实现是"回合结束后 `AppendNotice` + `Continue` 一轮"：建议档白花一次请求，强制档指望模型照做（不照做就只能停）。库侧补齐生命周期钩子（`agent.WithHooks`）、钩子 ctx 携带实例（`agent.FromContext`）与外部强制复位（`agent.ForceHandoff`）后，ivan 侧改为两条各归其位的路，细节见 `docs/handoff.md`：

1. **建议档 = `BeforeRequestHook`**（`runner/handoffhint.go`，每会话实例一个）。钩子在一次入站消息的推进过程内 `arm`/`disarm`，`fired` 保证只注入一次，会话边界清 `fired`；判据 `max(ContextTokens, Est)`，暂停闸门在钩子内（跳过并记一次 `paused` 事件）。**注入落在当回合的请求里，不再额外发一轮**。
2. **强制档 = 回合间隙 `ForceHandoff`**（`runner/handoffforce.go`，不走钩子）。摘要指令由 ivan 给（库零文案），复位成功后按 `auto_continue` 决定是否续跑；失败即停（`handoff_forced`，会话与文件零变化）；用局部 `justReset` 保证"复位完仍超阈值就停"，不设次数配额、不加新配置。
3. **口径收敛**：删掉 `task.pressure()`/`levelTokens()`/`forcedStop()`/`handoffForceNotice` 与 `hinted`/`forced` 局部标志（由钩子与 `justReset` 承担）；`handoff_force` 语义变为"强制复位成功"，`handoff_forced` 变为"复位失败/复位后仍超阈值而停"；一次轮转只发一条事实事件（模型路径 `handoff`、强制路径 `handoff_force`）。
4. **预算**：摘要请求的用量不记入 `max_tokens_per_task`/`max_tokens_per_day`（库不计 `Stats()`，ivan 也不估算），靠"一次推进至多一次 + 调用前过预算闸门"控制。
5. **测试**：`runner/p4_test.go` 8 例改写（阈值改成 100000/200000 大数 + 假 LLM 报 `prompt_tokens`，避开 system prompt 估算量），覆盖回合内注入/一次推进一次/未达阈/暂停跳过/强制复位（含摘要请求不带工具与 `TokensToday` 不含摘要用量）/复位后续跑/摘要失败停且不轮转/建议→强制升级/复位后仍超阈值的诊断。`go build/vet ./...`、`gofmt -l`、`go test ./...`、`go test -race ./runner/`、`go test ./probe/ -v` 全绿。

## 15 交接最终形态：回合内辅助提示 + 回合末下令 + 强制复位（2026-11-27）

真实模型实测暴露两件事：回合内提示被无视（模型带着提示又跑 16 次工具轮、`handoffs=0`），而只保留回合末下令时判定又太晚（单回合能涨到 107K 才被问一次）。于是把两者叠起来，细节见 `docs/handoff.md`：

1. **回合内辅助提示**（`BeforeRequest` 钩子，建议语气）——早发现，模型可先把手上这步做完；实测两局里模型收到提示后就自主交接了。
2. **回合末下令**（`task.run` 出口，命令语气）——回合结束仍达阈值就写一条"现在开始交接"的指令并直接开一回合；实测从未触发，是纯粹的兜底。
3. **强制复位**（`ForceHandoff`）不动，仍是最后一道。
4. **计数三分**：`Status.Hinted`（提醒）/ `Directives`（下令）/ `Forced`（runner 自己复位），`ivan status` 的 runner 行印 `hints=/directives=/forced=`；事件对应 `handoff_hint`/`handoff_directive`/`handoff_force`。旧实现只有一个 `Hinted`，说不清"提示过"到底发生了哪种。
5. **system prompt 明说不用自查用量**（"上下文用量不用自己查，接近上限会自动提醒"）——旧 prompt 下模型会反复调内置 `agent_custom` 查 `usage`，既费 token 又改变不了判定。
6. **测试**：`TestHintInsideTurnThenDirective`（两段都给）、`TestHandoffDirectiveAtTurnEnd`（单请求回合只下令）、`TestHandoffDirectiveOncePerDispatch`（两回合都不交接只下令一次）、`TestForceSkipsHintAndDirective`（超强制档时两处提示都不发）；其余沿用。`go build/vet ./...`、`gofmt -l`、`go test ./...`、`go test -race ./runner/`、`go test ./probe/` 全绿，两局真实模型实测（`auto_continue` 关/开各一局）结论见 `docs/handoff.md` §11.5。
