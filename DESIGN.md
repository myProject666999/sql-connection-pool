# 通用数据库连接池设计说明

模块：`sql-connection-pool`（Go 1.27，仅依赖标准库）。

本文件说明池的状态模型、关键流程，以及任务特别要求写清楚的一件事：
**坏连接与过期连接的判定边界为什么这样定**。所有行为都由离线测试
（`acceptance_test.go`、`stress_test.go`）在假时钟和内存假连接上验证，
不依赖任何真实数据库。

## 1. 交付物与 API 概览

| 文件 | 内容 |
|---|---|
| `pool.go` | `Pool`、`Config`、`Conn`、`Factory`、`Clock`、`Lease`、`Stats`、`LeakInfo` 与全部状态机 |
| `acceptance_test.go` | 例一~例四的逐条验收，以及双归还、Close、工厂失败传递、FIFO 直交、Sweep 回收等契约测试 |
| `stress_test.go` | 20 协程并发压力测试（含坏标记组与上下文取消组） |
| `DESIGN.md` | 本设计说明 |

对外接口刻意压到最小：

```go
type Conn interface {
    Close() error
    Ping() error
}

type Factory func() (Conn, error)
type Clock func() time.Time // 传 nil 则用 time.Now

type Config struct {
    MaxOpen       int
    MaxIdle       int
    MaxLifetime   time.Duration // 从创建起算的最大年龄
    IdleTimeout   time.Duration // 从上次归还起算的最大空闲时长
    LeakThreshold time.Duration // 持有超过该时长记为泄漏
}

p := pool.NewPool(cfg, factory, clock.Now) // 另有别名 pool.New
l, err := p.Get(ctx, "report-job")         // 借用，返回租约
l.Conn()        // 调用方真正使用的连接
l.MarkBad()     // 使用中出现网络错误：归还时必须关闭
l.Release()     // 归还；第二次返回 pool.ErrAlreadyReleased
p.Sweep()       // 回收过期空闲连接 + 泄漏扫描（无后台协程，由外部定时器驱动）
p.Leaks()       // []LeakInfo{{Label, Held}}：当前仍未归还且已记泄漏的租约
p.LeakedTotal() // 按租约计数的累计泄漏数（单调不减）
p.Stats()       // Open/Idle/Leased/Waiting + CreatedTotal/ClosedTotal/LeakedTotal
p.Close()       // 关闭全部空闲连接、失败所有等待者；借出连接归还时关闭
```

两个哨兵错误：`ErrAlreadyReleased`（同一租约第二次归还）、
`ErrPoolClosed`（Close 后 Get、以及 Close 时仍在队列中的等待者）。

## 2. 状态模型与不变量

池的全部可变状态由一把 `sync.Mutex` 保护：

- `entries map[*connEntry]struct{}`：池当前拥有的全部物理连接，是 `Stats.Open` 的权威来源。
- `idle []*connEntry`：空闲区，**切片尾部是最近归还的连接**，Get 从尾部弹（LIFO）。
- `leased map[*Lease]*connEntry`：未归还的租约 → 连接。
- `waiters []*waiter`：等待队列，头部为队首，严格 FIFO。
- `creating int`：正在执行工厂调用、已预留 `MaxOpen` 名额的数量。
- 计数器 `createdTotal / closedTotal / leakedTotal` 与 `leakMarked` 集合。

核心容量不变量（每次释放锁的边界都成立）：

```
len(entries) + creating <= MaxOpen
```

- 直接新建前先在锁内检查 `len(entries)+creating < MaxOpen`，随后 `creating++`
  把名额预留到工厂调用结束；工厂失败时 `creating--`，名额原样释放，
  错误**原样**返回给调用方（不包装）。
- 关闭一条连接时先把它从 `entries` 删除并 `closedTotal++`；若队列非空，
  紧接着给队首发放一个 `create` 授权并 `creating++`——删一个、留一个，
  总和不变，名额精确地属于队首。

由此得到压力测试末尾校验的会计恒等式（静默期、无 Close 竞争时）：

```
CreatedTotal == ClosedTotal + Open
```

每个成功的工厂调用恰好产生一次 `CreatedTotal`；每条被池关闭的连接恰好
产生一次 `ClosedTotal` 并从 `entries` 移除。`discardEntryLocked` 对
entry 做幂等删除，保证一条连接不会被重复计数关闭。

## 3. Get 的完整流程与判定顺序

`Get(ctx, label)` 分三个阶段，全部状态决策在锁内完成，而 **Ping、工厂、
Close 这些可能阻塞的 I/O 都在锁外执行**，避免一条慢连接卡住所有
Get/Release/Sweep/Stats：

1. **空闲区 LIFO 取用**。从尾部取最近归还的连接：
   1. 先做时间过期判定（纯时钟比较，最便宜、最确定）；过期则关闭、
      `ClosedTotal++`，继续取下一条；
   2. 未过期才在锁外执行 `Ping()`；Ping 失败则关闭并继续取下一条；
   3. Ping 成功（且期间池未被 Close）才把 entry 挂到新租约上返回。
2. **无可用空闲连接且有名额**：锁内预留名额 → 锁外调工厂 → 锁内登记。
   工厂错误原样返回；成功则计入 `CreatedTotal` 并返回租约。
3. **已达上限**：创建 `waiter`（带容量 1 的 buffered channel）追加到 FIFO
   队列，解锁后等待。等待结果有三种提交：
   - `lease`：归还方把一条健康连接**直交**给该等待者（连接编号不变）；
   - `create`：该等待者自己调用工厂新建；失败时它拿到工厂错误，
     并由 `handleDecision` 把腾出的名额再授予下一位队首；
   - `err=ErrPoolClosed`：Close 广播的终止结果。

### 取消与移交的竞争是线性化的

等待者同时 select 结果通道与 `ctx.Done()`。关键在 `waiter.settled` 标志：
所有移交/授权都在 `Pool.mu` 临界区内先置 `settled=true` 再向 buffered
通道发消息。若取消分支先拿到锁且发现 `settled==false`，就把自己从队列
删除并返回 `ctx.Err()`；若移交已提交，取消分支会看到 `settled==true`
并仍然消费已提交的决定。也就是说：**取消只有在“尚未轮到你”时才生效；
一旦名额/连接已经判定给你，取消不会让池里多出一个无人认领的连接**。
调度中已取消但 goroutine 还没来得及摘队的等待者，也会被队首弹出逻辑
用 `ctx.Err()!=nil` 跳过并移除。

## 4. 归还（Release）状态机

`Lease.Release` 先用租约自己的 `mu` 把 `released` 置位：第二次调用直接
返回 `ErrAlreadyReleased`，**完全不触碰池状态**；并发的多个 Release 也
只有一个赢家真正执行归还（见 `TestConcurrentDoubleReleaseExactlyOneWinner`）。

进入池的临界区后，按以下顺序判定：

1. `p.closed` —— 池已关闭：关闭该连接（仍借出的连接在归还时关闭，符合 Close 语义）。
2. `bad == true` —— 调用方 `MarkBad` 过：关闭。
3. 年龄达到 `MaxLifetime` —— 关闭。
4. 否则连接健康且未超寿命：
   - 队列里有**存活**等待者：连接直接交给队首（新建租约、记当前时刻为
     持有起点、发 `lease` 决定），不经过工厂、不 Ping、编号不变；
   - 没有等待者且 `len(idle) < MaxIdle`：记下 `idleSince = now` 放入
     空闲区尾部；
   - 否则（空闲区已满或 `MaxIdle=0`）：关闭。
5. 只要本次走了“关闭连接”分支且队列非空，就调用 `grantCreateToHeadLocked`
   把释放出的名额给队首，由队首的 Get 调用自己执行工厂。

注意第 4 步直交与第 5 步“关闭后让队首新建”对应题目规则的两条不同路径，
例三恰好各覆盖一次：坏租约归还 → 关闭 → 甲新建编号 4；正常租约归还 →
丙直交编号 2。

## 5. Sweep、泄漏检测与 Close

**Sweep 是池唯一的周期性维护入口，池自身不启动任何 goroutine。**
线上由调用方的定时器（如 `time.Ticker`）驱动，测试直接调用。Sweep 做两件事：

- 回收空闲区中已达 `IdleTimeout` 或 `MaxLifetime` 的连接（判定与 Get
  取空闲连接时完全相同的 `isIdleExpired`），锁内摘账、锁外 Close；
- 遍历 `leased`，对持有时长 `now - lease.born >= LeakThreshold` 的租约
  标记泄漏：用 `leakMarked` 集合保证**同一租约扫描多次只 `LeakedTotal++`
  一次**。`Leaks()` 返回当前仍在 `leased` 且已标记的租约，含标签与实时
  持有时长，按标签排序保证输出确定。

泄漏租约**不会被强行收回**：它仍在 `leased` 中、仍占着 `entries` 名额。
归还时 `returnLease` 删除 `leased` 与 `leakMarked` 中的记录，于是它从
`Leaks()` 消失，但 `LeakedTotal` 作为累计计数保持不变——这正是例四的
时间线（t=39 未泄漏；t=40 恰好 30s 入列、总数 1；t=70 重复扫描不增加；
t=75 report 归还后列表为空、总数仍 1；cart 在 t=79 仅持有 29s 不记录）。

`Close` 在锁内置 `closed`、立即关闭全部空闲连接并对所有队列等待者发送
`ErrPoolClosed`、清空队列；之后的 Get 在入口即返回 `ErrPoolClosed`。
Close 幂等。正在执行的工厂/Ping 不被等待：工厂返回后若发现池已关闭，
新连接会被立即记账并关闭，Get 仍返回 `ErrPoolClosed`（有确定性测试
`TestCloseDuringInFlightFactory` 覆盖）。

## 6. 坏连接与过期连接的判定边界：为什么这样定

这是本设计的核心取舍。池面对两类本质不同的“不可再用”信号，边界必须
**确定、可复现、与测试时间轴严格对齐**。

### 6.1 坏连接：以调用方观测到的错误为唯一权威，按租约粘性判定

- **信号来源是使用方，而不是池的猜测。** 一条连接在执行业务请求时出现
  网络错误（写失败、读超时、连接重置、协议帧错位），调用方最清楚这条
  连接上发生过什么：事务可能处于未知状态、可能有未读完的响应、
  TCP 可能已是半开。池只看到 `Close/Ping` 两个方法，无法重建这些事实。
  因此 `MarkBad` 是一个**显式的、粘性的“此连接状态不可信”声明**：
  一旦标记，归还时无条件关闭，既不进空闲区也不直交等待者；后续任何
  Ping 成功都不能撤销它。
- **为什么坏连接在归还点关闭，而不是等 Get 时 Ping 失败再关？**
  因为错误发生在“持有期间”，此时连接可能已经被污染（例如事务回滚未
  确认、会话变量残留）。把它放回池中再靠下次借用时的 Ping 兜底，会让
  一条可疑连接先进入空闲区、甚至在 LIFO/队列移交中被直接交给另一个
  调用方（直交路径按规则不做 Ping）。在归还边界直接退役，是把污染
  限制在当前租约内的最便宜做法。`MarkBad` 不返回错误、不在调用时关闭
  连接，也是为了让调用方在自己的错误处理路径里统一决定何时结束请求，
  池只在 `Release` 这一个收敛点执行关闭与记账。
- **边界条件是“被标记即为坏”，没有时间/次数阈值。** 坏不是年龄概念，
  一次网络错误就足以否定复用资格；因此不存在“坏到什么程度才算坏”的
  模糊地带，也不需要后台探活来翻案。

### 6.2 过期连接：纯时间启发式，阈值边界一律包含（`>=`）

过期是池对“连接可能已被对端/中间件断开或理应轮换”的**时间预测**，
不是错误证据，所以它可以、也应该用确定性的时钟比较来判定。

- **两个时间锚点，各管一种风险：**
  - `createdAt`（工厂创建时刻，固定不变）→ 判 `MaxLifetime`。
    它衡量连接的**累计年龄**。数据库/代理（MySQL `wait_timeout`、
    各类连接代理、云数据库）常会强制关闭长连接；凭证轮换、服务端
    状态老化也都与总年龄相关。题目明确“年龄从创建起算，归还并不会让
    它重新计时”，代码中 `createdAt` 只在 `registerCreatedLocked` 赋值
    一次，park/borrow/handoff 都不修改它。例一的编号 4 在 t=25 创建、
    t=84 归还时年龄 59s 安全入库，t=85 再借时年龄**刚好 60s** 即关闭。
  - `idleSince`（每次归还进空闲区时刷新）→ 判 `IdleTimeout`。
    它衡量“这条连接多久没被使用”。空闲连接最容易撞上服务端的空闲
    超时断连，所以超时应从**最后一次使用结束**（归还时刻）起算，而
    不是从创建起算。例一编号 1 在 t=5 归还、t=25 被借时恰好空闲
    20s（=IdleTimeout）即关闭。
- **边界取包含端点 `t >= deadline`（代码写作 `!t.Before(deadline)`）。**
  题目用“达到”“刚好”描述边界：空闲 20 秒整、年龄 60 秒整、持有 30 秒整
  都算命中。若写成严格 `>`，这些整点用例会在边界上多活一个周期，
  而且真实系统里“刚好到阈值”的连接正是最该被换掉的一批（它与服务端
  超时赛跑）。包含边界让假时钟测试可以逐秒精确断言，也消除了
  off-by-one。
- **判定顺序：先过期、后 Ping。** 时间比较是纯内存运算且结论确定；
  Ping 是一次可能阻塞的网络往返。对已过期连接再 Ping 既浪费一次往返，
  也可能出现“Ping 恰好成功但连接马上被服务端关闭”的窗口。先按时间
  退役、只对未过期连接做 Ping，把两道防线分工清楚：**时间边界负责
  “按规则该换”，Ping 负责“看起来还新鲜但实际已死”**（例二的编号 2：
  刚归还、时间上完全新鲜，但 Ping 失败，仍被关闭并跳过）。
- **Get 路径的过期判定覆盖两个条件，Release 路径只判 MaxLifetime。**
  归还那一刻 `idleSince` 被置为当前时刻，空闲时长为 0，`IdleTimeout`
  不可能命中；题目给归还的关闭条件也只有“池关闭 / 坏 / 年龄达
  MaxLifetime”三项。若在归还时复用带旧 `idleSince` 的通用过期函数，
  会把“上一段空闲时间 + 本次持有时长”错误地累加成空闲超时——代码里
  因此专门区分 `isIdleExpired`（空闲区/Get/Sweep 用，含两个条件）与
  `isLifetimeExpired`（归还用，只看创建年龄），并在租约借出时把
  `idleSince` 清零，避免旧锚点泄漏。
- **Sweep 只按时间回收、不做 Ping。** Sweep 的职责是把“长时间没人借、
  已过时间边界”的空闲连接批量清掉以控制资源；一条空闲连接是否真的
  活着，留给下一次 Get 的借用前 Ping 兜底。若 Sweep 也 Ping，就会在
  没有借用需求时制造额外流量和锁外并发面，且与“取出前再 Ping”的
   lazy 校验重复。两道机制是互补的：Get 时的判定保证正确性（绝不把
  已知过期/Ping 失败的连接交出去），Sweep 保证资源及时回收
  （不依赖下一次借用才清理）。

### 6.3 泄漏阈值是“观测边界”，不是“回收边界”

`LeakThreshold` 同样用包含边界（`held >= threshold`），但它触发的动作
只是 `Leaks()` 可见 + `LeakedTotal` 计数。原因是泄漏租约代表一个
**可能仍在正常执行的请求**（大促里慢查询、长事务、异常分支未归还）：
池若强行 `Close` 它持有的连接，会直接杀死业务请求、破坏事务，比连接
被占用更糟。连接数从 40 涨到 400 的事故根因是“借了不还且池毫无
反应”，本设计的回应是：让每一笔持有都有标签、有计时、可被 Sweep
发现和上报，同时用 `MaxOpen` + FIFO 队列 + 取消离队把容量变成硬边界，
让泄漏只能占住它那一个名额而不能无限放大连接数。线上调用方的定时器
Sweep 后，应配合告警/日志把 `Leaks()` 的标签和持有时长接入监控。

## 7. 并发模型与“无后台协程”

- 池内**不创建任何 goroutine**：没有看门狗、没有定时回收线程。
  所有周期性工作都是 `Sweep()` 这个普通方法，由调用方的定时器驱动；
  测试里直接调用或用测试自己的 ticker 驱动（压力测试中那个 Sweep
  goroutine 和监控 goroutine 是**测试夹具**，不是池的一部分）。
- 一把互斥锁保护全部状态；通道只用于“队列等待者 ↔ 归还/Close 方”的
  一次性决定投递。等待者通道统一 `cap=1`，投递永不阻塞，避免归还方
  因等待者尚未调度而卡住。
- 锁内只做记账与状态切换；`Conn.Ping`、`Factory`、`Conn.Close` 全部
  在锁外执行（关闭操作先在锁内摘账、收集连接，解锁后统一 Close）。
- `Lease` 有自己的 `mu` 保护 `released/bad`，与池锁无嵌套反向
  （Release 先取租约锁、释放后再取池锁；MarkBad 只取租约锁），
  不存在锁顺序环。
- 全部代码在 `go test -race` 下通过，并发敏感测试重复 5~10 次无抖动。

## 8. 测试如何覆盖题目验收

时间全部由 `sppFakeClock`（起点 `time.Unix(0,0)`，单位秒，`Advance`
推进）控制；连接与工厂是内存假实现（记录编号、Ping 次数/失败、Close
次数与关闭标志），因此四个例子的每一个数字都能精确断言：

- `TestExample1_...`：完整复现 t=0 借 1/2/3 → t=5/6/7 归还后
  `Open=1 Idle=1 Created=3 Closed=2`；t=25 编号 1 恰空闲 20s 被关、
  新建 4（`Created=4 Closed=3`）；t=84 归还 4 时年龄断言为 59s；
  t=85 年龄恰 60s 关闭、新建 5（`Created=5 Closed=4`）。
- `TestExample2_...`：空闲区放入 1、2 且 2 的 Ping 失败；断言 Get
  返回编号 1、编号 2 被 Close、`ClosedTotal=1`——若实现成 FIFO 先取
  编号 1，编号 2 不会被关闭，该断言必失败。
- `TestExample3_...`：用 `Stats().Waiting` 逐档同步甲乙丙入队顺序
  （1→2→3）；取消乙并断言收到 `context.Canceled`、等待数回 2；
  坏租约归还后断言甲拿到**新建编号 4**、编号 1 已关闭；正常归还
  另一租约后断言丙直交**编号 2 不变**、`Waiting=0 Idle=0`。
- `TestExample4_...`：按时间戳顺序复现 t=10 借 report、t=39/40/70
  扫描、t=50 借 cart、t=75 还 report、t=79 扫描 cart 持 29s、
  随后还 cart；逐点断言 `Leaks()` 的标签/时长/条数与
  `LeakedTotal` 的单调性。
- 压力测试 `TestStress_TwentyGoroutines`：20 协程 × 120 轮；
  8 个混合 churner（其中 4 个隔轮 MarkBad）、6 个健康 churner、
  6 个带 200~550µs 超时上下文的取消组；另有监控协程持续采样
  `Open`，测试自带 Sweep ticker。结束后断言 `Open<=MaxOpen`、
  `Leased=0`、`Waiting=0`、`Created==Closed+Open`，并断言压力过程中
  确实发生了坏归还与上下文取消（单次运行日志中两类事件都达数百次，
  监控到的峰值 `Open` 恰为 4，即 MaxOpen）；Close 后恒等式进一步
  收敛为 `Created==Closed`。
- 其余契约测试：并发双归还恰一个赢家、Close 失败等待者与后续 Get、
  工厂错误原样返回且可恢复、等待者工厂失败名额传给下一位、
  三等待者 FIFO 连续直交编号不变、Sweep 在恰好 IdleTimeout 回收、
  Close 与在途工厂竞争等。

运行方式：

```bash
go test ./...                 # 全部离线测试
go test -race -count=1 ./... # 竞态检测
go test -run TestExample -v   # 只看四个验收例
```

## 9. 线上接入建议（本模块之外）

- 用一个 `time.Ticker` 周期调用 `p.Sweep()`，周期可取
  `min(IdleTimeout, LeakThreshold)/2` 量级，保证边界时刻附近被及时
  处理；Sweep 本身是普通方法，调用方也可在监控告警流程中顺带驱动。
- `IdleTimeout` 应设置为**小于**数据库/代理侧的空闲断连时间（留足
  网络与调度余量），`MaxLifetime` 应小于服务端强制连接寿命并与凭证
  轮换周期协调。
- 业务代码统一 `l, err := p.Get(ctx, label); defer l.Release()`，
  在请求遇到网络错误时 `l.MarkBad()`；`label` 用接口名/任务名/
  trace 名，便于 `Leaks()` 告警定位（如 `report-job`）。
- `MaxOpen` 应按数据库承载与实例数规划；队列等待时间建议配合调用方
  ctx 超时与 `Stats().Waiting` 监控，避免大促时请求无限排队。

## 10. 设计取舍小结

- 只依赖调用方工厂与最小 `Conn` 接口，使池可在完全离线环境下被
  完整验收，也不绑定任何具体驱动。
- 时间判定全部走注入时钟且阈值用包含边界，行为逐秒可复现。
- 正确性优先的串行状态机 + 锁外 I/O：状态转移简单到可逐行核对，
  同时不让 Ping/工厂/Close 阻塞池的其他操作。
- 泄漏只观测、不强收；容量靠 `MaxOpen` 与 FIFO 队列硬约束——
  这正是对“借了不还导致连接数雪崩”这一事故的直接回应：
  每笔借出可追踪、过期与坏连接有明确退役边界、名额会计严格守恒。
