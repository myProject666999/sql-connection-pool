# sql-connection-pool

一个通用的、工厂驱动的 Go 数据库连接池（Go 1.27，仅依赖标准库）。
池本身不绑定任何数据库驱动：调用方提供连接工厂与满足 `Close/Ping`
的连接实现，即可在完全离线的环境下使用和测试。

特性：

- `MaxOpen / MaxIdle / MaxLifetime / IdleTimeout / LeakThreshold` 全部可配，
  时间来源通过 `Clock` 注入，测试可用假时钟逐秒验收。
- `Get(ctx, label)` 返回租约；`Lease.Release()` 归还（重复归还返回
  `ErrAlreadyReleased` 且对池无影响），`Lease.MarkBad()` 标记坏连接，
  归还时关闭而非复用。
- 最近归还的空闲连接优先（LIFO）；取出前先判过期（含 `IdleTimeout` /
  `MaxLifetime` 的包含边界），再 Ping，失败即关闭并取下一条。
- `MaxOpen` 上限 + FIFO 等待队列；上下文取消即离队并返回 ctx 错误；
  归还时健康连接可直交队首，关闭连接后名额由队首自行工厂新建，
  工厂失败则错误下发并把名额让给下一位。
- 池不启动后台协程；过期回收与泄漏扫描都由 `Sweep()` 完成，
  线上由调用方定时器驱动。`Leaks() / LeakedTotal() / Stats()` 提供
  可观测性；`Close()` 关闭空闲连接、失败等待者，借出连接归还时关闭。

## 快速使用

```go
type myConn struct{ /* 你的驱动连接 */ }

func (c *myConn) Close() error { return nil }
func (c *myConn) Ping() error  { return nil }

cfg := pool.Config{
    MaxOpen:       20,
    MaxIdle:       5,
    MaxLifetime:   30 * time.Minute,
    IdleTimeout:   5 * time.Minute,
    LeakThreshold: 30 * time.Second,
}
p := pool.NewPool(cfg, func() (pool.Conn, error) {
    return &myConn{}, nil // 实际项目里在这里打开真实驱动连接
}, nil) // nil => time.Now；测试中传入假时钟的 Now

// 调用方定时器驱动回收与泄漏扫描
go func() {
    t := time.NewTicker(10 * time.Second)
    defer t.Stop()
    for range t.C {
        p.Sweep()
        for _, leak := range p.Leaks() {
            log.Printf("leaked lease: label=%s held=%s", leak.Label, leak.Held)
        }
    }
}()

l, err := p.Get(ctx, "order-service")
if err != nil {
    return err
}
defer l.Release()
if err := l.Conn().Ping(); err != nil {
    l.MarkBad()
    return err
}
// ... 使用 l.Conn() 执行业务
```

## 测试

```bash
go test ./...                  # 四个验收例 + 契约测试 + 20 协程压力测试
go test -race -count=1 ./...   # 竞态检测
go test -run TestExample -v    # 仅运行题目四个示例的逐条验收
```

四个示例与压力测试均使用测试自控的假时钟/内存假连接，不需要任何数据库。
设计边界（尤其是坏连接与过期连接的判定理由）见 [DESIGN.md](DESIGN.md)。
