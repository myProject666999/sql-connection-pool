package pool_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"sql-connection-pool"
)

// ---------------------------------------------------------------------------
// Offline doubles: a controllable clock and a scriptable in-memory connection.
// All names carry the spp prefix so they cannot collide with harness-supplied
// test files if the module is later augmented.
// ---------------------------------------------------------------------------

type sppFakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newSppFakeClock() *sppFakeClock {
	// Acceptance time starts at 0 seconds.
	return &sppFakeClock{t: time.Unix(0, 0).UTC()}
}

func (c *sppFakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *sppFakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

type sppFakeConn struct {
	id        int
	born      time.Time
	pingErr   error
	pingCalls atomic.Int64
	closeCnt  atomic.Int64
	closed    atomic.Bool
}

func newSppFakeConn(id int) *sppFakeConn { return &sppFakeConn{id: id, born: time.Unix(0, 0)} }

func (c *sppFakeConn) Ping() error {
	c.pingCalls.Add(1)
	return c.pingErr
}

func (c *sppFakeConn) Close() error {
	c.closeCnt.Add(1)
	c.closed.Store(true)
	return nil
}

func (c *sppFakeConn) isClosed() bool { return c.closed.Load() }

type sppFakeFactory struct {
	mu    sync.Mutex
	conns []*sppFakeConn
	calls atomic.Int64
	now   func() time.Time
}

func newSppFakeFactory() *sppFakeFactory {
	return &sppFakeFactory{now: time.Now}
}

// New implements pool.Factory. Connection ids follow successful creation
// order, matching the 编号 1..N in the worked examples.
func (f *sppFakeFactory) New() (pool.Conn, error) {
	n := int(f.calls.Add(1))
	now := f.now
	if now == nil {
		now = time.Now
	}
	c := &sppFakeConn{id: n, born: now()}
	f.mu.Lock()
	f.conns = append(f.conns, c)
	f.mu.Unlock()
	return c, nil
}

func (f *sppFakeFactory) conn(id int) *sppFakeConn {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.conns {
		if c.id == id {
			return c
		}
	}
	return nil
}

var sppErrFactory = errors.New("spp: factory boom")

// ---------------------------------------------------------------------------
// Test helpers
// ---------------------------------------------------------------------------

func sppMustGet(t *testing.T, p *pool.Pool, ctx context.Context, label string) *pool.Lease {
	t.Helper()
	l, err := p.Get(ctx, label)
	if err != nil {
		t.Fatalf("Get(%q) unexpected error: %v", label, err)
	}
	return l
}

func sppWaitStats(t *testing.T, p *pool.Pool, want func(pool.Stats) bool, what string) pool.Stats {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var s pool.Stats
	for time.Now().Before(deadline) {
		s = p.Stats()
		if want(s) {
			return s
		}
		runtime.Gosched()
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("stats condition not reached: %s; last stats=%+v", what, p.Stats())
	return s
}

type sppGetResult struct {
	lease *pool.Lease
	err   error
}

func sppAsyncGet(p *pool.Pool, ctx context.Context, label string) <-chan sppGetResult {
	ch := make(chan sppGetResult, 1)
	go func() {
		l, err := p.Get(ctx, label)
		ch <- sppGetResult{lease: l, err: err}
	}()
	return ch
}

func sppRecv(t *testing.T, ch <-chan sppGetResult, what string) sppGetResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for Get result: %s", what)
		return sppGetResult{}
	}
}

func sppAssertStats(t *testing.T, got, want pool.Stats, fields ...string) {
	t.Helper()
	if got != want {
		t.Fatalf("stats mismatch:\n got=%+v\nwant=%+v (checked fields: %v)", got, want, fields)
	}
}

// ---------------------------------------------------------------------------
// 例一：时间边界 —— IdleTimeout 与 MaxLifetime 均为包含边界，年龄从创建起算
// ---------------------------------------------------------------------------

func TestExample1_IdleTimeoutAndMaxLifetimeBoundaries(t *testing.T) {
	clk := newSppFakeClock()
	f := newSppFakeFactory()
	f.now = clk.Now // fake connections record the same controlled timeline
	p := pool.NewPool(pool.Config{
		MaxOpen:       3,
		MaxIdle:       1,
		MaxLifetime:   60 * time.Second,
		IdleTimeout:   20 * time.Second,
		LeakThreshold: time.Hour,
	}, f.New, clk.Now)
	t.Cleanup(func() { _ = p.Close() })

	// 第 0 秒：借出三条连接，编号 1、2、3。
	l1 := sppMustGet(t, p, context.Background(), "c1")
	l2 := sppMustGet(t, p, context.Background(), "c2")
	l3 := sppMustGet(t, p, context.Background(), "c3")
	if id := l1.Conn().(*sppFakeConn).id; id != 1 {
		t.Fatalf("first conn id = %d, want 1", id)
	}

	// 第 5、6、7 秒依次归还。
	clk.Advance(5 * time.Second)
	if err := l1.Release(); err != nil {
		t.Fatal(err)
	}
	clk.Advance(1 * time.Second) // t=6
	if err := l2.Release(); err != nil {
		t.Fatal(err)
	}
	clk.Advance(1 * time.Second) // t=7
	if err := l3.Release(); err != nil {
		t.Fatal(err)
	}

	// 编号 1 留在空闲区；编号 2、3 因 MaxIdle=1 被关闭。
	if c1 := f.conn(1); c1.isClosed() {
		t.Fatal("conn 1 should remain idle, but it was closed")
	}
	if c2 := f.conn(2); !c2.isClosed() {
		t.Fatal("conn 2 should have been closed (MaxIdle=1 overflow)")
	}
	if c3 := f.conn(3); !c3.isClosed() {
		t.Fatal("conn 3 should have been closed (MaxIdle=1 overflow)")
	}
	s := p.Stats()
	sppAssertStats(t, s, pool.Stats{
		Open: 1, Idle: 1, Leased: 0, Waiting: 0,
		CreatedTotal: 3, ClosedTotal: 2, LeakedTotal: 0,
	}, "after returns at t=7")

	// 第 25 秒再借：编号 1 已空闲 20 秒，恰好达到 IdleTimeout，关闭后新建编号 4。
	clk.Advance(18 * time.Second) // t=25
	l4 := sppMustGet(t, p, context.Background(), "c4")
	if id := l4.Conn().(*sppFakeConn).id; id != 4 {
		t.Fatalf("conn at t=25 id = %d, want 4", id)
	}
	if !f.conn(1).isClosed() {
		t.Fatal("conn 1 should be closed at exactly IdleTimeout=20s")
	}
	s = p.Stats()
	if s.CreatedTotal != 4 || s.ClosedTotal != 3 || s.Open != 1 || s.Idle != 0 || s.Leased != 1 {
		t.Fatalf("stats after t=25 Get = %+v", s)
	}

	// 第 84 秒归还编号 4：年龄 59（< 60），进入空闲区。
	clk.Advance(59 * time.Second) // t=84
	if age := clk.Now().Sub(f.conn(4).born); age != 59*time.Second {
		t.Fatalf("conn 4 age at return = %v, want 59s", age)
	}
	if err := l4.Release(); err != nil {
		t.Fatal(err)
	}
	s = p.Stats()
	if s.Idle != 1 || s.Open != 1 || s.Leased != 0 {
		t.Fatalf("stats after t=84 return = %+v", s)
	}

	// 第 85 秒再借：年龄刚好 60，达到 MaxLifetime，关闭并新建编号 5。
	clk.Advance(1 * time.Second) // t=85
	l5 := sppMustGet(t, p, context.Background(), "c5")
	if id := l5.Conn().(*sppFakeConn).id; id != 5 {
		t.Fatalf("conn at t=85 id = %d, want 5", id)
	}
	if !f.conn(4).isClosed() {
		t.Fatal("conn 4 should be closed at exactly MaxLifetime=60s")
	}
	s = p.Stats()
	if s.CreatedTotal != 5 || s.ClosedTotal != 4 || s.Open != 1 {
		t.Fatalf("final stats = %+v, want Created=5 Closed=4 Open=1", s)
	}
	if err := l5.Release(); err != nil {
		t.Fatal(err)
	}
}

// ---------------------------------------------------------------------------
// 例二：LIFO 取最近归还的连接；Ping 失败的编号 2 被关闭并跳过，返回编号 1
// ---------------------------------------------------------------------------

func TestExample2_LIFOWithPingFailure(t *testing.T) {
	clk := newSppFakeClock()
	f := newSppFakeFactory()
	p := pool.NewPool(pool.Config{
		MaxOpen:     3,
		MaxIdle:     2,
		MaxLifetime: time.Hour,
		IdleTimeout: time.Hour,
	}, f.New, clk.Now)
	t.Cleanup(func() { _ = p.Close() })

	l1 := sppMustGet(t, p, context.Background(), "first")
	c1 := l1.Conn().(*sppFakeConn)
	l2 := sppMustGet(t, p, context.Background(), "second")
	c2 := l2.Conn().(*sppFakeConn)

	// 空闲区先后放入编号 1、编号 2（切片顺序 [1,2]，尾部即最近归还）。
	if err := l1.Release(); err != nil {
		t.Fatal(err)
	}
	if err := l2.Release(); err != nil {
		t.Fatal(err)
	}
	if got := p.Stats(); got.Idle != 2 {
		t.Fatalf("idle = %d, want 2", got.Idle)
	}

	// 编号 2 的 Ping 失败。
	c2.pingErr = errors.New("spp: ping failed")

	l3 := sppMustGet(t, p, context.Background(), "third")
	if got := l3.Conn().(*sppFakeConn); got != c1 {
		t.Fatalf("Get returned conn id %d, want conn 1 (LIFO skips dead newest)", got.id)
	}
	if c2.pingCalls.Load() != 1 {
		t.Fatalf("conn 2 ping calls = %d, want 1", c2.pingCalls.Load())
	}
	if !c2.isClosed() {
		t.Fatal("ping-failed conn 2 must be closed")
	}
	if c1.isClosed() {
		t.Fatal("healthy conn 1 must not be closed")
	}
	s := p.Stats()
	if s.ClosedTotal != 1 {
		t.Fatalf("ClosedTotal = %d, want 1", s.ClosedTotal)
	}
	if s.CreatedTotal != 2 || s.Open != 1 || s.Idle != 0 || s.Leased != 1 {
		t.Fatalf("stats after example2 Get = %+v", s)
	}
	if err := l3.Release(); err != nil {
		t.Fatal(err)
	}
}

// ---------------------------------------------------------------------------
// 例三：FIFO 等待队列、上下文取消离队、坏连接释放后队首新建、健康连接直交
// ---------------------------------------------------------------------------

func TestExample3_WaitQueueCancelAndHandoff(t *testing.T) {
	clk := newSppFakeClock()
	f := newSppFakeFactory()
	p := pool.NewPool(pool.Config{
		MaxOpen:       3,
		MaxIdle:       1,
		MaxLifetime:   time.Hour,
		IdleTimeout:   time.Hour,
		LeakThreshold: time.Hour,
	}, f.New, clk.Now)
	t.Cleanup(func() { _ = p.Close() })

	// 三个租约都在外，占满 MaxOpen=3。
	h1 := sppMustGet(t, p, context.Background(), "holder-1") // 编号 1
	h2 := sppMustGet(t, p, context.Background(), "holder-2") // 编号 2
	h3 := sppMustGet(t, p, context.Background(), "holder-3") // 编号 3

	// 甲、乙、丙按此顺序入队；用等待数逐档同步，保证队列顺序确定。
	chJia := sppAsyncGet(p, context.Background(), "jia")
	sppWaitStats(t, p, func(s pool.Stats) bool { return s.Waiting == 1 }, "jia enqueued")

	ctxYi, cancelYi := context.WithCancel(context.Background())
	defer cancelYi()
	chYi := sppAsyncGet(p, ctxYi, "yi")
	sppWaitStats(t, p, func(s pool.Stats) bool { return s.Waiting == 2 }, "yi enqueued")

	chBing := sppAsyncGet(p, context.Background(), "bing")
	sppWaitStats(t, p, func(s pool.Stats) bool { return s.Waiting == 3 }, "bing enqueued")

	// 乙的上下文取消：得到取消错误并离开队列。
	cancelYi()
	ryi := sppRecv(t, chYi, "yi")
	if !errors.Is(ryi.err, context.Canceled) {
		t.Fatalf("yi err = %v, want context.Canceled", ryi.err)
	}
	if ryi.lease != nil {
		t.Fatal("yi must not receive a lease after cancellation")
	}
	sppWaitStats(t, p, func(s pool.Stats) bool { return s.Waiting == 2 }, "yi left queue")

	// 归还一个标记为坏的租约（h1/编号1）：连接关闭，名额给队首甲，甲自行新建编号 4。
	h1.MarkBad()
	if err := h1.Release(); err != nil {
		t.Fatal(err)
	}
	rjia := sppRecv(t, chJia, "jia")
	if rjia.err != nil {
		t.Fatalf("jia Get error: %v", rjia.err)
	}
	if id := rjia.lease.Conn().(*sppFakeConn).id; id != 4 {
		t.Fatalf("jia got conn id %d, want newly created 4", id)
	}
	if !f.conn(1).isClosed() {
		t.Fatal("bad conn 1 must be closed on release")
	}
	sppWaitStats(t, p, func(s pool.Stats) bool { return s.Waiting == 1 }, "bing remains queued")
	if s := p.Stats(); s.CreatedTotal != 4 || s.ClosedTotal != 1 || s.Open != 3 || s.Leased != 3 {
		t.Fatalf("stats after jia served = %+v", s)
	}

	// 再正常归还另一个租约（h2/编号2）：丙直接拿到这条连接，编号不变。
	if err := h2.Release(); err != nil {
		t.Fatal(err)
	}
	rbing := sppRecv(t, chBing, "bing")
	if rbing.err != nil {
		t.Fatalf("bing Get error: %v", rbing.err)
	}
	if id := rbing.lease.Conn().(*sppFakeConn).id; id != 2 {
		t.Fatalf("bing got conn id %d, want direct handoff of conn 2", id)
	}
	sppWaitStats(t, p, func(s pool.Stats) bool { return s.Waiting == 0 && s.Idle == 0 },
		"queue drained and no idle")
	s := p.Stats()
	if s.Waiting != 0 || s.Idle != 0 || s.Leased != 3 || s.Open != 3 {
		t.Fatalf("final example3 stats = %+v", s)
	}
	if s.CreatedTotal != 4 || s.ClosedTotal != 1 {
		t.Fatalf("counters = created %d closed %d, want 4/1", s.CreatedTotal, s.ClosedTotal)
	}

	// 清理仍在外的租约（h3、甲、丙）。
	for _, l := range []*pool.Lease{h3, rjia.lease, rbing.lease} {
		if err := l.Release(); err != nil {
			t.Errorf("cleanup release: %v", err)
		}
	}
	if err := p.Close(); err != nil {
		t.Errorf("close: %v", err)
	}
}

// ---------------------------------------------------------------------------
// 例四：Sweep 泄漏判定（恰好 30s 计入、多次扫描只计一次、归还后消失但总数不变）
// ---------------------------------------------------------------------------

func TestExample4_LeakSweep(t *testing.T) {
	clk := newSppFakeClock()
	f := newSppFakeFactory()
	p := pool.NewPool(pool.Config{
		MaxOpen:       4,
		MaxIdle:       2,
		MaxLifetime:   24 * time.Hour,
		IdleTimeout:   time.Hour,
		LeakThreshold: 30 * time.Second,
	}, f.New, clk.Now)
	t.Cleanup(func() { _ = p.Close() })

	// 第 10 秒：report-job 借出。
	clk.Advance(10 * time.Second)
	report := sppMustGet(t, p, context.Background(), "report-job")
	if report.Label() != "report-job" {
		t.Fatalf("Lease.Label() = %q, want report-job", report.Label())
	}

	// 第 39 秒：持有 29s，没有泄漏。
	clk.Advance(29 * time.Second) // t=39
	p.Sweep()
	if leaks := p.Leaks(); len(leaks) != 0 {
		t.Fatalf("at t=39 leaks = %+v, want empty", leaks)
	}
	if p.LeakedTotal() != 0 {
		t.Fatalf("LeakedTotal at t=39 = %d, want 0", p.LeakedTotal())
	}

	// 第 40 秒：持有刚好 30s（包含边界），记录泄漏。
	clk.Advance(1 * time.Second) // t=40
	p.Sweep()
	leaks := p.Leaks()
	if len(leaks) != 1 {
		t.Fatalf("at t=40 leaks = %+v, want exactly 1", leaks)
	}
	if leaks[0].Label != "report-job" {
		t.Fatalf("leak label = %q, want report-job", leaks[0].Label)
	}
	if leaks[0].Held != 30*time.Second {
		t.Fatalf("leak held = %v, want 30s", leaks[0].Held)
	}
	if p.LeakedTotal() != 1 || p.Stats().LeakedTotal != 1 {
		t.Fatalf("LeakedTotal at t=40 = %d, want 1", p.LeakedTotal())
	}

	// 第 50 秒：cart 借出。
	clk.Advance(10 * time.Second) // t=50
	cart := sppMustGet(t, p, context.Background(), "cart")

	// 第 70 秒再扫描：report 仍在列表（持有 60s），总数仍为 1；cart 持有 20s。
	clk.Advance(20 * time.Second) // t=70
	p.Sweep()
	leaks = p.Leaks()
	if len(leaks) != 1 || leaks[0].Label != "report-job" || leaks[0].Held != 60*time.Second {
		t.Fatalf("at t=70 leaks = %+v, want report-job held 60s", leaks)
	}
	if p.LeakedTotal() != 1 {
		t.Fatalf("LeakedTotal after repeated sweep = %d, want 1", p.LeakedTotal())
	}
	if s := p.Stats(); s.Open != 2 || s.Leased != 2 {
		t.Fatalf("leaked lease must keep its slot: stats=%+v", s)
	}

	// 第 75 秒：report-job 归还，从泄漏列表消失，LeakedTotal 保持 1。
	clk.Advance(5 * time.Second) // t=75
	if err := report.Release(); err != nil {
		t.Fatal(err)
	}
	if leaks := p.Leaks(); len(leaks) != 0 {
		t.Fatalf("after report return leaks = %+v, want empty", leaks)
	}
	if p.LeakedTotal() != 1 {
		t.Fatalf("LeakedTotal after return = %d, want 1 (counter is monotonic)", p.LeakedTotal())
	}

	// 第 79 秒扫描：cart 只持有 29s，不记录。
	clk.Advance(4 * time.Second) // t=79
	p.Sweep()
	if leaks := p.Leaks(); len(leaks) != 0 {
		t.Fatalf("at t=79 leaks = %+v, want empty (cart held only 29s)", leaks)
	}
	if p.LeakedTotal() != 1 {
		t.Fatalf("LeakedTotal at t=79 = %d, want 1", p.LeakedTotal())
	}

	// cart 随后归还，始终没有被记录。
	if err := cart.Release(); err != nil {
		t.Fatal(err)
	}
	p.Sweep()
	if len(p.Leaks()) != 0 || p.LeakedTotal() != 1 {
		t.Fatalf("final leak state wrong: leaks=%+v total=%d", p.Leaks(), p.LeakedTotal())
	}
}

// ---------------------------------------------------------------------------
// 额外的契约与边界测试
// ---------------------------------------------------------------------------

func TestDoubleReleaseReturnsErrAlreadyReleasedAndNoEffect(t *testing.T) {
	f := newSppFakeFactory()
	p := pool.NewPool(pool.Config{MaxOpen: 2, MaxIdle: 2, MaxLifetime: time.Hour}, f.New, nil)
	t.Cleanup(func() { _ = p.Close() })

	l := sppMustGet(t, p, context.Background(), "once")
	if err := l.Release(); err != nil {
		t.Fatalf("first Release: %v", err)
	}
	before := p.Stats()
	err := l.Release()
	if !errors.Is(err, pool.ErrAlreadyReleased) {
		t.Fatalf("second Release err = %v, want ErrAlreadyReleased", err)
	}
	after := p.Stats()
	if before != after {
		t.Fatalf("second release changed pool stats:\nbefore=%+v\nafter =%+v", before, after)
	}
}

func TestConcurrentDoubleReleaseExactlyOneWinner(t *testing.T) {
	f := newSppFakeFactory()
	p := pool.NewPool(pool.Config{MaxOpen: 1, MaxIdle: 1}, f.New, nil)
	t.Cleanup(func() { _ = p.Close() })

	l := sppMustGet(t, p, context.Background(), "shared")
	const n = 32
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = l.Release()
		}(i)
	}
	wg.Wait()

	var nilCount, alreadyCount int
	for _, err := range errs {
		switch {
		case err == nil:
			nilCount++
		case errors.Is(err, pool.ErrAlreadyReleased):
			alreadyCount++
		default:
			t.Fatalf("unexpected Release error: %v", err)
		}
	}
	if nilCount != 1 || alreadyCount != n-1 {
		t.Fatalf("release outcomes: nil=%d already=%d, want 1/%d", nilCount, alreadyCount, n-1)
	}
	s := p.Stats()
	if s.Leased != 0 || s.Open != 1 || s.ClosedTotal != 0 {
		t.Fatalf("stats after concurrent double release = %+v", s)
	}
}

func TestCloseFailsWaitersAndLaterGets(t *testing.T) {
	f := newSppFakeFactory()
	p := pool.NewPool(pool.Config{MaxOpen: 1, MaxIdle: 1, MaxLifetime: time.Hour}, f.New, nil)

	holder := sppMustGet(t, p, context.Background(), "holder")
	ch := sppAsyncGet(p, context.Background(), "waiter")
	sppWaitStats(t, p, func(s pool.Stats) bool { return s.Waiting == 1 }, "waiter queued")

	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	r := sppRecv(t, ch, "waiter after close")
	if !errors.Is(r.err, pool.ErrPoolClosed) || r.lease != nil {
		t.Fatalf("queued waiter result = lease=%v err=%v, want ErrPoolClosed", r.lease, r.err)
	}
	if _, err := p.Get(context.Background(), "late"); !errors.Is(err, pool.ErrPoolClosed) {
		t.Fatalf("Get after Close err = %v, want ErrPoolClosed", err)
	}
	// 仍被借出的连接在归还时关闭。
	c := holder.Conn().(*sppFakeConn)
	if err := holder.Release(); err != nil {
		t.Fatalf("release after close: %v", err)
	}
	if !c.isClosed() {
		t.Fatal("borrowed conn must be closed on Release after pool Close")
	}
	if err := p.Close(); err != nil {
		t.Fatalf("second Close should be idempotent nil, got %v", err)
	}
}

func TestFactoryErrorReturnedVerbatimAndSlotReleased(t *testing.T) {
	var calls atomic.Int32
	factory := func() (pool.Conn, error) {
		if calls.Add(1) == 1 {
			return nil, sppErrFactory
		}
		return newSppFakeConn(2), nil
	}
	p := pool.NewPool(pool.Config{MaxOpen: 2}, factory, nil)
	t.Cleanup(func() { _ = p.Close() })

	_, err := p.Get(context.Background(), "fail")
	if !errors.Is(err, sppErrFactory) {
		t.Fatalf("factory error = %v, want verbatim sentinel", err)
	}
	s := p.Stats()
	if s.CreatedTotal != 0 || s.ClosedTotal != 0 || s.Open != 0 || s.Waiting != 0 {
		t.Fatalf("stats after failed factory = %+v", s)
	}
	// 名额已释放：下一次 Get 可以正常新建。
	l := sppMustGet(t, p, context.Background(), "ok")
	if id := l.Conn().(*sppFakeConn).id; id != 2 {
		t.Fatalf("recovery conn id = %d, want 2", id)
	}
	if err := l.Release(); err != nil {
		t.Fatal(err)
	}
}

func TestWaiterFactoryFailurePassesSlotToNext(t *testing.T) {
	clk := newSppFakeClock()
	var mu sync.Mutex
	var created []*sppFakeConn
	call := 0
	factory := func() (pool.Conn, error) {
		mu.Lock()
		call++
		n := call
		mu.Unlock()
		switch n {
		case 1: // 占用 MaxOpen=1 的持有者连接
			return newSppFakeConn(1), nil
		case 2: // 队首等待者甲新建失败
			return nil, sppErrFactory
		default: // 下一位等待者乙新建成功
			c := newSppFakeConn(3)
			mu.Lock()
			created = append(created, c)
			mu.Unlock()
			return c, nil
		}
	}
	p := pool.NewPool(pool.Config{MaxOpen: 1, MaxIdle: 10, MaxLifetime: time.Hour}, factory, clk.Now)
	t.Cleanup(func() { _ = p.Close() })

	h := sppMustGet(t, p, context.Background(), "holder")
	ch1 := sppAsyncGet(p, context.Background(), "w1")
	sppWaitStats(t, p, func(s pool.Stats) bool { return s.Waiting == 1 }, "w1 queued")
	ch2 := sppAsyncGet(p, context.Background(), "w2")
	sppWaitStats(t, p, func(s pool.Stats) bool { return s.Waiting == 2 }, "w2 queued")

	h.MarkBad()
	if err := h.Release(); err != nil {
		t.Fatal(err)
	}

	r1 := sppRecv(t, ch1, "w1 factory failure")
	if !errors.Is(r1.err, sppErrFactory) || r1.lease != nil {
		t.Fatalf("w1 result = lease=%v err=%v, want factory error", r1.lease, r1.err)
	}
	r2 := sppRecv(t, ch2, "w2 receives slot")
	if r2.err != nil || r2.lease == nil {
		t.Fatalf("w2 result = lease=%v err=%v, want new lease", r2.lease, r2.err)
	}
	if id := r2.lease.Conn().(*sppFakeConn).id; id != 3 {
		t.Fatalf("w2 conn id = %d, want 3", id)
	}
	sppWaitStats(t, p, func(s pool.Stats) bool { return s.Waiting == 0 }, "queue drained")
	s := p.Stats()
	if s.CreatedTotal != 2 || s.ClosedTotal != 1 || s.Open != 1 || s.Leased != 1 {
		t.Fatalf("stats after factory-fail chain = %+v", s)
	}
	if err := r2.lease.Release(); err != nil {
		t.Fatal(err)
	}
}

func TestFIFOOrderAcrossDirectHandoffs(t *testing.T) {
	f := newSppFakeFactory()
	p := pool.NewPool(pool.Config{MaxOpen: 1, MaxIdle: 10, MaxLifetime: time.Hour}, f.New, nil)
	t.Cleanup(func() { _ = p.Close() })

	h := sppMustGet(t, p, context.Background(), "holder")
	cid := h.Conn().(*sppFakeConn).id

	chs := make([]<-chan sppGetResult, 3)
	for i := 0; i < 3; i++ {
		chs[i] = sppAsyncGet(p, context.Background(), fmt.Sprintf("w%d", i+1))
		sppWaitStats(t, p, func(s pool.Stats) bool { return s.Waiting == i+1 }, fmt.Sprintf("w%d queued", i+1))
	}

	// 持有者正常归还：同一条连接依次直交队首，编号始终不变。
	if err := h.Release(); err != nil {
		t.Fatal(err)
	}
	var leases []*pool.Lease
	for i, ch := range chs {
		r := sppRecv(t, ch, fmt.Sprintf("w%d handoff", i+1))
		if r.err != nil {
			t.Fatalf("w%d: %v", i+1, r.err)
		}
		if id := r.lease.Conn().(*sppFakeConn).id; id != cid {
			t.Fatalf("w%d got conn %d, want unchanged %d", i+1, id, cid)
		}
		leases = append(leases, r.lease)
		if i < len(chs)-1 {
			if err := r.lease.Release(); err != nil {
				t.Fatal(err) // 归还给下一位队首
			}
		}
	}
	if err := leases[len(leases)-1].Release(); err != nil {
		t.Fatal(err) // 最后一位归还后入空闲区
	}
	s := p.Stats()
	if s.Waiting != 0 || s.Leased != 0 || s.Idle != 1 || s.Open != 1 {
		t.Fatalf("final FIFO stats = %+v", s)
	}
}

func TestSweepReclaimsExpiredIdleAtBoundary(t *testing.T) {
	clk := newSppFakeClock()
	f := newSppFakeFactory()
	p := pool.NewPool(pool.Config{
		MaxOpen:     2,
		MaxIdle:     2,
		MaxLifetime: 100 * time.Second,
		IdleTimeout: 10 * time.Second,
	}, f.New, clk.Now)
	t.Cleanup(func() { _ = p.Close() })

	l1 := sppMustGet(t, p, context.Background(), "a")
	l2 := sppMustGet(t, p, context.Background(), "b")
	c1, c2 := l1.Conn().(*sppFakeConn), l2.Conn().(*sppFakeConn)
	if err := l1.Release(); err != nil {
		t.Fatal(err)
	}
	if err := l2.Release(); err != nil {
		t.Fatal(err)
	}

	clk.Advance(9 * time.Second) // t=9: 未达边界
	p.Sweep()
	if s := p.Stats(); s.Idle != 2 || s.ClosedTotal != 0 {
		t.Fatalf("sweep at t=9 stats = %+v", s)
	}
	if c1.isClosed() || c2.isClosed() {
		t.Fatal("conns must not be reclaimed before the threshold")
	}

	clk.Advance(1 * time.Second) // t=10: 恰好 IdleTimeout
	p.Sweep()
	if s := p.Stats(); s.Idle != 0 || s.Open != 0 || s.ClosedTotal != 2 {
		t.Fatalf("sweep at t=10 stats = %+v, want all reclaimed", s)
	}
	if !c1.isClosed() || !c2.isClosed() {
		t.Fatal("both idle conns should be closed at exactly IdleTimeout")
	}
}

func TestMarkBadOnReleaseClosesConnection(t *testing.T) {
	f := newSppFakeFactory()
	p := pool.NewPool(pool.Config{MaxOpen: 1, MaxIdle: 1}, f.New, nil)
	t.Cleanup(func() { _ = p.Close() })

	l := sppMustGet(t, p, context.Background(), "bad")
	c := l.Conn().(*sppFakeConn)
	l.MarkBad()
	if err := l.Release(); err != nil {
		t.Fatal(err)
	}
	if !c.isClosed() {
		t.Fatal("MarkBad lease must close its conn on Release")
	}
	s := p.Stats()
	if s.ClosedTotal != 1 || s.Open != 0 || s.Idle != 0 || s.Leased != 0 {
		t.Fatalf("stats after bad release = %+v", s)
	}
}

// TestNewAliasAndDefaultClock exercises the short constructor alias and the
// nil clock (time.Now) path.
func TestNewAliasAndDefaultClock(t *testing.T) {
	f := newSppFakeFactory()
	p := pool.New(pool.Config{MaxOpen: 2, MaxIdle: 1}, f.New, nil)
	l := sppMustGet(t, p, context.Background(), "default-clock")
	if err := l.Release(); err != nil {
		t.Fatal(err)
	}
	if s := p.Stats(); s.Idle != 1 || s.CreatedTotal != 1 {
		t.Fatalf("stats = %+v", s)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestCloseDuringInFlightFactory covers the race where Close runs while a
// direct Get's factory call is blocked: the manufactured connection is
// accounted and immediately retired, and the Get returns ErrPoolClosed.
func TestCloseDuringInFlightFactory(t *testing.T) {
	c := newSppFakeConn(1)
	entered := make(chan struct{})
	gate := make(chan struct{})
	var once sync.Once
	factory := func() (pool.Conn, error) {
		once.Do(func() { close(entered) })
		<-gate
		return c, nil
	}
	p := pool.NewPool(pool.Config{MaxOpen: 1}, factory, nil)

	ch := sppAsyncGet(p, context.Background(), "factory-in-flight")
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("factory was never invoked")
	}

	if err := p.Close(); err != nil {
		t.Fatalf("Close while factory in flight: %v", err)
	}
	close(gate)

	r := sppRecv(t, ch, "Get after Close-during-factory")
	if !errors.Is(r.err, pool.ErrPoolClosed) || r.lease != nil {
		t.Fatalf("result = lease=%v err=%v, want ErrPoolClosed", r.lease, r.err)
	}
	if !c.isClosed() {
		t.Fatal("connection produced after Close must be closed immediately")
	}
	s := p.Stats()
	if s.CreatedTotal != 1 || s.ClosedTotal != 1 || s.Open != 0 {
		t.Fatalf("accounting after close-during-create = %+v, want Created=1 Closed=1 Open=0", s)
	}
}
