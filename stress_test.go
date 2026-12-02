package pool_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"sql-connection-pool"
)

// TestStress_TwentyGoroutines is the required concurrency stress test:
// twenty goroutines repeatedly borrow and return; some mark their
// connections bad on return; another group drives Get with cancellable
// contexts while queued. A test-driven timer calls Sweep, exactly as a
// production caller's timer would. When everything settles:
//
//   - Open never exceeds MaxOpen (checked throughout via a monitor);
//   - Leased == 0 and Waiting == 0;
//   - CreatedTotal == ClosedTotal + Open (accounting identity).
func TestStress_TwentyGoroutines(t *testing.T) {
	const (
		goroutines = 20
		iterations = 120
		maxOpen    = 4
		maxIdle    = 2
	)

	f := newSppFakeFactory()
	p := pool.NewPool(pool.Config{
		MaxOpen:       maxOpen,
		MaxIdle:       maxIdle,
		MaxLifetime:   time.Hour,
		IdleTimeout:   120 * time.Millisecond, // lets the Sweep driver reap some idle conns
		LeakThreshold: time.Hour,
	}, f.New, time.Now)

	// Track the MaxOpen cap continuously from Stats (cheap, mutex-protected).
	var maxOpenSeen atomic.Int32
	var capViolations atomic.Int32
	stopMonitor := make(chan struct{})
	var monitorWg sync.WaitGroup
	monitorWg.Add(1)
	go func() {
		defer monitorWg.Done()
		ticker := time.NewTicker(500 * time.Microsecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopMonitor:
				return
			case <-ticker.C:
				s := p.Stats()
				for {
					old := maxOpenSeen.Load()
					if int32(s.Open) <= old || maxOpenSeen.CompareAndSwap(old, int32(s.Open)) {
						break
					}
				}
				if s.Open > maxOpen {
					capViolations.Add(1)
				}
			}
		}
	}()

	// Caller-driven Sweep timer: the pool itself spawns no goroutines.
	stopSweep := make(chan struct{})
	var sweepWg sync.WaitGroup
	sweepWg.Add(1)
	go func() {
		defer sweepWg.Done()
		ticker := time.NewTicker(2 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopSweep:
				return
			case <-ticker.C:
				p.Sweep()
			}
		}
	}()

	var canceledGets atomic.Int64
	var badReleases atomic.Int64
	var wg sync.WaitGroup

	// Workers 0..7: plain churners; the even-indexed ones mark every other
	// release bad (the "一部分归还时标记为坏" group).
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for it := 0; it < iterations; it++ {
				l, err := p.Get(context.Background(), fmt.Sprintf("worker-%d-%d", i, it))
				if err != nil {
					t.Errorf("worker %d iter %d Get: %v", i, it, err)
					return
				}
				// Simulate brief use; duration varies to create queueing.
				time.Sleep(time.Duration((i*37+it*13)%250) * time.Microsecond)
				if i < 4 && it%2 == 0 {
					l.MarkBad()
					badReleases.Add(1)
				}
				if err := l.Release(); err != nil {
					t.Errorf("worker %d iter %d Release: %v", i, it, err)
					return
				}
			}
		}(i)
	}

	// Workers 8..13: unconditionally healthy churners.
	for i := 8; i < 14; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for it := 0; it < iterations; it++ {
				l, err := p.Get(context.Background(), fmt.Sprintf("worker-%d-%d", i, it))
				if err != nil {
					t.Errorf("worker %d iter %d Get: %v", i, it, err)
					return
				}
				time.Sleep(time.Duration((i*19+it*7)%200) * time.Microsecond)
				if err := l.Release(); err != nil {
					t.Errorf("worker %d iter %d Release: %v", i, it, err)
					return
				}
			}
		}(i)
	}

	// Workers 14..19: the cancellation group. Each Get carries a short
	// deadline; under contention the call usually waits in the queue and
	// is cancelled, leaving the queue with the context error. A grant that
	// wins the race still yields a lease, which is always released.
	for i := 14; i < goroutines; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for it := 0; it < iterations; it++ {
				timeout := time.Duration(200+(it%8)*50) * time.Microsecond
				ctx, cancel := context.WithTimeout(context.Background(), timeout)
				l, err := p.Get(ctx, fmt.Sprintf("cancel-%d-%d", i, it))
				cancel()
				if err != nil {
					if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
						canceledGets.Add(1)
						continue
					}
					t.Errorf("cancel worker %d iter %d unexpected Get error: %v", i, it, err)
					return
				}
				// Race-won grant (or immediate fast path): use and release.
				time.Sleep(time.Duration((i+it)%120) * time.Microsecond)
				if (i+it)%3 == 0 {
					l.MarkBad()
					badReleases.Add(1)
				}
				if err := l.Release(); err != nil {
					t.Errorf("cancel worker %d iter %d Release: %v", i, it, err)
					return
				}
			}
		}(i)
	}

	wg.Wait()
	close(stopSweep)
	sweepWg.Wait()
	close(stopMonitor)
	monitorWg.Wait()

	if capViolations.Load() != 0 {
		t.Fatalf("Open exceeded MaxOpen=%d during the run (%d samples)", maxOpen, capViolations.Load())
	}
	if seen := maxOpenSeen.Load(); seen > int32(maxOpen) {
		t.Fatalf("max observed Open = %d, want <= %d", seen, maxOpen)
	}
	if badReleases.Load() == 0 {
		t.Fatal("stress workload did not exercise any MarkBad release")
	}
	if canceledGets.Load() == 0 {
		t.Fatal("stress workload did not observe any context-cancelled Get")
	}

	s := p.Stats()
	t.Logf("stress stats: %+v; canceled Gets=%d; bad releases=%d; max Open seen=%d",
		s, canceledGets.Load(), badReleases.Load(), maxOpenSeen.Load())

	if s.Leased != 0 {
		t.Fatalf("Leased = %d after all workers finished, want 0", s.Leased)
	}
	if s.Waiting != 0 {
		t.Fatalf("Waiting = %d after all workers finished, want 0", s.Waiting)
	}
	if s.Open > maxOpen {
		t.Fatalf("Open = %d > MaxOpen %d", s.Open, maxOpen)
	}
	if s.CreatedTotal != s.ClosedTotal+int64(s.Open) {
		t.Fatalf("accounting identity broken: Created=%d Closed=%d Open=%d (want Created==Closed+Open)",
			s.CreatedTotal, s.ClosedTotal, s.Open)
	}

	// Closing drains the idle area; afterwards the identity must hold with
	// Open == 0 as well.
	if err := p.Close(); err != nil {
		t.Fatalf("stress Close: %v", err)
	}
	s2 := p.Stats()
	if s2.Open != 0 || s2.Leased != 0 {
		t.Fatalf("after Close stats = %+v, want Open=0 Leased=0", s2)
	}
	if s2.CreatedTotal != s2.ClosedTotal {
		t.Fatalf("post-close identity broken: Created=%d Closed=%d", s2.CreatedTotal, s2.ClosedTotal)
	}
}
