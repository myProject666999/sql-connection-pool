// Package pool implements a generic, factory-driven database connection pool.
//
// The pool owns no concrete database driver: every physical connection is
// produced by the caller-supplied [Factory] and is abstracted by the [Conn]
// interface (Close + Ping). Time is obtained from an injectable [Clock], so
// all time-based behaviour can be exercised offline with a fake clock.
//
// The pool never starts background goroutines. Expired-idle reclamation and
// leak scanning are both performed by [Pool.Sweep], which production code
// drives from its own timer and tests call directly.
package pool

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"
)

// ErrAlreadyReleased is returned by [Lease.Release] when the same lease is
// released a second time. The second call has no effect on the pool.
var ErrAlreadyReleased = errors.New("pool: lease already released")

// ErrPoolClosed is returned by [Pool.Get] after [Pool.Close], and is delivered
// to waiters still queued when Close runs.
var ErrPoolClosed = errors.New("pool: pool is closed")

// Config holds the pool tuning parameters. Durations are compared against the
// injected clock. A non-positive MaxOpen means "no limit"; a non-positive
// duration disables the corresponding time-based check.
type Config struct {
	// MaxOpen is the maximum number of physical connections the pool may
	// own at any time (idle + leased + connections being created).
	MaxOpen int

	// MaxIdle is the maximum number of idle connections retained. Beyond
	// it, a returned healthy connection is closed immediately.
	MaxIdle int

	// MaxLifetime is the maximum age of a connection measured from the
	// moment the factory created it. Returning a connection to the pool
	// never resets this clock.
	MaxLifetime time.Duration

	// IdleTimeout is the maximum time a connection may sit idle, measured
	// from the moment it was last returned to the idle area.
	IdleTimeout time.Duration

	// LeakThreshold is the holding time after which an outstanding lease is
	// reported as a leak by Sweep. Leases are never force-reclaimed.
	LeakThreshold time.Duration
}

// Conn is the minimal connection abstraction the pool needs. A real
// *sql.DB-backed connection or an offline fake both satisfy it.
type Conn interface {
	// Close releases the physical connection. It is called exactly once by
	// the pool for every connection it retires.
	Close() error

	// Ping reports whether the connection is still usable. The pool calls
	// it on an idle connection that is about to be handed out.
	Ping() error
}

// Factory creates a new physical connection. It is invoked by a Get caller
// (or by a waiter that has been granted the freed slot) when a new connection
// is needed. A non-nil error is returned to the caller verbatim.
type Factory func() (Conn, error)

// Clock is a time source. Pass a test-controlled fake clock; pass nil to use
// time.Now.
type Clock func() time.Time

// Stats is a point-in-time snapshot of pool counters.
type Stats struct {
	// Open is the number of physical connections the pool currently owns.
	Open int
	// Idle is the number of connections waiting in the idle area.
	Idle int
	// Leased is the number of outstanding leases.
	Leased int
	// Waiting is the number of callers queued for a connection.
	Waiting int

	// CreatedTotal is the cumulative number of successfully factory-created
	// connections accepted by the pool.
	CreatedTotal int64
	// ClosedTotal is the cumulative number of connections closed by the
	// pool (expiry, failed ping, bad mark, overflow, pool close, ...).
	ClosedTotal int64
	// LeakedTotal is the cumulative number of distinct leases ever marked
	// as leaks. The same lease scanned repeatedly is counted once.
	LeakedTotal int64
}

// LeakInfo describes one currently outstanding lease that has been marked
// as a leak.
type LeakInfo struct {
	// Label is the caller-supplied Get label (e.g. "report-job").
	Label string
	// Held is how long the lease has been held at the time Leaks is called.
	Held time.Duration
}

// connEntry tracks one physical connection together with its time anchors.
type connEntry struct {
	conn Conn

	// createdAt is the factory creation time; the MaxLifetime deadline is
	// computed from it and never moves.
	createdAt time.Time

	// idleSince is the time at which the connection was last parked in the
	// idle area. It is zero while the connection is leased or being probed.
	idleSince time.Time
}

// waiter is one Get call blocked in the FIFO queue. Its decision channel has
// buffer 1 so a dispatcher can deliver a result without blocking.
type waiter struct {
	ctx   context.Context
	label string
	ch    chan decision

	// settled is guarded by Pool.mu and becomes true exactly once, when a
	// terminal decision (lease / create grant / pool-closed error) has been
	// committed for this waiter.
	settled bool
}

// decision is the message delivered to a queued waiter. Exactly one of
// lease/create/err is meaningful.
type decision struct {
	lease  *Lease // direct handoff of an existing healthy connection
	create bool   // the waiter owns the freed slot and must call Factory itself
	err    error  // terminal failure (currently ErrPoolClosed)
}

// Pool is a generic connection pool. A Pool is safe for concurrent use.
type Pool struct {
	cfg     Config
	factory Factory
	now     Clock

	mu sync.Mutex

	// closed is set by Close; afterwards all Get calls fail with
	// ErrPoolClosed and released leased connections are closed.
	closed bool

	// entries is the authoritative set of physical connections the pool
	// owns. Every entry is either in idle, referenced by a leased map
	// value, or transiently detached during a Ping probe.
	entries map[*connEntry]struct{}

	// idle is the idle area. The last element is the most recently returned
	// connection, so Get pops from the end (LIFO: newest first).
	idle []*connEntry

	// leased maps each outstanding lease to its connection entry.
	leased map[*Lease]*connEntry

	// waiters is the FIFO wait queue; the head is waiters[0].
	waiters []*waiter

	// creating counts in-flight Factory calls that have reserved a MaxOpen
	// slot (direct Get creations and granted waiter creations).
	creating int

	createdTotal int64
	closedTotal  int64
	leakedTotal  int64

	// leakMarked is the set of leases already counted in LeakedTotal.
	leakMarked map[*Lease]struct{}
}

// NewPool constructs a pool. cfg is copied and normalized; factory must be
// non-nil; now may be nil (then time.Now is used).
func NewPool(cfg Config, factory Factory, now Clock) *Pool {
	if factory == nil {
		panic("pool: NewPool requires a non-nil Factory")
	}
	if now == nil {
		now = func() time.Time { return time.Now() }
	}
	if cfg.MaxOpen <= 0 {
		cfg.MaxOpen = 1 << 30 // effectively unlimited
	}
	if cfg.MaxIdle < 0 {
		cfg.MaxIdle = 0
	}
	return &Pool{
		cfg:        cfg,
		factory:    factory,
		now:        now,
		entries:    make(map[*connEntry]struct{}),
		leased:     make(map[*Lease]*connEntry),
		leakMarked: make(map[*Lease]struct{}),
	}
}

// New is an alias for [NewPool] provided for callers that prefer the short
// constructor name.
func New(cfg Config, factory Factory, now Clock) *Pool {
	return NewPool(cfg, factory, now)
}

// Get borrows a connection for the caller identified by label.
//
// It first tries the most recently returned idle connection: expired
// connections (idle for IdleTimeout or older than MaxLifetime) are closed and
// skipped; non-expired ones are Pinged and closed+skipped if the probe fails.
// If no idle connection is usable and a slot is free, the factory is called
// directly and its error is returned verbatim. At capacity the call joins the
// FIFO wait queue; cancelling ctx while queued removes the caller from the
// queue and returns ctx.Err().
func (p *Pool) Get(ctx context.Context, label string) (*Lease, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, ErrPoolClosed
	}

	for {
		// --- Phase 1: take idle connections, newest first ---------------
		for len(p.idle) > 0 {
			e := p.idle[len(p.idle)-1]
			p.idle = p.idle[:len(p.idle)-1]
			now := p.now()

			if p.isIdleExpired(e, now) {
				// Age boundary reached: retire without spending a Ping.
				p.discardEntryLocked(e)
				p.mu.Unlock()
				closeConnQuietly(e.conn)
				p.mu.Lock()
				continue
			}

			// Probe outside the lock: a slow or blocking Ping must not
			// stall Release/Sweep/Stats for every other goroutine.
			p.mu.Unlock()
			pingErr := e.conn.Ping()
			p.mu.Lock()

			if pingErr != nil {
				p.discardEntryLocked(e)
				p.mu.Unlock()
				closeConnQuietly(e.conn)
				p.mu.Lock()
				continue // try the next idle connection
			}

			if p.closed {
				// Close raced with the probe; the pool no longer owns the
				// decision to hand this connection out.
				p.discardEntryLocked(e)
				p.mu.Unlock()
				closeConnQuietly(e.conn)
				return nil, ErrPoolClosed
			}

			e.idleSince = time.Time{} // no longer idle
			lease := p.newLeaseLocked(e, label, p.now())
			p.leased[lease] = e
			p.mu.Unlock()
			return lease, nil
		}

		// A Close may have raced with the idle probe loop above.
		if p.closed {
			p.mu.Unlock()
			return nil, ErrPoolClosed
		}

		// --- Phase 2: no usable idle connection; create if a slot exists -
		if p.openCountLocked()+p.creating < p.cfg.MaxOpen {
			p.creating++ // reserve the slot across the unlocked factory call
			p.mu.Unlock()

			c, ferr := p.factory()

			p.mu.Lock()
			p.creating--
			if ferr != nil {
				// The reservation is released by the decrement; no
				// connection was counted as opened.
				p.mu.Unlock()
				return nil, ferr
			}
			lease, retired := p.registerCreatedLocked(c, label)
			p.mu.Unlock()
			if retired != nil {
				closeConnQuietly(retired)
				return nil, ErrPoolClosed
			}
			return lease, nil
		}

		// --- Phase 3: at capacity, join the FIFO wait queue -------------
		w := &waiter{
			ctx:   ctx,
			label: label,
			ch:    make(chan decision, 1),
		}
		p.waiters = append(p.waiters, w)
		p.mu.Unlock()

		return p.waitForDecision(w)
	}
}

// waitForDecision blocks until the waiter receives a committed decision or
// its context is cancelled. The settled flag makes the cancellation/handoff
// race linearizable: once a decision is committed under p.mu, cancellation
// loses the race and the decision is still honoured.
func (p *Pool) waitForDecision(w *waiter) (*Lease, error) {
	select {
	case d := <-w.ch:
		return p.handleDecision(w, d)

	case <-w.ctx.Done():
		p.mu.Lock()
		if w.settled {
			// A decision was committed before cancellation became visible.
			// The buffered channel still holds it.
			d := <-w.ch
			p.mu.Unlock()
			return p.handleDecision(w, d)
		}
		p.removeWaiterLocked(w)
		p.mu.Unlock()
		return nil, w.ctx.Err()
	}
}

// handleDecision executes the action carried by a committed decision. A
// create grant is executed by the waiting caller itself: it invokes the
// factory, and on failure passes the freed slot to the next waiter.
func (p *Pool) handleDecision(w *waiter, d decision) (*Lease, error) {
	switch {
	case d.err != nil:
		return nil, d.err
	case d.lease != nil:
		return d.lease, nil
	case d.create:
		c, ferr := p.factory()

		p.mu.Lock()
		p.creating-- // the grant had reserved one slot
		if ferr != nil {
			// This waiter gets the factory error verbatim; the slot it held
			// is free again and belongs to the next waiter in line.
			p.grantCreateToHeadLocked()
			p.mu.Unlock()
			return nil, ferr
		}
		lease, retired := p.registerCreatedLocked(c, w.label)
		p.mu.Unlock()
		if retired != nil {
			closeConnQuietly(retired)
			return nil, ErrPoolClosed
		}
		return lease, nil
	default:
		return nil, errors.New("pool: invalid waiter decision")
	}
}

// Release returns a lease to the pool. It is safe to call concurrently with
// other leases; releasing the same lease twice yields ErrAlreadyReleased.
func (l *Lease) Release() error {
	l.mu.Lock()
	if l.released {
		l.mu.Unlock()
		return ErrAlreadyReleased
	}
	l.released = true
	bad := l.bad
	l.mu.Unlock()

	l.pool.returnLease(l, bad)
	return nil
}

// MarkBad marks the lease's connection as having suffered a network/protocol
// error while in use. At Release the connection is closed instead of being
// returned to the idle area or handed to a waiter. MarkBad is sticky for the
// lifetime of the lease and may be called before Release.
func (l *Lease) MarkBad() {
	l.mu.Lock()
	l.bad = true
	l.mu.Unlock()
}

// Conn returns the underlying connection. Callers use it to run their queries
// and must always Release the lease afterwards (and MarkBad it on error).
func (l *Lease) Conn() Conn {
	return l.entry.conn
}

// Label returns the label supplied to Get.
func (l *Lease) Label() string {
	return l.label
}

// Lease is a borrowed connection plus its bookkeeping. A Lease must not be
// used after Release.
type Lease struct {
	pool  *Pool
	entry *connEntry
	label string
	born  time.Time // time the lease was handed to the caller

	mu       sync.Mutex
	released bool
	bad      bool
}

func (p *Pool) newLeaseLocked(e *connEntry, label string, born time.Time) *Lease {
	return &Lease{pool: p, entry: e, label: label, born: born}
}

// returnLease implements the Release state machine.
func (p *Pool) returnLease(l *Lease, bad bool) {
	p.mu.Lock()
	delete(p.leased, l)
	delete(p.leakMarked, l) // a returned lease leaves the leak list; total stays
	e := l.entry
	now := p.now()

	var retired Conn

	switch {
	case p.closed:
		// Pool is shutting down: every connection still borrowed is
		// closed when its lease comes back.
		p.discardEntryLocked(e)
		retired = e.conn

	case bad:
		// Caller observed a network error: the connection's state is
		// untrustworthy, never reuse it.
		p.discardEntryLocked(e)
		retired = e.conn

	case p.isLifetimeExpired(e, now):
		// Age reached MaxLifetime at release time: retire.
		p.discardEntryLocked(e)
		retired = e.conn

	default:
		// Healthy and within lifetime: prefer a direct handoff to the
		// head waiter (no Ping, no factory, id unchanged).
		if w := p.popHeadWaiterLocked(); w != nil {
			lease := p.newLeaseLocked(e, w.label, now)
			p.leased[lease] = e
			w.settled = true
			w.ch <- decision{lease: lease}
			p.mu.Unlock()
			return
		}

		// No live waiter: park in the idle area while capacity remains.
		if p.cfg.MaxIdle > 0 && len(p.idle) < p.cfg.MaxIdle {
			e.idleSince = now
			p.idle = append(p.idle, e)
			p.mu.Unlock()
			return
		}

		// Idle area full (or MaxIdle disabled): close the healthy conn.
		p.discardEntryLocked(e)
		retired = e.conn
	}

	// A connection was just closed. If the queue is non-empty, the freed
	// slot belongs to the head waiter, which creates the replacement
	// itself (see handleDecision).
	p.grantCreateToHeadLocked()
	p.mu.Unlock()

	closeConnQuietly(retired)
}

// Sweep performs maintenance that the pool deliberately does not run on its
// own goroutine:
//
//   - reclaims idle connections that have reached IdleTimeout or MaxLifetime;
//   - scans outstanding leases and marks those held for at least
//     LeakThreshold as leaks (counting each lease at most once).
//
// Sweep is safe for concurrent use with Get/Release/Stats. The caller drives
// it from a timer (production) or calls it directly (tests).
func (p *Pool) Sweep() {
	p.mu.Lock()
	now := p.now()

	var toClose []Conn
	kept := make([]*connEntry, 0, len(p.idle))
	for _, e := range p.idle {
		if p.isIdleExpired(e, now) {
			p.discardEntryLocked(e)
			toClose = append(toClose, e.conn)
		} else {
			kept = append(kept, e)
		}
	}
	p.idle = kept

	for l := range p.leased {
		if p.cfg.LeakThreshold <= 0 {
			break // leak detection disabled
		}
		if now.Sub(l.born) >= p.cfg.LeakThreshold {
			if _, marked := p.leakMarked[l]; !marked {
				p.leakMarked[l] = struct{}{}
				p.leakedTotal++
			}
		}
	}

	p.mu.Unlock()

	for _, c := range toClose {
		closeConnQuietly(c)
	}
}

// Leaks returns the currently outstanding leases that have been marked as
// leaks, with label and held duration. The order is deterministic (label,
// then held time).
func (p *Pool) Leaks() []LeakInfo {
	p.mu.Lock()
	now := p.now()
	out := make([]LeakInfo, 0, len(p.leakMarked))
	for l := range p.leakMarked {
		if _, active := p.leased[l]; !active {
			continue // defensive: returned leases are unmarked in returnLease
		}
		out = append(out, LeakInfo{
			Label: l.label,
			Held:  now.Sub(l.born),
		})
	}
	p.mu.Unlock()

	sort.Slice(out, func(i, j int) bool {
		if out[i].Label != out[j].Label {
			return out[i].Label < out[j].Label
		}
		return out[i].Held < out[j].Held
	})
	return out
}

// LeakedTotal returns the cumulative number of distinct leases ever marked
// as leaks. It never decreases when a leaked lease is returned.
func (p *Pool) LeakedTotal() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.leakedTotal
}

// Stats returns a consistent snapshot of pool counters.
func (p *Pool) Stats() Stats {
	p.mu.Lock()
	defer p.mu.Unlock()
	return Stats{
		Open:         len(p.entries),
		Idle:         len(p.idle),
		Leased:       len(p.leased),
		Waiting:      len(p.waiters),
		CreatedTotal: p.createdTotal,
		ClosedTotal:  p.closedTotal,
		LeakedTotal:  p.leakedTotal,
	}
}

// Close shuts the pool down: every idle connection is closed immediately,
// every queued waiter receives ErrPoolClosed, and future Get calls return
// ErrPoolClosed. Connections still checked out are closed when their leases
// are released. Close is idempotent and always returns nil (connection close
// errors are best-effort and swallowed, matching pool semantics).
func (p *Pool) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true

	var toClose []Conn
	for _, e := range p.idle {
		p.discardEntryLocked(e)
		toClose = append(toClose, e.conn)
	}
	p.idle = nil

	for _, w := range p.waiters {
		w.settled = true
		w.ch <- decision{err: ErrPoolClosed}
	}
	p.waiters = nil

	p.mu.Unlock()

	for _, c := range toClose {
		closeConnQuietly(c)
	}
	return nil
}

// ---------------------------------------------------------------------------
// Internal helpers. All callers hold p.mu unless noted.
// ---------------------------------------------------------------------------

func (p *Pool) openCountLocked() int {
	return len(p.entries)
}

// discardEntryLocked removes an entry from the ownership set and accounts one
// cumulative close. Each entry is discarded exactly once.
func (p *Pool) discardEntryLocked(e *connEntry) {
	if _, ok := p.entries[e]; !ok {
		return
	}
	delete(p.entries, e)
	p.closedTotal++
}

// registerCreatedLocked records a factory-produced connection and attaches a
// new lease to it. If the pool was closed while the factory call was in
// flight, the connection is accounted as created+closed and returned as
// retired (the caller closes it); the returned lease is nil.
func (p *Pool) registerCreatedLocked(c Conn, label string) (lease *Lease, retired Conn) {
	now := p.now()
	p.createdTotal++
	e := &connEntry{conn: c, createdAt: now}
	p.entries[e] = struct{}{}

	if p.closed {
		delete(p.entries, e)
		p.closedTotal++
		return nil, c
	}

	lease = p.newLeaseLocked(e, label, now)
	p.leased[lease] = e
	return lease, nil
}

// isIdleExpired reports whether an idle entry has reached either its idle
// timeout or its lifetime deadline at t. The boundary is inclusive: reaching
// exactly the threshold counts as expired ("达到").
func (p *Pool) isIdleExpired(e *connEntry, t time.Time) bool {
	if p.cfg.IdleTimeout > 0 && !e.idleSince.IsZero() &&
		!t.Before(e.idleSince.Add(p.cfg.IdleTimeout)) {
		return true
	}
	return p.isLifetimeExpired(e, t)
}

// isLifetimeExpired reports whether the connection age from creation has
// reached MaxLifetime at t. Creation time is fixed; parking and re-borrowing
// do not reset it.
func (p *Pool) isLifetimeExpired(e *connEntry, t time.Time) bool {
	return p.cfg.MaxLifetime > 0 && !t.Before(e.createdAt.Add(p.cfg.MaxLifetime))
}

// removeWaiterLocked removes w from the FIFO queue if it is still present.
func (p *Pool) removeWaiterLocked(w *waiter) {
	for i, x := range p.waiters {
		if x == w {
			p.waiters = append(p.waiters[:i], p.waiters[i+1:]...)
			return
		}
	}
}

// popHeadWaiterLocked removes and returns the first live waiter. Waiters
// whose context is already done are skipped and removed (their own Get
// goroutine will later find itself absent and return ctx.Err).
func (p *Pool) popHeadWaiterLocked() *waiter {
	for len(p.waiters) > 0 {
		w := p.waiters[0]
		if w.ctx.Err() != nil {
			p.waiters = p.waiters[1:]
			continue
		}
		p.waiters = p.waiters[1:]
		return w
	}
	return nil
}

// grantCreateToHeadLocked gives the freed slot to the head live waiter as a
// create grant. The granted waiter is removed from the queue and its
// in-flight factory reserves one slot via p.creating.
func (p *Pool) grantCreateToHeadLocked() {
	w := p.popHeadWaiterLocked()
	if w == nil {
		return
	}
	w.settled = true
	p.creating++
	w.ch <- decision{create: true}
}

func closeConnQuietly(c Conn) {
	if c == nil {
		return
	}
	_ = c.Close()
}
