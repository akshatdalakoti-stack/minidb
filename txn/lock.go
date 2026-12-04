package txn

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"minidb/storage"
)

// ---------------------------------------------------------------------------
// The lock manager: isolation, and what happens when two transactions want the
// same row.
//
// Protocol: strict two-phase locking. A transaction acquires locks as it goes
// and holds every one of them until it commits or aborts. "Strict" (releasing
// only at end of transaction rather than at the start of the shrinking phase)
// is not optional here: undo works by restoring before images, so nobody else
// may be allowed to see - or overwrite - an uncommitted value before the
// rollback has had its chance.
//
// Deadlock is handled by detection rather than prevention: when a transaction
// is about to block, we add its edges to the wait-for graph and look for a
// cycle. If there is one, the youngest transaction in it is aborted.
// ---------------------------------------------------------------------------

// Errors from the lock manager.
var (
	ErrDeadlock     = errors.New("txn: deadlock detected, transaction aborted")
	ErrLockTimeout  = errors.New("txn: timed out waiting for a lock")
	ErrTxnAborted   = errors.New("txn: transaction has been aborted")
	ErrNotGrowing   = errors.New("txn: cannot acquire locks after the shrinking phase has begun")
	ErrUpgradeRace  = errors.New("txn: conflicting lock upgrade")
	ErrUnknownTxn   = errors.New("txn: unknown transaction")
	ErrNotSupported = errors.New("txn: unsupported lock request")
)

// Mode is a lock mode.
//
// Rows are only ever locked S or X. Tables use all five modes, which is
// multi-granularity locking: before a transaction locks a row it takes an
// intention lock on the row's table, announcing "I hold (or will hold) locks
// on rows in here". A schema change takes X on the table, and X conflicts with
// every intention, so it waits for every transaction that is reading or
// writing rows in the table, and they in turn wait for it. Without the
// intentions, a table X lock and a row X lock never meet in the lock table,
// and DDL walks straight past uncommitted writers.
type Mode uint8

const (
	// LockShared allows concurrent readers. On a table it means "I read the
	// whole table".
	LockShared Mode = iota
	// LockExclusive allows exactly one holder and blocks everyone else.
	LockExclusive
	// LockIntentShared (IS) on a table: I will take S locks on some rows.
	LockIntentShared
	// LockIntentExclusive (IX) on a table: I will take X locks on some rows.
	LockIntentExclusive
	// LockSharedIntentExclusive (SIX) is S and IX together: I read the whole
	// table and write some of its rows.
	LockSharedIntentExclusive
)

func (m Mode) String() string {
	switch m {
	case LockShared:
		return "S"
	case LockExclusive:
		return "X"
	case LockIntentShared:
		return "IS"
	case LockIntentExclusive:
		return "IX"
	case LockSharedIntentExclusive:
		return "SIX"
	}
	return fmt.Sprintf("Mode(%d)", uint8(m))
}

// compatibility is the standard multi-granularity matrix: compatibility[a][b]
// says whether one transaction may hold a while another holds b.
//
//	      IS  IX  S   SIX X
//	IS    y   y   y   y   n
//	IX    y   y   n   n   n
//	S     y   n   y   n   n
//	SIX   y   n   n   n   n
//	X     n   n   n   n   n
var compatibility = [5][5]bool{
	LockShared:                {LockShared: true, LockIntentShared: true},
	LockExclusive:             {},
	LockIntentShared:          {LockShared: true, LockIntentShared: true, LockIntentExclusive: true, LockSharedIntentExclusive: true},
	LockIntentExclusive:       {LockIntentShared: true, LockIntentExclusive: true},
	LockSharedIntentExclusive: {LockIntentShared: true},
}

// compatible reports whether two modes can be held at the same time by
// different transactions.
func compatible(a, b Mode) bool { return compatibility[a][b] }

// covers reports whether holding `held` already grants everything `want` does.
func covers(held, want Mode) bool {
	if held == want || held == LockExclusive {
		return true
	}
	switch want {
	case LockIntentShared:
		return true // every mode lets you read rows below it
	case LockIntentExclusive, LockShared:
		return held == LockSharedIntentExclusive
	}
	return false
}

// supremum is the weakest mode that grants everything both a and b grant. It
// is what a transaction ends up holding when it asks for b while holding a.
// IX plus S is the interesting case: neither covers the other, and the answer
// is SIX rather than X, so other transactions can still read single rows.
func supremum(a, b Mode) Mode {
	switch {
	case covers(a, b):
		return a
	case covers(b, a):
		return b
	}
	// The only incomparable pair below X is {IX, S}; their join is SIX.
	if (a == LockIntentExclusive && b == LockShared) || (a == LockShared && b == LockIntentExclusive) {
		return LockSharedIntentExclusive
	}
	return LockExclusive
}

// Kind distinguishes the objects that can be locked.
type Kind uint8

const (
	KindRow Kind = iota
	KindTable
)

// Key identifies a lockable object. Row locks give per-record isolation;
// table locks are used for schema changes and full-table operations.
type Key struct {
	Kind  Kind
	Table uint32
	RID   storage.RID
}

// RowKey is the lock key for one record of one table.
func RowKey(table uint32, rid storage.RID) Key {
	return Key{Kind: KindRow, Table: table, RID: rid}
}

// TableKey is the lock key for a whole table.
func TableKey(table uint32) Key { return Key{Kind: KindTable, Table: table} }

func (k Key) String() string {
	if k.Kind == KindTable {
		return fmt.Sprintf("table:%d", k.Table)
	}
	return fmt.Sprintf("row:%d:%v", k.Table, k.RID)
}

type waiter struct {
	txn  *Txn
	mode Mode
	ch   chan error
}

type lockEntry struct {
	key     Key
	holders map[ID]Mode
	waiters []*waiter
}

// LockManager arbitrates access to rows and tables.
type LockManager struct {
	mu      sync.Mutex
	table   map[Key]*lockEntry
	timeout time.Duration
	// waitingOn records, for each waiting transaction, the key it is blocked
	// on. That plus the holder sets is the wait-for graph.
	waitingOn map[ID]Key
	txns      map[ID]*Txn

	deadlocks int
}

// NewLockManager creates a lock manager with the given lock wait timeout.
func NewLockManager(timeout time.Duration) *LockManager {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	return &LockManager{
		table:     make(map[Key]*lockEntry),
		waitingOn: make(map[ID]Key),
		txns:      make(map[ID]*Txn),
		timeout:   timeout,
	}
}

// Deadlocks returns how many deadlocks have been broken.
func (lm *LockManager) Deadlocks() int {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	return lm.deadlocks
}

// Acquire takes a lock for t, blocking until it is granted, the wait times
// out, or a deadlock forces t to abort.
func (lm *LockManager) Acquire(t *Txn, key Key, mode Mode) error {
	if t == nil {
		return nil // system operations bypass locking
	}
	lm.mu.Lock()
	lm.txns[t.ID()] = t

	if t.Aborting() {
		lm.mu.Unlock()
		return ErrTxnAborted
	}
	// Already hold something on this key?
	if held, ok := t.heldMode(key); ok {
		want := supremum(held, mode)
		if want == held {
			lm.mu.Unlock()
			return nil // already strong enough
		}
		// Upgrade, e.g. S -> X, IS -> IX, or IX + S -> SIX.
		e := lm.table[key]
		for id, hm := range e.holders {
			if id != t.ID() && !compatible(hm, want) {
				// Somebody else holds a conflicting mode. Wait for them the
				// same way a fresh request would, but keep what we already
				// hold (that is what makes upgrades deadlock-prone, hence the
				// detection below). Upgrades do not queue behind waiters: they
				// already hold the lock, and making them wait for a request
				// that is itself waiting for them would be a deadlock.
				return lm.waitFor(t, key, want, e)
			}
		}
		e.holders[t.ID()] = want
		t.recordLock(key, want)
		lm.mu.Unlock()
		return nil
	}

	e := lm.table[key]
	if e == nil {
		e = &lockEntry{key: key, holders: make(map[ID]Mode)}
		lm.table[key] = e
	}
	if lm.grantable(e, t.ID(), mode) {
		e.holders[t.ID()] = mode
		t.recordLock(key, mode)
		lm.mu.Unlock()
		return nil
	}
	return lm.waitFor(t, key, mode, e)
}

// grantable reports whether a request can be satisfied immediately. Waiters
// ahead in the queue block new requests, which keeps writers from starving.
func (lm *LockManager) grantable(e *lockEntry, id ID, mode Mode) bool {
	for h, hm := range e.holders {
		if h == id {
			continue
		}
		if !compatible(hm, mode) {
			return false
		}
	}
	// Only jump the queue if the request gets along with everyone already
	// waiting. Otherwise a stream of readers could starve a queued writer.
	for _, w := range e.waiters {
		if !compatible(w.mode, mode) {
			return false
		}
	}
	return true
}

// waitFor enqueues the request and blocks. Called with lm.mu held; it always
// releases it.
func (lm *LockManager) waitFor(t *Txn, key Key, mode Mode, e *lockEntry) error {
	w := &waiter{txn: t, mode: mode, ch: make(chan error, 1)}
	e.waiters = append(e.waiters, w)
	lm.waitingOn[t.ID()] = key

	if victim := lm.detectDeadlock(t.ID()); victim != 0 {
		lm.deadlocks++
		if victim == t.ID() {
			lm.removeWaiter(e, w)
			delete(lm.waitingOn, t.ID())
			lm.mu.Unlock()
			t.markAborting()
			return ErrDeadlock
		}
		lm.abortVictimLocked(victim)
	}
	lm.mu.Unlock()

	select {
	case err := <-w.ch:
		return err
	case <-time.After(lm.timeout):
		lm.mu.Lock()
		// The grant may have arrived while the timer was firing.
		select {
		case err := <-w.ch:
			lm.mu.Unlock()
			return err
		default:
		}
		lm.removeWaiter(e, w)
		delete(lm.waitingOn, t.ID())
		lm.mu.Unlock()
		return ErrLockTimeout
	}
}

// removeWaiter takes w out of the queue. Whoever was queued behind it may
// now be grantable, so the queue is looked at again.
func (lm *LockManager) removeWaiter(e *lockEntry, w *waiter) {
	for i, x := range e.waiters {
		if x == w {
			e.waiters = append(e.waiters[:i], e.waiters[i+1:]...)
			lm.grantWaitersLocked(e)
			return
		}
	}
}

// abortVictimLocked marks a transaction as doomed and, if it is blocked, wakes
// it up with ErrDeadlock.
func (lm *LockManager) abortVictimLocked(victim ID) {
	if t := lm.txns[victim]; t != nil {
		t.markAborting()
	}
	key, waiting := lm.waitingOn[victim]
	if !waiting {
		return // it is running; it will notice when it next asks for a lock
	}
	e := lm.table[key]
	if e == nil {
		return
	}
	for _, w := range e.waiters {
		if w.txn.ID() == victim {
			delete(lm.waitingOn, victim)
			w.ch <- ErrDeadlock
			lm.removeWaiter(e, w)
			return
		}
	}
}

// detectDeadlock looks for a cycle in the wait-for graph that contains `from`.
// It returns the transaction to abort (the youngest in the cycle), or 0.
//
// The graph is built on demand: an edge A -> B exists when A is waiting for a
// key that B holds. Building it lazily costs nothing while there is no
// contention, which is the normal case.
func (lm *LockManager) detectDeadlock(from ID) ID {
	visited := map[ID]bool{}
	stack := map[ID]bool{}
	var cycle []ID

	var dfs func(id ID) bool
	dfs = func(id ID) bool {
		visited[id] = true
		stack[id] = true
		if key, waiting := lm.waitingOn[id]; waiting {
			if e := lm.table[key]; e != nil {
				// id is held up by holders whose mode conflicts with the one
				// it asked for, and by conflicting requests queued ahead of it
				// (grants go in FIFO order). Compatible holders are not in the
				// way: with intention locks most holders of a table lock get
				// along, and counting them would report deadlocks that are
				// not there.
				waitMode := waitingMode(e, id)
				holders := make([]ID, 0, len(e.holders))
				for h, hm := range e.holders {
					if h != id && !compatible(hm, waitMode) {
						holders = append(holders, h)
					}
				}
				for _, w := range e.waiters {
					if w.txn.ID() == id {
						break
					}
					if !compatible(w.mode, waitMode) {
						holders = append(holders, w.txn.ID())
					}
				}
				sort.Slice(holders, func(i, j int) bool { return holders[i] < holders[j] })
				for _, h := range holders {
					if stack[h] {
						cycle = append(cycle, h, id)
						return true
					}
					if !visited[h] && dfs(h) {
						cycle = append(cycle, id)
						return true
					}
				}
			}
		}
		stack[id] = false
		return false
	}
	if !dfs(from) {
		return 0
	}
	// Abort the youngest transaction in the cycle: it has done the least work,
	// and using transaction age as the tie-break guarantees progress.
	victim := ID(0)
	for _, id := range cycle {
		if id > victim {
			victim = id
		}
	}
	return victim
}

// waitingMode is the mode transaction id is queued for on e. If it is somehow
// not in the queue, X is the safe answer: it conflicts with every holder, so
// no real wait-for edge is missed.
func waitingMode(e *lockEntry, id ID) Mode {
	for _, w := range e.waiters {
		if w.txn.ID() == id {
			return w.mode
		}
	}
	return LockExclusive
}

// Release drops one lock. Normal code never calls this directly - strict 2PL
// means locks go away at end of transaction - but recovery uses it.
func (lm *LockManager) Release(t *Txn, key Key) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	lm.releaseLocked(t.ID(), key)
}

// ReleaseAll drops every lock held by t and wakes the transactions that were
// waiting for them. This is the "end of transaction" half of strict 2PL.
func (lm *LockManager) ReleaseAll(t *Txn) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	for _, key := range t.lockKeys() {
		lm.releaseLocked(t.ID(), key)
	}
	t.clearLocks()
	delete(lm.waitingOn, t.ID())
	delete(lm.txns, t.ID())
}

func (lm *LockManager) releaseLocked(id ID, key Key) {
	e := lm.table[key]
	if e == nil {
		return
	}
	delete(e.holders, id)
	lm.grantWaitersLocked(e)
	if len(e.holders) == 0 && len(e.waiters) == 0 {
		delete(lm.table, key)
	}
}

// grantWaitersLocked hands the lock to as many queued waiters as compatibility
// allows, in FIFO order.
func (lm *LockManager) grantWaitersLocked(e *lockEntry) {
	for len(e.waiters) > 0 {
		w := e.waiters[0]
		conflict := false
		for h, hm := range e.holders {
			if h != w.txn.ID() && !compatible(hm, w.mode) {
				conflict = true
				break
			}
		}
		if conflict {
			return
		}
		e.waiters = e.waiters[1:]
		e.holders[w.txn.ID()] = w.mode
		w.txn.recordLock(e.key, w.mode)
		delete(lm.waitingOn, w.txn.ID())
		w.ch <- nil
	}
}

// Stats reports lock table size, for tests and for the CLI's status output.
func (lm *LockManager) Stats() (entries, waiters int) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	for _, e := range lm.table {
		entries++
		waiters += len(e.waiters)
	}
	return
}
