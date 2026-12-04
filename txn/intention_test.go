package txn

import (
	"path/filepath"
	"testing"
	"time"

	"minidb/storage"
	"minidb/wal"
)

// newFastTimeoutManager is a manager whose lock waits give up almost at once,
// so a test can ask "would this request block?" without waiting seconds.
func newFastTimeoutManager(t testing.TB) *Manager {
	t.Helper()
	lg, err := wal.Open(filepath.Join(t.TempDir(), "t.wal"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { lg.Close() })
	return NewManager(lg, 30*time.Millisecond, 1)
}

// The standard multi-granularity compatibility matrix (Gray et al.): can a
// second transaction be granted `want` on a table while the first holds `held`?
func TestIntentionLockCompatibilityMatrix(t *testing.T) {
	modes := []Mode{LockIntentShared, LockIntentExclusive, LockShared, LockSharedIntentExclusive, LockExclusive}
	//              IS     IX     S      SIX    X      <- requested
	want := [][]bool{
		/* IS  */ {true, true, true, true, false},
		/* IX  */ {true, true, false, false, false},
		/* S   */ {true, false, true, false, false},
		/* SIX */ {true, false, false, false, false},
		/* X   */ {false, false, false, false, false},
	}
	for i, held := range modes {
		for j, req := range modes {
			m := newFastTimeoutManager(t)
			lm := m.Locks()
			key := TableKey(7)
			a, _ := m.Begin()
			b, _ := m.Begin()
			if err := lm.Acquire(a, key, held); err != nil {
				t.Fatalf("%v: first acquire failed: %v", held, err)
			}
			err := lm.Acquire(b, key, req)
			granted := err == nil
			if granted != want[i][j] {
				t.Errorf("held %v, requested %v: granted=%v (err=%v), want granted=%v",
					held, req, granted, err, want[i][j])
			}
			m.Abort(b)
			m.Abort(a)
		}
	}
}

// A transaction that holds IX on a table and then reads the whole table needs
// S as well. It must end up holding SIX, the least mode that covers both:
// other readers of single rows (IS) still get in, other writers (IX) do not.
func TestUpgradeFromIXWithSGivesSIX(t *testing.T) {
	m := newFastTimeoutManager(t)
	lm := m.Locks()
	key := TableKey(7)
	a, _ := m.Begin()
	if err := lm.Acquire(a, key, LockIntentExclusive); err != nil {
		t.Fatal(err)
	}
	if err := lm.Acquire(a, key, LockShared); err != nil {
		t.Fatal(err)
	}
	if got, _ := a.heldMode(key); got != LockSharedIntentExclusive {
		t.Fatalf("held mode after IX then S = %v, want SIX", got)
	}
	b, _ := m.Begin()
	if err := lm.Acquire(b, key, LockIntentShared); err != nil {
		t.Fatalf("IS should be compatible with SIX: %v", err)
	}
	c, _ := m.Begin()
	if err := lm.Acquire(c, key, LockIntentExclusive); err != ErrLockTimeout {
		t.Fatalf("IX against SIX: got %v, want ErrLockTimeout", err)
	}
	m.Abort(c)
	m.Abort(b)
	m.Abort(a)
}

// Asking for a weaker mode than the one held is a no-op, never a downgrade.
func TestWeakerRequestKeepsStrongerMode(t *testing.T) {
	m := newFastTimeoutManager(t)
	lm := m.Locks()
	key := TableKey(7)
	a, _ := m.Begin()
	lm.Acquire(a, key, LockExclusive)
	for _, mode := range []Mode{LockIntentShared, LockIntentExclusive, LockShared, LockSharedIntentExclusive} {
		if err := lm.Acquire(a, key, mode); err != nil {
			t.Fatal(err)
		}
		if got, _ := a.heldMode(key); got != LockExclusive {
			t.Fatalf("after asking for %v, held mode = %v, want X", mode, got)
		}
	}
	m.Abort(a)
}

// A deadlock that runs through the wait queue rather than only through
// holders. A writes in table T (IX) and then waits for row r, which B holds.
// D asks for X on T, a schema change, and waits for A. B asks for IX on T: that
// is compatible with A's IX, but it queues behind D, so B really waits for D.
// The cycle A -> B -> D -> A has to be found, not left to the lock timeout,
// and once the victim leaves the queue whoever was behind it must be granted.
func TestDeadlockThroughWaitQueueIsDetected(t *testing.T) {
	m := newManager(t) // 2s lock timeout
	lm := m.Locks()
	table := TableKey(7)
	row := RowKey(7, storage.RID{PageID: 3, Slot: 1})

	a, _ := m.Begin()
	b, _ := m.Begin()
	d, _ := m.Begin()
	if err := lm.Acquire(a, table, LockIntentExclusive); err != nil {
		t.Fatal(err)
	}
	if err := lm.Acquire(b, row, LockExclusive); err != nil {
		t.Fatal(err)
	}

	type result struct {
		who string
		err error
	}
	results := make(chan result, 3)
	go func() { results <- result{"D", lm.Acquire(d, table, LockExclusive)} }()
	time.Sleep(50 * time.Millisecond) // D is queued
	go func() { results <- result{"B", lm.Acquire(b, table, LockIntentExclusive)} }()
	time.Sleep(50 * time.Millisecond) // B is queued behind D
	go func() { results <- result{"A", lm.Acquire(a, row, LockExclusive)} }()

	deadline := time.After(1500 * time.Millisecond) // well under the 2s lock timeout
	finished := map[string]*Txn{"A": a, "B": b, "D": d}
	sawDeadlock := false
	for len(finished) > 0 {
		select {
		case r := <-results:
			switch {
			case r.err == ErrDeadlock:
				sawDeadlock = true
			case r.err != nil:
				t.Fatalf("%s: %v (want a grant or ErrDeadlock)", r.who, r.err)
			}
			// Whatever happened, this transaction is done: end it so the
			// others can move on.
			if r.err == nil {
				m.Commit(finished[r.who])
			} else {
				m.Abort(finished[r.who])
			}
			delete(finished, r.who)
		case <-deadline:
			t.Fatalf("still waiting on %v after 1.5s: the deadlock was not broken", keys(finished))
		}
	}
	if !sawDeadlock {
		t.Fatal("no transaction was chosen as a deadlock victim")
	}
}

func keys(m map[string]*Txn) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
