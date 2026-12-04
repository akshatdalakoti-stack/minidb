package query

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// SQL statements keep running while indexes are built under them, and the
// indexes come out complete. This is an end to end check of the table locks:
// the race it guards against (a statement planning from tb.Def while CREATE
// INDEX rewrites it) has a narrow window, because looking a table up already
// waits on the catalog mutex that a running CREATE INDEX holds, so this test
// does not reliably fail without the fix. The db package tests do.
func TestQueriesRunWhileIndexIsCreated(t *testing.T) {
	s, d := newSession(t)
	exec(t, s, "CREATE TABLE users (id INT, age INT)")
	exec(t, s, "BEGIN")
	for i := 0; i < 3000; i++ {
		exec(t, s, fmt.Sprintf("INSERT INTO users VALUES (%d, %d)", i, i%40))
	}
	exec(t, s, "COMMIT")

	var stop atomic.Bool
	var inserted atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			r := NewSession(d)
			defer r.Close()
			for i := 0; !stop.Load(); i++ {
				if _, err := r.Exec("SELECT id FROM users WHERE age = 7"); err != nil {
					t.Errorf("select: %v", err)
					return
				}
				if _, err := r.Exec(fmt.Sprintf("INSERT INTO users VALUES (%d, 7)", 100000*(g+1)+i)); err != nil {
					t.Errorf("insert: %v", err)
					return
				}
				inserted.Add(1)
				if _, err := r.Exec("DESCRIBE users"); err != nil {
					t.Errorf("describe: %v", err)
					return
				}
			}
		}(g)
	}
	exec(t, s, "CREATE INDEX users_age ON users (age)")
	exec(t, s, "CREATE INDEX users_id ON users (id)")
	stop.Store(true)
	wg.Wait()

	res := exec(t, s, "SELECT id FROM users WHERE age = 7")
	if !strings.HasPrefix(res.Plan, "index") {
		t.Fatalf("plan = %q, want an index lookup", res.Plan)
	}
	// Seeded rows with age 7 (i%40 == 7), plus every row the goroutines added.
	if got, want := len(res.Rows), 3000/40+int(inserted.Load()); got != want {
		t.Fatalf("index lookup found %d rows with age 7, want %d", got, want)
	}
}

// Schema changes run in a transaction of their own, so inside BEGIN they
// cannot be part of the user's transaction (ROLLBACK would not undo them), and
// with table locks they would wait on the session's own locks until the lock
// timeout. They are refused straight away instead.
func TestDDLIsRefusedInsideExplicitTransaction(t *testing.T) {
	s, _ := newSession(t)
	exec(t, s, "CREATE TABLE t (id INT)")
	exec(t, s, "BEGIN")
	exec(t, s, "INSERT INTO t VALUES (1)")
	for _, sql := range []string{
		"DROP TABLE t",
		"CREATE INDEX t_id ON t (id)",
		"CREATE TABLE u (id INT)",
	} {
		start := time.Now()
		_, err := s.Exec(sql)
		if err == nil {
			t.Fatalf("%s inside BEGIN succeeded, want an error", sql)
		}
		if !strings.Contains(err.Error(), "transaction") {
			t.Fatalf("%s: error %q does not say why", sql, err)
		}
		if d := time.Since(start); d > time.Second {
			t.Fatalf("%s took %v to fail: it waited on a lock instead of being refused", sql, d)
		}
	}
	if !s.InTransaction() {
		t.Fatal("the refused statement ended the user's transaction")
	}
	exec(t, s, "COMMIT")
	exec(t, s, "DROP TABLE t") // fine outside a transaction
}
