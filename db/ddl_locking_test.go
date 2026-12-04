package db

import (
	"errors"
	"sync"
	"testing"
	"time"

	"minidb/txn"
)

// CREATE INDEX back-fills from the heap. Without a table lock that conflicts
// with writers, a row inserted after the back-fill scan passed its page but
// before the new tree was published never got an index entry, and lookups
// through the index silently missed it.
func TestCreateIndexDuringConcurrentInsertsIndexesEveryRow(t *testing.T) {
	for trial := 0; trial < 3; trial++ {
		d := openTestDB(t, t.TempDir())
		tb, err := d.CreateTable("users", usersSchema())
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 2000; i++ {
			if err := d.Update(func(x *txn.Txn) error { _, err := d.Insert(x, tb, userRow(i)); return err }); err != nil {
				t.Fatal(err)
			}
		}
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 2000; i < 4000; i++ {
				if err := d.Update(func(x *txn.Txn) error { _, err := d.Insert(x, tb, userRow(i)); return err }); err != nil {
					t.Errorf("insert %d: %v", i, err)
					return
				}
			}
		}()
		if _, err := d.CreateIndex("users", "users_id", "id", false); err != nil {
			t.Fatal(err)
		}
		wg.Wait()

		rows, err := d.Count(tb)
		if err != nil {
			t.Fatal(err)
		}
		tree, _, ok := tb.IndexOn("id")
		if !ok {
			t.Fatal("index is missing")
		}
		entries, err := tree.Count()
		if err != nil {
			t.Fatal(err)
		}
		if rows != entries {
			t.Fatalf("trial %d: heap has %d rows but the index has %d entries", trial, rows, entries)
		}
		d.Close()
	}
}

// A schema change must wait for every transaction that has uncommitted
// changes in the table: DROP TABLE used to go straight through.
func TestDropTableWaitsForOpenWriter(t *testing.T) {
	d := openTestDB(t, t.TempDir())
	defer d.Close()
	tb, _ := d.CreateTable("users", usersSchema())

	writer, _ := d.Begin()
	if _, err := d.Insert(writer, tb, userRow(1)); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() { done <- d.DropTable("users") }()
	select {
	case err := <-done:
		t.Fatalf("DROP TABLE finished while another transaction had uncommitted rows in it (err=%v)", err)
	case <-time.After(100 * time.Millisecond):
	}
	if err := d.Commit(writer); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("DROP TABLE failed after the writer committed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("DROP TABLE never woke up")
	}
}

// A transaction that looked a table up before it was dropped must not go on to
// write into the dropped table's pages.
func TestWriteToDroppedTableFails(t *testing.T) {
	d := openTestDB(t, t.TempDir())
	defer d.Close()
	tb, _ := d.CreateTable("users", usersSchema())
	if err := d.DropTable("users"); err != nil {
		t.Fatal(err)
	}
	err := d.Update(func(x *txn.Txn) error { _, err := d.Insert(x, tb, userRow(1)); return err })
	if !errors.Is(err, ErrNoSuchTable) {
		t.Fatalf("insert into a dropped table: got %v, want ErrNoSuchTable", err)
	}
}
