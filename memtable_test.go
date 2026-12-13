package lsm

import (
	"fmt"
	"sync"
	"testing"
)

func TestMemTableBasicAndTombstone(t *testing.T) {
	db := NewLsmStorageInner(DefaultLsmStorageOptions())

	if _, ok, err := db.Get([]byte("k1")); ok || err != nil {
		t.Fatal("expected k1 not found")
	}

	if err := db.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("k1"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	val, ok, err := db.Get([]byte("k1"))
	if err != nil || !ok || string(val) != "v2" {
		t.Fatalf("got (%q, %v), want (\"v2\", true)", val, ok)
	}

	if err := db.Delete([]byte("k1")); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := db.Get([]byte("k1")); ok || err != nil {
		t.Fatal("expected deleted k1 not found")
	}
}

func TestFreezeOrderAndNoResurrection(t *testing.T) {
	db := NewLsmStorageInner(DefaultLsmStorageOptions())

	// Memtable #0: a -> 1
	_ = db.Put([]byte("a"), []byte("1"))
	_ = db.ForceFreezeMemtable()

	// Memtable #1: a -> 2, b -> 10
	_ = db.Put([]byte("a"), []byte("2"))
	_ = db.Put([]byte("b"), []byte("10"))
	_ = db.ForceFreezeMemtable()

	// Memtable #2 (current): a -> delete
	_ = db.Delete([]byte("a"))

	if val, ok, err := db.Get([]byte("a")); ok || err != nil {
		t.Fatalf("tombstone resurrected old value: %q", val)
	}
	if val, ok, err := db.Get([]byte("b")); !ok || string(val) != "10" || err != nil {
		t.Fatalf("got b=(%q, %v), want (\"10\", true)", val, ok)
	}

	db.stateMu.RLock()
	defer db.stateMu.RUnlock()
	if got := len(db.state.immMemtables); got != 2 {
		t.Fatalf("immMemtables len = %d, want 2", got)
	}
	if db.state.immMemtables[0].ID() != 1 || db.state.immMemtables[1].ID() != 0 {
		t.Fatalf("unexpected imm order: [%d, %d]",
			db.state.immMemtables[0].ID(), db.state.immMemtables[1].ID())
	}
}

func TestAutoFreezeAndConcurrency(t *testing.T) {
	db := NewLsmStorageInner(LsmStorageOptions{TargetSSTSize: 128})

	var wg sync.WaitGroup
	const workers = 8
	const perWorker = 50

	for w := range workers {
		wg.Go(func() {
			for i := range perWorker {
				k := fmt.Appendf(nil, "w%d-k%03d", w, i)
				v := fmt.Appendf(nil, "val-%03d", i)
				if err := db.Put(k, v); err != nil {
					t.Errorf("put failed: %v", err)
				}
				got, ok, err := db.Get(k)
				if err != nil || !ok || string(got) != string(v) {
					t.Errorf("get %s = (%q, %v), want %q", k, got, ok, v)
				}
			}
		})
	}
	wg.Wait()

	db.stateMu.RLock()
	immCount := len(db.state.immMemtables)
	db.stateMu.RUnlock()
	if immCount == 0 {
		t.Fatal("expected auto freeze to produce immutable memtables")
	}
	t.Logf("auto-froze %d immutable memtables without races", immCount)
}
