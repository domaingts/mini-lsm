package lsm

import (
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
)

type kv struct{ k, v string }

type sliceIter struct {
	items []kv
	idx   int
	errAt int
}

func newSliceIter(items []kv) *sliceIter {
	return &sliceIter{items: items, errAt: -1}
}
func (s *sliceIter) Key() []byte   { return []byte(s.items[s.idx].k) }
func (s *sliceIter) Value() []byte { return []byte(s.items[s.idx].v) }
func (s *sliceIter) IsValid() bool { return s.idx < len(s.items) }
func (s *sliceIter) Next() error {
	s.idx++
	if s.errAt >= 0 && s.idx == s.errAt {
		return errors.New("simulated io error")
	}
	return nil
}

func collectAll(t *testing.T, it StorageIterator) []kv {
	t.Helper()
	var out []kv
	for it.IsValid() {
		out = append(out, kv{string(it.Key()), string(it.Value())})
		if err := it.Next(); err != nil {
			t.Fatalf("unexpected Next error: %v", err)
		}
	}
	return out
}

func TestMergeIteratorPrecedenceAndKeepTombstone(t *testing.T) {
	i0 := newSliceIter([]kv{{"b", ""}, {"c", "4"}, {"d", "5"}})
	i1 := newSliceIter([]kv{{"a", "1"}, {"b", "2"}, {"c", "3"}})
	i2 := newSliceIter([]kv{{"e", "4"}})

	m := NewMergeIterator([]StorageIterator{i0, i1, i2})
	got := collectAll(t, m)
	want := []kv{{"a", "1"}, {"b", ""}, {"c", "4"}, {"d", "5"}, {"e", "4"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("MergeIterator got %v, want %v", got, want)
	}
}

func TestLsmScanBoundsAndTombstones(t *testing.T) {
	db := NewLsmStorageInner(DefaultLsmStorageOptions())

	// the oldest table：a=1, b=1, c=1, d=1
	_ = db.Put([]byte("a"), []byte("1"))
	_ = db.Put([]byte("b"), []byte("1"))
	_ = db.Put([]byte("c"), []byte("1"))
	_ = db.Put([]byte("d"), []byte("1"))
	_ = db.ForceFreezeMemtable()

	// the middle table：b=2, c=del
	_ = db.Put([]byte("b"), []byte("2"))
	_ = db.Delete([]byte("c"))
	_ = db.ForceFreezeMemtable()

	// the latest table：a=del, d=3, e=3
	_ = db.Delete([]byte("a"))
	_ = db.Put([]byte("d"), []byte("3"))
	_ = db.Put([]byte("e"), []byte("3"))

	it, err := db.Scan(Unbounded(), Unbounded())
	if err != nil {
		t.Fatal(err)
	}
	wantFull := []kv{{"b", "2"}, {"d", "3"}, {"e", "3"}}
	if got := collectAll(t, it); !reflect.DeepEqual(got, wantFull) {
		t.Fatalf("full scan got %v, want %v", got, wantFull)
	}

	if err := it.Next(); err != nil || it.IsValid() {
		t.Fatalf("expected fused EOF safe no-op, got err=%v valid=%v", err, it.IsValid())
	}

	it2, err := db.Scan(Excluded([]byte("b")), Excluded([]byte("e")))
	if err != nil {
		t.Fatal(err)
	}
	wantRange := []kv{{"d", "3"}}
	if got := collectAll(t, it2); !reflect.DeepEqual(got, wantRange) {
		t.Fatalf("range scan got %v, want %v", got, wantRange)
	}
}
func TestFusedIteratorErrorPropagation(t *testing.T) {
	bad := &sliceIter{items: []kv{{"a", "1"}, {"b", "2"}}, errAt: 1}
	good := newSliceIter([]kv{{"a", "old"}, {"c", "3"}})

	fused := NewFusedIterator(NewMergeIterator([]StorageIterator{bad, good}))
	if !fused.IsValid() || string(fused.Key()) != "a" {
		t.Fatalf("expected initial key 'a'")
	}
	if err := fused.Next(); err == nil {
		t.Fatal("expected error from Next()")
	}
	if fused.IsValid() {
		t.Fatal("iterator must be invalid after error")
	}
	if err := fused.Next(); err == nil {
		t.Fatal("expected sticky error on subsequent Next()")
	}
}

func TestConcurrentPutAndScan(t *testing.T) {
	db := NewLsmStorageInner(LsmStorageOptions{TargetSSTSize: 256})
	var wg sync.WaitGroup

	// 写协程
	wg.Go(func() {
		for i := range 200 {
			_ = db.Put(fmt.Appendf(nil, "k%04d", i), []byte("v"))
		}
	})

	for range 4 {
		wg.Go(func() {
			for range 20 {
				it, err := db.Scan(Unbounded(), Unbounded())
				if err != nil {
					t.Errorf("scan err: %v", err)
					return
				}
				var prev string
				for it.IsValid() {
					cur := string(it.Key())
					if prev != "" && cur <= prev {
						t.Errorf("keys not strictly sorted/unique: %q after %q", cur, prev)
					}
					prev = cur
					if err := it.Next(); err != nil {
						t.Errorf("next err: %v", err)
						return
					}
				}
			}
		})
	}
	wg.Wait()
}
