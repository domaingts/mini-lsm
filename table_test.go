package lsm

import (
	"fmt"
	"path/filepath"
	"testing"
)

func TestSsTableBuildOpenAndIterate(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "00001.sst")
	cache := NewBlockCache(64)

	builder := NewSsTableBuilder(128)
	const total = 100
	for i := range total {
		k := fmt.Sprintf("key_%04d", i)
		v := fmt.Sprintf("val_%04d", i)
		builder.Add([]byte(k), []byte(v))
	}

	sst, err := builder.Build(1, cache, path)
	if err != nil {
		t.Fatal(err)
	}
	if sst.NumOfBlocks() <= 5 {
		t.Fatalf("expected many blocks, got %d", sst.NumOfBlocks())
	}
	_ = sst.Close()

	fo, err := OpenFileObject(path)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenSsTable(1, cache, fo)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	if string(reopened.FirstKey()) != "key_0000" || string(reopened.LastKey()) != "key_0099" {
		t.Fatalf("unexpected first/last key: %q / %q", reopened.FirstKey(), reopened.LastKey())
	}

	it, err := NewSsTableIteratorAndSeekToFirst(reopened)
	if err != nil {
		t.Fatal(err)
	}
	got := collectAll(t, it)
	if len(got) != total {
		t.Fatalf("got %d entries, want %d", len(got), total)
	}
	for i := range total {
		wantK := fmt.Sprintf("key_%04d", i)
		wantV := fmt.Sprintf("val_%04d", i)
		if got[i].k != wantK || got[i].v != wantV {
			t.Fatalf("entry %d: got %v, want (%s, %s)", i, got[i], wantK, wantV)
		}
	}
}
func TestSsTableSeekAcrossBlockGap(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "gap.sst")

	builder := NewSsTableBuilder(30)
	for _, k := range []string{"a", "b", "c", "e", "f", "g"} {
		builder.Add([]byte(k), []byte(k))
	}
	sst, err := builder.Build(1, nil, path)
	if err != nil {
		t.Fatal(err)
	}
	defer sst.Close()

	if sst.NumOfBlocks() != 2 {
		t.Fatalf("expected 2 blocks, got %d", sst.NumOfBlocks())
	}

	cases := []struct {
		target string
		want   string
		valid  bool
	}{
		{"0", "a", true},
		{"b", "b", true},
		{"d", "e", true},
		{"e", "e", true},
		{"g", "g", true},
		{"z", "", false},
	}

	for _, tc := range cases {
		it, err := NewSsTableIteratorAndSeekToKey(sst, []byte(tc.target))
		if err != nil {
			t.Fatalf("seek(%q) error: %v", tc.target, err)
		}
		if it.IsValid() != tc.valid {
			t.Fatalf("seek(%q) valid=%v, want %v", tc.target, it.IsValid(), tc.valid)
		}
		if tc.valid && string(it.Key()) != tc.want {
			t.Fatalf("seek(%q) key=%q, want %q", tc.target, it.Key(), tc.want)
		}
	}
}

func TestBlockCacheIsolationAndLRU(t *testing.T) {
	dir := t.TempDir()
	cache := NewBlockCache(2)

	buildOne := func(id uint64, valPrefix string) *SsTable {
		b := NewSsTableBuilder(32)
		for i := range 6 {
			b.Add(fmt.Appendf(nil, "k%d", i), fmt.Appendf(nil, "%s%d", valPrefix, i))
		}
		sst, err := b.Build(id, cache, filepath.Join(dir, fmt.Sprintf("%d.sst", id)))
		if err != nil {
			t.Fatal(err)
		}
		return sst
	}

	sst1 := buildOne(1, "A")
	defer sst1.Close()
	sst2 := buildOne(2, "B")
	defer sst2.Close()

	it1, _ := NewSsTableIteratorAndSeekToFirst(sst1)
	it2, _ := NewSsTableIteratorAndSeekToFirst(sst2)
	if string(it1.Value()) != "A0" || string(it2.Value()) != "B0" {
		t.Fatalf("cache collision! sst1=%q sst2=%q", it1.Value(), it2.Value())
	}

	_, _ = sst1.ReadBlockCached(0)
	hits, misses, size := cache.Stats()
	if hits != 1 || misses != 2 || size != 2 {
		t.Fatalf("unexpected cache stats: hits=%d misses=%d size=%d", hits, misses, size)
	}

	_, _ = sst1.ReadBlockCached(1)
	_, _, size = cache.Stats()
	if size != 2 {
		t.Fatalf("expected LRU cap 2, got %d", size)
	}
}
