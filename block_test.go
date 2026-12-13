package lsm

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"
)

func TestBlockBuildEncodeDecode(t *testing.T) {
	builder := NewBlockBuilder(128)

	entries := []kv{
		{"key_001", "val_001"},
		{"key_002", ""},
		{"key_003", "val_003"},
	}
	for _, e := range entries {
		if !builder.Add([]byte(e.k), []byte(e.v)) {
			t.Fatalf("unexpected false when adding %v", e)
		}
	}

	raw := builder.Build().Encode()
	if len(raw) > 128 {
		t.Fatalf("encoded size %d exceeds blockSize 128", len(raw))
	}

	decoded, err := DecodeBlock(raw)
	if err != nil {
		t.Fatalf("DecodeBlock failed: %v", err)
	}
	if !bytes.Equal(raw, decoded.Encode()) {
		t.Fatalf("re-encoded block does not match original bytes")
	}

	it := NewBlockIteratorAndSeekToFirst(decoded)
	got := collectAll(t, it)
	if len(got) != len(entries) {
		t.Fatalf("got %d entries, want %d", len(got), len(entries))
	}
	for i := range entries {
		if got[i] != entries[i] {
			t.Fatalf("entry %d: got %v, wnat %v", i, got[i], entries[i])
		}
	}
}

func TestBlockOversizedFirstEntry(t *testing.T) {
	builder := NewBlockBuilder(16)
	if !builder.Add([]byte("very_long_first_key"), []byte("very_long_first_value")) {
		t.Fatal("first oversized entry must be accepted")
	}

	if builder.Add([]byte("k2"), []byte("v2")) {
		t.Fatal("second entry must be rejected when block already exceeds target size")
	}

	decoded, err := DecodeBlock(builder.Build().Encode())
	if err != nil {
		t.Fatal(err)
	}
	it := NewBlockIteratorAndSeekToFirst(decoded)
	if !it.IsValid() || string(it.key) != "very_long_first_key" || string(it.Value()) != "very_long_first_value" {
		t.Fatalf("unexpected decoded entry: (%q, %q)", it.Key(), it.Value())
	}
}

func TestBlockIteratorSeek(t *testing.T) {
	builder := NewBlockBuilder(4096)
	for i := 1; i <= 9; i += 2 {
		k := fmt.Sprintf("k%02d", i)
		v := fmt.Sprintf("v%02d", i)
		if !builder.Add([]byte(k), []byte(v)) {
			t.Fatalf("failed to add %s", k)
		}
	}
	blk := builder.Build()

	cases := []struct {
		target string
		wantK  string
		valid  bool
	}{
		{"k00", "k01", true},
		{"k01", "k01", true},
		{"k02", "k03", true},
		{"k05", "k05", true},
		{"k08", "k09", true},
		{"k09", "k09", true},
		{"k10", "", false},
	}

	for _, tc := range cases {
		it := NewBlockIteratorAndSeekToKey(blk, []byte(tc.target))
		if it.IsValid() != tc.valid {
			t.Fatalf("seek(%q) valid=%v, want %v", tc.target, it.IsValid(), tc.valid)
		}
		if tc.valid && string(it.Key()) != tc.wantK {
			t.Fatalf("seek (%q) key=%q, want %q", tc.target, it.Key(), tc.wantK)
		}
	}
}

func TestDecodeBlockCorrupted(t *testing.T) {
	if _, err := DecodeBlock([]byte{0x01}); err == nil {
		t.Fatal("expected error for truncated block")
	}
	badCount := make([]byte, 4)
	binary.BigEndian.PutUint16(badCount[2:4], 100)
	if _, err := DecodeBlock(badCount); err == nil {
		t.Fatal("expected error for impossible element count")
	}
	badOff := make([]byte, 6)
	binary.BigEndian.PutUint16(badOff[2:4], 99)
	binary.BigEndian.PutUint16(badOff[4:6], 1)
	if _, err := DecodeBlock(badOff); err == nil {
		t.Fatal("expected error for out-of-range offset")
	}
}
