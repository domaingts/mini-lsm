package lsm

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

const sizeOfU16 = 2

type Block struct {
	data    []byte
	offsets []uint16
}

func (b *Block) Encode() []byte {
	totalSize := len(b.data) + len(b.offsets)*sizeOfU16 + sizeOfU16
	buf := make([]byte, totalSize)

	copy(buf, b.data)
	pos := len(b.data)
	for _, off := range b.offsets {
		binary.BigEndian.PutUint16(buf[pos:pos+sizeOfU16], off)
		pos += sizeOfU16
	}
	binary.BigEndian.PutUint16(buf[pos:pos+sizeOfU16], uint16(len(b.offsets)))
	return buf
}

func DecodeBlock(raw []byte) (*Block, error) {
	if len(raw) < sizeOfU16 {
		return nil, errors.New("block too short: missing element count")
	}

	numElements := int(binary.BigEndian.Uint16(raw[len(raw)-sizeOfU16:]))
	dataEnd := len(raw) - sizeOfU16 - numElements*sizeOfU16
	if dataEnd < 0 {
		return nil, fmt.Errorf("corrupted block: impossible element count %d for size %d", numElements, len(raw))
	}

	offsets := make([]uint16, numElements)
	for i := range numElements {
		pos := dataEnd + i*sizeOfU16
		off := binary.BigEndian.Uint16(raw[pos : pos+sizeOfU16])
		if int(off) >= dataEnd {
			return nil, fmt.Errorf("currupted block: offset %d out of data range [0, %d)", off, dataEnd)
		}
		if i > 0 && off <= offsets[i-1] {
			return nil, fmt.Errorf("currupted block: non-monotonic offset %d <= %d", off, offsets[i-1])
		}
		offsets[i] = off
	}

	return &Block{
		data:    bytes.Clone(raw[:dataEnd]),
		offsets: offsets,
	}, nil
}

type BlockBuilder struct {
	offsets   []uint16
	data      []byte
	blockSize int
}

func NewBlockBuilder(blockSize int) *BlockBuilder {
	return &BlockBuilder{
		blockSize: blockSize,
	}
}

func (b *BlockBuilder) IsEmpty() bool {
	return len(b.offsets) == 0
}

func (b *BlockBuilder) estimatedSize() int {
	return len(b.data) + len(b.offsets)*sizeOfU16 + sizeOfU16
}

func (b *BlockBuilder) Add(key, value []byte) bool {
	if len(key) == 0 {
		panic("block key must not be empty")
	}
	if len(key) > math.MaxUint16 || len(value) > math.MaxUint16 {
		panic("key or value exceeds uint16 max length")
	}

	entryOverhead := len(key) + len(value) + 3*sizeOfU16
	if !b.IsEmpty() {
		if b.estimatedSize()+entryOverhead > b.blockSize {
			return false
		}
		if len(b.data) > math.MaxUint16 || len(b.offsets) >= math.MaxUint16 {
			return false
		}
	}

	b.offsets = append(b.offsets, uint16(len(b.data)))

	var lenBuf [sizeOfU16]byte
	binary.BigEndian.PutUint16(lenBuf[:], uint16(len(key)))
	b.data = append(b.data, lenBuf[:]...)
	b.data = append(b.data, key...)

	binary.BigEndian.PutUint16(lenBuf[:], uint16(len(value)))
	b.data = append(b.data, lenBuf[:]...)
	b.data = append(b.data, value...)
	return true
}

func (b *BlockBuilder) Build() *Block {
	if b.IsEmpty() {
		panic("cannot build an empty block")
	}
	return &Block{
		data:    b.data,
		offsets: b.offsets,
	}
}

type BlockIterator struct {
	block    *Block
	key      []byte
	valStart int
	valEnd   int
	idx      int
}

var _ StorageIterator = (*BlockIterator)(nil)

func NewBlockIteratorAndSeekToFirst(block *Block) *BlockIterator {
	it := &BlockIterator{block: block}
	it.SeekToFirst()
	return it
}

func NewBlockIteratorAndSeekToKey(block *Block, key []byte) *BlockIterator {
	it := &BlockIterator{block: block}
	it.SeekToKey(key)
	return it
}

func (it *BlockIterator) Key() []byte {
	return it.key
}

func (it *BlockIterator) Value() []byte {
	return it.block.data[it.valStart:it.valEnd]
}

func (it *BlockIterator) IsValid() bool {
	return len(it.key) > 0
}

func (it *BlockIterator) Next() error {
	it.idx++
	it.seekTo(it.idx)
	return nil
}

func (it *BlockIterator) SeekToFirst() {
	it.seekTo(0)
}

func (it *BlockIterator) SeekToKey(target []byte) {
	low, high := 0, len(it.block.offsets)
	for low < high {
		mid := low + (high-low)/2
		it.seekTo(mid)
		if bytes.Compare(it.key, target) < 0 {
			low = mid + 1
		} else {
			high = mid
		}
	}
	it.seekTo(low)
}

func (it *BlockIterator) seekTo(idx int) {
	if idx >= len(it.block.offsets) {
		it.key = nil
		it.valStart = 0
		it.valEnd = 0
		it.idx = len(it.block.offsets)
		return
	}
	off := int(it.block.offsets[idx])
	it.seekToOffset(off)
	it.idx = idx
}

func (it *BlockIterator) seekToOffset(off int) {
	keyLen := int(binary.BigEndian.Uint16(it.block.data[off : off+sizeOfU16]))
	keyStart := off + sizeOfU16
	keyEnd := keyStart + keyLen
	it.key = bytes.Clone(it.block.data[keyStart:keyEnd])

	valLen := int(binary.BigEndian.Uint16(it.block.data[keyEnd : keyEnd+sizeOfU16]))
	it.valStart = keyEnd + sizeOfU16
	it.valEnd = it.valStart + valLen
}
