package lsm

import (
	"bytes"
	"container/list"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"sort"
	"sync"
)

const sizeOfU32 = 4

type FileObject struct {
	file *os.File
	size uint64
}

func CreateFileObject(path string, data []byte) (*FileObject, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return nil, err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return nil, err
	}
	return &FileObject{file: f, size: uint64(len(data))}, nil
}

func OpenFileObject(path string) (*FileObject, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return &FileObject{file: f, size: uint64(info.Size())}, nil
}

func (fo *FileObject) Read(offset, length uint64) ([]byte, error) {
	if offset+length > fo.size {
		return nil, fmt.Errorf("file read out of bounds: offset=%d len=%d size=%d", offset, length, fo.size)
	}
	buf := make([]byte, length)
	if _, err := fo.file.ReadAt(buf, int64(offset)); err != nil {
		return nil, err
	}
	return buf, nil
}

func (fo *FileObject) Size() uint64 { return fo.size }
func (fo *FileObject) Close() error { return fo.file.Close() }

type BlockCacheKey struct {
	sstID    uint64
	blockIdx int
}

type cacheEntry struct {
	key   BlockCacheKey
	block *Block
}

type BlockCache struct {
	mu       sync.Mutex
	capacity int
	ll       *list.List
	items    map[BlockCacheKey]*list.Element
	hits     uint64
	misses   uint64
}

func NewBlockCache(capacity int) *BlockCache {
	return &BlockCache{
		capacity: capacity,
		ll:       list.New(),
		items:    make(map[BlockCacheKey]*list.Element),
	}
}

func (c *BlockCache) GetOrLoad(key BlockCacheKey, loader func() (*Block, error)) (*Block, error) {
	if c.capacity <= 0 {
		return loader()
	}

	c.mu.Lock()
	if elem, ok := c.items[key]; ok {
		c.ll.MoveToFront(elem)
		c.hits++
		blk := elem.Value.(*cacheEntry).block
		c.mu.Unlock()
		return blk, nil
	}
	c.misses++
	c.mu.Unlock()

	blk, err := loader()
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.items[key]; ok {
		c.ll.MoveToFront(elem)
		return elem.Value.(*cacheEntry).block, nil
	}
	elem := c.ll.PushFront(&cacheEntry{key: key, block: blk})
	c.items[key] = elem
	if c.ll.Len() > c.capacity {
		oldest := c.ll.Back()
		if oldest != nil {
			c.ll.Remove(oldest)
			delete(c.items, oldest.Value.(*cacheEntry).key)
		}
	}
	return blk, nil
}

func (c *BlockCache) Stats() (hits, misses uint64, size int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.hits, c.misses, c.ll.Len()
}

type BlockMeta struct {
	Offset   uint32
	FirstKey []byte
	LastKey  []byte
}

func encodeBlockMeta(metas []BlockMeta) []byte {
	estimated := sizeOfU32
	for _, m := range metas {
		estimated += sizeOfU32 + sizeOfU16 + len(m.FirstKey) + sizeOfU16 + len(m.LastKey)
	}
	buf := make([]byte, 0, estimated)

	var u32Buf [sizeOfU32]byte
	var u16Buf [sizeOfU16]byte

	binary.BigEndian.PutUint32(u32Buf[:], uint32(len(metas)))
	buf = append(buf, u32Buf[:]...)

	for _, m := range metas {
		binary.BigEndian.PutUint32(u32Buf[:], m.Offset)
		buf = append(buf, u32Buf[:]...)

		binary.BigEndian.PutUint16(u16Buf[:], uint16(len(m.FirstKey)))
		buf = append(buf, u16Buf[:]...)
		buf = append(buf, m.FirstKey...)

		binary.BigEndian.PutUint16(u16Buf[:], uint16(len(m.LastKey)))
		buf = append(buf, u16Buf[:]...)
		buf = append(buf, m.LastKey...)
	}
	return buf
}

func decodeBlockMeta(raw []byte) ([]BlockMeta, error) {
	if len(raw) < sizeOfU32 {
		return nil, errors.New("corrupted block meta: too short")
	}
	numMetas := int(binary.BigEndian.Uint32(raw[:sizeOfU32]))
	pos := sizeOfU32

	metas := make([]BlockMeta, 0, numMetas)
	for range numMetas {
		if pos+sizeOfU32+sizeOfU16 > len(raw) {
			return nil, errors.New("corrupted block meta: truncated offset/firstKeyLen")
		}
		offset := binary.BigEndian.Uint32(raw[pos : pos+sizeOfU32])
		pos += sizeOfU32

		firstLen := int(binary.BigEndian.Uint16(raw[pos : pos+sizeOfU16]))
		pos += sizeOfU16
		if pos+firstLen+sizeOfU16 > len(raw) {
			return nil, errors.New("corrupted block meta: truncated firstKey/lastKeyLen")
		}
		firstKey := bytes.Clone(raw[pos : pos+firstLen])
		pos += firstLen

		lastLen := int(binary.BigEndian.Uint16(raw[pos : pos+sizeOfU16]))
		pos += sizeOfU16
		if pos+lastLen > len(raw) {
			return nil, errors.New("corrupted block meta: truncated lastKey")
		}
		lastKey := bytes.Clone(raw[pos : pos+lastLen])
		pos += lastLen

		metas = append(metas, BlockMeta{
			Offset:   offset,
			FirstKey: firstKey,
			LastKey:  lastKey,
		})
	}
	if pos != len(raw) {
		return nil, fmt.Errorf("corrupted block meta: %d trailing bytes", len(raw)-pos)
	}
	return metas, nil
}

type SsTableBuilder struct {
	builder   *BlockBuilder
	firstKey  []byte
	lastKey   []byte
	data      []byte
	meta      []BlockMeta
	blockSize int
}

func NewSsTableBuilder(blockSize int) *SsTableBuilder {
	return &SsTableBuilder{
		builder:   NewBlockBuilder(blockSize),
		blockSize: blockSize,
	}
}

func (b *SsTableBuilder) Add(key, value []byte) {
	if len(b.firstKey) == 0 {
		b.firstKey = bytes.Clone(key)
	}
	if b.builder.Add(key, value) {
		b.lastKey = bytes.Clone(key)
		return
	}

	b.finishBlock()
	if !b.builder.Add(key, value) {
		panic("fresh empty block must accept first entry")
	}
	b.firstKey = bytes.Clone(key)
	b.lastKey = bytes.Clone(key)
}

func (b *SsTableBuilder) finishBlock() {
	if b.builder.IsEmpty() {
		return
	}
	encoded := b.builder.Build().Encode()
	b.meta = append(b.meta, BlockMeta{
		Offset:   uint32(len(b.data)),
		FirstKey: b.firstKey,
		LastKey:  b.lastKey,
	})
	b.data = append(b.data, encoded...)

	b.builder = NewBlockBuilder(b.blockSize)
	b.firstKey = nil
	b.lastKey = nil
}

func (b *SsTableBuilder) EstimatedSize() int {
	if b.builder.IsEmpty() {
		return len(b.data)
	}
	return len(b.data) + b.builder.estimatedSize()
}

func (b *SsTableBuilder) Build(id uint64, blockCache *BlockCache, path string) (*SsTable, error) {
	b.finishBlock()
	if len(b.meta) == 0 {
		return nil, errors.New("cannot build an empty SST")
	}

	metaOffset := uint32(len(b.data))
	metaBytes := encodeBlockMeta(b.meta)

	buf := make([]byte, 0, len(b.data)+len(metaBytes)+sizeOfU32)
	buf = append(buf, b.data...)
	buf = append(buf, metaBytes...)

	var offBuf [sizeOfU32]byte
	binary.BigEndian.PutUint32(offBuf[:], metaOffset)
	buf = append(buf, offBuf[:]...)

	file, err := CreateFileObject(path, buf)
	if err != nil {
		return nil, err
	}

	return &SsTable{
		file:            file,
		blockMeta:       b.meta,
		blockMetaOffset: metaOffset,
		id:              id,
		blockCache:      blockCache,
		firstKey:        bytes.Clone(b.meta[0].FirstKey),
		lastKey:         bytes.Clone(b.meta[len(b.meta)-1].LastKey),
	}, nil
}

type SsTable struct {
	file            *FileObject
	blockMeta       []BlockMeta
	blockMetaOffset uint32
	id              uint64
	blockCache      *BlockCache
	firstKey        []byte
	lastKey         []byte
}

func OpenSsTable(id uint64, blockCache *BlockCache, file *FileObject) (*SsTable, error) {
	fileSize := file.Size()
	if fileSize < sizeOfU32 {
		return nil, errors.New("corrupted SST: file too short")
	}

	rawMetaOff, err := file.Read(fileSize-sizeOfU32, sizeOfU32)
	if err != nil {
		return nil, err
	}
	metaOffset := binary.BigEndian.Uint32(rawMetaOff)
	if uint64(metaOffset) > fileSize-sizeOfU32 {
		return nil, fmt.Errorf("corrupted SST: metaOffset %d exceeds file size %d", metaOffset, fileSize)
	}

	rawMeta, err := file.Read(uint64(metaOffset), fileSize-sizeOfU32-uint64(metaOffset))
	if err != nil {
		return nil, err
	}
	metas, err := decodeBlockMeta(rawMeta)
	if err != nil {
		return nil, err
	}
	if len(metas) == 0 {
		return nil, errors.New("corrupted SST: zero blocks")
	}

	return &SsTable{
		file:            file,
		blockMeta:       metas,
		blockMetaOffset: metaOffset,
		id:              id,
		blockCache:      blockCache,
		firstKey:        bytes.Clone(metas[0].FirstKey),
		lastKey:         bytes.Clone(metas[len(metas)-1].LastKey),
	}, nil
}

func (t *SsTable) ID() uint64        { return t.id }
func (t *SsTable) FirstKey() []byte  { return t.firstKey }
func (t *SsTable) LastKey() []byte   { return t.lastKey }
func (t *SsTable) NumOfBlocks() int  { return len(t.blockMeta) }
func (t *SsTable) TableSize() uint64 { return t.file.Size() }
func (t *SsTable) Close() error      { return t.file.Close() }

func (t *SsTable) ReadBlock(blockIdx int) (*Block, error) {
	if blockIdx < 0 || blockIdx >= len(t.blockMeta) {
		return nil, fmt.Errorf("block index %d out of range [0, %d)", blockIdx, len(t.blockMeta))
	}
	offset := uint64(t.blockMeta[blockIdx].Offset)
	var offsetEnd uint64
	if blockIdx+1 < len(t.blockMeta) {
		offsetEnd = uint64(t.blockMeta[blockIdx+1].Offset)
	} else {
		offsetEnd = uint64(t.blockMetaOffset)
	}
	raw, err := t.file.Read(offset, offsetEnd-offset)
	if err != nil {
		return nil, err
	}
	return DecodeBlock(raw)
}

func (t *SsTable) ReadBlockCached(blockIdx int) (*Block, error) {
	if t.blockCache != nil {
		return t.blockCache.GetOrLoad(BlockCacheKey{sstID: t.id, blockIdx: blockIdx}, func() (*Block, error) {
			return t.ReadBlock(blockIdx)
		})
	}
	return t.ReadBlock(blockIdx)
}

func (t *SsTable) FindBlockIdx(key []byte) int {
	idx := sort.Search(len(t.blockMeta), func(i int) bool {
		return bytes.Compare(t.blockMeta[i].FirstKey, key) > 0
	})
	if idx > 0 {
		idx--
	}
	return idx
}

type SsTableIterator struct {
	table   *SsTable
	blkIter *BlockIterator
	blkIdx  int
}

var _ StorageIterator = (*SsTableIterator)(nil)

func NewSsTableIteratorAndSeekToFirst(table *SsTable) (*SsTableIterator, error) {
	blk, err := table.ReadBlockCached(0)
	if err != nil {
		return nil, err
	}
	return &SsTableIterator{
		table:   table,
		blkIter: NewBlockIteratorAndSeekToFirst(blk),
		blkIdx:  0,
	}, nil
}

func NewSsTableIteratorAndSeekToKey(table *SsTable, key []byte) (*SsTableIterator, error) {
	blkIdx, blkIter, err := seekToKeyInTable(table, key)
	if err != nil {
		return nil, err
	}
	return &SsTableIterator{
		table:   table,
		blkIter: blkIter,
		blkIdx:  blkIdx,
	}, nil
}

func seekToKeyInTable(table *SsTable, key []byte) (int, *BlockIterator, error) {
	blkIdx := table.FindBlockIdx(key)
	blk, err := table.ReadBlockCached(blkIdx)
	if err != nil {
		return 0, nil, err
	}
	blkIter := NewBlockIteratorAndSeekToKey(blk, key)
	if !blkIter.IsValid() {
		blkIdx++
		if blkIdx < table.NumOfBlocks() {
			nextBlk, err := table.ReadBlockCached(blkIdx)
			if err != nil {
				return 0, nil, err
			}
			blkIter = NewBlockIteratorAndSeekToFirst(nextBlk)
		}
	}
	return blkIdx, blkIter, nil
}

func (it *SsTableIterator) Key() []byte   { return it.blkIter.Key() }
func (it *SsTableIterator) Value() []byte { return it.blkIter.Value() }
func (it *SsTableIterator) IsValid() bool { return it.blkIter != nil && it.blkIter.IsValid() }

func (it *SsTableIterator) Next() error {
	if err := it.blkIter.Next(); err != nil {
		return err
	}
	if !it.blkIter.IsValid() {
		it.blkIdx++
		if it.blkIdx < it.table.NumOfBlocks() {
			blk, err := it.table.ReadBlockCached(it.blkIdx)
			if err != nil {
				return err
			}
			it.blkIter = NewBlockIteratorAndSeekToFirst(blk)
		}
	}
	return nil
}

func (it *SsTableIterator) SeekToFirst() error {
	blk, err := it.table.ReadBlockCached(0)
	if err != nil {
		return err
	}
	it.blkIdx = 0
	it.blkIter = NewBlockIteratorAndSeekToFirst(blk)
	return nil
}

func (it *SsTableIterator) SeekToKey(key []byte) error {
	blkIdx, blkIter, err := seekToKeyInTable(it.table, key)
	if err != nil {
		return err
	}
	it.blkIdx = blkIdx
	it.blkIter = blkIter
	return nil
}
