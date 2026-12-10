package lsm

import "sync/atomic"

type MemTable struct {
	id              uint64
	data            *SkipList
	approximateSize atomic.Int64
}

func NewMemTable(id uint64) *MemTable {
	return &MemTable{
		id:   id,
		data: NewSkipList(),
	}
}

func (m *MemTable) ID() uint64 {
	return m.id
}

func (m *MemTable) Get(key []byte) ([]byte, bool) {
	return m.data.Get(key)
}

func (m *MemTable) Put(key, value []byte) {
	m.data.Put(key, value)
	m.approximateSize.Add(int64(len(key) + len(value)))
}

func (m *MemTable) ApproximateSize() int64 {
	return m.approximateSize.Load()
}
