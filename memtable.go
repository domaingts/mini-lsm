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

type MemTableIterator struct {
	list   *SkipList
	upper  Bound
	cur    *skipNode
	curKey []byte
	curVal []byte
}

func (m *MemTable) Scan(lower, upper Bound) *MemTableIterator {
	it := &MemTableIterator{
		list:  m.data,
		upper: upper,
	}
	node, k, v := m.data.seekLower(lower)
	if node != nil && upper.allowsUpper(k) {
		it.cur = node
		it.curKey = k
		it.curVal = v
	}
	return it
}

func (it *MemTableIterator) Key() []byte   { return it.curKey }
func (it *MemTableIterator) Value() []byte { return it.curVal }
func (it *MemTableIterator) IsValid() bool { return it.cur != nil }

func (it *MemTableIterator) Next() error {
	if it.cur == nil {
		return nil
	}
	node, k, v := it.list.nextNode(it.cur)
	if node != nil && it.upper.allowsUpper(k) {
		it.cur = node
		it.curKey = k
		it.curVal = v
	} else {
		it.cur = nil
		it.curKey = nil
		it.curVal = nil
	}
	return nil
}
