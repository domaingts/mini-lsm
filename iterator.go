package lsm

import (
	"bytes"
	"container/heap"
	"errors"
)

type StorageIterator interface {
	Key() []byte
	Value() []byte
	IsValid() bool
	Next() error
}

type BoundKind int

const (
	BoundUnbounded BoundKind = iota
	BoundIncluded
	BoundExcluded
)

type Bound struct {
	Kind BoundKind
	Key  []byte
}

func Unbounded() Bound        { return Bound{Kind: BoundUnbounded} }
func Included(k []byte) Bound { return Bound{Kind: BoundIncluded, Key: k} }
func Excluded(k []byte) Bound { return Bound{Kind: BoundExcluded, Key: k} }

func (b Bound) allowsUpper(key []byte) bool {
	switch b.Kind {
	case BoundUnbounded:
		return true
	case BoundIncluded:
		return bytes.Compare(key, b.Key) <= 0
	case BoundExcluded:
		return bytes.Compare(key, b.Key) < 0
	default:
		return false
	}
}

type heapWrapper struct {
	index int
	iter  StorageIterator
}

type mergeHeap []*heapWrapper

func (h mergeHeap) Len() int { return len(h) }
func (h mergeHeap) Less(i, j int) bool {
	return wrapperLess(h[i], h[j])
}
func (h mergeHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *mergeHeap) Push(x any)   { *h = append(*h, x.(*heapWrapper)) }
func (h *mergeHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return item
}

func wrapperLess(a, b *heapWrapper) bool {
	cmp := bytes.Compare(a.iter.Key(), b.iter.Key())
	if cmp != 0 {
		return cmp < 0
	}
	return a.index < b.index
}

type MergeIterator struct {
	iters   mergeHeap
	current *heapWrapper
}

func NewMergeIterator(iters []StorageIterator) *MergeIterator {
	h := make(mergeHeap, 0, len(iters))
	for i, it := range iters {
		if it != nil && it.IsValid() {
			h = append(h, &heapWrapper{index: i, iter: it})
		}
	}
	heap.Init(&h)

	var cur *heapWrapper
	if h.Len() > 0 {
		cur = heap.Pop(&h).(*heapWrapper)
	}
	return &MergeIterator{
		iters:   h,
		current: cur,
	}
}

func (m *MergeIterator) Key() []byte   { return m.current.iter.Key() }
func (m *MergeIterator) Value() []byte { return m.current.iter.Value() }
func (m *MergeIterator) IsValid() bool { return m.current != nil && m.current.iter.IsValid() }

func (m *MergeIterator) Next() error {
	if m.current == nil {
		return nil
	}

	curKey := m.current.iter.Key()
	for m.iters.Len() > 0 {
		top := m.iters[0]
		if !bytes.Equal(top.iter.Key(), curKey) {
			break
		}
		if err := top.iter.Next(); err != nil {
			heap.Pop(&m.iters)
			m.current = nil
			return err
		}
		if !top.iter.IsValid() {
			heap.Pop(&m.iters)
		} else {
			heap.Fix(&m.iters, 0)
		}
	}

	if err := m.current.iter.Next(); err != nil {
		m.current = nil
		return err
	}

	if !m.current.iter.IsValid() {
		if m.iters.Len() > 0 {
			m.current = heap.Pop(&m.iters).(*heapWrapper)
		} else {
			m.current = nil
		}
	}

	if m.iters.Len() > 0 && wrapperLess(m.iters[0], m.current) {
		m.current, m.iters[0] = m.iters[0], m.current
		heap.Fix(&m.iters, 0)
	}
	return nil
}

type LsmIterator struct {
	inner    StorageIterator
	endBound Bound
	isValid  bool
}

var _ StorageIterator = (*LsmIterator)(nil)

func NewLsmIterator(inner StorageIterator, endBound Bound) (*LsmIterator, error) {
	isValid := inner.IsValid() && endBound.allowsUpper(inner.Key())
	it := &LsmIterator{inner: inner, endBound: endBound, isValid: isValid}
	if err := it.moveToNonDelete(); err != nil {
		return nil, err
	}
	return it, nil
}

func (it *LsmIterator) nextInner() error {
	if err := it.inner.Next(); err != nil {
		it.isValid = false
		return err
	}
	if !it.inner.IsValid() || !it.endBound.allowsUpper(it.inner.Key()) {
		it.isValid = false
	}
	return nil
}

func (it *LsmIterator) moveToNonDelete() error {
	for it.inner.IsValid() && len(it.inner.Value()) == 0 {
		if err := it.nextInner(); err != nil {
			return err
		}
	}
	return nil
}

func (it *LsmIterator) Key() []byte   { return it.inner.Key() }
func (it *LsmIterator) Value() []byte { return it.inner.Value() }
func (it *LsmIterator) IsValid() bool { return it.isValid }

func (it *LsmIterator) Next() error {
	if !it.isValid {
		return nil
	}
	if err := it.nextInner(); err != nil {
		return err
	}
	return it.moveToNonDelete()
}

var ErrIteratorErrored = errors.New("iterator has errored")

type FusedIterator struct {
	inner      StorageIterator
	hasErrored bool
}

func NewFusedIterator(inner StorageIterator) *FusedIterator {
	return &FusedIterator{inner: inner}
}

func (f *FusedIterator) IsValid() bool {
	return !f.hasErrored && f.inner.IsValid()
}

func (f *FusedIterator) Key() []byte {
	if !f.IsValid() {
		panic("invalid access to Key() on exhaused or errored iterator")
	}
	return f.inner.Key()
}

func (f *FusedIterator) Value() []byte {
	if !f.IsValid() {
		panic("invalid access to Value() on exhaused or errored iterator")
	}
	return f.inner.Value()
}

func (f *FusedIterator) Next() error {
	if f.hasErrored {
		return ErrIteratorErrored
	}
	if !f.inner.IsValid() {
		return nil
	}
	if err := f.inner.Next(); err != nil {
		f.hasErrored = true
		return err
	}
	return nil
}

type TwoMergeIterator struct {
	a       StorageIterator
	b       StorageIterator
	chooseA bool
}

func NewTwoMergeIterator(a, b StorageIterator) (*TwoMergeIterator, error) {
	it := &TwoMergeIterator{a: a, b: b}
	if err := it.skipB(); err != nil {
		return nil, err
	}
	it.chooseA = chooseSourceA(it.a, it.b)
	return it, nil
}

func chooseSourceA(a, b StorageIterator) bool {
	if !a.IsValid() {
		return false
	}
	if !b.IsValid() {
		return true
	}
	return bytes.Compare(a.Key(), b.Key()) <= 0
}

func (it *TwoMergeIterator) skipB() error {
	if it.a.IsValid() && it.b.IsValid() && bytes.Equal(it.a.Key(), it.b.Key()) {
		if err := it.b.Next(); err != nil {
			return err
		}
	}
	return nil
}

func (it *TwoMergeIterator) IsValid() bool {
	if it.chooseA {
		return it.a.IsValid()
	}
	return it.b.IsValid()
}

func (it *TwoMergeIterator) Key() []byte {
	if it.chooseA {
		return it.a.Key()
	}
	return it.b.Key()
}

func (it *TwoMergeIterator) Value() []byte {
	if it.chooseA {
		return it.a.Value()
	}
	return it.b.Value()
}

func (it *TwoMergeIterator) Next() error {
	if it.chooseA {
		if err := it.a.Next(); err != nil {
			return err
		}
	} else {
		if err := it.b.Next(); err != nil {
			return err
		}
	}
	if err := it.skipB(); err != nil {
		return err
	}
	it.chooseA = chooseSourceA(it.a, it.b)
	return nil
}
