package lsm

import (
	"bytes"
	"errors"
	"sync"
	"sync/atomic"
)

type LsmStorageOptions struct {
	TargetSSTSize int64
}

func DefaultLsmStorageOptions() LsmStorageOptions {
	return LsmStorageOptions{
		TargetSSTSize: 2 * 1024 * 1024,
	}
}

type LsmStorageState struct {
	memtable     *MemTable
	immMemtables []*MemTable
	l0Sstables   []uint64
	sstables     map[uint64]*SsTable
}

type LsmStorageInner struct {
	stateMu   sync.RWMutex
	state     *LsmStorageState
	stateLock sync.Mutex
	nextID    atomic.Uint64
	options   LsmStorageOptions
}

func NewLsmStorageInner(opts LsmStorageOptions) *LsmStorageInner {
	if opts.TargetSSTSize <= 0 {
		opts = DefaultLsmStorageOptions()
	}
	initState := &LsmStorageState{
		memtable:     NewMemTable(0),
		immMemtables: nil,
		l0Sstables:   nil,
		sstables:     make(map[uint64]*SsTable),
	}
	return &LsmStorageInner{
		state:   initState,
		options: opts,
	}
}

func (s *LsmStorageInner) nextSstID() uint64 {
	return s.nextID.Add(1)
}

func (s *LsmStorageInner) Get(key []byte) ([]byte, bool, error) {
	s.stateMu.RLock()
	snap := s.state
	s.stateMu.RUnlock()

	if val, ok := snap.memtable.Get(key); ok {
		if len(val) == 0 {
			return nil, false, nil
		}
		return val, true, nil
	}

	for _, imm := range snap.immMemtables {
		if val, ok := imm.Get(key); ok {
			if len(val) == 0 {
				return nil, false, nil
			}
			return val, true, nil
		}
	}

	for _, sstID := range snap.l0Sstables {
		sst := snap.sstables[sstID]
		it, err := NewSsTableIteratorAndSeekToKey(sst, key)
		if err != nil {
			return nil, false, err
		}
		if it.IsValid() && bytes.Equal(it.Key(), key) {
			val := it.Value()
			if len(val) == 0 {
				return nil, false, nil
			}
			return bytes.Clone(val), true, nil
		}
	}
	return nil, false, nil
}

func newSsTableIterWithLower(sst *SsTable, lower Bound) (*SsTableIterator, error) {
	switch lower.Kind {
	case BoundUnbounded:
		return NewSsTableIteratorAndSeekToFirst(sst)
	case BoundIncluded:
		return NewSsTableIteratorAndSeekToKey(sst, lower.Key)
	case BoundExcluded:
		it, err := NewSsTableIteratorAndSeekToKey(sst, lower.Key)
		if err != nil {
			return nil, err
		}
		if it.IsValid() && bytes.Equal(it.Key(), lower.Key) {
			if err := it.Next(); err != nil {
				return nil, err
			}
		}
		return it, nil
	default:
		return NewSsTableIteratorAndSeekToFirst(sst)
	}
}

func (s *LsmStorageInner) Put(key, value []byte) error {
	if len(key) == 0 {
		return errors.New("key cannot be empty")
	}
	if len(value) == 0 {
		return errors.New("value cannot be empty; use Delete instead")
	}
	return s.write(key, value)
}

func (s *LsmStorageInner) Delete(key []byte) error {
	if len(key) == 0 {
		return errors.New("key cannot be empty")
	}
	return s.write(key, []byte{})
}

func (s *LsmStorageInner) write(key, value []byte) error {
	var estimatedSize int64

	s.stateMu.RLock()
	s.state.memtable.Put(key, value)
	estimatedSize = s.state.memtable.ApproximateSize()
	s.stateMu.RUnlock()

	return s.tryFreeze(estimatedSize)
}

func (s *LsmStorageInner) tryFreeze(estimatedSize int64) error {
	if estimatedSize < s.options.TargetSSTSize {
		return nil
	}

	s.stateLock.Lock()
	defer s.stateLock.Unlock()

	s.stateMu.RLock()
	curSize := s.state.memtable.ApproximateSize()
	s.stateMu.RUnlock()

	if curSize >= s.options.TargetSSTSize {
		return s.forceFreezeMemtableLocked()
	}
	return nil
}

func (s *LsmStorageInner) ForceFreezeMemtable() error {
	s.stateLock.Lock()
	defer s.stateLock.Unlock()
	return s.forceFreezeMemtableLocked()
}

func (s *LsmStorageInner) forceFreezeMemtableLocked() error {
	newID := s.nextSstID()
	newMem := NewMemTable(newID)

	s.stateMu.Lock()
	oldSnap := s.state

	newImm := make([]*MemTable, 0, len(oldSnap.immMemtables)+1)
	newImm = append(newImm, oldSnap.memtable)
	newImm = append(newImm, oldSnap.immMemtables...)

	newSnap := *oldSnap
	newSnap.memtable = newMem
	newSnap.immMemtables = newImm
	s.state = &newSnap
	s.stateMu.Unlock()

	return nil
}

func (s *LsmStorageInner) Scan(lower, upper Bound) (*FusedIterator, error) {
	s.stateMu.RLock()
	snap := s.state
	s.stateMu.RUnlock()

	memIters := make([]StorageIterator, 0, 1+len(snap.immMemtables))
	memIters = append(memIters, snap.memtable.Scan(lower, upper))
	for _, imm := range snap.immMemtables {
		memIters = append(memIters, imm.Scan(lower, upper))
	}
	memMerge := NewMergeIterator(memIters)

	l0Iters := make([]StorageIterator, 0, len(snap.l0Sstables))
	for _, sstID := range snap.l0Sstables {
		sst := snap.sstables[sstID]
		it, err := newSsTableIterWithLower(sst, lower)
		if err != nil {
			return nil, err
		}
		l0Iters = append(l0Iters, it)
	}
	l0Merge := NewMergeIterator(l0Iters)

	twoMerge, err := NewTwoMergeIterator(memMerge, l0Merge)
	if err != nil {
		return nil, err
	}
	lsmIter, err := NewLsmIterator(twoMerge, upper)
	if err != nil {
		return nil, err
	}
	return NewFusedIterator(lsmIter), nil
}
