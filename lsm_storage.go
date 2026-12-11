package lsm

import (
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
	}
	return &LsmStorageInner{
		state:   initState,
		options: opts,
	}
}

func (s *LsmStorageInner) nextSstID() uint64 {
	return s.nextID.Add(1)
}

func (s *LsmStorageInner) Get(key []byte) ([]byte, bool) {
	s.stateMu.RLock()
	snap := s.state
	s.stateMu.RUnlock()

	if val, ok := snap.memtable.Get(key); ok {
		if len(val) == 0 {
			return nil, false
		}
		return val, true
	}

	for _, imm := range snap.immMemtables {
		if val, ok := imm.Get(key); ok {
			if len(val) == 0 {
				return nil, false
			}
			return val, true
		}
	}
	return nil, false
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

	iters := make([]StorageIterator, 0, 1+len(snap.immMemtables))
	iters = append(iters, snap.memtable.Scan(lower, upper))
	for _, imm := range snap.immMemtables {
		iters = append(iters, imm.Scan(lower, upper))
	}

	mergeIter := NewMergeIterator(iters)
	lsmIter, err := NewLsmIterator(mergeIter)
	if err != nil {
		return nil, err
	}
	return NewFusedIterator(lsmIter), nil
}
