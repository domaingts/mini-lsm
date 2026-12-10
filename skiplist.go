package lsm

import (
	"bytes"
	"math/rand"
	"sync"
	"time"
)

const maxSkipListLevel = 12

type skipNode struct {
	key   []byte
	value []byte
	next  []*skipNode
}

type SkipList struct {
	mu    sync.RWMutex
	head  *skipNode
	level int
	rng   *rand.Rand
}

func NewSkipList() *SkipList {
	return &SkipList{
		head:  &skipNode{next: make([]*skipNode, maxSkipListLevel)},
		level: 1,
		rng:   rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

func (s *SkipList) randomLevel() int {
	lvl := 1
	for lvl < maxSkipListLevel && s.rng.Intn(2) == 0 {
		lvl++
	}
	return lvl
}

func (s *SkipList) Get(key []byte) ([]byte, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	cur := s.head
	for i := s.level - 1; i >= 0; i-- {
		for cur.next[i] != nil && bytes.Compare(cur.next[i].key, key) < 0 {
			cur = cur.next[i]
		}
	}
	cur = cur.next[0]
	if cur != nil && bytes.Equal(cur.key, key) {
		return bytes.Clone(cur.value), true
	}
	return nil, false
}

func (s *SkipList) Put(key, value []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var update [maxSkipListLevel]*skipNode
	cur := s.head
	for i := s.level - 1; i >= 0; i-- {
		for cur.next[i] != nil && bytes.Compare(cur.next[i].key, key) < 0 {
			cur = cur.next[i]
		}
		update[i] = cur
	}

	cur = cur.next[0]
	if cur != nil && bytes.Equal(cur.key, key) {
		cur.value = bytes.Clone(value)
		return
	}

	lvl := s.randomLevel()
	if lvl > s.level {
		for i := s.level; i < lvl; i++ {
			update[i] = s.head
		}
		s.level = lvl
	}

	n := &skipNode{
		key:   bytes.Clone(key),
		value: bytes.Clone(value),
		next:  make([]*skipNode, lvl),
	}
	for i := range lvl {
		n.next[i] = update[i].next[i]
		update[i].next[i] = n
	}
}
