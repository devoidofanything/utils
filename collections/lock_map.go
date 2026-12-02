package collections

import (
	"sync"
)

/*
       _                 _     _
    __| | _____   _____ (_) __| |
   / _` |/ _ \ \ / / _ \| |/ _` |
  | (_| |  __/\ V / (_) | | (_| |
   \__,_|\___| \_/ \___/|_|\__,_|
*/

type LockMap[K comparable] struct {
	m         map[K]*sync.Mutex
	mu        sync.RWMutex
	counter   int
	counterMu sync.Mutex
}

func NewLockMap[K comparable]() *LockMap[K] {
	return &LockMap[K]{
		m: make(map[K]*sync.Mutex),
	}
}

func (s *LockMap[K]) Lock(key K) {
	s.mu.RLock()
	v, ok := s.m[key]
	s.mu.RUnlock()
	if ok {
		v.Lock()
		s.counterMu.Lock()
		s.counter++
		s.counterMu.Unlock()
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok = s.m[key]
	if ok {
		v.Lock()
		s.counterMu.Lock()
		s.counter++
		s.counterMu.Unlock()
		return
	}

	s.m[key] = &sync.Mutex{}
	s.m[key].Lock()
	s.counterMu.Lock()
	s.counter++
	s.counterMu.Unlock()
}

func (s *LockMap[K]) Unlock(key K) {
	s.mu.RLock()
	v, ok := s.m[key]
	s.mu.RUnlock()
	if ok {
		v.Unlock()
		s.counterMu.Lock()
		s.counter--
		s.counterMu.Unlock()
	}
}

// DeleteKeys deletes the keys from the map. But it does not release the locks.
func (s *LockMap[K]) DeleteKeys(keys []K) {
	s.mu.Lock()
	for _, k := range keys {
		delete(s.m, k)
	}
	s.mu.Unlock()
}

func (s *LockMap[K]) GetLockedCount() int {
	s.counterMu.Lock()
	defer s.counterMu.Unlock()
	return s.counter
}
