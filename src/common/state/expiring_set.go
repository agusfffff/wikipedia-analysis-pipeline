package state

import (
	"sync"
	"time"
)

// DefaultEntryTTL is how long finished/aborted client IDs are kept in memory
// and on disk before getting cleaned up.
const DefaultEntryTTL = 5 * time.Minute

// ExpiringSet keeps a set of IDs with an expiration time, backed by a single
// file on disk instead of one file per client.
type ExpiringSet struct {
	mu      sync.Mutex
	path    string
	ttl     time.Duration
	entries map[string]int64 // id -> expiresAt (UnixNano)
	now     func() time.Time
}

// NewExpiringSet creates an in-memory ExpiringSet (when path == "") or loads
// an existing snapshot from path, dropping any entries that already expired.
func NewExpiringSet(path string, ttl time.Duration) (*ExpiringSet, error) {
	if ttl <= 0 {
		ttl = DefaultEntryTTL
	}
	s := &ExpiringSet{
		path:    path,
		ttl:     ttl,
		entries: make(map[string]int64),
		now:     time.Now,
	}
	if path != "" {
		if err := s.load(); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (s *ExpiringSet) load() error {
	loaded, ok, err := Load(s.path, func(r *Reader) map[string]int64 {
		n := r.ReadCount()
		m := make(map[string]int64, n)
		for range n {
			k := r.ReadString()
			v := r.ReadInt64()
			m[k] = v
		}
		return m
	})
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}
	nowUnix := s.now().UnixNano()
	cleaned := false
	for k, exp := range loaded {
		if exp > nowUnix {
			s.entries[k] = exp
		} else {
			cleaned = true
		}
	}
	if cleaned {
		_ = s.persistLocked()
	}
	return nil
}

func (s *ExpiringSet) persistLocked() error {
	if s.path == "" {
		return nil
	}
	if len(s.entries) == 0 {
		return Remove(s.path)
	}
	return SaveAtomic(s.path, s.entries, func(w *Writer, m map[string]int64) {
		w.WriteUint32(uint32(len(m)))
		for k, v := range m {
			w.WriteString(k)
			w.WriteInt64(v)
		}
	})
}

func (s *ExpiringSet) cleanExpiredLocked(nowUnix int64) bool {
	changed := false
	for k, exp := range s.entries {
		if exp <= nowUnix {
			delete(s.entries, k)
			changed = true
		}
	}
	return changed
}

// Add marks id until now + ttl. Returns true if id was not already active,
// or false if it was already there.
func (s *ExpiringSet) Add(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	nowUnix := now.UnixNano()
	s.cleanExpiredLocked(nowUnix)

	_, alreadyActive := s.entries[id]
	s.entries[id] = now.Add(s.ttl).UnixNano()
	_ = s.persistLocked()
	return !alreadyActive
}

// if saving fails, id is left out of the set and the error is returned,
// so the caller can retry
func (s *ExpiringSet) AddPersisted(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	s.cleanExpiredLocked(now.UnixNano())
	previous, wasActive := s.entries[id]
	s.entries[id] = now.Add(s.ttl).UnixNano()
	if err := s.persistLocked(); err != nil {
		if wasActive {
			s.entries[id] = previous
		} else {
			delete(s.entries, id)
		}
		return err
	}
	return nil
}

// Has reports whether id is present and has not expired yet.
func (s *ExpiringSet) Has(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	exp, ok := s.entries[id]
	if !ok {
		return false
	}
	nowUnix := s.now().UnixNano()
	if exp <= nowUnix {
		delete(s.entries, id)
		_ = s.persistLocked()
		return false
	}
	return true
}

// Remove deletes id from the set right away.
func (s *ExpiringSet) Remove(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.entries[id]; !ok {
		return
	}
	delete(s.entries, id)
	_ = s.persistLocked()
}

// CleanExpired deletes all expired entries and removes the file if nothing is left.
func (s *ExpiringSet) CleanExpired() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.cleanExpiredLocked(s.now().UnixNano()) {
		_ = s.persistLocked()
	}
}
