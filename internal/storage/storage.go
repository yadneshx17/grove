package storage

import (
	"reflect"
	"sync"

	"github.com/yadneshx17/grove-db/internal/types"
)

type Store interface {
	Get(key types.Key) ([]types.Version, bool)
	Put(key types.Key, version types.Version)
}

// RWMutex allows concurrent readers via RLock. A Mutex would be exclusive for
// both reads and writes.

type Storage struct {
	lock sync.RWMutex
	data map[types.Key][]types.Version // in-memory
}

func NewStorage() *Storage {
	return &Storage{
		data: make(map[types.Key][]types.Version),
	}
}

func (st *Storage) Get(key types.Key) ([]types.Version, bool) {
	st.lock.RLock()
	defer st.lock.RUnlock()

	values, exists := st.data[key]
	// Key does not exist.
	if !exists {
		return nil, false
	}

	// Return a copy of the slice so callers can't mutate our backing array.
	// Note: this is shallow — Version.Clock is still a shared map reference.
	valsCopy := make([]types.Version, len(values))
	copy(valsCopy, values)
	return valsCopy, exists
}

func (st *Storage) Put(key types.Key, version types.Version) {
	st.lock.Lock()
	defer st.lock.Unlock()

	existing, exists := st.data[key]
	if !exists {
		st.data[key] = []types.Version{version}
		return
	}

	var preserved []types.Version
	for _, existingValue := range existing {
		// An older version may arrive late (message delay/reordering). If we
		// already store a descendant of it, ignore the stale incoming version.
		if existingValue.Clock.Descends(version.Clock) {
			return
		}

		// Incoming version is newer; drop the dominated existing version.
		if version.Clock.Descends(existingValue.Clock) {
			continue
		}

		// Same version already stored; skip to avoid duplicates.
		if reflect.DeepEqual(existingValue, version) {
			return
		}

		// Neither descends the other: concurrent sibling, keep it.
		preserved = append(preserved, existingValue)
	}
	st.data[key] = append(preserved, version)
}

// Delete removes a specific version (matched by value + exact clock).
// Used for hinted-handoff cleanup on the fallback node after delivery.
func (st *Storage) Delete(key types.Key, version types.Version) {
	st.lock.Lock()
	defer st.lock.Unlock()

	existing, ok := st.data[key]
	if !ok {
		return
	}

	kept := make([]types.Version, 0, len(existing))
	for _, v := range existing {
		if v.Value == version.Value && sameClock(v.Clock, version.Clock) {
			continue
		}
		kept = append(kept, v)
	}

	if len(kept) == 0 {
		delete(st.data, key)
		return
	}
	st.data[key] = kept
}

func (st *Storage) Snapshot() map[types.Key][]types.Version {
	st.lock.RLock()
	defer st.lock.RUnlock()

	out := make(map[types.Key][]types.Version, len(st.data))
	for key, versions := range st.data {
		cp := make([]types.Version, len(versions))
		for i, v := range versions {
			cp[i] = types.Version{
				Value: v.Value,
				Clock: v.Clock.Clone(),
			}
		}
		out[key] = cp
	}
	return out
}

func sameClock(a, b map[string]uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for k, av := range a {
		bv, ok := b[k]
		if !ok || bv != av {
			return false
		}
	}
	return true
}
