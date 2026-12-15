package handoff

import (
	"sync"

	"github.com/yadneshx17/grove-db/internal/types"
)

// HintItem is a deferred replica write for an unavailable home node.
type HintItem struct {
	TargetNodeID string
	Key          types.Key
	Version      types.Version
}

// HintStore holds hinted writes on a fallback node.
// Keyed by target (home) node ID so delivery worker can fetch "hints for n2".
type HintStore struct {
	mu    sync.Mutex
	hints map[string][]HintItem // targetNodeID -> hints
}

func NewHintStore() *HintStore {
	return &HintStore{
		hints: make(map[string][]HintItem),
	}
}

func (hs *HintStore) Add(item HintItem) {
	hs.mu.Lock()
	defer hs.mu.Unlock()

	// Clone clock to avoid sharing mutable map references.
	stored := HintItem{
		TargetNodeID: item.TargetNodeID,
		Key:          item.Key,
		Version: types.Version{
			Value: item.Version.Value,
			Clock: item.Version.Clock.Clone(),
		},
	}
	hs.hints[item.TargetNodeID] = append(hs.hints[item.TargetNodeID], stored)
}

// GetByTarget returns a copy of hints for a target node.
func (hs *HintStore) GetByTarget(targetNodeID string) []HintItem {
	hs.mu.Lock()
	defer hs.mu.Unlock()

	items := hs.hints[targetNodeID]
	out := make([]HintItem, 0, len(items))
	for _, it := range items {
		out = append(out, HintItem{
			TargetNodeID: it.TargetNodeID,
			Key:          it.Key,
			Version: types.Version{
				Value: it.Version.Value,
				Clock: it.Version.Clock.Clone(),
			},
		})
	}
	return out
}

// Delete removes one matching hint for a target node.
// Match is by key + value + exact clock contents.
func (hs *HintStore) Delete(targetNodeID string, item HintItem) bool {
	hs.mu.Lock()
	defer hs.mu.Unlock()

	items := hs.hints[targetNodeID]
	for i, it := range items {
		if it.Key == item.Key && it.Version.Value == item.Version.Value && sameClock(it.Version.Clock, item.Version.Clock) {
			hs.hints[targetNodeID] = append(items[:i], items[i+1:]...)
			if len(hs.hints[targetNodeID]) == 0 {
				delete(hs.hints, targetNodeID)
			}
			return true
		}
	}
	return false
}

// Targets returns node IDs that currently have pending hints.
func (hs *HintStore) Targets() []string {
	hs.mu.Lock()
	defer hs.mu.Unlock()

	out := make([]string, 0, len(hs.hints))
	for target := range hs.hints {
		out = append(out, target)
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
