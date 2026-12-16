package ring

import (
	"crypto/md5"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sort"

	"github.com/yadneshx17/grove-db/internal/types"
)

// PartitionID identifies one fixed partition.
// Valid IDs are in [0, Q).
type PartitionID int

// Partition is one fixed partition and its current owner.
// In Strategy 3, partition boundaries/count are fixed by Q; only ownership changes.
type Partition struct {
	ID      PartitionID
	OwnerID string
}

// Ring implements Strategy 3 consistent hashing:
// fixed Q partitions, deterministic key->partition mapping, and
// round-robin partition placement across physical nodes.
type Ring struct {
	Q          int
	N          int
	partitions []Partition
	nodes      []string
}

// New creates a ring with Q fixed partitions assigned round-robin to nodeIDs.
// nodeIDs are copied and sorted for deterministic placement.
func New(nodeIDs []string, q int, n int) (*Ring, error) {
	if q <= 0 {
		return nil, fmt.Errorf("q must be > 0, got %d", q)
	}
	if n <= 0 {
		return nil, fmt.Errorf("n must be > 0, got %d", n)
	}
	if len(nodeIDs) == 0 {
		return nil, errors.New("nodeIDs must not be empty")
	}

	nodes := make([]string, len(nodeIDs))
	copy(nodes, nodeIDs)
	sort.Strings(nodes) // deterministic placement regardless of input order

	seen := make(map[string]struct{}, len(nodes))
	for _, id := range nodes {
		if id == "" {
			return nil, errors.New("nodeID must not be empty")
		}
		if _, ok := seen[id]; ok {
			return nil, fmt.Errorf("duplicate nodeID: %s", id)
		}
		seen[id] = struct{}{}
	}
	if n > len(nodes) {
		return nil, fmt.Errorf("n (%d) must be <= number of nodes (%d)", n, len(nodes))
	}

	r := &Ring{
		Q:          q,
		N:          n,
		partitions: make([]Partition, q),
		nodes:      nodes,
	}

	for i := range q {
		r.partitions[i] = Partition{
			ID:      PartitionID(i),
			OwnerID: nodes[i%len(nodes)], // round-robin
		}
	}

	return r, nil
}

// Count returns the number of fixed partitions (Q).
func (r *Ring) Count() int {
	return r.Q
}

// Nodes returns a copy of the ring's physical node IDs.
func (r *Ring) Nodes() []string {
	out := make([]string, len(r.nodes))
	copy(out, r.nodes)
	return out
}

// PartitionForKey maps a key to its fixed partition ID.
// The mapping depends only on the key hash and Q (never on node count S).
func (r *Ring) PartitionForKey(key types.Key) PartitionID {
	h := hashKey(key)
	return PartitionID(h % uint64(r.Q))
}

// OwnerForKey returns the node that owns the key's partition.
func (r *Ring) OwnerForKey(key types.Key) (string, error) {
	if len(r.partitions) == 0 {
		return "", errors.New("ring has no partitions")
	}
	id := r.PartitionForKey(key)
	return r.partitions[id].OwnerID, nil
}

// PreferenceList returns N distinct physical node IDs responsible for a key.
// It starts at the key's partition and walks clockwise, skipping duplicate owners.
func (r *Ring) PreferenceList(key types.Key) ([]string, error) {
	if len(r.partitions) == 0 {
		return nil, errors.New("ring has no partitions")
	}
	start := int(r.PartitionForKey(key))
	return r.preferenceListFrom(start)
}

// PreferenceListForPartition returns N distinct physical node IDs responsible for a partition.
func (r *Ring) PreferenceListForPartition(id PartitionID) ([]string, error) {
	if int(id) < 0 || int(id) >= len(r.partitions) {
		return nil, fmt.Errorf("partition id out of range: %d", id)
	}
	return r.preferenceListFrom(int(id))
}

func (r *Ring) preferenceListFrom(start int) ([]string, error) {
	if r.N <= 0 {
		return nil, fmt.Errorf("n must be > 0, got %d", r.N)
	}
	if len(r.nodes) == 0 {
		return nil, errors.New("ring has no nodes")
	}
	if r.N > len(r.nodes) {
		return nil, fmt.Errorf("n (%d) must be <= number of nodes (%d)", r.N, len(r.nodes))
	}
	if len(r.partitions) == 0 {
		return nil, errors.New("ring has no partitions")
	}

	seen := make(map[string]struct{}, r.N) // Track already selected nodes to avoid duplicates.
	out := make([]string, 0, r.N)

	for i := 0; i < len(r.partitions) && len(out) < r.N; i++ {
		idx := (start + i) % len(r.partitions) // Circular transversal over ring.
		owner := r.partitions[idx].OwnerID
		if _, ok := seen[owner]; ok {
			continue
		}
		seen[owner] = struct{}{}
		out = append(out, owner)
	}

	if len(out) < r.N {
		return nil, fmt.Errorf("could not collect %d distinct nodes, got %d", r.N, len(out))
	}
	return out, nil
}

// Partition returns the partition for a valid partition ID.
func (r *Ring) Partition(id PartitionID) (Partition, error) {
	if int(id) < 0 || int(id) >= len(r.partitions) {
		return Partition{}, fmt.Errorf("partition id out of range: %d", id)
	}
	return r.partitions[id], nil
}

// Partitions returns a copy of all partitions in ID order.
func (r *Ring) Partitions() []Partition {
	out := make([]Partition, len(r.partitions))
	copy(out, r.partitions)
	return out
}

func hashKey(key types.Key) uint64 {
	sum := md5.Sum([]byte(key))
	return binary.BigEndian.Uint64(sum[:8])
}

// Membership changes

func (r *Ring) AddNode(nodeID string) error {
	if nodeID == "" {
		return errors.New("nodeID must not be empty")
	}
	if slices.Contains(r.nodes, nodeID) {
		return fmt.Errorf("duplicate nodeID: %s", nodeID)
	}

	r.nodes = append(r.nodes, nodeID)
	r.rebalance()
	return nil
}

func (r *Ring) RemoveNode(nodeID string) error {
	idx := -1
	for i, n := range r.nodes {
		if n == nodeID {
			idx = i
			break
		}
	}
	if idx == -1 {
		return fmt.Errorf("node not found: %s", nodeID)
	}

	remaining := len(r.nodes) - 1
	if remaining == 0 {
		return errors.New("cannot remove last node")
	}
	if r.N > remaining {
		return fmt.Errorf("cannot remove node: N (%d) would be > remaining nodes (%d)", r.N, remaining)
	}

	// Remove node from list.
	r.nodes = append(r.nodes[:idx], r.nodes[idx+1:]...)

	// Reassign orphaned partitions to first remaining node, then rebalance.
	for i := range r.partitions {
		if r.partitions[i].OwnerID == nodeID {
			r.partitions[i].OwnerID = r.nodes[0]
		}
	}

	r.rebalance()
	return nil
}

// rebalance moves partitions from richest nodes to poorest nodes until
// ownership is balanced (max-min <= 1). Deterministic tie-breaks by node ID.
func (r *Ring) rebalance() {
	for {
		counts := r.ownershipCounts()
		rich, maxC := richestNode(r.nodes, counts)
		poor, minC := poorestNode(r.nodes, counts)
		if maxC-minC <= 1 {
			return
		}

		pid := r.firstPartitionOwnedBy(rich)
		if pid == -1 {
			return
		}
		r.partitions[pid].OwnerID = poor
	}
}

func (r *Ring) ownershipCounts() map[string]int {
	counts := make(map[string]int, len(r.nodes))
	for _, n := range r.nodes {
		counts[n] = 0
	}
	for _, p := range r.partitions {
		// only count owners that are still in the ring
		if _, ok := counts[p.OwnerID]; ok {
			counts[p.OwnerID]++
		}
	}
	return counts
}

func richestNode(nodes []string, counts map[string]int) (string, int) {
	bestID := ""
	bestCount := -1
	for _, n := range nodes {
		c := counts[n]
		if c > bestCount || (c == bestCount && (bestID == "" || n < bestID)) {
			bestID = n
			bestCount = c
		}
	}
	return bestID, bestCount
}

func poorestNode(nodes []string, counts map[string]int) (string, int) {
	bestID := ""
	bestCount := int(^uint(0) >> 1) // max int
	for _, n := range nodes {
		c := counts[n]
		if c < bestCount || (c == bestCount && (bestID == "" || n < bestID)) {
			bestID = n
			bestCount = c
		}
	}
	return bestID, bestCount
}

func (r *Ring) firstPartitionOwnedBy(nodeID string) int {
	for i, p := range r.partitions {
		if p.OwnerID == nodeID {
			return i
		}
	}
	return -1
}
