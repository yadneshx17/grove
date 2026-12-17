package coordinator

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"

	"github.com/yadneshx17/grove-db/internal/handoff"
	"github.com/yadneshx17/grove-db/internal/merkle"
	"github.com/yadneshx17/grove-db/internal/ring"
	"github.com/yadneshx17/grove-db/internal/storage"
	"github.com/yadneshx17/grove-db/internal/types"
	"github.com/yadneshx17/grove-db/internal/vclock"
)

type Config struct {
	N int
	R int
	W int
}

// Peer is the internal interface to other nodes.
// In tests this is an in-memory node; later it can be backed by gRPC.
type Peer interface {
	CoordinatePut(ctx context.Context, key types.Key, value string, contextClock vclock.VClock) error
	CoordinateGet(ctx context.Context, key types.Key) ([]types.Version, error)
	ReplicaPut(ctx context.Context, key types.Key, version types.Version) error
	ReplicaGet(ctx context.Context, key types.Key) ([]types.Version, error)
	HintedPut(ctx context.Context, key types.Key, version types.Version, targetNodeID string) error
	PartitionHashes(ctx context.Context, partitionID ring.PartitionID) ([]merkle.KeyHash, error)
}

type Coordinator struct {
	selfID  string
	ring    *ring.Ring
	store   *storage.Storage
	hints   *handoff.HintStore
	peers   map[string]Peer // nodeID -> peer (may include self)
	cfg     Config
	isAlive func(string) bool // optional gossip-based liveness hint
}

func New(selfID string, r *ring.Ring, store *storage.Storage, hints *handoff.HintStore, peers map[string]Peer, cfg Config) (*Coordinator, error) {
	if selfID == "" {
		return nil, errors.New("selfID must not be empty")
	}
	if r == nil {
		return nil, errors.New("ring is required")
	}
	if store == nil {
		return nil, errors.New("store is required")
	}
	if cfg.N <= 0 || cfg.R <= 0 || cfg.W <= 0 {
		return nil, errors.New("N, R, W must be > 0")
	}
	if cfg.R > cfg.N || cfg.W > cfg.N {
		return nil, errors.New("R and W must be <= N")
	}

	cp := make(map[string]Peer, len(peers))
	maps.Copy(cp, peers)
	return &Coordinator{
		selfID: selfID,
		ring:   r,
		store:  store,
		hints:  hints,
		peers:  cp,
		cfg:    cfg,
	}, nil
}

func (c *Coordinator) Put(ctx context.Context, key types.Key, value string, contextClock vclock.VClock) error {
	if key == "" {
		return errors.New("key must not be empty")
	}

	pref, err := c.ring.PreferenceList(key)
	if err != nil {
		return err
	}

	if !contains(pref, c.selfID) {
		return c.forwardPut(ctx, pref, key, value, contextClock)
	}

	// Build new version clock: base = context clock, then increment coordinator.
	base := vclock.NewVClock()
	if contextClock != nil {
		base = contextClock.Clone()
	}
	base.Increment(c.selfID)
	version := types.Version{Value: value, Clock: base}

	acks := 0
	var lastErr error
	usedFallbacks := map[string]bool{}

	for _, nodeID := range pref {
		if err := c.replicaPut(ctx, nodeID, key, version); err == nil {
			acks++
			continue
		} else {
			lastErr = err
		}

		// Sloppy quorum: home replica failed, try fallback nodes.
		fallbacks := c.fallbackCandidates(pref, usedFallbacks)
		delivered := false
		for _, fb := range fallbacks {
			if err := c.hintedPut(ctx, fb, key, version, nodeID); err != nil {
				lastErr = err
				continue
			}
			usedFallbacks[fb] = true
			acks++
			delivered = true
			break
		}
		if !delivered && lastErr == nil {
			lastErr = fmt.Errorf("no fallback available for %s", nodeID)
		}
	}

	if acks < c.cfg.W {
		if lastErr == nil {
			lastErr = errors.New("not enough replicas acknowledged")
		}
		return fmt.Errorf("write quorum not met: got %d acks, need W=%d: %w", acks, c.cfg.W, lastErr)
	}
	return nil
}

func (c *Coordinator) Get(ctx context.Context, key types.Key) ([]types.Version, error) {
	if key == "" {
		return nil, errors.New("key must not be empty")
	}

	pref, err := c.ring.PreferenceList(key)
	if err != nil {
		return nil, err
	}

	if !contains(pref, c.selfID) {
		return c.forwardGet(ctx, pref, key)
	}

	responses := 0
	all := make([]types.Version, 0)
	var lastErr error
	for _, nodeID := range pref {
		versions, err := c.replicaGet(ctx, nodeID, key)
		if err != nil {
			lastErr = err
			continue
		}
		responses++
		all = append(all, versions...)
	}

	if responses < c.cfg.R {
		if lastErr == nil {
			lastErr = errors.New("not enough replicas responded")
		}
		return nil, fmt.Errorf("read quorum not met: got %d responses, need R=%d: %w", responses, c.cfg.R, lastErr)
	}

	return reconcile(all), nil
}

func (c *Coordinator) ReplicaPut(_ context.Context, key types.Key, version types.Version) error {
	if key == "" {
		return errors.New("key must not be empty")
	}
	// Clone clock to avoid sharing mutable map references across nodes.
	stored := types.Version{Value: version.Value, Clock: version.Clock.Clone()}
	c.store.Put(key, stored)
	return nil
}

func (c *Coordinator) ReplicaGet(_ context.Context, key types.Key) ([]types.Version, error) {
	if key == "" {
		return nil, errors.New("key must not be empty")
	}
	versions, ok := c.store.Get(key)
	if !ok {
		return []types.Version{}, nil
	}
	// Clone clocks on the way out.
	out := make([]types.Version, len(versions))
	for i, v := range versions {
		out[i] = types.Version{Value: v.Value, Clock: v.Clock.Clone()}
	}
	return out, nil
}

func (c *Coordinator) HintedPut(ctx context.Context, key types.Key, version types.Version, targetNodeID string) error {
	if key == "" {
		return errors.New("key must not be empty")
	}
	if targetNodeID == "" {
		return errors.New("targetNodeID must not be empty")
	}
	stored := types.Version{Value: version.Value, Clock: version.Clock.Clone()}
	// Sloppy replica must be stored in normal storage (serves reads now),
	// and also recorded as a hint for later delivery.
	c.store.Put(key, stored)
	if c.hints != nil {
		c.hints.Add(handoff.HintItem{
			TargetNodeID: targetNodeID,
			Key:          key,
			Version:      stored,
		})
	}
	return nil
}

func (c *Coordinator) forwardPut(ctx context.Context, pref []string, key types.Key, value string, contextClock vclock.VClock) error {
	var lastErr error
	for _, nodeID := range pref {
		peer, ok := c.peers[nodeID]
		if !ok {
			lastErr = fmt.Errorf("peer not found: %s", nodeID)
			continue
		}
		if err := peer.CoordinatePut(ctx, key, value, contextClock); err != nil {
			lastErr = err
			continue
		}
		return nil
	}
	if lastErr == nil {
		lastErr = errors.New("no coordinator available")
	}
	return fmt.Errorf("forward put failed: %w", lastErr)
}

func (c *Coordinator) forwardGet(ctx context.Context, pref []string, key types.Key) ([]types.Version, error) {
	var lastErr error
	for _, nodeID := range pref {
		peer, ok := c.peers[nodeID]
		if !ok {
			lastErr = fmt.Errorf("peer not found: %s", nodeID)
			continue
		}
		versions, err := peer.CoordinateGet(ctx, key)
		if err != nil {
			lastErr = err
			continue
		}
		return versions, nil
	}
	if lastErr == nil {
		lastErr = errors.New("no coordinator available")
	}
	return nil, fmt.Errorf("forward get failed: %w", lastErr)
}

func (c *Coordinator) replicaPut(ctx context.Context, nodeID string, key types.Key, version types.Version) error {
	if nodeID == c.selfID {
		return c.ReplicaPut(ctx, key, version)
	}
	peer, ok := c.peers[nodeID]
	if !ok {
		return fmt.Errorf("peer not found: %s", nodeID)
	}
	return peer.ReplicaPut(ctx, key, version)
}

func (c *Coordinator) hintedPut(ctx context.Context, nodeID string, key types.Key, version types.Version, targetNodeID string) error {
	if nodeID == c.selfID {
		// Local fallback case (rare): store version and let node layer own hint metadata.
		return c.HintedPut(ctx, key, version, targetNodeID)
	}
	peer, ok := c.peers[nodeID]
	if !ok {
		return fmt.Errorf("peer not found: %s", nodeID)
	}
	return peer.HintedPut(ctx, key, version, targetNodeID)
}

func (c *Coordinator) replicaGet(ctx context.Context, nodeID string, key types.Key) ([]types.Version, error) {
	if nodeID == c.selfID {
		return c.ReplicaGet(ctx, key)
	}
	peer, ok := c.peers[nodeID]
	if !ok {
		return nil, fmt.Errorf("peer not found: %s", nodeID)
	}
	return peer.ReplicaGet(ctx, key)
}

// SendReplica sends a replica write to a target node (used by hint delivery).
func (c *Coordinator) SendReplica(ctx context.Context, targetNodeID string, key types.Key, version types.Version) error {
	return c.replicaPut(ctx, targetNodeID, key, version)
}

// PartitionHashes returns key hashes for keys in a partition (for anti-entropy).
func (c *Coordinator) PartitionHashes(partitionID ring.PartitionID) []merkle.KeyHash {
	snap := c.store.Snapshot()
	out := make([]merkle.KeyHash, 0)
	for k, vs := range snap {
		if c.ring.PartitionForKey(k) == partitionID {
			out = append(out, merkle.KeyHash{Key: k, Hash: merkle.HashKeyVersions(k, vs)})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

func (c *Coordinator) SetLiveness(fn func(string) bool) {
	c.isAlive = fn
}

func (c *Coordinator) peerAlive(nodeID string) bool {
	if c.isAlive == nil {
		return true
	}
	return c.isAlive(nodeID)
}

// PeerPartitionHashes fetches partition hashes from a peer (or self).
func (c *Coordinator) PeerPartitionHashes(ctx context.Context, nodeID string, partitionID ring.PartitionID) ([]merkle.KeyHash, error) {
	if nodeID == c.selfID {
		return c.PartitionHashes(partitionID), nil
	}
	peer, ok := c.peers[nodeID]
	if !ok {
		return nil, fmt.Errorf("peer not found: %s", nodeID)
	}
	return peer.PartitionHashes(ctx, partitionID)
}

// RunAntiEntropyOnce performs one pull-based anti-entropy pass.
// It scans partitions this node replicates, compares key hashes with peer replicas,
// pulls missing/divergent versions, and merges them into local storage.
//
// Safe/idempotent: repeating this is harmless because Storage.Put is vclock-aware:
// - same version again => deduped/ignored
// - stale older version => ignored
// - newer version => replaces dominated version
// - concurrent version => kept as sibling
func (c *Coordinator) RunAntiEntropyOnce(ctx context.Context) error {
	for pid := 0; pid < c.ring.Q; pid++ {
		partitionID := ring.PartitionID(pid)
		pref, err := c.ring.PreferenceListForPartition(partitionID)
		if err != nil {
			return err
		}
		if !contains(pref, c.selfID) {
			continue
		}

		local := c.PartitionHashes(partitionID)
		for _, peerID := range pref {
			if peerID == c.selfID {
				continue
			}
			// Gossip is a liveness hint: skip peers marked dead, but still rely on RPC errors otherwise.
			if !c.peerAlive(peerID) {
				continue
			}
			remote, err := c.PeerPartitionHashes(ctx, peerID, partitionID)
			if err != nil {
				continue // peer unavailable; try next peer
			}

			for _, key := range merkle.Diff(local, remote) {
				versions, err := c.replicaGet(ctx, peerID, key)
				if err != nil {
					continue
				}
				for _, v := range versions {
					// Local merge; idempotent due to vclock reconciliation in Storage.Put.
					c.store.Put(key, types.Version{Value: v.Value, Clock: v.Clock.Clone()})
				}
			}
		}
	}
	return nil
}

// fallbackCandidates returns ring nodes that are not in the preference list
// and not already used as fallback nodes. Order follows ring.Nodes() (stable).
func (c *Coordinator) fallbackCandidates(pref []string, used map[string]bool) []string {
	prefSet := make(map[string]bool, len(pref))
	for _, id := range pref {
		prefSet[id] = true
	}
	out := make([]string, 0)
	for _, id := range c.ring.Nodes() {
		if prefSet[id] || used[id] {
			continue
		}
		out = append(out, id)
	}
	return out
}

func contains(ids []string, id string) bool {
	return slices.Contains(ids, id)
}

// reconcile keeps only versions that are not dominated by another version.
// Equal duplicates are removed.
func reconcile(versions []types.Version) []types.Version {
	if len(versions) == 0 {
		return []types.Version{}
	}

	out := make([]types.Version, 0, len(versions))
	for i, v := range versions {
		dominated := false
		duplicate := false
		for j, other := range versions {
			if i == j {
				continue
			}
			if sameClock(v.Clock, other.Clock) {
				// Keep one copy of equal versions; prefer first seen.
				if j < i && v.Value == other.Value {
					duplicate = true
					break
				}
				if v.Value != other.Value {
					// Same clock but different value: keep both (should not happen normally).
					continue
				}
			}
			if other.Clock.Descends(v.Clock) {
				dominated = true
				break
			}
		}
		if !dominated && !duplicate {
			out = append(out, v)
		}
	}
	return out
}

func sameClock(a, b vclock.VClock) bool {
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
