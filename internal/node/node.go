package node

import (
	"context"
	"sync"
	"time"

	"github.com/yadneshx17/grove-db/internal/coordinator"
	"github.com/yadneshx17/grove-db/internal/handoff"
	"github.com/yadneshx17/grove-db/internal/merkle"
	"github.com/yadneshx17/grove-db/internal/ring"
	"github.com/yadneshx17/grove-db/internal/storage"
	"github.com/yadneshx17/grove-db/internal/types"
	"github.com/yadneshx17/grove-db/internal/vclock"
)

type Member struct {
	ID       string
	Addr     string
	Alive    bool
	LastSeen time.Time
	Failures int // local-only
}

type GossipPeer interface {
	Gossip(ctx context.Context, fromID string, members []Member) ([]Member, error)
}

// Node is a GroveDB node: identity + local storage + coordinator.
type Node struct {
	ID    string
	Addr  string
	Store *storage.Storage
	Coord *coordinator.Coordinator
	Hints *handoff.HintStore

	mu          sync.Mutex
	members     map[string]*Member
	gossipPeers map[string]GossipPeer
}

func NewNode(id, addr string, store *storage.Storage, coord *coordinator.Coordinator, hints *handoff.HintStore) *Node {
	if hints == nil {
		hints = handoff.NewHintStore()
	}
	n := &Node{
		ID:      id,
		Addr:    addr,
		Store:   store,
		Coord:   coord,
		Hints:   hints,
		members: make(map[string]*Member),
	}
	n.members[id] = &Member{ID: id, Addr: addr, Alive: true, LastSeen: time.Now()}
	if coord != nil {
		coord.SetLiveness(n.IsAlive)
	}
	return n
}

// Public client API.
func (n *Node) Put(ctx context.Context, key types.Key, value string, contextClock vclock.VClock) error {
	return n.Coord.Put(ctx, key, value, contextClock)
}

func (n *Node) Get(ctx context.Context, key types.Key) ([]types.Version, error) {
	return n.Coord.Get(ctx, key)
}

// Internal replica API. node-to-node replication
func (n *Node) ReplicaPut(ctx context.Context, key types.Key, version types.Version) error {
	return n.Coord.ReplicaPut(ctx, key, version)
}

func (n *Node) ReplicaGet(ctx context.Context, key types.Key) ([]types.Version, error) {
	return n.Coord.ReplicaGet(ctx, key)
}

// Coordinator entrypoints used for forwarding.
func (n *Node) CoordinatePut(ctx context.Context, key types.Key, value string, contextClock vclock.VClock) error {
	return n.Coord.Put(ctx, key, value, contextClock)
}

func (n *Node) CoordinateGet(ctx context.Context, key types.Key) ([]types.Version, error) {
	return n.Coord.Get(ctx, key)
}

// HintedPut stores a sloppy replica locally and records a hint for later delivery.
func (n *Node) HintedPut(_ context.Context, key types.Key, version types.Version, targetNodeID string) error {
	stored := types.Version{Value: version.Value, Clock: version.Clock.Clone()}
	n.Store.Put(key, stored)
	n.Hints.Add(handoff.HintItem{
		TargetNodeID: targetNodeID,
		Key:          key,
		Version:      stored,
	})
	return nil
}

// DeliverHintsOnce tries to deliver pending hints to their target nodes.
// On success, hint is removed and the temporary sloppy replica is deleted locally.
func (n *Node) DeliverHintsOnce(ctx context.Context) int {
	delivered := 0
	for _, target := range n.Hints.Targets() {
		// Gossip liveness hint: skip targets known dead; retry on next tick.
		if !n.IsAlive(target) {
			continue
		}
		for _, hint := range n.Hints.GetByTarget(target) {
			if err := n.Coord.SendReplica(ctx, target, hint.Key, hint.Version); err != nil {
				continue
			}
			n.Hints.Delete(target, hint)
			n.Store.Delete(hint.Key, hint.Version)
			delivered++
		}
	}
	return delivered
}

// PartitionHashes returns per-key hashes for one partition (used by anti-entropy RPC).
func (n *Node) PartitionHashes(_ context.Context, partitionID ring.PartitionID) ([]merkle.KeyHash, error) {
	return n.Coord.PartitionHashes(partitionID), nil
}

// RunAntiEntropyOnce runs one pull-based anti-entropy pass (see Coordinator.RunAntiEntropyOnce).
func (n *Node) RunAntiEntropyOnce(ctx context.Context) error {
	return n.Coord.RunAntiEntropyOnce(ctx)
}

// StartBackground starts periodic maintenance loops.
// - anti-entropy: pulls divergent replicas for partitions this node owns/replicates
// - hinted handoff delivery: retries pending hints to recovered home nodes
// - gossip: exchanges membership/liveness state with peers
// Returns a stop function.
func (n *Node) StartBackground(antiEntropyEvery, hintDeliveryEvery, gossipEvery time.Duration) func() {
	ctx, cancel := context.WithCancel(context.Background())

	if antiEntropyEvery > 0 {
		go func() {
			t := time.NewTicker(antiEntropyEvery)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					_ = n.RunAntiEntropyOnce(ctx)
				}
			}
		}()
	}

	if hintDeliveryEvery > 0 {
		go func() {
			t := time.NewTicker(hintDeliveryEvery)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					_ = n.DeliverHintsOnce(ctx)
				}
			}
		}()
	}

	if gossipEvery > 0 {
		go func() {
			t := time.NewTicker(gossipEvery)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					n.RunGossipOnce(ctx)
				}
			}
		}()
	}

	return cancel
}
