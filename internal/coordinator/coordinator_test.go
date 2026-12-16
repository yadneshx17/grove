package coordinator_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/yadneshx17/grove-db/internal/handoff"
	"github.com/yadneshx17/grove-db/internal/merkle"
	"github.com/yadneshx17/grove-db/internal/ring"

	"github.com/yadneshx17/grove-db/internal/coordinator"
	"github.com/yadneshx17/grove-db/internal/storage"
	"github.com/yadneshx17/grove-db/internal/types"
	"github.com/yadneshx17/grove-db/internal/vclock"
)

type testNode struct {
	id    string
	store *storage.Storage
	hints *handoff.HintStore
	coord *coordinator.Coordinator
}

func (n *testNode) CoordinatePut(ctx context.Context, key types.Key, value string, contextClock vclock.VClock) error {
	return n.coord.Put(ctx, key, value, contextClock)
}
func (n *testNode) CoordinateGet(ctx context.Context, key types.Key) ([]types.Version, error) {
	return n.coord.Get(ctx, key)
}
func (n *testNode) ReplicaPut(ctx context.Context, key types.Key, version types.Version) error {
	return n.coord.ReplicaPut(ctx, key, version)
}
func (n *testNode) ReplicaGet(ctx context.Context, key types.Key) ([]types.Version, error) {
	return n.coord.ReplicaGet(ctx, key)
}
func (n *testNode) HintedPut(ctx context.Context, key types.Key, version types.Version, targetNodeID string) error {
	// Mimic node behavior: store sloppy replica locally and record hint.
	stored := types.Version{Value: version.Value, Clock: version.Clock.Clone()}
	n.store.Put(key, stored)
	n.hints.Add(handoff.HintItem{TargetNodeID: targetNodeID, Key: key, Version: stored})
	return nil
}
func (n *testNode) PartitionHashes(_ context.Context, partitionID ring.PartitionID) ([]merkle.KeyHash, error) {
	return n.coord.PartitionHashes(partitionID), nil
}

func newCluster(t *testing.T, ids []string, q, n, r, w int) map[string]*testNode {
	t.Helper()
	rg, err := ring.New(ids, q, n)
	if err != nil {
		t.Fatalf("ring.New: %v", err)
	}

	nodes := make(map[string]*testNode, len(ids))
	peers := make(map[string]coordinator.Peer, len(ids))
	// create shells first so peers map can reference them
	for _, id := range ids {
		nodes[id] = &testNode{id: id, store: storage.NewStorage(), hints: handoff.NewHintStore()}
	}
	for _, id := range ids {
		peers[id] = nodes[id]
	}
	for _, id := range ids {
		c, err := coordinator.New(id, rg, nodes[id].store, nodes[id].hints, peers, coordinator.Config{N: n, R: r, W: w})
		if err != nil {
			t.Fatalf("coordinator.New(%s): %v", id, err)
		}
		nodes[id].coord = c
	}
	return nodes
}

func TestSingleNodePutGet(t *testing.T) {
	nodes := newCluster(t, []string{"n1"}, 8, 1, 1, 1)
	ctx := context.Background()

	if err := nodes["n1"].coord.Put(ctx, "k1", "v1", nil); err != nil {
		t.Fatalf("Put: %v", err)
	}
	versions, err := nodes["n1"].coord.Get(ctx, "k1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if len(versions) != 1 || versions[0].Value != "v1" {
		t.Fatalf("Get = %+v, want single version v1", versions)
	}
}

func TestThreeNodeReplicationAndQuorum(t *testing.T) {
	ids := []string{"n1", "n2", "n3"}
	nodes := newCluster(t, ids, 12, 3, 2, 2)
	ctx := context.Background()

	// Send request to n1 (may coordinate or forward depending on key).
	if err := nodes["n1"].coord.Put(ctx, "user:1", "hello", nil); err != nil {
		t.Fatalf("Put: %v", err)
	}

	versions, err := nodes["n1"].coord.Get(ctx, "user:1")

	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if len(versions) != 1 {
		t.Fatalf("len(versions)=%d want 1: %+v", len(versions), versions)
	}
	if versions[0].Value != "hello" {
		t.Fatalf("value=%q want hello", versions[0].Value)
	}
}

func TestForwardingWhenNodeNotInPreferenceList(t *testing.T) {
	// Q=3,S=3,N=1 => each partition owned by exactly 1 node.
	ids := []string{"n1", "n2", "n3"}
	nodes := newCluster(t, ids, 3, 1, 1, 1)
	ctx := context.Background()

	// Find a key whose preference list does NOT include n1.
	var key types.Key
	found := false
	for i := range 10000 {
		k := types.Key("k-" + itoa(i))
		rg, _ := ring.New(ids, 3, 1)
		pref, _ := rg.PreferenceList(k)
		if len(pref) == 1 && pref[0] != "n1" {
			key = k
			found = true
			break
		}
	}
	if !found {
		t.Skip("could not find key not owned by n1")
	}

	// Send to n1; n1 should forward to pref[0].
	if err := nodes["n1"].coord.Put(ctx, key, "forwarded", nil); err != nil {
		t.Fatalf("Put via forwarding: %v", err)
	}
	versions, err := nodes["n1"].coord.Get(ctx, key)
	// request gets forwarded to `n2`.
	fmt.Print(versions) // [{forwarded map[n2:1]}]
	if err != nil {
		t.Fatalf("Get via forwarding: %v", err)
	}
	if len(versions) != 1 || versions[0].Value != "forwarded" {
		t.Fatalf("Get = %+v, want forwarded", versions)
	}
}

func TestQuorumFailure(t *testing.T) {
	ids := []string{"n1", "n2", "n3"}
	nodes := newCluster(t, ids, 12, 3, 2, 2)
	ctx := context.Background()

	// Make n2 and n3 fail replica puts/gets by wrapping with failing peers.
	fail := &failingPeer{err: errors.New("down")}
	nodes["n1"].coord = mustCoord(t, "n1", ids, 12, 3, 2, 2, map[string]coordinator.Peer{
		"n1": nodes["n1"],
		"n2": fail,
		"n3": fail,
	})

	err := nodes["n1"].coord.Put(ctx, "user:1", "hello", nil)
	if err == nil {
		t.Fatalf("expected quorum failure error")
	}
}

func TestConcurrentSiblingsReturned(t *testing.T) {
	ids := []string{"n1", "n2", "n3"}
	nodes := newCluster(t, ids, 12, 3, 2, 2)
	ctx := context.Background()
	key := types.Key("cart:1")

	// Write initial version.
	if err := nodes["n1"].coord.Put(ctx, key, "milk", nil); err != nil {
		t.Fatalf("Put initial: %v", err)
	}
	v1, err := nodes["n1"].coord.Get(ctx, key)
	if err != nil || len(v1) != 1 {
		t.Fatalf("Get initial: err=%v versions=%+v", err, v1)
	}

	// Simulate two concurrent writes from different coordinators using same context.
	ctxClock := v1[0].Clock
	if err := nodes["n1"].coord.Put(ctx, key, "milk,flour", ctxClock); err != nil {
		t.Fatalf("Put concurrent 1: %v", err)
	}
	if err := nodes["n2"].coord.Put(ctx, key, "milk,eggs", ctxClock); err != nil {
		t.Fatalf("Put concurrent 2: %v", err)
	}

	versions, err := nodes["n1"].coord.Get(ctx, key)
	if err != nil {
		t.Fatalf("Get siblings: %v", err)
	}
	if len(versions) < 2 {
		t.Fatalf("expected siblings >=2, got %+v", versions)
	}
	fmt.Print(versions)

	values := map[string]bool{}
	for _, v := range versions {
		values[v.Value] = true
	}
	if !values["milk,flour"] || !values["milk,eggs"] {
		t.Fatalf("expected both concurrent values, got %+v", versions)
	}
}

// Failure Simulation
type failingPeer struct{ err error }

func (f *failingPeer) CoordinatePut(context.Context, types.Key, string, vclock.VClock) error {
	return f.err
}
func (f *failingPeer) CoordinateGet(context.Context, types.Key) ([]types.Version, error) {
	return nil, f.err
}
func (f *failingPeer) ReplicaPut(context.Context, types.Key, types.Version) error { return f.err }
func (f *failingPeer) ReplicaGet(context.Context, types.Key) ([]types.Version, error) {
	return nil, f.err
}
func (f *failingPeer) HintedPut(context.Context, types.Key, types.Version, string) error {
	return f.err
}
func (f *failingPeer) PartitionHashes(context.Context, ring.PartitionID) ([]merkle.KeyHash, error) {
	return nil, f.err
}

func mustCoord(t *testing.T, self string, ids []string, q, n, r, w int, peers map[string]coordinator.Peer) *coordinator.Coordinator {
	t.Helper()
	rg, err := ring.New(ids, q, n)
	if err != nil {
		t.Fatalf("ring.New: %v", err)
	}
	// build a local store only for self; peers already carry their own stores
	// In this helper we don't know self store; caller sets coord on existing node.
	// So find store from peers if it's a testNode.
	var store *storage.Storage
	hints := handoff.NewHintStore()
	if tn, ok := peers[self].(*testNode); ok {
		store = tn.store
		hints = tn.hints
	} else {
		store = storage.NewStorage()
	}
	c, err := coordinator.New(self, rg, store, hints, peers, coordinator.Config{N: n, R: r, W: w})
	if err != nil {
		t.Fatalf("coordinator.New: %v", err)
	}
	return c
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	buf := [20]byte{}
	pos := len(buf)
	for i > 0 {
		pos--
		buf[pos] = byte('0' + i%10)
		i /= 10
	}
	return string(buf[pos:])
}

func TestSloppyQuorumHintedHandoffFallback(t *testing.T) {
	ids := []string{"n1", "n2", "n3", "n4", "n5"}
	rg, err := ring.New(ids, 64, 3)
	if err != nil {
		t.Fatalf("ring.New: %v", err)
	}

	// Find a key where n1 is in preference list so n1 coordinates.
	var key types.Key
	var pref []string
	for i := 0; i < 10000; i++ {
		k := types.Key("k-" + itoa(i))
		p, _ := rg.PreferenceList(k)
		if slices.Contains(p, "n1") {
			key = k
			pref = p
			break
		}
	}
	if key == "" {
		t.Fatal("no key found")
	}

	// Build nodes.
	nodes := make(map[string]*testNode, len(ids))
	peers := make(map[string]coordinator.Peer, len(ids))
	for _, id := range ids {
		nodes[id] = &testNode{id: id, store: storage.NewStorage(), hints: handoff.NewHintStore()}
	}
	for _, id := range ids {
		peers[id] = nodes[id]
	}
	// Make 2nd and 3rd pref nodes fail replica+hinted puts.
	failing := &failingPeer{err: errors.New("down")}
	for idx, id := range pref {
		if idx == 0 {
			continue
		}
		peers[id] = failing
	}

	// coordinators for all nodes (peers call into coord)
	for _, id := range ids {
		c, err := coordinator.New(id, rg, nodes[id].store, nodes[id].hints, peers, coordinator.Config{N: 3, R: 2, W: 2})
		if err != nil {
			t.Fatalf("coordinator.New(%s): %v", id, err)
		}
		nodes[id].coord = c
	}
	c := nodes["n1"].coord

	ctx := context.Background()
	if err := c.Put(ctx, key, "hello", nil); err != nil {
		t.Fatalf("Put should succeed via sloppy quorum: %v", err)
	}

	// Primary pref node got the write.
	if got, ok := nodes[pref[0]].store.Get(key); !ok || len(got) != 1 || got[0].Value != "hello" {
		t.Fatalf("primary replica missing write: ok=%v got=%+v", ok, got)
	}

	// At least one fallback node outside pref should have hinted replica + hint.
	prefSet := map[string]bool{}
	for _, id := range pref {
		prefSet[id] = true
	}
	foundFallback := false
	for _, id := range ids {
		if prefSet[id] {
			continue
		}
		got, ok := nodes[id].store.Get(key)
		hints := nodes[id].hints.GetByTarget(pref[1])
		hints2 := nodes[id].hints.GetByTarget(pref[2])
		if ok && len(got) > 0 {
			foundFallback = true
			if got[0].Value != "hello" {
				t.Fatalf("fallback value=%q", got[0].Value)
			}
			if len(hints)+len(hints2) == 0 {
				t.Fatalf("fallback %s stored data but no hint metadata", id)
			}
		}
	}
	if !foundFallback {
		t.Fatalf("expected a fallback node to store sloppy replica; pref=%v", pref)
	}
}

func TestHintDeliveryToRecoveredNode(t *testing.T) {
	ids := []string{"n1", "n2", "n3", "n4", "n5"}
	rg, err := ring.New(ids, 64, 3)
	if err != nil {
		t.Fatalf("ring.New: %v", err)
	}

	var key types.Key
	var pref []string
	for i := 0; i < 10000; i++ {
		k := types.Key("k-" + itoa(i))
		p, _ := rg.PreferenceList(k)
		if slices.Contains(p, "n1") {
			key = k
			pref = p
			break
		}
	}

	nodes := make(map[string]*testNode, len(ids))
	peers := make(map[string]coordinator.Peer, len(ids))
	for _, id := range ids {
		nodes[id] = &testNode{id: id, store: storage.NewStorage(), hints: handoff.NewHintStore()}
	}
	for _, id := range ids {
		peers[id] = nodes[id]
	}
	// Fail 2nd pref node to force fallback hint.
	downID := pref[1]
	peers[downID] = &failingPeer{err: errors.New("down")}

	for _, id := range ids {
		cn, err := coordinator.New(id, rg, nodes[id].store, nodes[id].hints, peers, coordinator.Config{N: 3, R: 2, W: 2})
		if err != nil {
			t.Fatalf("coordinator.New(%s): %v", id, err)
		}
		nodes[id].coord = cn
	}
	c := nodes["n1"].coord
	ctx := context.Background()
	if err := c.Put(ctx, key, "hello", nil); err != nil {
		t.Fatalf("Put: %v", err)
	}

	// Find fallback that has hint for downID.
	var fallback *testNode
	for _, id := range ids {
		if slices.Contains(pref, id) {
			continue
		}
		if len(nodes[id].hints.GetByTarget(downID)) > 0 {
			fallback = nodes[id]
			break
		}
	}
	if fallback == nil {
		t.Fatalf("no fallback hint found for %s", downID)
	}

	// "Recover" down node by making it reachable again.
	recovered := nodes[downID]
	// deliver hints manually (same logic as Node.DeliverHintsOnce)
	for _, hint := range fallback.hints.GetByTarget(downID) {
		if err := fallback.coord.SendReplica(ctx, downID, hint.Key, hint.Version); err != nil {
			// fallback.coord.peers still has failingPeer; build a sender with recovered peer.
			_ = err
		}
	}
	// Use a sender coordinator on fallback that can reach recovered peer.
	sender, err := coordinator.New(fallback.id, rg, fallback.store, fallback.hints, map[string]coordinator.Peer{
		"n1": nodes["n1"], "n2": nodes["n2"], "n3": nodes["n3"], "n4": nodes["n4"], "n5": nodes["n5"],
	}, coordinator.Config{N: 3, R: 2, W: 2})
	if err != nil {
		t.Fatalf("sender: %v", err)
	}
	for _, hint := range fallback.hints.GetByTarget(downID) {
		if err := sender.SendReplica(ctx, downID, hint.Key, hint.Version); err != nil {
			t.Fatalf("SendReplica: %v", err)
		}
		fallback.hints.Delete(downID, hint)
		fallback.store.Delete(hint.Key, hint.Version)
	}

	got, ok := recovered.store.Get(key)
	if !ok || len(got) == 0 || got[0].Value != "hello" {
		t.Fatalf("recovered node missing delivered hint: ok=%v got=%+v", ok, got)
	}
	if remaining := fallback.hints.GetByTarget(downID); len(remaining) != 0 {
		t.Fatalf("hint not removed: %+v", remaining)
	}
}

func TestAntiEntropyRepairsMissingReplica(t *testing.T) {
	ids := []string{"n1", "n2", "n3"}
	rg, err := ring.New(ids, 64, 3)
	if err != nil {
		t.Fatalf("ring.New: %v", err)
	}

	// Pick a key where n1 is in pref list.
	var key types.Key
	var pref []string
	for i := 0; i < 10000; i++ {
		k := types.Key("ae-" + itoa(i))
		p, _ := rg.PreferenceList(k)
		if slices.Contains(p, "n1") {
			key = k
			pref = p
			break
		}
	}
	if key == "" {
		t.Fatal("no key found")
	}

	nodes := make(map[string]*testNode, len(ids))
	peers := make(map[string]coordinator.Peer, len(ids))
	for _, id := range ids {
		nodes[id] = &testNode{id: id, store: storage.NewStorage(), hints: handoff.NewHintStore()}
	}
	for _, id := range ids {
		peers[id] = nodes[id]
	}
	for _, id := range ids {
		c, err := coordinator.New(id, rg, nodes[id].store, nodes[id].hints, peers, coordinator.Config{N: 3, R: 2, W: 2})
		if err != nil {
			t.Fatalf("coordinator.New(%s): %v", id, err)
		}
		nodes[id].coord = c
	}

	ctx := context.Background()
	if err := nodes["n1"].coord.Put(ctx, key, "v1", nil); err != nil {
		t.Fatalf("Put: %v", err)
	}

	// Simulate divergence: one replica missed the write.
	target := pref[1]
	versions, ok := nodes[target].store.Get(key)
	if !ok || len(versions) == 0 {
		t.Fatalf("expected replica %s to have key before deletion", target)
	}
	nodes[target].store.Delete(key, versions[0])
	if got, ok := nodes[target].store.Get(key); ok && len(got) > 0 {
		t.Fatalf("expected replica %s to be missing key after delete", target)
	}

	// Run anti-entropy on the missing node; it should pull from peers.
	if err := nodes[target].coord.RunAntiEntropyOnce(ctx); err != nil {
		t.Fatalf("RunAntiEntropyOnce: %v", err)
	}

	got, ok := nodes[target].store.Get(key)
	if !ok || len(got) != 1 || got[0].Value != "v1" {
		t.Fatalf("anti-entropy did not repair replica: ok=%v got=%+v", ok, got)
	}

	// Idempotent: second run should not create duplicates.
	if err := nodes[target].coord.RunAntiEntropyOnce(ctx); err != nil {
		t.Fatalf("RunAntiEntropyOnce second: %v", err)
	}
	got2, _ := nodes[target].store.Get(key)
	if len(got2) != 1 {
		t.Fatalf("expected 1 version after idempotent run, got %+v", got2)
	}
}
