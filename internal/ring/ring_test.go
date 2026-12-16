package ring

import (
	"testing"

	"github.com/yadneshx17/grove-db/internal/types"
)

func TestNewValidation(t *testing.T) {
	cases := []struct {
		name    string
		nodes   []string
		q       int
		n       int
		wantErr bool
	}{
		{"ok", []string{"n1", "n2", "n3"}, 12, 2, false},
		{"q zero", []string{"n1"}, 0, 1, true},
		{"q negative", []string{"n1"}, -1, 1, true},
		{"n zero", []string{"n1"}, 12, 0, true},
		{"n negative", []string{"n1"}, 12, -1, true},
		{"empty nodes", []string{}, 12, 1, true},
		{"duplicate nodes", []string{"n1", "n2", "n1"}, 12, 2, true},
		{"n greater than nodes", []string{"n1", "n2"}, 12, 3, true},
		{"empty node id", []string{"n1", ""}, 12, 1, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := New(tc.nodes, tc.q, tc.n)
			if tc.wantErr && err == nil {
				t.Fatalf("New(%v, %d, %d) expected error, got nil", tc.nodes, tc.q, tc.n)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("New(%v, %d, %d) unexpected error: %v", tc.nodes, tc.q, tc.n, err)
			}
		})
	}
}

func TestPartitionForKeyDeterministicAndInRange(t *testing.T) {
	r, err := New([]string{"n1", "n2", "n3"}, 64, 2)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	keys := []types.Key{"user:1", "user:2", "cart:99", "", "a", "こんにちは"}
	for _, k := range keys {
		id1 := r.PartitionForKey(k)
		id2 := r.PartitionForKey(k)
		if id1 != id2 {
			t.Fatalf("PartitionForKey(%q) not deterministic: %d vs %d", k, id1, id2)
		}
		if int(id1) < 0 || int(id1) >= r.Count() {
			t.Fatalf("PartitionForKey(%q) out of range: %d (Q=%d)", k, id1, r.Count())
		}
	}
}

func TestOwnerForKeyRoundRobinPlacement(t *testing.T) {
	nodes := []string{"n1", "n2", "n3"}
	r, err := New(nodes, 12, 2) // 12 partitions / 3 nodes = 4 each
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	parts := r.Partitions()
	counts := map[string]int{}
	for i, p := range parts {
		wantOwner := nodes[i%len(nodes)] // nodes are sorted by New
		if p.OwnerID != wantOwner {
			t.Fatalf("partition %d owner = %q, want %q", i, p.OwnerID, wantOwner)
		}
		counts[p.OwnerID]++
	}

	for _, n := range nodes {
		if counts[n] != 4 {
			t.Fatalf("node %s owns %d partitions, want 4", n, counts[n])
		}
	}

	// OwnerForKey must match the partition's owner.
	for _, k := range []types.Key{"a", "b", "c", "user:123"} {
		id := r.PartitionForKey(k)
		owner, err := r.OwnerForKey(k)
		if err != nil {
			t.Fatalf("OwnerForKey(%q): %v", k, err)
		}
		p, _ := r.Partition(id)
		if owner != p.OwnerID {
			t.Fatalf("OwnerForKey(%q) = %q, partition owner = %q", k, owner, p.OwnerID)
		}
	}
}

func TestPreferenceListDistinctAndClockwise(t *testing.T) {
	// Q=6, S=3 => owners by partition: n1,n2,n3,n1,n2,n3 (sorted node IDs)
	r, err := New([]string{"n3", "n1", "n2"}, 6, 3)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	key := types.Key("user:123")
	pref, err := r.PreferenceList(key)
	if err != nil {
		t.Fatalf("PreferenceList: %v", err)
	}
	if len(pref) != 3 {
		t.Fatalf("len(pref) = %d, want 3", len(pref))
	}

	seen := map[string]bool{}
	for _, id := range pref {
		if seen[id] {
			t.Fatalf("duplicate node in preference list: %v", pref)
		}
		seen[id] = true
	}

	// First element must be the owner of the key's partition.
	owner, _ := r.OwnerForKey(key)
	if pref[0] != owner {
		t.Fatalf("pref[0] = %q, want owner %q", pref[0], owner)
	}
}

func TestPreferenceListWrapsAround(t *testing.T) {
	// Q=3, S=3 => p0->n1,p1->n2,p2->n3
	r, err := New([]string{"n1", "n2", "n3"}, 3, 3)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Find a key that maps to the last partition (id 2).
	var key types.Key
	found := false
	for i := range 10000 {
		candidate := types.Key("k-" + string(rune('a'+(i%26))) + "-" + itoa(i))
		if r.PartitionForKey(candidate) == 2 {
			key = candidate
			found = true
			break
		}
	}
	if !found {
		t.Skip("could not find key mapping to partition 2")
	}

	pref, err := r.PreferenceList(key)
	if err != nil {
		t.Fatalf("PreferenceList: %v", err)
	}
	want := []string{"n3", "n1", "n2"} // start at p2 owner n3, then wrap
	for i := range want {
		if pref[i] != want[i] {
			t.Fatalf("pref = %v, want %v", pref, want)
		}
	}
}

func TestPreferenceListErrorWhenNGreaterThanNodes(t *testing.T) {
	_, err := New([]string{"n1", "n2"}, 12, 3)
	if err == nil {
		t.Fatalf("expected error when N > S")
	}
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	neg := i < 0
	if neg {
		i = -i
	}
	buf := [20]byte{}
	pos := len(buf)
	for i > 0 {
		pos--
		buf[pos] = byte('0' + i%10)
		i /= 10
	}
	if neg {
		pos--
		buf[pos] = '-'
	}
	return string(buf[pos:])
}

func TestAddNodeValidation(t *testing.T) {
	r, err := New([]string{"n1", "n2", "n3"}, 12, 2)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	// Empty nodeID
	if err := r.AddNode(""); err == nil {
		t.Fatalf("expected error for empty nodeID")
	}
	// Duplicate nodeID
	if err := r.AddNode("n1"); err == nil {
		t.Fatalf("expected error for duplicate nodeID")
	}
}

func TestAddNodeRebalancesOwnership(t *testing.T) {
	r, err := New([]string{"n1", "n2", "n3"}, 12, 2) // 3 nodes, 4 partitions each
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Capture key->partition mapping before add (must not change).
	keys := []types.Key{"user:1", "user:2", "cart:99", "a", "z"}
	beforeIDs := map[types.Key]PartitionID{}
	for _, k := range keys {
		beforeIDs[k] = r.PartitionForKey(k)
	}

	if err := r.AddNode("n4"); err != nil {
		t.Fatalf("AddNode: %v", err)
	}

	// Node list contains new node.
	gotNodes := r.Nodes()
	nodeSet := map[string]bool{}
	for _, n := range gotNodes {
		nodeSet[n] = true
	}
	if len(gotNodes) != 4 {
		t.Fatalf("len(nodes) = %d, want 4", len(gotNodes))
	}
	if !nodeSet["n4"] {
		t.Fatalf("new node n4 not found in nodes: %v", gotNodes)
	}

	// Total partitions still Q.
	parts := r.Partitions()
	if len(parts) != 12 {
		t.Fatalf("len(partitions) = %d, want 12", len(parts))
	}

	// Partition IDs unchanged and in order.
	for i, p := range parts {
		if p.ID != PartitionID(i) {
			t.Fatalf("partition %d has ID %d", i, p.ID)
		}
	}

	// Ownership is balanced: each node gets floor(Q/S) or ceil(Q/S).
	counts := map[string]int{}
	for _, p := range parts {
		if !nodeSet[p.OwnerID] {
			t.Fatalf("partition %d owned by unknown node %q", p.ID, p.OwnerID)
		}
		counts[p.OwnerID]++
	}
	base := 12 / 4 // 3
	for _, n := range gotNodes {
		c := counts[n]
		if c != base && c != base+1 {
			t.Fatalf("node %s owns %d partitions, want %d or %d (counts=%v)", n, c, base, base+1, counts)
		}
	}

	// PartitionForKey mapping unchanged (depends only on Q).
	for _, k := range keys {
		if got := r.PartitionForKey(k); got != beforeIDs[k] {
			t.Fatalf("PartitionForKey(%q) changed after AddNode: got %d want %d", k, got, beforeIDs[k])
		}
	}

	// Preference list still valid.
	pref, err := r.PreferenceList("user:1")
	if err != nil {
		t.Fatalf("PreferenceList after AddNode: %v", err)
	}
	if len(pref) != r.N {
		t.Fatalf("len(pref)=%d want %d", len(pref), r.N)
	}
	seen := map[string]bool{}
	for _, id := range pref {
		if seen[id] {
			t.Fatalf("duplicate in preference list: %v", pref)
		}
		if !nodeSet[id] {
			t.Fatalf("unknown node in preference list: %q", id)
		}
		seen[id] = true
	}
}

func TestRemoveNodeValidation(t *testing.T) {
	r, err := New([]string{"n1", "n2", "n3"}, 12, 2)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if err := r.RemoveNode("missing"); err == nil {
		t.Fatalf("expected error for missing node")
	}

	r2, err := New([]string{"n1", "n2"}, 12, 2)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := r2.RemoveNode("n1"); err == nil {
		t.Fatalf("expected error when removal would make N > remaining nodes")
	}
}

func TestRemoveNodeRebalancesOwnership(t *testing.T) {
	r, err := New([]string{"n1", "n2", "n3", "n4"}, 12, 2) // 4 nodes, 3 partitions each
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	keys := []types.Key{"user:1", "user:2", "cart:99", "a", "z"}
	beforeIDs := map[types.Key]PartitionID{}
	for _, k := range keys {
		beforeIDs[k] = r.PartitionForKey(k)
	}

	if err := r.RemoveNode("n2"); err != nil {
		t.Fatalf("RemoveNode: %v", err)
	}

	gotNodes := r.Nodes()
	nodeSet := map[string]bool{}
	for _, n := range gotNodes {
		nodeSet[n] = true
	}
	if len(gotNodes) != 3 {
		t.Fatalf("len(nodes) = %d, want 3", len(gotNodes))
	}
	if nodeSet["n2"] {
		t.Fatalf("removed node n2 still present: %v", gotNodes)
	}

	parts := r.Partitions()
	if len(parts) != 12 {
		t.Fatalf("len(partitions) = %d, want 12", len(parts))
	}
	for i, p := range parts {
		if p.ID != PartitionID(i) {
			t.Fatalf("partition %d has ID %d", i, p.ID)
		}
		if p.OwnerID == "n2" {
			t.Fatalf("partition %d still owned by removed node n2", i)
		}
		if !nodeSet[p.OwnerID] {
			t.Fatalf("partition %d owned by unknown node %q", p.ID, p.OwnerID)
		}
	}

	counts := map[string]int{}
	for _, p := range parts {
		counts[p.OwnerID]++
	}
	base := 12 / 3 // 4
	for _, n := range gotNodes {
		c := counts[n]
		if c != base && c != base+1 {
			t.Fatalf("node %s owns %d partitions, want %d or %d (counts=%v)", n, c, base, base+1, counts)
		}
	}

	// PartitionForKey mapping unchanged (depends only on Q).
	for _, k := range keys {
		if got := r.PartitionForKey(k); got != beforeIDs[k] {
			t.Fatalf("PartitionForKey(%q) changed after RemoveNode: got %d want %d", k, got, beforeIDs[k])
		}
	}

	pref, err := r.PreferenceList("user:1")
	if err != nil {
		t.Fatalf("PreferenceList after RemoveNode: %v", err)
	}
	if len(pref) != r.N {
		t.Fatalf("len(pref)=%d want %d", len(pref), r.N)
	}
}
