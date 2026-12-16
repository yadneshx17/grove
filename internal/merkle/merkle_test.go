package merkle

import (
	"testing"

	"github.com/yadneshx17/grove-db/internal/types"
	"github.com/yadneshx17/grove-db/internal/vclock"
)

func Root(n *Node) [16]byte {
	if n == nil {
		var zero [16]byte
		return zero
	}
	return n.Hash
}

func TestDiffDetectsChangedKey(t *testing.T) {
	v1 := []types.Version{{Value: "A", Clock: vclock.VClock{"n1": 1}}}
	v2 := []types.Version{{Value: "B", Clock: vclock.VClock{"n1": 2}}}

	local := []KeyHash{{Key: "a", Hash: HashKeyVersions("a", v1)}}
	remote := []KeyHash{{Key: "a", Hash: HashKeyVersions("a", v2)}}

	got := Diff(local, remote)
	// expect ["a"]
	if got[0] != "a" {
		t.Fatalf("got = %v, want %v", got[0], "a")
	}
}

// invarient: same data => same hash
func TestHashKeyVersions_Deterministic(t *testing.T) {
	// same logical clock, different insertion order in code is same literal here;
	// this still verifies stable output.
	v := []types.Version{{Value: "A", Clock: vclock.VClock{"n2": 2, "n1": 1}}}
	h1 := HashKeyVersions("k", v)
	h2 := HashKeyVersions("k", []types.Version{{Value: "A", Clock: vclock.VClock{"n1": 1, "n2": 2}}})
	if h1 != h2 {
		t.Fatalf("expected same hash for same clock content")
	}
}

func TestDiff_NoDifference(t *testing.T) {
	v := []types.Version{{Value: "A", Clock: vclock.VClock{"n1": 1}}}
	local := []KeyHash{{Key: "a", Hash: HashKeyVersions("a", v)}}
	remote := []KeyHash{{Key: "a", Hash: HashKeyVersions("a", v)}}
	if got := Diff(local, remote); len(got) != 0 {
		t.Fatalf("got %v want empty", got)
	}
}

func TestDiff_RemoteOnlyKey_PullNeeded(t *testing.T) {
	v := []types.Version{{Value: "A", Clock: vclock.VClock{"n1": 1}}}
	local := []KeyHash{}
	remote := []KeyHash{{Key: "b", Hash: HashKeyVersions("b", v)}}
	got := Diff(local, remote)
	if len(got) != 1 || got[0] != "b" {
		t.Fatalf("got %v want [b]", got)
	}
}

func TestDiff_LocalOnlyKey_IgnoredForPull(t *testing.T) {
	v := []types.Version{{Value: "A", Clock: vclock.VClock{"n1": 1}}}
	local := []KeyHash{{Key: "a", Hash: HashKeyVersions("a", v)}}
	remote := []KeyHash{}
	got := Diff(local, remote)
	if len(got) != 0 {
		t.Fatalf("got %v want empty (local-only ignored in pull mode)", got)
	}
}

func TestBuildRoot_SameRegardlessOfInputOrder(t *testing.T) {
	v := []types.Version{{Value: "A", Clock: vclock.VClock{"n1": 1}}}
	e1 := []KeyHash{{Key: "b", Hash: HashKeyVersions("b", v)}, {Key: "a", Hash: HashKeyVersions("a", v)}}
	e2 := []KeyHash{{Key: "a", Hash: HashKeyVersions("a", v)}, {Key: "b", Hash: HashKeyVersions("b", v)}}
	if Root(Build(e1)) != Root(Build(e2)) {
		t.Fatalf("expected same root")
	}
}

func TestBuild_OddNumberOfKeys(t *testing.T) {
	v := []types.Version{{Value: "A", Clock: vclock.VClock{"n1": 1}}}
	v2 := []types.Version{{Value: "B", Clock: vclock.VClock{"n1": 2}}}

	local := []KeyHash{
		{Key: "a", Hash: HashKeyVersions("a", v)},
		{Key: "b", Hash: HashKeyVersions("b", v)},
		{Key: "c", Hash: HashKeyVersions("c", v)},
	}
	remote := []KeyHash{
		{Key: "a", Hash: HashKeyVersions("a", v)},
		{Key: "b", Hash: HashKeyVersions("b", v)},
		{Key: "c", Hash: HashKeyVersions("c", v2)}, // changed
	}

	if Root(Build(local)) == Root(Build(remote)) {
		t.Fatalf("roots should differ when one key differs")
	}
	got := Diff(local, remote)
	if len(got) != 1 || got[0] != "c" {
		t.Fatalf("got %v want [c]", got)
	}
}
