package node

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/yadneshx17/grove-db/internal/coordinator"
	"github.com/yadneshx17/grove-db/internal/handoff"
	"github.com/yadneshx17/grove-db/internal/ring"
	"github.com/yadneshx17/grove-db/internal/storage"
)

type fakeGossipPeer struct {
	resp []Member
	err  error
	from string
	got  []Member
}

func (f *fakeGossipPeer) Gossip(_ context.Context, fromID string, members []Member) ([]Member, error) {
	f.from = fromID
	f.got = members
	if f.err != nil {
		return nil, f.err
	}
	return f.resp, nil
}

func newTestNode(t *testing.T, id string) *Node {
	t.Helper()
	rg, err := ring.New([]string{"n1", "n2", "n3"}, 64, 3)
	if err != nil {
		t.Fatal(err)
	}
	store := storage.NewStorage()
	hints := handoff.NewHintStore()
	coord, err := coordinator.New(id, rg, store, hints, map[string]coordinator.Peer{}, coordinator.Config{N: 3, R: 2, W: 2})
	if err != nil {
		t.Fatal(err)
	}
	return NewNode(id, "127.0.0.1:1", store, coord, hints)
}

func TestGossipMarkFailureThreshold(t *testing.T) {
	n := newTestNode(t, "n1")
	n.MarkAlive("n2", "addr2")
	n.MarkFailure("n2")
	n.MarkFailure("n2")
	n.mu.Lock()
	if !n.members["n2"].Alive {
		t.Fatal("should still be alive before threshold")
	}
	n.mu.Unlock()
	n.MarkFailure("n2")
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.members["n2"].Alive {
		t.Fatal("should be dead after 3 failures")
	}
	if n.members["n2"].Failures != 3 {
		t.Fatalf("failures=%d", n.members["n2"].Failures)
	}
}

func TestMergeMembersLastSeenWins(t *testing.T) {
	n := newTestNode(t, "n1")
	n.mu.Lock()
	n.members["n2"] = &Member{ID: "n2", Addr: "old", Alive: false, LastSeen: time.Unix(10, 0), Failures: 2}
	n.mu.Unlock()

	n.MergeMembers([]Member{{ID: "n2", Addr: "new", Alive: true, LastSeen: time.Unix(20, 0), Failures: 99}})

	n.mu.Lock()
	defer n.mu.Unlock()
	m := n.members["n2"]
	if !m.Alive || m.Addr != "new" || !m.LastSeen.Equal(time.Unix(20, 0)) {
		t.Fatalf("unexpected member: %+v", m)
	}
	if m.Failures != 2 {
		t.Fatalf("failures should remain local, got %d", m.Failures)
	}
}

func TestRunGossipOnceSuccess(t *testing.T) {
	n := newTestNode(t, "n1")
	peer := &fakeGossipPeer{resp: []Member{{ID: "n3", Addr: "a3", Alive: true, LastSeen: time.Unix(50, 0)}}}
	n.SetGossipPeers(map[string]GossipPeer{"n2": peer})

	n.RunGossipOnce(context.Background())

	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.members["n2"].Alive || n.members["n2"].Failures != 0 {
		t.Fatalf("peer not marked alive: %+v", n.members["n2"])
	}
	if _, ok := n.members["n3"]; !ok || !n.members["n3"].Alive {
		t.Fatalf("merged member missing: %+v", n.members["n3"])
	}
}

func TestRunGossipOnceFailure(t *testing.T) {
	n := newTestNode(t, "n1")
	peer := &fakeGossipPeer{err: errors.New("down")}
	n.SetGossipPeers(map[string]GossipPeer{"n2": peer})

	n.RunGossipOnce(context.Background())
	n.RunGossipOnce(context.Background())
	n.RunGossipOnce(context.Background())

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.members["n2"].Alive {
		t.Fatal("peer should be dead after 3 failed gossip rounds")
	}
}
