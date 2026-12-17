package node

import (
	"context"
	"math/rand"
	"time"
)

func (n *Node) SetGossipPeers(peers map[string]GossipPeer) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.gossipPeers = make(map[string]GossipPeer, len(peers))
	for id, p := range peers {
		if id == n.ID {
			continue
		}
		n.gossipPeers[id] = p
		if _, ok := n.members[id]; !ok {
			n.members[id] = &Member{ID: id, Alive: false}
		}
	}
}

func (n *Node) SnapshotMembers() []Member {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]Member, 0, len(n.members))
	for _, m := range n.members {
		out = append(out, *m)
	}
	return out
}

func (n *Node) MarkAlive(id, addr string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	m := n.ensureMemberLocked(id, addr)
	m.Alive = true
	m.Failures = 0
	m.LastSeen = time.Now()
	if addr != "" {
		m.Addr = addr
	}
}

func (n *Node) MarkFailure(id string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	m := n.ensureMemberLocked(id, "")
	m.Failures++
	if m.Failures >= 3 {
		m.Alive = false
	}
}

func (n *Node) ensureMemberLocked(id, addr string) *Member {
	m, ok := n.members[id]
	if !ok {
		m = &Member{ID: id, Addr: addr}
		n.members[id] = m
	}
	return m
}

func (n *Node) MergeMembers(incoming []Member) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, in := range incoming {
		if in.ID == "" || in.ID == n.ID {
			continue
		}
		local, ok := n.members[in.ID]
		if !ok {
			cp := in
			cp.Failures = 0 // failures are local-only
			n.members[in.ID] = &cp
			continue
		}
		// Newer LastSeen wins for liveness/view fields.
		if in.LastSeen.After(local.LastSeen) {
			local.Alive = in.Alive
			local.LastSeen = in.LastSeen
			if in.Addr != "" {
				local.Addr = in.Addr
			}
			// keep local.Failures (local observation)
		}
	}
}

// Gossip handles an incoming gossip request: mark sender alive, merge view, return own view.
func (n *Node) Gossip(_ context.Context, fromID string, members []Member) ([]Member, error) {
	n.MarkAlive(fromID, "")
	n.MergeMembers(members)
	return n.SnapshotMembers(), nil
}

// RunGossipOnce picks 1 random peer and exchanges membership views.
func (n *Node) RunGossipOnce(ctx context.Context) {
	n.mu.Lock()
	ids := make([]string, 0, len(n.gossipPeers))
	for id := range n.gossipPeers {
		ids = append(ids, id)
	}
	n.mu.Unlock()
	if len(ids) == 0 {
		return
	}
	peerID := ids[rand.Intn(len(ids))]

	n.mu.Lock()
	peer := n.gossipPeers[peerID]
	n.mu.Unlock()
	if peer == nil {
		return
	}

	snapshot := n.SnapshotMembers()
	remote, err := peer.Gossip(ctx, n.ID, snapshot)
	if err != nil {
		n.MarkFailure(peerID)
		return
	}
	n.MarkAlive(peerID, "")
	n.MergeMembers(remote)
}

func (n *Node) IsAlive(id string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if id == n.ID || id == "" {
		return true
	}
	m, ok := n.members[id]
	if !ok {
		return true // unknown => try
	}
	return m.Alive
}
