package transport

import (
	"fmt"
	"net"
	"time"

	"github.com/yadneshx17/grove-db/internal/coordinator"
	"github.com/yadneshx17/grove-db/internal/handoff"
	"github.com/yadneshx17/grove-db/internal/node"
	"github.com/yadneshx17/grove-db/internal/ring"
	"github.com/yadneshx17/grove-db/internal/storage"
	"github.com/yadneshx17/grove-db/proto/grovedbpb"
	"google.golang.org/grpc"
)

type ClusterNode struct {
	ID     string
	Addr   string
	Node   *node.Node
	Server *grpc.Server
}

type Cluster struct {
	Nodes map[string]*ClusterNode
	peers []*GRPCPeer
	stops []func()
}

// StartCluster starts N in-process nodes, each with a real gRPC server on localhost TCP.
// All nodes share the same ring (in-memory, single process) and use in-memory stores.
// Peer calls go over real gRPC loopback connections.
func StartCluster(ids []string, q, n, r, w int) (*Cluster, error) {
	rg, err := ring.New(ids, q, n)
	if err != nil {
		return nil, err
	}

	// 1) Listen first so we know addresses.
	listeners := make(map[string]net.Listener, len(ids))
	addrs := make(map[string]string, len(ids))
	for _, id := range ids {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			closeListeners(listeners)
			return nil, fmt.Errorf("listen %s: %w", id, err)
		}
		listeners[id] = lis
		addrs[id] = lis.Addr().String()
	}

	// 2) Create gRPC peer clients (remote transport).
	peerByID := make(map[string]*GRPCPeer, len(ids))
	peers := make([]*GRPCPeer, 0, len(ids))
	for _, id := range ids {
		p, err := NewGRPCPeer(addrs[id])
		if err != nil {
			for _, pp := range peers {
				_ = pp.Close()
			}
			closeListeners(listeners)
			return nil, fmt.Errorf("dial peer %s (%s): %w", id, addrs[id], err)
		}
		peerByID[id] = p
		peers = append(peers, p)
	}

	// 3) Build nodes + coordinators.
	clusterNodes := make(map[string]*ClusterNode, len(ids))
	for _, id := range ids {
		store := storage.NewStorage()
		hints := handoff.NewHintStore()
		peerMap := make(map[string]coordinator.Peer, len(ids))
		for _, otherID := range ids {
			peerMap[otherID] = peerByID[otherID]
		}

		coord, err := coordinator.New(id, rg, store, hints, peerMap, coordinator.Config{N: n, R: r, W: w})
		if err != nil {
			for _, pp := range peers {
				_ = pp.Close()
			}
			closeListeners(listeners)
			return nil, fmt.Errorf("coordinator %s: %w", id, err)
		}

		nd := node.NewNode(id, addrs[id], store, coord, hints)
		gs := grpc.NewServer()
		srv := NewGRPCServer(nd)
		grovedbpb.RegisterGroveDBServer(gs, srv)
		grovedbpb.RegisterGroveNodeServer(gs, srv)

		clusterNodes[id] = &ClusterNode{
			ID:     id,
			Addr:   addrs[id],
			Node:   nd,
			Server: gs,
		}
	}

	// 4) Serve.
	for id, cn := range clusterNodes {
		lis := listeners[id]
		go func(gs *grpc.Server, l net.Listener) {
			_ = gs.Serve(l)
		}(cn.Server, lis)
	}

	// 5) Wire gossip peers and start background maintenance.
	stops := make([]func(), 0, len(clusterNodes))
	for _, cn := range clusterNodes {
		gp := make(map[string]node.GossipPeer, len(peerByID))
		for id, p := range peerByID {
			gp[id] = p
		}
		cn.Node.SetGossipPeers(gp)
		stop := cn.Node.StartBackground(10*time.Second, 2*time.Second, 1*time.Second)
		stops = append(stops, stop)
	}

	return &Cluster{Nodes: clusterNodes, peers: peers, stops: stops}, nil
}

func (c *Cluster) Close() {
	for _, stop := range c.stops {
		if stop != nil {
			stop()
		}
	}
	for _, n := range c.Nodes {
		n.Server.GracefulStop()
	}
	for _, p := range c.peers {
		_ = p.Close()
	}
}

func closeListeners(listeners map[string]net.Listener) {
	for _, lis := range listeners {
		_ = lis.Close()
	}
}
