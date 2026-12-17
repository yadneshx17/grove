package transport

import (
	"context"
	"maps"
	"time"

	"github.com/yadneshx17/grove-db/internal/node"
	"github.com/yadneshx17/grove-db/internal/ring"
	"github.com/yadneshx17/grove-db/internal/types"
	"github.com/yadneshx17/grove-db/internal/vclock"
	"github.com/yadneshx17/grove-db/proto/grovedbpb"
)

// GRPCServer adapts a node.Node to the generated gRPC server interfaces.
// One node process can register this same object as both:
// - GroveDB (public client API)
// - GroveNode (internal peer/replica API)
type GRPCServer struct {
	grovedbpb.UnimplementedGroveDBServer
	grovedbpb.UnimplementedGroveNodeServer
	node *node.Node
}

func NewGRPCServer(n *node.Node) *GRPCServer {
	return &GRPCServer{node: n}
}

// ---------- Public API ----------

func (s *GRPCServer) Put(ctx context.Context, req *grovedbpb.PutRequest) (*grovedbpb.PutResponse, error) {
	err := s.node.Put(ctx, types.Key(req.GetKey()), req.GetValue(), fromProtoClock(req.GetContextClock()))
	if err != nil {
		return nil, err
	}
	return &grovedbpb.PutResponse{}, nil
}

func (s *GRPCServer) Get(ctx context.Context, req *grovedbpb.GetRequest) (*grovedbpb.GetResponse, error) {
	versions, err := s.node.Get(ctx, types.Key(req.GetKey()))
	if err != nil {
		return nil, err
	}
	return &grovedbpb.GetResponse{Versions: toProtoVersions(versions)}, nil
}

// ---------- Internal API ----------

func (s *GRPCServer) CoordinatePut(ctx context.Context, req *grovedbpb.CoordinatePutRequest) (*grovedbpb.CoordinatePutResponse, error) {
	err := s.node.CoordinatePut(ctx, types.Key(req.GetKey()), req.GetValue(), fromProtoClock(req.GetContextClock()))
	if err != nil {
		return nil, err
	}
	return &grovedbpb.CoordinatePutResponse{}, nil
}

func (s *GRPCServer) CoordinateGet(ctx context.Context, req *grovedbpb.CoordinateGetRequest) (*grovedbpb.CoordinateGetResponse, error) {
	versions, err := s.node.CoordinateGet(ctx, types.Key(req.GetKey()))
	if err != nil {
		return nil, err
	}
	return &grovedbpb.CoordinateGetResponse{Versions: toProtoVersions(versions)}, nil
}

func (s *GRPCServer) ReplicaPut(ctx context.Context, req *grovedbpb.ReplicaPutRequest) (*grovedbpb.ReplicaPutResponse, error) {
	err := s.node.ReplicaPut(ctx, types.Key(req.GetKey()), fromProtoVersion(req.GetVersion()))
	if err != nil {
		return nil, err
	}
	return &grovedbpb.ReplicaPutResponse{}, nil
}

func (s *GRPCServer) ReplicaGet(ctx context.Context, req *grovedbpb.ReplicaGetRequest) (*grovedbpb.ReplicaGetResponse, error) {
	versions, err := s.node.ReplicaGet(ctx, types.Key(req.GetKey()))
	if err != nil {
		return nil, err
	}
	return &grovedbpb.ReplicaGetResponse{Versions: toProtoVersions(versions)}, nil
}

func (s *GRPCServer) HintedPut(ctx context.Context, req *grovedbpb.HintedPutRequest) (*grovedbpb.HintedPutResponse, error) {
	err := s.node.HintedPut(ctx, types.Key(req.GetKey()), fromProtoVersion(req.GetVersion()), req.GetTargetNodeId())
	if err != nil {
		return nil, err
	}
	return &grovedbpb.HintedPutResponse{}, nil
}

func (s *GRPCServer) PartitionHashes(ctx context.Context, req *grovedbpb.PartitionHashesRequest) (*grovedbpb.PartitionHashesResponse, error) {
	hashes, err := s.node.PartitionHashes(ctx, ring.PartitionID(req.GetPartitionId()))
	if err != nil {
		return nil, err
	}
	out := make([]*grovedbpb.KeyHash, 0, len(hashes))
	for _, h := range hashes {
		hh := h.Hash // copy
		out = append(out, &grovedbpb.KeyHash{Key: string(h.Key), Hash: hh[:]})
	}
	return &grovedbpb.PartitionHashesResponse{Hashes: out}, nil
}

func (s *GRPCServer) Gossip(ctx context.Context, req *grovedbpb.GossipRequest) (*grovedbpb.GossipResponse, error) {
	members, err := s.node.Gossip(ctx, req.GetFromId(), fromProtoMembers(req.GetMembers()))
	if err != nil {
		return nil, err
	}
	return &grovedbpb.GossipResponse{Members: toProtoMembers(members)}, nil
}

// ---------- conversions ----------
// map<string,uint64> <-> vclock.VClock

func fromProtoClock(c *grovedbpb.VClock) vclock.VClock {
	if c == nil || len(c.GetEntries()) == 0 {
		return vclock.NewVClock()
	}
	vc := vclock.NewVClock()
	maps.Copy(vc, c.GetEntries())
	return vc
}

func toProtoClock(vc vclock.VClock) *grovedbpb.VClock {
	entries := make(map[string]uint64, len(vc))
	maps.Copy(entries, vc)
	return &grovedbpb.VClock{Entries: entries}
}

// proto version <-> types.Version

func fromProtoVersion(v *grovedbpb.Version) types.Version {
	if v == nil {
		return types.Version{Value: "", Clock: vclock.NewVClock()}
	}
	return types.Version{
		Value: v.GetValue(),
		Clock: fromProtoClock(v.GetClock()),
	}
}

func toProtoVersion(v types.Version) *grovedbpb.Version {
	return &grovedbpb.Version{
		Value: v.Value,
		Clock: toProtoClock(v.Clock),
	}
}

func toProtoVersions(versions []types.Version) []*grovedbpb.Version {
	out := make([]*grovedbpb.Version, 0, len(versions))
	for _, v := range versions {
		out = append(out, toProtoVersion(v))
	}
	return out
}

func fromProtoMembers(in []*grovedbpb.MemberState) []node.Member {
	out := make([]node.Member, 0, len(in))
	for _, m := range in {
		out = append(out, node.Member{
			ID:       m.GetNodeId(),
			Addr:     m.GetAddr(),
			Alive:    m.GetAlive(),
			LastSeen: time.Unix(m.GetLastSeenUnix(), 0),
		})
	}
	return out
}

func toProtoMembers(in []node.Member) []*grovedbpb.MemberState {
	out := make([]*grovedbpb.MemberState, 0, len(in))
	for _, m := range in {
		out = append(out, &grovedbpb.MemberState{
			NodeId:       m.ID,
			Addr:         m.Addr,
			Alive:        m.Alive,
			LastSeenUnix: m.LastSeen.Unix(),
		})
	}
	return out
}
