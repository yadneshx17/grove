package transport

import (
	"context"

	"github.com/yadneshx17/grove-db/internal/merkle"
	"github.com/yadneshx17/grove-db/internal/node"
	"github.com/yadneshx17/grove-db/internal/ring"
	"github.com/yadneshx17/grove-db/internal/types"
	"github.com/yadneshx17/grove-db/internal/vclock"
	"github.com/yadneshx17/grove-db/proto/grovedbpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// GRPCPeer implements coordinator.Peer by calling a remote node's internal
// GroveNode gRPC service over TCP.
type GRPCPeer struct {
	conn   *grpc.ClientConn
	client grovedbpb.GroveNodeClient
}

func NewGRPCPeer(addr string) (*GRPCPeer, error) {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	return &GRPCPeer{
		conn:   conn,
		client: grovedbpb.NewGroveNodeClient(conn),
	}, nil
}

func (p *GRPCPeer) Close() error {
	return p.conn.Close()
}

func (p *GRPCPeer) CoordinatePut(ctx context.Context, key types.Key, value string, contextClock vclock.VClock) error {
	_, err := p.client.CoordinatePut(ctx, &grovedbpb.CoordinatePutRequest{
		Key:          string(key),
		Value:        value,
		ContextClock: toProtoClock(contextClock),
	})
	return err
}

func (p *GRPCPeer) CoordinateGet(ctx context.Context, key types.Key) ([]types.Version, error) {
	resp, err := p.client.CoordinateGet(ctx, &grovedbpb.CoordinateGetRequest{Key: string(key)})
	if err != nil {
		return nil, err
	}
	return fromProtoVersions(resp.GetVersions()), nil
}

func (p *GRPCPeer) ReplicaPut(ctx context.Context, key types.Key, version types.Version) error {
	_, err := p.client.ReplicaPut(ctx, &grovedbpb.ReplicaPutRequest{
		Key:     string(key),
		Version: toProtoVersion(version),
	})
	return err
}

func (p *GRPCPeer) ReplicaGet(ctx context.Context, key types.Key) ([]types.Version, error) {
	resp, err := p.client.ReplicaGet(ctx, &grovedbpb.ReplicaGetRequest{Key: string(key)})
	if err != nil {
		return nil, err
	}
	return fromProtoVersions(resp.GetVersions()), nil
}

func fromProtoVersions(vs []*grovedbpb.Version) []types.Version {
	out := make([]types.Version, 0, len(vs))
	for _, v := range vs {
		out = append(out, fromProtoVersion(v))
	}
	return out
}

func (p *GRPCPeer) HintedPut(ctx context.Context, key types.Key, version types.Version, targetNodeID string) error {
	_, err := p.client.HintedPut(ctx, &grovedbpb.HintedPutRequest{
		Key:          string(key),
		Version:      toProtoVersion(version),
		TargetNodeId: targetNodeID,
	})
	return err
}

func (p *GRPCPeer) PartitionHashes(ctx context.Context, partitionID ring.PartitionID) ([]merkle.KeyHash, error) {
	resp, err := p.client.PartitionHashes(ctx, &grovedbpb.PartitionHashesRequest{PartitionId: int32(partitionID)})
	if err != nil {
		return nil, err
	}
	out := make([]merkle.KeyHash, 0, len(resp.GetHashes()))
	for _, h := range resp.GetHashes() {
		var hash [16]byte
		copy(hash[:], h.GetHash())
		out = append(out, merkle.KeyHash{Key: types.Key(h.GetKey()), Hash: hash})
	}
	return out, nil
}

func (p *GRPCPeer) Gossip(ctx context.Context, fromID string, members []node.Member) ([]node.Member, error) {
	req := &grovedbpb.GossipRequest{
		FromId:  fromID,
		Members: toProtoMembers(members),
	}
	resp, err := p.client.Gossip(ctx, req)
	if err != nil {
		return nil, err
	}
	return fromProtoMembers(resp.GetMembers()), nil
}
