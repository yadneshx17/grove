package transport

import (
	"context"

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
