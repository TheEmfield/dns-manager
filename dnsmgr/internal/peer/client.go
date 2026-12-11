package peer

import (
	"context"
	"fmt"
	"time"

	"github.com/TheEmfield/dns-manager/api/dnsmgrpb"
	"github.com/TheEmfield/dns-manager/internal/domain"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

const callTimeout = 2 * time.Second

type Client struct {
	conn   *grpc.ClientConn
	client dnsmgrpb.ClusterPeerClient
}

func Dial(addr string, creds credentials.TransportCredentials) (*Client, error) {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
	if err != nil {
		return nil, fmt.Errorf("dial peer %s: %w", addr, err)
	}
	return &Client{conn: conn, client: dnsmgrpb.NewClusterPeerClient(conn)}, nil
}

func (c *Client) Close() error { return c.conn.Close() }

func (c *Client) State(ctx context.Context) (domain.State, error) {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()

	resp, err := c.client.GetState(ctx, &dnsmgrpb.GetStateRequest{})
	if err != nil {
		return domain.State{}, mapError(err)
	}
	return fromProto(resp.GetState()), nil
}

func (c *Client) Replicate(ctx context.Context, st domain.State) error {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()

	_, err := c.client.Replicate(ctx, &dnsmgrpb.ReplicateRequest{State: toProto(st)})
	return mapError(err)
}

func mapError(err error) error {
	if err == nil {
		return nil
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded:
		return fmt.Errorf("%w: %v", domain.ErrPeerUnavailable, err)
	case codes.Aborted:
		return fmt.Errorf("%w: %v", domain.ErrConflict, err)
	default:
		return fmt.Errorf("peer: %w", err)
	}
}
