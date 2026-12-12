package peer

import (
	"context"
	"errors"
	"log"

	"github.com/TheEmfield/dns-manager/api/dnsmgrpb"
	"github.com/TheEmfield/dns-manager/internal/domain"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

//go:generate mockery --name=Replica --output=mocks --outpkg=mocks --exported
type Replica interface {
	PeerState() (domain.State, error)
	ApplyReplica(ctx context.Context, st domain.State) error
}

type Server struct {
	dnsmgrpb.UnimplementedClusterPeerServer
	replica Replica
}

func NewServer(r Replica) *Server { return &Server{replica: r} }

func (s *Server) GetState(_ context.Context, _ *dnsmgrpb.GetStateRequest) (*dnsmgrpb.GetStateResponse, error) {
	st, err := s.replica.PeerState()
	if err != nil {
		return nil, toStatus(err)
	}
	return &dnsmgrpb.GetStateResponse{State: toProto(st)}, nil
}

func (s *Server) Replicate(ctx context.Context, req *dnsmgrpb.ReplicateRequest) (*dnsmgrpb.ReplicateResponse, error) {
	if req.GetState() == nil {
		return nil, status.Error(codes.InvalidArgument, "state is required")
	}
	if err := s.replica.ApplyReplica(ctx, fromProto(req.GetState())); err != nil {
		return nil, toStatus(err)
	}
	return &dnsmgrpb.ReplicateResponse{}, nil
}

func toStatus(err error) error {
	switch {
	case errors.Is(err, domain.ErrConflict):
		return status.Error(codes.Aborted, err.Error())
	case errors.Is(err, domain.ErrInvalidAddress):
		return status.Error(codes.InvalidArgument, err.Error())
	default:
		log.Printf("peer request failed: %v", err)
		return status.Error(codes.Internal, "internal error")
	}
}
