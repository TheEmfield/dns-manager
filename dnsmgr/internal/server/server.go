package server

import (
	"context"
	"errors"
	"log"

	"github.com/TheEmfield/dns-manager/api/dnsmgrpb"
	"github.com/TheEmfield/dns-manager/internal/domain"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Service interface {
	List(ctx context.Context) ([]string, error)
	Add(ctx context.Context, addr string) error
	Delete(ctx context.Context, addr string) error
}

type Server struct {
	dnsmgrpb.UnimplementedDnsManagerServer
	service Service
}

func New(service Service) *Server {
	return &Server{service: service}
}

func (s *Server) AddServer(ctx context.Context, req *dnsmgrpb.AddServerRequest) (*dnsmgrpb.AddServerResponse, error) {
	err := s.service.Add(ctx, req.GetAddress())
	if err != nil {
		return nil, toGRPCError(err)
	}

	return &dnsmgrpb.AddServerResponse{}, nil
}

func (s *Server) DeleteServer(ctx context.Context, req *dnsmgrpb.DeleteServerRequest) (*dnsmgrpb.DeleteServerResponse, error) {
	err := s.service.Delete(ctx, req.GetAddress())
	if err != nil {
		return nil, toGRPCError(err)
	}

	return &dnsmgrpb.DeleteServerResponse{}, nil
}

func (s *Server) ListServers(ctx context.Context, req *dnsmgrpb.ListServersRequest) (*dnsmgrpb.ListServersResponse, error) {
	srvs, err := s.service.List(ctx)
	if err != nil {
		return nil, toGRPCError(err)
	}

	return &dnsmgrpb.ListServersResponse{Servers: srvs}, nil
}

func toGRPCError(err error) error {
	switch {
	case errors.Is(err, domain.ErrInvalidAddress):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, domain.ErrAlreadyExists):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, domain.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, domain.ErrLimitReached):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, domain.ErrConflict):
		return status.Error(codes.Aborted, "cluster state changed concurrently, retry the command")
	case errors.Is(err, domain.ErrPeerNotSynced):
		log.Printf("cluster warning: %v", err)
		return status.Error(codes.Internal, "dns servers applied on this node, but the peer node is unreachable; it will sync when it returns")
	case errors.Is(err, domain.ErrBackupFailed):
		log.Printf("backup error: %v", err)
		return status.Error(codes.Internal, "dns servers applied, but saving state/backup failed")
	default:
		log.Printf("internal error: %v", err)
		return status.Error(codes.Internal, "internal error")
	}
}
