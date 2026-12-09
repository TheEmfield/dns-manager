package service

import (
	"context"
	"net"
	"slices"
	"sync"

	"github.com/TheEmfield/dns-manager/internal/domain"
)

type Service struct {
	mu      sync.Mutex
	servers []string
}

func New() *Service {
	srvs := make([]string, 0)
	return &Service{
		mu:      sync.Mutex{},
		servers: srvs,
	}
}

func (s *Service) List(ctx context.Context) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.servers, nil
}

func (s *Service) Add(ctx context.Context, addr string) error {
	ip := net.ParseIP(addr)
	if ip == nil {
		return domain.ErrInvalidAddress
	}

	dns := ip.String()
	if slices.Contains(s.servers, dns) {
		return domain.ErrAlreadyExists
	}

	s.servers = append(s.servers, dns)

	return nil
}

func (s *Service) Delete(ctx context.Context, addr string) error {
	idx := slices.Index(s.servers, addr)
	if idx == -1 {
		return domain.ErrNotFound
	}

	s.servers = slices.Delete(s.servers, idx, idx+1)

	return nil
}
