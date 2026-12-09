package service

import (
	"context"
	"net/netip"
	"slices"
	"sync"

	"github.com/TheEmfield/dns-manager/internal/domain"
)

type Service struct {
	mu      sync.Mutex
	servers []string
}

func New() *Service {
	return &Service{
		servers: make([]string, 0),
	}
}

func (s *Service) List(ctx context.Context) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.servers), nil
}

func (s *Service) Add(ctx context.Context, addr string) error {
	dns, err := normalize(addr)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if slices.Contains(s.servers, dns) {
		return domain.ErrAlreadyExists
	}

	s.servers = append(s.servers, dns)

	return nil
}

func (s *Service) Delete(ctx context.Context, addr string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	dns, err := normalize(addr)
	if err != nil {
		return err
	}

	idx := slices.Index(s.servers, dns)
	if idx == -1 {
		return domain.ErrNotFound
	}

	s.servers = slices.Delete(s.servers, idx, idx+1)

	return nil
}

func normalize(addr string) (string, error) {
	ip, err := netip.ParseAddr(addr)
	if err != nil {
		return "", domain.ErrInvalidAddress
	}

	if ip.IsUnspecified() || ip.IsMulticast() {
		return "", domain.ErrInvalidAddress
	}

	return ip.String(), nil
}
