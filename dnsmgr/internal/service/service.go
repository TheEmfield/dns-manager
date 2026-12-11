package service

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"sync"

	"github.com/TheEmfield/dns-manager/internal/domain"
)

type Store interface {
	Load() (domain.State, error)
	Save(domain.State) error
}

type SystemDNS interface {
	Read() ([]string, error)
	Write(servers []string) error
}

type Service struct {
	mu      sync.Mutex
	sys     SystemDNS
	store   Store
	backup  Store
	version uint64
}

func New(sys SystemDNS, st Store, backup Store) *Service {
	return &Service{sys: sys, store: st, backup: backup}
}

func (s *Service) List(ctx context.Context) ([]string, error) {
	return s.sys.Read()
}

func (s *Service) Add(ctx context.Context, addr string) error {
	dns, err := domain.NormalizeAddr(addr)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	curr, err := s.sys.Read()
	if err != nil {
		return fmt.Errorf("read system dns: %w", err)
	}
	if slices.Contains(curr, dns) {
		return domain.ErrAlreadyExists
	}
	if len(curr) >= domain.MaxServers {
		return domain.ErrLimitReached
	}

	return s.apply(append(slices.Clone(curr), dns))
}

func (s *Service) Delete(ctx context.Context, addr string) error {
	dns, err := domain.NormalizeAddr(addr)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	curr, err := s.sys.Read()
	if err != nil {
		return fmt.Errorf("read system dns: %w", err)
	}
	idx := slices.Index(curr, dns)
	if idx == -1 {
		return domain.ErrNotFound
	}

	return s.apply(slices.Delete(slices.Clone(curr), idx, idx+1))
}

func (s *Service) apply(next []string) error {
	if err := s.sys.Write(next); err != nil {
		return fmt.Errorf("write system dns: %w", err)
	}
	return s.persist(next)
}

func (s *Service) persist(servers []string) error {
	s.version++
	st := domain.State{Version: s.version, Servers: slices.Clone(servers)}

	var errs []error
	if err := s.store.Save(st); err != nil {
		errs = append(errs, fmt.Errorf("save state: %w", err))
	}
	if err := s.backup.Save(st); err != nil {
		errs = append(errs, fmt.Errorf("save backup: %w", err))
	}
	if len(errs) > 0 {
		return fmt.Errorf("%w: %w", domain.ErrBackupFailed, errors.Join(errs...))
	}
	return nil
}

func (s *Service) Restore() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	st, err := s.store.Load()
	switch {
	case err == nil:
		return s.startWithState(st)
	case errors.Is(err, domain.ErrNoState):
		return s.startWithoutState()
	default:
		return fmt.Errorf("load state: %w", err)
	}
}

func (s *Service) startWithState(st domain.State) error {
	s.version = st.Version

	b, err := s.backup.Load()
	switch {
	case err == nil && b.Version > st.Version:
		log.Printf("backup (v%d) is newer than state (v%d), restoring from backup", b.Version, st.Version)
		return s.restoreFrom(b)
	case err == nil && b.Version == st.Version:
		return nil
	case err == nil, errors.Is(err, domain.ErrNoState):
		if err := s.backup.Save(st); err != nil {
			log.Printf("warning: backup is not up to date: %v", err)
		}
	default:
		log.Printf("warning: backup unavailable: %v", err)
	}
	return nil
}

func (s *Service) startWithoutState() error {
	b, err := s.backup.Load()
	switch {
	case err == nil:
		return s.restoreFrom(b)
	case errors.Is(err, domain.ErrNoState):
		first := domain.State{Servers: []string{}}
		if err := s.store.Save(first); err != nil {
			return fmt.Errorf("init state: %w", err)
		}
		if err := s.backup.Save(first); err != nil {
			return fmt.Errorf("init backup: %w", err)
		}
		return nil
	default:
		return fmt.Errorf("load backup: %w", err)
	}
}

func (s *Service) restoreFrom(b domain.State) error {
	servers := make([]string, 0, len(b.Servers))
	for _, a := range b.Servers {
		n, err := domain.NormalizeAddr(a)
		if err != nil {
			return fmt.Errorf("backup contains invalid address %q: %w", a, err)
		}
		servers = append(servers, n)
	}

	if b.Version > 0 {
		if err := s.sys.Write(servers); err != nil {
			return fmt.Errorf("restore system dns: %w", err)
		}
	}
	if err := s.store.Save(b); err != nil {
		return fmt.Errorf("restore state: %w", err)
	}
	s.version = b.Version
	log.Printf("restored %d servers from backup (version %d)", len(servers), b.Version)

	return nil
}
