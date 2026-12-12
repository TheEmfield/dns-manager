package service

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"sync"
	"time"

	"github.com/TheEmfield/dns-manager/internal/domain"
)

const syncTimeout = 5 * time.Second

type Store interface {
	Load() (domain.State, error)
	Save(domain.State) error
}

type SystemDNS interface {
	Read() ([]string, error)
	Write(servers []string) error
}

type Peer interface {
	State(ctx context.Context) (domain.State, error)
	Replicate(ctx context.Context, st domain.State) error
}

type Service struct {
	mu         sync.Mutex
	sys        SystemDNS
	store      Store
	backup     Store
	version    uint64
	last       domain.State
	backupDown bool

	nodeID  string
	peer    Peer
	syncNow chan struct{}
}

func New(sys SystemDNS, st Store, backup Store) *Service {
	return &Service{sys: sys, store: st, backup: backup, syncNow: make(chan struct{}, 1)}
}

func (s *Service) EnableCluster(nodeID string, peer Peer) {
	s.nodeID = nodeID
	s.peer = peer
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

	return s.change(ctx, append(slices.Clone(curr), dns))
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

	return s.change(ctx, slices.Delete(slices.Clone(curr), idx, idx+1))
}

func (s *Service) change(ctx context.Context, servers []string) error {
	st := domain.State{Version: s.version + 1, Servers: slices.Clone(servers), Origin: s.nodeID}

	peerDown, peerAccepted := false, false
	if s.peer != nil {
		err := s.peer.Replicate(ctx, st)
		switch {
		case err == nil:
			peerAccepted = true
		case errors.Is(err, domain.ErrPeerUnavailable):
			log.Printf("warning: peer unavailable, applying locally only: %v", err)
			peerDown = true
		default:
			if errors.Is(err, domain.ErrConflict) {
				s.requestSync() // скорее всего мы отстали: догоняем
			}
			return fmt.Errorf("replicate to peer: %w", err)
		}
	}

	if err := s.sys.Write(servers); err != nil {
		s.requestSync()
		err = fmt.Errorf("write system dns: %w", err)
		if peerAccepted {
			return fmt.Errorf("%w: %w", domain.ErrLocalPending, err)
		}
		return err
	}

	err := s.persist(st)
	if peerDown {
		err = errors.Join(err, domain.ErrPeerNotSynced)
	}
	return err
}

func (s *Service) persist(st domain.State) error {
	s.version = st.Version
	s.last = st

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

func (s *Service) PeerState() (domain.State, error) {
	st, err := s.store.Load()
	if errors.Is(err, domain.ErrNoState) {
		return domain.State{Servers: []string{}}, nil
	}
	return st, err
}

func (s *Service) ApplyReplica(ctx context.Context, st domain.State) error {
	if !s.mu.TryLock() {
		return domain.ErrConflict
	}
	defer s.mu.Unlock()

	if st.Version <= s.version {
		return domain.ErrConflict
	}
	return s.adopt(st)
}

func (s *Service) Sync(ctx context.Context) error {
	if s.peer == nil {
		return nil
	}
	remote, err := s.peer.State(ctx)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	local, err := s.store.Load()
	if err != nil && !errors.Is(err, domain.ErrNoState) {
		return fmt.Errorf("load state: %w", err)
	}
	local.Version = max(local.Version, s.version)

	if !newer(remote, local) {
		return nil
	}
	log.Printf("peer state (v%d, origin %q) is newer than local (v%d, origin %q), adopting",
		remote.Version, remote.Origin, local.Version, local.Origin)
	return s.adopt(remote)
}

func (s *Service) RunSync(ctx context.Context, interval time.Duration) {
	if s.peer == nil {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	peerUp := true
	for {
		sctx, cancel := context.WithTimeout(ctx, syncTimeout)
		err := s.Sync(sctx)
		cancel()
		if ctx.Err() != nil {
			return
		}

		switch {
		case err == nil:
			if !peerUp {
				log.Printf("peer is reachable again")
			}
			peerUp = true
		case errors.Is(err, domain.ErrPeerUnavailable):
			if peerUp {
				log.Printf("warning: peer became unreachable: %v", err)
			}
			peerUp = false
		default:
			log.Printf("warning: cluster sync: %v", err)
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-s.syncNow:
		}
	}
}

func (s *Service) requestSync() {
	select {
	case s.syncNow <- struct{}{}:
	default:
	}
}

func newer(a, b domain.State) bool {
	if a.Version != b.Version {
		return a.Version > b.Version
	}
	return !slices.Equal(a.Servers, b.Servers) && a.Origin < b.Origin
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
	s.last = st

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
		s.last = first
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
			return fmt.Errorf("state contains invalid address %q: %w", a, err)
		}
		if !slices.Contains(servers, n) {
			servers = append(servers, n)
		}
	}
	b.Servers = servers

	if b.Version > 0 {
		if err := s.sys.Write(servers); err != nil {
			return fmt.Errorf("apply system dns: %w", err)
		}
	}
	if err := s.store.Save(b); err != nil {
		return fmt.Errorf("save state: %w", err)
	}
	s.version = b.Version
	s.last = b
	log.Printf("applied %d servers (version %d)", len(servers), b.Version)
	return nil
}

func (s *Service) adopt(st domain.State) error {
	if err := s.restoreFrom(st); err != nil {
		return err
	}
	if err := s.backup.Save(st); err != nil {
		return fmt.Errorf("%w: save backup: %w", domain.ErrBackupFailed, err)
	}
	return nil
}

func (s *Service) RunBackupCheck(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.reconcile()
		}
	}
}

func (s *Service) reconcile() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.ensureSaved(s.store); err != nil {
		log.Printf("warning: cannot update state: %v", err)
	}

	err := s.ensureSaved(s.backup)
	switch {
	case err != nil && !s.backupDown:
		log.Printf("warning: backup is not up to date: %v", err)
	case err == nil && s.backupDown:
		log.Printf("backup is up to date again (version %d)", s.last.Version)
	}
	s.backupDown = err != nil
}

func (s *Service) ensureSaved(st Store) error {
	cur, err := st.Load()
	switch {
	case err == nil && cur.Version >= s.last.Version:
		return nil
	case err != nil && !errors.Is(err, domain.ErrNoState):
		return err
	}
	return st.Save(s.last)
}
