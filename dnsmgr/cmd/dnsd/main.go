package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/TheEmfield/dns-manager/api/dnsmgrpb"
	"github.com/TheEmfield/dns-manager/internal/atomicfile"
	"github.com/TheEmfield/dns-manager/internal/config"
	"github.com/TheEmfield/dns-manager/internal/peer"
	"github.com/TheEmfield/dns-manager/internal/server"
	"github.com/TheEmfield/dns-manager/internal/service"
	"github.com/TheEmfield/dns-manager/internal/store"
	"github.com/TheEmfield/dns-manager/internal/sysdns"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	socketUmask = 0o117

	dialTimeout   = time.Second
	stateFileName = "state.json"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	cfgPath := flag.String("config", "", "path to config.yml (empty: defaults and DNSMGR_* environment)")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return err
	}

	if err := checkNotRunning(cfg.Socket); err != nil {
		return err
	}

	backupPath := filepath.Join(cfg.Backup.Mount, cfg.Backup.Dir, stateFileName)
	for _, dir := range []string{filepath.Dir(cfg.ResolvPath), filepath.Dir(cfg.StatePath), filepath.Dir(backupPath)} {
		if err := atomicfile.CleanupStale(dir); err != nil {
			log.Printf("warning: cleanup temp files in %s: %v", dir, err)
		}
	}

	svc := service.New(
		sysdns.New(cfg.ResolvPath),
		store.NewFile(cfg.StatePath),
		store.NewMountedFile(cfg.Backup.Mount, backupPath),
	)
	if err := svc.Restore(); err != nil {
		return fmt.Errorf("restore: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	oldMask := syscall.Umask(socketUmask)
	lis, err := net.Listen("unix", cfg.Socket)
	syscall.Umask(oldMask)
	if err != nil {
		return err
	}
	defer os.Remove(cfg.Socket)

	adminSrv := grpc.NewServer()
	dnsmgrpb.RegisterDnsManagerServer(adminSrv, server.New(svc))
	servers := []namedServer{{"admin", adminSrv, lis}}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		svc.RunBackupCheck(ctx, cfg.Backup.CheckInterval)
	}()

	if cfg.Cluster.Enabled {
		peerSrv, peerLis, client, err := setupCluster(cfg.Cluster, svc)
		if err != nil {
			return err
		}
		defer client.Close()
		servers = append(servers, namedServer{"peer", peerSrv, peerLis})

		wg.Add(1)
		go func() {
			defer wg.Done()
			svc.RunSync(ctx, cfg.Cluster.SyncInterval)
		}()
	}

	err = serveAll(ctx, servers, cfg.ShutdownTimeout)
	cancel()
	wg.Wait()
	log.Println("daemon stopped")
	return err
}

func setupCluster(cfg config.Cluster, svc *service.Service) (*grpc.Server, net.Listener, *peer.Client, error) {
	var serverCreds, clientCreds credentials.TransportCredentials
	if cfg.Insecure {
		log.Println("WARNING: cluster.insecure: traffic between nodes is NOT encrypted or authenticated")
		serverCreds, clientCreds = insecure.NewCredentials(), insecure.NewCredentials()
	} else {
		files := peer.TLSFiles{Cert: cfg.TLS.Cert, Key: cfg.TLS.Key, CA: cfg.TLS.CA}
		var err error
		if serverCreds, err = peer.ServerCreds(files); err != nil {
			return nil, nil, nil, err
		}
		if clientCreds, err = peer.ClientCreds(files, cfg.TLS.ServerName); err != nil {
			return nil, nil, nil, err
		}
	}

	client, err := peer.Dial(cfg.PeerAddr, clientCreds)
	if err != nil {
		return nil, nil, nil, err
	}
	svc.EnableCluster(cfg.NodeID, client)

	lis, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		_ = client.Close()
		return nil, nil, nil, fmt.Errorf("listen for peer: %w", err)
	}
	srv := grpc.NewServer(grpc.Creds(serverCreds))
	dnsmgrpb.RegisterClusterPeerServer(srv, peer.NewServer(svc))
	return srv, lis, client, nil
}

type namedServer struct {
	name string
	srv  *grpc.Server
	lis  net.Listener
}

func serveAll(ctx context.Context, servers []namedServer, shutdownTimeout time.Duration) error {
	errc := make(chan error, len(servers))
	for _, s := range servers {
		go func(s namedServer) {
			log.Printf("%s server listening on %s", s.name, s.lis.Addr())
			if err := s.srv.Serve(s.lis); err != nil {
				errc <- fmt.Errorf("%s server: %w", s.name, err)
				return
			}
			errc <- nil
		}(s)
	}

	pending := len(servers)
	var firstErr error
	select {
	case <-ctx.Done():
		log.Println("graceful shutdown")
	case firstErr = <-errc:
		pending--
		log.Printf("server failed, shutting down: %v", firstErr)
	}

	var stopped sync.WaitGroup
	for _, s := range servers {
		stopped.Add(1)
		go func(s namedServer) {
			defer stopped.Done()
			done := make(chan struct{})
			go func() { s.srv.GracefulStop(); close(done) }()
			select {
			case <-done:
			case <-time.After(shutdownTimeout):
				log.Printf("%s: graceful stop timed out, forcing", s.name)
				s.srv.Stop()
			}
		}(s)
	}
	stopped.Wait()

	for ; pending > 0; pending-- {
		if err := <-errc; err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func checkNotRunning(path string) error {
	fi, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if fi.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("%s exists and is not a socket", path)
	}
	if c, err := net.DialTimeout("unix", path, dialTimeout); err == nil {
		c.Close()
		return errors.New("daemon is already running")
	}
	return os.Remove(path)
}
