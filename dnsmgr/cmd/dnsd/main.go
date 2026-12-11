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

	shutdownTimeout = 5 * time.Second
	dialTimeout     = time.Second

	backupSubdir  = "dnsmgr"
	stateFileName = "state.json"
)

type config struct {
	sock        string
	resolvPath  string
	statePath   string
	backupMount string

	nodeID       string
	peerAddr     string
	peerListen   string
	peerTLS      peer.TLSFiles
	peerName     string
	peerInsecure bool
	syncInterval time.Duration
}

func (c config) clustered() bool { return c.peerAddr != "" }

func parseFlags() (config, error) {
	var c config
	flag.StringVar(&c.sock, "socket", "/run/dnsmgr.sock", "unix socket path")
	flag.StringVar(&c.resolvPath, "resolv-path", "/etc/resolv.conf", "resolv.conf path")
	flag.StringVar(&c.statePath, "state-path", "/var/lib/dnsmgr/state.json", "state file on system disk")
	flag.StringVar(&c.backupMount, "backup-mount", "/mnt/backup", "backup disk mount point")

	flag.StringVar(&c.nodeID, "node-id", "", "unique node id (cluster mode)")
	flag.StringVar(&c.peerAddr, "peer-addr", "", "peer node address host:port (enables cluster mode)")
	flag.StringVar(&c.peerListen, "peer-listen", ":7701", "address to accept peer requests on")
	flag.StringVar(&c.peerTLS.Cert, "peer-cert", "", "this node certificate (PEM)")
	flag.StringVar(&c.peerTLS.Key, "peer-key", "", "this node private key (PEM)")
	flag.StringVar(&c.peerTLS.CA, "peer-ca", "", "CA that signed both node certificates (PEM)")
	flag.StringVar(&c.peerName, "peer-server-name", "", "name expected in the peer certificate")
	flag.BoolVar(&c.peerInsecure, "peer-insecure", false, "NO TLS between nodes: for local testing only")
	flag.DurationVar(&c.syncInterval, "peer-sync-interval", 5*time.Second, "how often to compare state with the peer")
	flag.Parse()

	if !c.clustered() {
		return c, nil
	}
	if c.nodeID == "" {
		return c, errors.New("--node-id is required with --peer-addr")
	}
	if !c.peerInsecure && (c.peerTLS.Cert == "" || c.peerTLS.Key == "" || c.peerTLS.CA == "" || c.peerName == "") {
		return c, errors.New("cluster mode needs --peer-cert, --peer-key, --peer-ca and --peer-server-name (or --peer-insecure for tests)")
	}
	return c, nil
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	cfg, err := parseFlags()
	if err != nil {
		return err
	}

	if err := checkNotRunning(cfg.sock); err != nil {
		return err
	}

	backupPath := filepath.Join(cfg.backupMount, backupSubdir, stateFileName)
	for _, dir := range []string{filepath.Dir(cfg.resolvPath), filepath.Dir(cfg.statePath), filepath.Dir(backupPath)} {
		if err := atomicfile.CleanupStale(dir); err != nil {
			log.Printf("warning: cleanup temp files in %s: %v", dir, err)
		}
	}

	svc := service.New(
		sysdns.New(cfg.resolvPath),
		store.NewFile(cfg.statePath),
		store.NewMountedFile(cfg.backupMount, backupPath),
	)
	if err := svc.Restore(); err != nil {
		return fmt.Errorf("restore: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	oldMask := syscall.Umask(socketUmask)
	lis, err := net.Listen("unix", cfg.sock)
	syscall.Umask(oldMask)
	if err != nil {
		return err
	}
	defer os.Remove(cfg.sock)

	adminSrv := grpc.NewServer()
	dnsmgrpb.RegisterDnsManagerServer(adminSrv, server.New(svc))
	servers := []namedServer{{"admin", adminSrv, lis}}

	var wg sync.WaitGroup
	if cfg.clustered() {
		peerSrv, peerLis, client, err := setupCluster(cfg, svc)
		if err != nil {
			return err
		}
		defer client.Close()
		servers = append(servers, namedServer{"peer", peerSrv, peerLis})

		wg.Add(1)
		go func() {
			defer wg.Done()
			svc.RunSync(ctx, cfg.syncInterval)
		}()
	}

	err = serveAll(ctx, servers)
	cancel()
	wg.Wait()
	log.Println("daemon stopped")
	return err
}

func setupCluster(cfg config, svc *service.Service) (*grpc.Server, net.Listener, *peer.Client, error) {
	var serverCreds, clientCreds credentials.TransportCredentials
	if cfg.peerInsecure {
		log.Println("WARNING: --peer-insecure: traffic between nodes is NOT encrypted or authenticated")
		serverCreds, clientCreds = insecure.NewCredentials(), insecure.NewCredentials()
	} else {
		var err error
		if serverCreds, err = peer.ServerCreds(cfg.peerTLS); err != nil {
			return nil, nil, nil, err
		}
		if clientCreds, err = peer.ClientCreds(cfg.peerTLS, cfg.peerName); err != nil {
			return nil, nil, nil, err
		}
	}

	client, err := peer.Dial(cfg.peerAddr, clientCreds)
	if err != nil {
		return nil, nil, nil, err
	}
	svc.EnableCluster(cfg.nodeID, client)

	lis, err := net.Listen("tcp", cfg.peerListen)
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

func serveAll(ctx context.Context, servers []namedServer) error {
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

	var firstErr error
	select {
	case <-ctx.Done():
		log.Println("graceful shutdown")
	case firstErr = <-errc:
		log.Printf("server failed, shutting down: %v", firstErr)
		errc <- nil
	}

	var stopWG sync.WaitGroup
	for _, s := range servers {
		stopWG.Add(1)
		go func(s namedServer) {
			defer stopWG.Done()
			stopped := make(chan struct{})
			go func() { s.srv.GracefulStop(); close(stopped) }()
			select {
			case <-stopped:
			case <-time.After(shutdownTimeout):
				log.Printf("%s: graceful stop timed out, forcing", s.name)
				s.srv.Stop()
			}
		}(s)
	}
	stopWG.Wait()

	for range servers {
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
	return os.Remove(path) // мёртвый остаток от прошлого запуска
}
