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
	"syscall"
	"time"

	"github.com/TheEmfield/dns-manager/api/dnsmgrpb"
	"github.com/TheEmfield/dns-manager/internal/atomicfile"
	"github.com/TheEmfield/dns-manager/internal/server"
	"github.com/TheEmfield/dns-manager/internal/service"
	"github.com/TheEmfield/dns-manager/internal/store"
	"github.com/TheEmfield/dns-manager/internal/sysdns"
	"google.golang.org/grpc"
)

const (
	socketUmask = 0o117

	shutdownTimeout = 5 * time.Second
	dialTimeout     = time.Second

	backupSubdir  = "dnsmgr"
	stateFileName = "state.json"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	sock := flag.String("socket", "/run/dnsmgr.sock", "unix socket path")
	resolvPath := flag.String("resolv-path", "/etc/resolv.conf", "resolv.conf path")
	statePath := flag.String("state-path", "/var/lib/dnsmgr/state.json", "state file on system disk")
	backupMount := flag.String("backup-mount", "/mnt/backup", "backup disk mount point")
	flag.Parse()

	if err := checkNotRunning(*sock); err != nil {
		return err
	}

	backupPath := filepath.Join(*backupMount, backupSubdir, stateFileName)
	for _, dir := range []string{filepath.Dir(*resolvPath), filepath.Dir(*statePath), filepath.Dir(backupPath)} {
		if err := atomicfile.CleanupStale(dir); err != nil {
			log.Printf("warning: cleanup temp files in %s: %v", dir, err)
		}
	}

	svc := service.New(
		sysdns.New(*resolvPath),
		store.NewFile(*statePath),
		store.NewMountedFile(*backupMount, backupPath),
	)
	if err := svc.Restore(); err != nil {
		return fmt.Errorf("restore: %w", err)
	}

	oldMask := syscall.Umask(socketUmask)
	lis, err := net.Listen("unix", *sock)
	syscall.Umask(oldMask)
	if err != nil {
		return err
	}
	defer os.Remove(*sock)

	srv := grpc.NewServer()
	dnsmgrpb.RegisterDnsManagerServer(srv, server.New(svc))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		<-ctx.Done()
		log.Println("graceful shutdown")

		stopped := make(chan struct{})
		go func() { srv.GracefulStop(); close(stopped) }()
		select {
		case <-stopped:
		case <-time.After(shutdownTimeout):
			log.Println("graceful stop timed out, forcing")
			srv.Stop()
		}
	}()

	log.Printf("daemon started, listening on %s", *sock)
	if err := srv.Serve(lis); err != nil {
		return err
	}
	<-shutdownDone
	log.Println("daemon stopped")
	return nil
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
