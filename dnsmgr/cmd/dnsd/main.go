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
	"github.com/TheEmfield/dns-manager/internal/server"
	"github.com/TheEmfield/dns-manager/internal/service"
	"github.com/TheEmfield/dns-manager/internal/store"
	"github.com/TheEmfield/dns-manager/internal/sysdns"
	"google.golang.org/grpc"
)

const permissions = 0o117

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

	svc := service.New(
		sysdns.New(*resolvPath),
		store.NewFile(*statePath),
		store.NewMountedFile(*backupMount, filepath.Join(*backupMount, "dnsmgr", "state.json")),
	)
	if err := svc.Restore(); err != nil {
		return fmt.Errorf("restore: %w", err)
	}

	old := syscall.Umask(permissions)
	lis, err := net.Listen("unix", *sock)
	syscall.Umask(old)
	if err != nil {
		return err
	}
	defer os.Remove(*sock)

	srv := grpc.NewServer()
	dnsmgrpb.RegisterDnsManagerServer(srv, server.New(svc))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		log.Println("graceful shutdown")
		done := make(chan struct{})
		go func() { srv.GracefulStop(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			log.Println("graceful stop timed out, forcing")
			srv.Stop()
		}
	}()

	log.Printf("daemon started, listening on %s", *sock)
	if err := srv.Serve(lis); err != nil {
		return err
	}
	log.Println("daemon stopped")
	return nil
}

func checkNotRunning(path string) error {
	fi, err := os.Lstat(path)
	if err != nil {
		return nil
	}
	if fi.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("%s exists and is not a socket", path)
	}
	if c, err := net.DialTimeout("unix", path, time.Second); err == nil {
		c.Close()
		return errors.New("daemon is already running")
	}
	return os.Remove(path)
}
