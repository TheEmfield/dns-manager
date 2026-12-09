package main

import (
	"context"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/TheEmfield/dns-manager/api/dnsmgrpb"
	"github.com/TheEmfield/dns-manager/internal/server"
	"github.com/TheEmfield/dns-manager/internal/service"
	"google.golang.org/grpc"
)

func main() {
	sock := flag.String("socket", "/run/dnsmgr.sock", "unix socket path")
	flag.Parse()

	if fi, err := os.Lstat(*sock); err == nil {
		if fi.Mode()&os.ModeSocket == 0 {
			log.Fatalf("%s exists and is not a socket", *sock)
		}
		if c, err := net.DialTimeout("unix", *sock, time.Second); err == nil {
			c.Close()
			log.Fatal("daemon is already running")
		}
		_ = os.Remove(*sock)
	}

	lis, err := net.Listen("unix", *sock)
	if err != nil {
		log.Fatal(err)
	}
	defer os.Remove(*sock)

	if err := os.Chmod(*sock, 0o660); err != nil {
		log.Fatal(err)
	}

	dnsServer := server.New(service.New())
	srv := grpc.NewServer()
	dnsmgrpb.RegisterDnsManagerServer(srv, dnsServer)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		log.Println("graceful shutdown")
		srv.GracefulStop()
	}()

	log.Printf("daemon started, listening on %s", *sock)
	if err := srv.Serve(lis); err != nil {
		log.Fatal(err)
	}
	log.Println("daemon stopped")
}
