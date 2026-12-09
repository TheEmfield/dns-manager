package main

import (
	"context"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/TheEmfield/dns-manager/api/dnsmgrpb"
	"github.com/TheEmfield/dns-manager/internal/server"
	"github.com/TheEmfield/dns-manager/internal/service"
	"google.golang.org/grpc"
)

func main() {
	sock := flag.String("socket", "/run/notes.sock", "unix socket path")
	flag.Parse()

	_ = os.Remove(*sock)
	lis, err := net.Listen("unix", *sock)
	if err != nil {
		log.Fatal(err)
	}
	_ = os.Chmod(*sock, 0o660)

	dnsServer := server.New(service.New())
	srv := grpc.NewServer()
	dnsmgrpb.RegisterDnsManagerServer(srv, dnsServer)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		srv.GracefulStop()
	}()

	if err := srv.Serve(lis); err != nil {
		log.Fatal(err)
	}
}
