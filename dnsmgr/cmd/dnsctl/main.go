package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/TheEmfield/dns-manager/api/dnsmgrpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const (
	defaultSocket  = "/run/dnsmgr.sock"
	requestTimeout = 3 * time.Second

	cmdList   = "list"
	cmdAdd    = "add"
	cmdDelete = "delete"

	exitFailure = 1
	exitUsage   = 2

	usageText = `usage:
  dnsctl [--socket /run/dnsmgr.sock] <command> [args]

commands:
  list          show dns-servers list
  add <ip>      add dns-server
  delete <ip>   delete dns-server
`
)

var argCount = map[string]int{cmdList: 0, cmdAdd: 1, cmdDelete: 1}

var errUsage = errors.New("usage error")

func main() {
	if err := run(); err != nil {
		if errors.Is(err, errUsage) {
			fmt.Fprint(os.Stderr, usageText)
			os.Exit(exitUsage)
		}
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(exitFailure)
	}
}

func run() error {
	sock := flag.String("socket", defaultSocket, "unix socket path")
	flag.Parse()

	args := flag.Args()
	if len(args) == 0 {
		return errUsage
	}
	cmd := args[0]
	if want, ok := argCount[cmd]; !ok || len(args)-1 != want {
		return errUsage
	}

	conn, err := grpc.NewClient("unix:"+*sock,
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()

	client := dnsmgrpb.NewDnsManagerClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()

	switch cmd {
	case cmdList:
		err = runList(ctx, client)
	case cmdAdd:
		err = runAdd(ctx, client, args[1])
	case cmdDelete:
		err = runDelete(ctx, client, args[1])
	}
	return formatGRPCError(err, *sock)
}

func runList(ctx context.Context, client dnsmgrpb.DnsManagerClient) error {
	resp, err := client.ListServers(ctx, &dnsmgrpb.ListServersRequest{})
	if err != nil {
		return err
	}
	for _, srv := range resp.GetServers() {
		fmt.Println(srv)
	}
	return nil
}

func runAdd(ctx context.Context, client dnsmgrpb.DnsManagerClient, addr string) error {
	if _, err := client.AddServer(ctx, &dnsmgrpb.AddServerRequest{Address: addr}); err != nil {
		return err
	}
	fmt.Printf("dns-server %s added\n", addr)
	return nil
}

func runDelete(ctx context.Context, client dnsmgrpb.DnsManagerClient, addr string) error {
	if _, err := client.DeleteServer(ctx, &dnsmgrpb.DeleteServerRequest{Address: addr}); err != nil {
		return err
	}
	fmt.Printf("dns-server %s deleted\n", addr)
	return nil
}

func formatGRPCError(err error, sock string) error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	switch st.Code() {
	case codes.Unavailable:
		return fmt.Errorf("daemon unavailable (socket %s)", sock)
	case codes.DeadlineExceeded:
		return errors.New("daemon did not respond in time")
	default:
		return fmt.Errorf("[%s] %s", st.Code(), st.Message())
	}
}
