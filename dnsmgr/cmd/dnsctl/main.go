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

var errUsage = errors.New("usage error")

type command struct {
	args int
	run  func(ctx context.Context, c dnsmgrpb.DnsManagerClient, args []string) error
}

var commands = map[string]command{
	"list":   {args: 0, run: runList},
	"add":    {args: 1, run: runAdd},
	"delete": {args: 1, run: runDelete},
}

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
	cmd, ok := commands[args[0]]
	if !ok || len(args)-1 != cmd.args {
		return errUsage
	}

	conn, err := grpc.NewClient("unix:"+*sock,
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()

	err = cmd.run(ctx, dnsmgrpb.NewDnsManagerClient(conn), args[1:])
	return formatGRPCError(err, *sock)
}

func runList(ctx context.Context, c dnsmgrpb.DnsManagerClient, _ []string) error {
	resp, err := c.ListServers(ctx, &dnsmgrpb.ListServersRequest{})
	if err != nil {
		return err
	}
	for _, srv := range resp.GetServers() {
		fmt.Println(srv)
	}
	return nil
}

func runAdd(ctx context.Context, c dnsmgrpb.DnsManagerClient, args []string) error {
	addr := args[0]
	if _, err := c.AddServer(ctx, &dnsmgrpb.AddServerRequest{Address: addr}); err != nil {
		return err
	}
	fmt.Printf("dns-server %s added\n", addr)
	return nil
}

func runDelete(ctx context.Context, c dnsmgrpb.DnsManagerClient, args []string) error {
	addr := args[0]
	if _, err := c.DeleteServer(ctx, &dnsmgrpb.DeleteServerRequest{Address: addr}); err != nil {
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
