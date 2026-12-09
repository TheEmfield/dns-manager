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

var errUsage = errors.New("usage error")

func main() {
	if err := run(); err != nil {
		if errors.Is(err, errUsage) {
			usage()
			os.Exit(2)
		}
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `usage:
	dnsctl [--socket /run/dnsmgr.sock] <command> [args]

	commands:
	list          show dns-servers list
	add <ip>      as dns-server
	delete <ip>   delete dns-server
	`)
}

func run() error {
	sock := flag.String("socket", "/run/dnsmgr.sock", "unix socket path")
	flag.Parse()

	args := flag.Args()
	if len(args) == 0 {
		return errUsage
	}

	cmd := args[0]
	switch cmd {
	case "list":
		if len(args) != 1 {
			return errUsage
		}
	case "add", "delete":
		if len(args) != 2 {
			return errUsage
		}
	default:
		return errUsage
	}

	conn, err := grpc.NewClient("unix:"+*sock,
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()

	client := dnsmgrpb.NewDnsManagerClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	switch cmd {
	case "list":
		err = runList(ctx, client)
	case "add":
		err = runAdd(ctx, client, args[1])
	case "delete":
		err = runDelete(ctx, client, args[1])
	}

	return formatGRPCError(err)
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
	_, err := client.AddServer(ctx, &dnsmgrpb.AddServerRequest{Address: addr})
	if err != nil {
		return err
	}
	fmt.Printf("dns-server %s added\n", addr)
	return nil
}

func runDelete(ctx context.Context, client dnsmgrpb.DnsManagerClient, addr string) error {
	_, err := client.DeleteServer(ctx, &dnsmgrpb.DeleteServerRequest{Address: addr})
	if err != nil {
		return err
	}
	fmt.Printf("dns-server %s deleted\n", addr)

	return nil
}

func formatGRPCError(err error) error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	if st.Code() == codes.Unavailable {
		return fmt.Errorf("unavailable socket or unreachable daemon")
	}
	if st.Code() == codes.DeadlineExceeded {
		return fmt.Errorf("daemon did not respond in time")
	}

	return fmt.Errorf("[%s] %s", st.Code(), st.Message())
}
