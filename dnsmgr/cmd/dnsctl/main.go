package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/TheEmfield/dns-manager/api/dnsmgrpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func main() {
	conn, err := grpc.NewClient("unix:///run/notes.sock",
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
	}
	defer conn.Close()

	client := dnsmgrpb.NewDnsManagerClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	resp, err := client.ListServers(ctx, &dnsmgrpb.ListServersRequest{})
	if err != nil {
		st, _ := status.FromError(err)
		fmt.Fprintln(os.Stderr, st.Code(), st.Message())
		os.Exit(1)
	}
	for _, n := range resp.GetServers() {
		fmt.Println(n)
	}
}
