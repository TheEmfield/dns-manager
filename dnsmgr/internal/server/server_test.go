package server_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/TheEmfield/dns-manager/api/dnsmgrpb"
	"github.com/TheEmfield/dns-manager/internal/domain"
	"github.com/TheEmfield/dns-manager/internal/server"
	"github.com/TheEmfield/dns-manager/internal/server/mocks"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func newClient(t *testing.T, svc *mocks.Service) dnsmgrpb.DnsManagerClient {
	t.Helper()
	lis := bufconn.Listen(1 << 16)
	srv := grpc.NewServer()
	dnsmgrpb.RegisterDnsManagerServer(srv, server.New(svc))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return dnsmgrpb.NewDnsManagerClient(conn)
}

func TestListServers(t *testing.T) {
	svc := mocks.NewService(t)
	svc.On("List", mock.Anything).Return([]string{"1.1.1.1", "8.8.8.8"}, nil).Once()

	resp, err := newClient(t, svc).ListServers(testCtx(t), &dnsmgrpb.ListServersRequest{})
	require.NoError(t, err)
	require.Equal(t, []string{"1.1.1.1", "8.8.8.8"}, resp.GetServers())
}

func TestListServersEmpty(t *testing.T) {
	svc := mocks.NewService(t)
	svc.On("List", mock.Anything).Return([]string{}, nil).Once()

	resp, err := newClient(t, svc).ListServers(testCtx(t), &dnsmgrpb.ListServersRequest{})
	require.NoError(t, err)
	require.Empty(t, resp.GetServers())
}

func TestListServersError(t *testing.T) {
	svc := mocks.NewService(t)
	svc.On("List", mock.Anything).Return(nil, errors.New("read failed")).Once()

	_, err := newClient(t, svc).ListServers(testCtx(t), &dnsmgrpb.ListServersRequest{})
	require.Equal(t, codes.Internal, status.Code(err))
}

func TestAddServerOK(t *testing.T) {
	svc := mocks.NewService(t)
	svc.On("Add", mock.Anything, "1.1.1.1").Return(nil).Once()

	_, err := newClient(t, svc).AddServer(testCtx(t), &dnsmgrpb.AddServerRequest{Address: "1.1.1.1"})
	require.NoError(t, err)
}

func TestDeleteServerOK(t *testing.T) {
	svc := mocks.NewService(t)
	svc.On("Delete", mock.Anything, "1.1.1.1").Return(nil).Once()

	_, err := newClient(t, svc).DeleteServer(testCtx(t), &dnsmgrpb.DeleteServerRequest{Address: "1.1.1.1"})
	require.NoError(t, err)
}

func TestAddServerErrors(t *testing.T) {
	cases := []struct {
		name string
		err  error
		code codes.Code
		msg  string
	}{
		{"invalid address", domain.ErrInvalidAddress, codes.InvalidArgument, ""},
		{"already exists", domain.ErrAlreadyExists, codes.AlreadyExists, ""},
		{"fourth server limit", domain.ErrLimitReached, codes.FailedPrecondition, ""},
		{"cluster conflict", domain.ErrConflict, codes.Aborted, "retry"},
		{"peer accepted local write failed",
			fmt.Errorf("%w: disk full", domain.ErrLocalPending), codes.Internal, "peer node accepted"},
		{"applied peer unreachable",
			fmt.Errorf("%w: dial timeout", domain.ErrPeerNotSynced), codes.Internal, "peer node is unreachable"},
		{"backup save failed",
			fmt.Errorf("%w: /mnt/backup not mounted", domain.ErrBackupFailed), codes.Internal, "saving state/backup failed"},
		{"unexpected error", errors.New("boom"), codes.Internal, "internal error"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc := mocks.NewService(t)
			svc.On("Add", mock.Anything, "1.1.1.1").Return(tc.err).Once()

			_, err := newClient(t, svc).AddServer(testCtx(t), &dnsmgrpb.AddServerRequest{Address: "1.1.1.1"})
			require.Error(t, err)
			st := status.Convert(err)
			require.Equal(t, tc.code, st.Code())
			if tc.msg != "" {
				require.Contains(t, st.Message(), tc.msg)
			}
		})
	}
}

func TestDeleteServerErrors(t *testing.T) {
	cases := []struct {
		name string
		err  error
		code codes.Code
	}{
		{"not found", domain.ErrNotFound, codes.NotFound},
		{"invalid address", domain.ErrInvalidAddress, codes.InvalidArgument},
		{"backup save failed", fmt.Errorf("%w: read-only fs", domain.ErrBackupFailed), codes.Internal},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc := mocks.NewService(t)
			svc.On("Delete", mock.Anything, "10.0.0.9").Return(tc.err).Once()

			_, err := newClient(t, svc).DeleteServer(testCtx(t), &dnsmgrpb.DeleteServerRequest{Address: "10.0.0.9"})
			require.Equal(t, tc.code, status.Code(err))
		})
	}
}
