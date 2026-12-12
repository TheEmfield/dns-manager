package peer_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/TheEmfield/dns-manager/api/dnsmgrpb"
	"github.com/TheEmfield/dns-manager/internal/domain"
	"github.com/TheEmfield/dns-manager/internal/peer"
	"github.com/TheEmfield/dns-manager/internal/peer/mocks"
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

func rawPeer(t *testing.T, rep *mocks.Replica) dnsmgrpb.ClusterPeerClient {
	t.Helper()
	lis := bufconn.Listen(1 << 16)
	srv := grpc.NewServer()
	dnsmgrpb.RegisterClusterPeerServer(srv, peer.NewServer(rep))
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
	return dnsmgrpb.NewClusterPeerClient(conn)
}

func tcpPeer(t *testing.T, rep *mocks.Replica) *peer.Client {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer()
	dnsmgrpb.RegisterClusterPeerServer(srv, peer.NewServer(rep))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	c, err := peer.Dial(lis.Addr().String(), insecure.NewCredentials())
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestGetState(t *testing.T) {
	rep := mocks.NewReplica(t)
	rep.On("PeerState").Return(domain.State{
		Version: 7, Servers: []string{"1.1.1.1", "8.8.8.8"}, Origin: "node-a",
	}, nil).Once()

	resp, err := rawPeer(t, rep).GetState(testCtx(t), &dnsmgrpb.GetStateRequest{})
	require.NoError(t, err)
	require.Equal(t, uint64(7), resp.GetState().GetVersion())
	require.Equal(t, []string{"1.1.1.1", "8.8.8.8"}, resp.GetState().GetServers())
	require.Equal(t, "node-a", resp.GetState().GetOrigin())
}

func TestGetStateEmpty(t *testing.T) {
	rep := mocks.NewReplica(t)
	rep.On("PeerState").Return(domain.State{}, nil).Once()

	resp, err := rawPeer(t, rep).GetState(testCtx(t), &dnsmgrpb.GetStateRequest{})
	require.NoError(t, err)
	require.Zero(t, resp.GetState().GetVersion())
	require.Empty(t, resp.GetState().GetServers())
}

func TestGetStateError(t *testing.T) {
	rep := mocks.NewReplica(t)
	rep.On("PeerState").Return(domain.State{}, errors.New("state file corrupt")).Once()

	_, err := rawPeer(t, rep).GetState(testCtx(t), &dnsmgrpb.GetStateRequest{})
	require.Equal(t, codes.Internal, status.Code(err))
}

func TestReplicateOK(t *testing.T) {
	st := domain.State{Version: 3, Servers: []string{"1.1.1.1"}, Origin: "node-a"}
	rep := mocks.NewReplica(t)
	rep.On("ApplyReplica", mock.Anything, st).Return(nil).Once()

	_, err := rawPeer(t, rep).Replicate(testCtx(t), &dnsmgrpb.ReplicateRequest{
		State: &dnsmgrpb.PeerState{Version: st.Version, Servers: st.Servers, Origin: st.Origin},
	})
	require.NoError(t, err)
}

func TestReplicateNilState(t *testing.T) {
	rep := mocks.NewReplica(t)

	_, err := rawPeer(t, rep).Replicate(testCtx(t), &dnsmgrpb.ReplicateRequest{})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestReplicateErrors(t *testing.T) {
	cases := []struct {
		name string
		err  error
		code codes.Code
	}{
		{"version conflict", domain.ErrConflict, codes.Aborted},
		{"invalid address in state", fmt.Errorf("%w: bad ip", domain.ErrInvalidAddress), codes.InvalidArgument},
		{"backup save failed", fmt.Errorf("%w: backup gone", domain.ErrBackupFailed), codes.Internal},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rep := mocks.NewReplica(t)
			rep.On("ApplyReplica", mock.Anything, mock.Anything).Return(tc.err).Once()

			_, err := rawPeer(t, rep).Replicate(testCtx(t), &dnsmgrpb.ReplicateRequest{
				State: &dnsmgrpb.PeerState{Version: 5, Servers: []string{"1.1.1.1"}},
			})
			require.Equal(t, tc.code, status.Code(err))
		})
	}
}

func TestClientState(t *testing.T) {
	want := domain.State{Version: 9, Servers: []string{"8.8.8.8"}, Origin: "node-b"}
	rep := mocks.NewReplica(t)
	rep.On("PeerState").Return(want, nil).Once()

	got, err := tcpPeer(t, rep).State(testCtx(t))
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestClientReplicateOK(t *testing.T) {
	st := domain.State{Version: 2, Servers: []string{"1.1.1.1"}, Origin: "node-a"}
	rep := mocks.NewReplica(t)
	rep.On("ApplyReplica", mock.Anything, st).Return(nil).Once()

	require.NoError(t, tcpPeer(t, rep).Replicate(testCtx(t), st))
}

func TestClientConflict(t *testing.T) {
	rep := mocks.NewReplica(t)
	rep.On("ApplyReplica", mock.Anything, mock.Anything).Return(domain.ErrConflict).Once()

	err := tcpPeer(t, rep).Replicate(testCtx(t), domain.State{Version: 1})
	require.ErrorIs(t, err, domain.ErrConflict)
}

func TestClientPeerUnavailable(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := lis.Addr().String()
	require.NoError(t, lis.Close())

	c, err := peer.Dial(addr, insecure.NewCredentials())
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	_, err = c.State(testCtx(t))
	require.ErrorIs(t, err, domain.ErrPeerUnavailable)
}

func TestClientDeadlineIsUnavailable(t *testing.T) {
	rep := mocks.NewReplica(t)
	rep.On("ApplyReplica", mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { <-args.Get(0).(context.Context).Done() }).
		Return(nil).Once()

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	err := tcpPeer(t, rep).Replicate(ctx, domain.State{Version: 1})
	require.ErrorIs(t, err, domain.ErrPeerUnavailable)
}

func TestClientBackupFailedIsNotConflict(t *testing.T) {
	rep := mocks.NewReplica(t)
	rep.On("ApplyReplica", mock.Anything, mock.Anything).
		Return(fmt.Errorf("%w: disk gone", domain.ErrBackupFailed)).Once()

	err := tcpPeer(t, rep).Replicate(testCtx(t), domain.State{Version: 4})
	require.Error(t, err)
	require.NotErrorIs(t, err, domain.ErrConflict)
	require.NotErrorIs(t, err, domain.ErrPeerUnavailable)
}
