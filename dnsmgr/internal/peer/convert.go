package peer

import (
	"github.com/TheEmfield/dns-manager/api/dnsmgrpb"
	"github.com/TheEmfield/dns-manager/internal/domain"
)

func toProto(st domain.State) *dnsmgrpb.PeerState {
	return &dnsmgrpb.PeerState{Version: st.Version, Servers: st.Servers, Origin: st.Origin}
}

func fromProto(p *dnsmgrpb.PeerState) domain.State {
	st := domain.State{Version: p.GetVersion(), Servers: p.GetServers(), Origin: p.GetOrigin()}
	if st.Servers == nil {
		st.Servers = []string{}
	}
	return st
}
