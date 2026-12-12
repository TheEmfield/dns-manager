package domain

import (
	"errors"
	"net/netip"
	"strings"
	"unicode"
)

const MaxServers = 3

var broadcastV4 = netip.AddrFrom4([4]byte{255, 255, 255, 255})

var (
	ErrInvalidAddress    = errors.New("invalid address")
	ErrAlreadyExists     = errors.New("already exists")
	ErrNotFound          = errors.New("not found")
	ErrNoState           = errors.New("no state")
	ErrLimitReached      = errors.New("dns servers limit reached")
	ErrBackupFailed      = errors.New("saving state or backup failed")
	ErrBackupUnavailable = errors.New("backup storage unavailable")

	ErrConflict        = errors.New("cluster state changed concurrently")
	ErrPeerUnavailable = errors.New("peer node unavailable")
	ErrPeerNotSynced   = errors.New("applied locally, but peer node is not synced")
	ErrLocalPending    = errors.New("accepted by peer, not yet applied on this node")
)

type State struct {
	Version uint64   `json:"version"`
	Servers []string `json:"servers"`
	Origin  string   `json:"origin,omitempty"`
}

func NormalizeAddr(addr string) (string, error) {
	if strings.ContainsFunc(addr, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	}) {
		return "", ErrInvalidAddress
	}

	ip, err := netip.ParseAddr(addr)
	if err != nil {
		return "", ErrInvalidAddress
	}
	ip = ip.Unmap()

	if ip.Zone() != "" || ip.IsUnspecified() || ip.IsMulticast() || ip == broadcastV4 {
		return "", ErrInvalidAddress
	}
	return ip.String(), nil
}
