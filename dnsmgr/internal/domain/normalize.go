package domain

import (
	"net/netip"
)

func NormalizeAddr(addr string) (string, error) {
	ip, err := netip.ParseAddr(addr)
	if err != nil {
		return "", ErrInvalidAddress
	}

	ip = ip.Unmap()

	if ip.IsUnspecified() || ip.IsMulticast() {
		return "", ErrInvalidAddress
	}

	return ip.String(), nil
}
