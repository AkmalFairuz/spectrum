package server

import (
	"net"
	"net/netip"
	"strconv"

	"github.com/df-mc/go-nethernet"
)

// clientAddrString formats the client's remote address as host:port so that it may be parsed by the server
// using net.ResolveUDPAddr. NetherNet addresses are formatted using the remote ICE candidate selected for the
// connection, falling back to 0.0.0.0:0 if it is unavailable. Other addresses are formatted by their String method.
func clientAddrString(addr net.Addr) string {
	if addr == nil {
		return "0.0.0.0:0"
	}
	nnAddr, ok := addr.(*nethernet.Addr)
	if !ok {
		return addr.String()
	}
	if nnAddr == nil || nnAddr.SelectedCandidate == nil {
		return "0.0.0.0:0"
	}
	ip, err := netip.ParseAddr(nnAddr.SelectedCandidate.Address)
	if err != nil {
		// The candidate address may be an mDNS hostname instead of an IP.
		return "0.0.0.0:0"
	}
	return net.JoinHostPort(ip.Unmap().String(), strconv.Itoa(int(nnAddr.SelectedCandidate.Port)))
}
