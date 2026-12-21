// Package clientip reads a caller's address as the API does: the peer, or, behind a proxy the service trusts, the
// address that proxy wrote in X-Forwarded-For.
package clientip

import (
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strings"
)

// Proxies are the proxies whose X-Forwarded-For is believed: TRUSTED_PROXIES (Traefik's addresses, the same list the
// API has) and loopback.
type Proxies []netip.Prefix

// Parse reads TRUSTED_PROXIES' items: addresses and CIDR ranges. Loopback is always trusted. Empty items are skipped.
func Parse(list []string) (Proxies, error) {
	out := Proxies{netip.MustParsePrefix("127.0.0.0/8"), netip.MustParsePrefix("::1/128")}
	for _, item := range list {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		if strings.Contains(item, "/") {
			prefix, err := netip.ParsePrefix(item)
			if err != nil {
				return nil, fmt.Errorf("%q is not an address or a range", item)
			}
			out = append(out, prefix.Masked())
			continue
		}
		address, err := netip.ParseAddr(item)
		if err != nil {
			return nil, fmt.Errorf("%q is not an address or a range", item)
		}
		out = append(out, netip.PrefixFrom(address.Unmap(), address.Unmap().BitLen()))
	}
	return out, nil
}

// Trusts says whether address is one of the proxies.
func (p Proxies) Trusts(address netip.Addr) bool {
	for _, prefix := range p {
		if prefix.Contains(address) {
			return true
		}
	}
	return false
}

// Address is the API's client address: the peer, or, for a trusted proxy, the address that proxy wrote last in
// X-Forwarded-For, and so on back. What stands before it there is the caller's own writing. An IPv4 address mapped
// into IPv6 comes out as IPv4. Empty when unknown.
func (p Proxies) Address(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	address, ok := parseAddress(host)
	if !ok {
		return ""
	}
	var hops []string
	for _, header := range r.Header.Values("X-Forwarded-For") {
		hops = append(hops, strings.Split(header, ",")...)
	}
	for len(hops) > 0 && p.Trusts(address) {
		previous, ok := parseAddress(hops[len(hops)-1])
		hops = hops[:len(hops)-1]
		if !ok {
			break
		}
		address = previous
	}
	return address.String()
}

func parseAddress(text string) (netip.Addr, bool) {
	address, err := netip.ParseAddr(strings.TrimSpace(text))
	if err != nil || address.Zone() != "" {
		return netip.Addr{}, false
	}
	return address.Unmap(), true
}
