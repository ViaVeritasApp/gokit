package clientip

import (
	"net/http/httptest"
	"net/netip"
	"testing"
)

// The cases of experiments-edge's TestClientAddress, which the gateway and links-edge share.
func TestAddress(t *testing.T) {
	proxies, err := Parse([]string{"10.0.0.0/8", "192.0.2.1"})
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		peer      string
		forwarded []string
		want      string
	}{
		{"203.0.113.9:1", []string{"198.51.100.1"}, "203.0.113.9"},
		{"10.0.0.5:1", []string{"198.51.100.1, 203.0.113.7"}, "203.0.113.7"},
		{"10.0.0.5:1", []string{"198.51.100.1, 192.0.2.1"}, "198.51.100.1"},
		{"10.0.0.5:1", nil, "10.0.0.5"},
		{"10.0.0.5:1", []string{"nonsense"}, "10.0.0.5"},
		{"[::ffff:10.0.0.5]:1", []string{"203.0.113.7"}, "203.0.113.7"},
		{"127.0.0.1:1", []string{"203.0.113.7"}, "203.0.113.7"},
		{"[::1]:1", []string{"2001:db8::1"}, "2001:db8::1"},
		{"10.0.0.5:1", []string{"198.51.100.1", "10.1.1.1"}, "198.51.100.1"},
		{"10.0.0.5:1", []string{"fe80::1%eth0"}, "10.0.0.5"},
		{"10.0.0.5:1", []string{" 203.0.113.7 "}, "203.0.113.7"},
		{"203.0.113.9", nil, "203.0.113.9"},
		{"not an address", []string{"203.0.113.7"}, ""},
		{"[fe80::1%25eth0]:1", nil, ""},
	}
	for _, c := range cases {
		r := httptest.NewRequest("GET", "/", nil)
		r.RemoteAddr = c.peer
		for _, f := range c.forwarded {
			r.Header.Add("X-Forwarded-For", f)
		}
		if got := proxies.Address(r); got != c.want {
			t.Errorf("peer %s, X-Forwarded-For %q: %q, want %q", c.peer, c.forwarded, got, c.want)
		}
	}
}

func TestParse(t *testing.T) {
	if _, err := Parse([]string{"10.0.0.0/33"}); err == nil {
		t.Error("a bad range was taken")
	}
	if _, err := Parse([]string{"10.0.0"}); err == nil || err.Error() != `"10.0.0" is not an address or a range` {
		t.Errorf("a bad address: %v", err)
	}
	p, err := Parse([]string{"", " 10.1.2.3/8 ", "::ffff:192.0.2.1"})
	if err != nil {
		t.Fatal(err)
	}
	for address, want := range map[string]bool{
		"10.200.0.1": true, "192.0.2.1": true, "192.0.2.2": false, "127.0.0.9": true, "::1": true, "203.0.113.1": false,
	} {
		if got := p.Trusts(netip.MustParseAddr(address)); got != want {
			t.Errorf("Trusts(%s) = %v", address, got)
		}
	}
}
