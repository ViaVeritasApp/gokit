package internalhttp

import (
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"time"
)

// ForwardOptions tunes a Forwarder.
type ForwardOptions struct {
	// Target is where a request goes, such as the pod that holds what it is about. Default, or when it answers nil:
	// the client's base URL.
	Target func(*http.Request) *url.URL
	// Rewrite adds the service's own headers to the outgoing request, after the target and the token are set.
	Rewrite func(*httputil.ProxyRequest)
	// ErrorHandler answers when the callee can't be reached. Default: httputil's 502.
	ErrorHandler func(http.ResponseWriter, *http.Request, error)
	// DialTimeout bounds the connection to the callee. Default 5s.
	DialTimeout time.Duration
	// Transport replaces the forwarder's own transport, for tests.
	Transport http.RoundTripper
}

// Forwarder passes a caller's request on to the callee with the pair token in place of the caller's Authorization.
// It is httputil's ReverseProxy in its Rewrite form, so hop-by-hop and X-Forwarded-* headers from the caller are
// dropped, and a WebSocket upgrade passes through. Its transport follows no proxy from the environment and keeps up
// to 16 idle connections to each callee address.
func (c *Client) Forwarder(o ForwardOptions) *httputil.ReverseProxy {
	if o.DialTimeout <= 0 {
		o.DialTimeout = 5 * time.Second
	}
	transport := o.Transport
	if transport == nil {
		transport = &http.Transport{
			DialContext:         (&net.Dialer{Timeout: o.DialTimeout}).DialContext,
			MaxIdleConnsPerHost: 16,
			IdleConnTimeout:     90 * time.Second,
		}
	}
	return &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			target := c.base
			if o.Target != nil {
				if t := o.Target(pr.In); t != nil {
					target = t
				}
			}
			pr.SetURL(target)
			pr.Out.Host = target.Host
			c.Authorize(pr.Out.Header)
			if o.Rewrite != nil {
				o.Rewrite(pr)
			}
		},
		Transport:    transport,
		ErrorHandler: o.ErrorHandler,
	}
}
