package routing

import "net/http"

// maxIdlePerHost bounds the idle connections kept to one host. It is a
// bound, not a tuned value: enough that a burst of concurrent calls to one
// node or to the coordinator finds its connections again.
const maxIdlePerHost = 64

// NewPooledClient returns an HTTP client for internal calls that keeps its
// connections between bursts of calls. Each call returns a client with its
// own pool, so make one and share it.
//
// It is http.DefaultTransport with other idle limits. The default keeps two
// idle connections per host, so concurrent calls to one host keep dialling.
// MaxIdleConns is 0, no cap over all hosts: a low cap would close idle
// connections before the per-host value was reached and silently undo it.
//
// MaxConnsPerHost stays unset. It would queue calls inside the client, where
// they spend their budget unseen and hide that a node is overloaded. Every
// timeout is the default transport's, the dial timeout included; the caller's
// context bounds each call.
func NewPooledClient() *http.Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = maxIdlePerHost
	tr.MaxIdleConns = 0
	return &http.Client{Transport: tr}
}
