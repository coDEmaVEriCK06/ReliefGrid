package coordinator

import (
	"net/http"

	"github.com/ParthMalhotra07/ReliefGrid/internal/routing"
)

// scan serves GET /internal/scan with the routing library's scatter-gather
// (routing.Router.Scan). A request is refused for its query parameters first,
// then its ringVersion, then its cursor.
func (c *Coordinator) scan(w http.ResponseWriter, r *http.Request) {
	req, refusal := routing.ParseScan(routing.Request{Method: r.Method, Path: r.URL.EscapedPath(), RawQuery: r.URL.RawQuery, Header: r.Header})
	if refusal != nil {
		writeRefusal(w, refusal)
		return
	}
	if !c.checkRing(w, r, nil) {
		return
	}
	res := c.router.Scan(r.Context(), req)
	switch {
	case res.Refusal != nil:
		writeRefusal(w, res.Refusal)
	case res.Rejected != nil:
		for k, v := range routing.ForwardHeader(res.Rejected.Header) {
			w.Header()[k] = v
		}
		w.WriteHeader(res.Rejected.Status)
		_, _ = w.Write(res.Rejected.Body)
	default:
		writeJSON(w, http.StatusOK, res.Page)
	}
}
