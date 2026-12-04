package agentserver

import (
	"net/http"
	"strconv"
	"strings"
)

// Route names a route for the route-allowed-in-state check of Source.Access.
type Route string

const (
	RouteExec   Route = "exec"
	RouteStream Route = "stream"
	RoutePTY    Route = "pty"
	RouteFiles  Route = "files"
	RouteFS     Route = "fs"
)

// Verifier checks the bearer token of a call.
type Verifier interface {
	Authorize(bearer string) bool
}

// Access is what a route admits in the current state. A nil Token admits no
// caller. When Bound is set, the call must carry BoxID and an epoch of at
// least Epoch.
type Access struct {
	Token Verifier
	Bound bool
	BoxID string
	Epoch uint64
}

// Source reports the Access of a route, or false when the state does not
// allow the route.
type Source interface {
	Access(Route) (Access, bool)
}

// Caller is the identity that a call carried in the box and epoch headers.
type Caller struct {
	BoxID string
	Epoch uint64
	Bound bool
}

type CallerHandler func(http.ResponseWriter, *http.Request, Caller)

// guard runs the checks in order: route allowed in this state, bearer token,
// box ID, claim epoch.
func (s *Server) guard(rt Route, next CallerHandler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		acc, ok := s.cfg.Source.Access(rt)
		if !ok {
			WriteError(w, http.StatusForbidden, "forbidden")
			return
		}
		if acc.Token == nil {
			WriteError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		bearer, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || !acc.Token.Authorize(bearer) {
			WriteError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		epoch, err := strconv.ParseUint(r.Header.Get(s.cfg.EpochHeader), 10, 64)
		boxID := r.Header.Get(s.cfg.BoxHeader)
		if err != nil || boxID == "" {
			WriteError(w, http.StatusConflict, "fenced")
			return
		}
		if acc.Bound && (boxID != acc.BoxID || epoch < acc.Epoch) {
			WriteError(w, http.StatusConflict, "fenced")
			return
		}
		next(w, r, Caller{BoxID: boxID, Epoch: epoch, Bound: acc.Bound})
	})
}
