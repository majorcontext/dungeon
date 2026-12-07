// Package agentserver is the generic in-sandbox agent: a guarded HTTP server
// with health, exec, streaming exec, pty, named files and path file routes. The embedder
// supplies its names, credentials and extra routes.
package agentserver

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/majorcontext/dungeon/sandbox/agentwire"
)

const defaultShutdownGrace = 30 * time.Second

// Config holds the inputs of a Server. Source, Health, Environ and Dir are
// required.
type Config struct {
	Source Source
	// Health returns the body of GET /health, or false to refuse the call.
	Health func(ctx context.Context) (body any, ok bool)
	// Environ and Dir give the base environment and working directory of exec and pty.
	Environ func() []string
	Dir     func() string
	// Files maps the names that GET /files/{name} serves to paths.
	Files map[string]string
	// BoxHeader and EpochHeader carry the box ID and claim epoch of a call.
	BoxHeader   string
	EpochHeader string
	// ExecUID is the user that exec, pty and path file calls run as when the server is root.
	ExecUID int
	// TempPrefix starts the name of the temporary file of an atomic write.
	TempPrefix string
	// SealedDir is the absolute, clean directory of the sealed files that PUT /fs/sealed writes as the server
	// user; Serve refuses any other value. Empty, the zero value, serves no such route. The server creates it 0755 and refuses a write when it is a symlink, not
	// owned by the server user, or writable by its group or others. Choose a path whose parents only root can
	// change, and run the server as root with ExecUID set to the box user, so the box user cannot change the files.
	SealedDir string
	// ShutdownGrace bounds how long Serve lets in-flight requests finish before it
	// cancels them. Zero means 30 seconds.
	ShutdownGrace time.Duration
}

// Server serves the agent routes. Register extra routes with Handle before
// the first request.
type Server struct {
	cfg     Config
	mux     *http.ServeMux
	closing chan struct{}
	reqs    sync.WaitGroup
	stopMu  sync.Mutex
	stopped bool
}

func New(cfg Config) *Server {
	if cfg.ShutdownGrace == 0 {
		cfg.ShutdownGrace = defaultShutdownGrace
	}
	s := &Server{cfg: cfg, mux: http.NewServeMux(), closing: make(chan struct{})}
	s.mux.HandleFunc("GET /health", s.health)
	s.Handle(RouteExec, "POST /exec", s.exec)
	s.Handle(RouteStream, "GET /exec/stream", s.stream)
	s.Handle(RoutePTY, "GET /pty", s.pty)
	s.Handle(RouteFiles, "GET /files/{name}", s.file)
	s.Handle(RouteFS, "GET "+agentwire.FSPathFile, s.fsRead)
	s.Handle(RouteFS, "PUT "+agentwire.FSPathFile, s.fsWrite)
	s.Handle(RouteFS, "GET "+agentwire.FSPathList, s.fsList)
	s.Handle(RouteFS, "POST "+agentwire.FSPathMkdir, s.fsMkdir)
	s.Handle(RouteFS, "POST "+agentwire.FSPathRemove, s.fsRemove)
	if cfg.SealedDir != "" {
		s.Handle(RouteFS, "PUT "+agentwire.FSPathSealed, s.fsSealed)
	}
	return s
}

// Handle serves pattern behind the guard, which asks Source.Access for route.
func (s *Server) Handle(route Route, pattern string, h CallerHandler) {
	s.mux.Handle(pattern, s.guard(route, h))
}

// Handler returns the routes with in-flight tracking.
func (s *Server) Handler() http.Handler { return s.track(s.mux) }

// track counts every in-flight handler so Serve can wait for each to cancel
// and reap its commands, and refuses requests once Serve has stopped.
func (s *Server) track(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.stopMu.Lock()
		if s.stopped {
			s.stopMu.Unlock()
			WriteError(w, http.StatusServiceUnavailable, "stopping")
			return
		}
		s.reqs.Add(1)
		s.stopMu.Unlock()
		defer s.reqs.Done()
		next.ServeHTTP(w, r)
	})
}

// Serve serves ln over TLS until ctx ends, then waits for in-flight requests.
func (s *Server) Serve(ctx context.Context, ln net.Listener, tlsConfig *tls.Config) error {
	if err := validSealedDir(s.cfg.SealedDir); err != nil {
		return err
	}
	base, cancelBase := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelBase()
	srv := &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return base },
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(tls.NewListener(ln, tlsConfig)) }()
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	s.stopMu.Lock()
	s.stopped = true
	s.stopMu.Unlock()
	close(s.closing)
	grace, cancel := context.WithTimeout(context.Background(), s.cfg.ShutdownGrace)
	defer cancel()
	if err := srv.Shutdown(grace); err != nil {
		cancelBase()
		_ = srv.Close()
	}
	<-errc
	s.reqs.Wait()
	return nil
}

func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func WriteError(w http.ResponseWriter, status int, msg string) {
	WriteJSON(w, status, agentwire.ErrorReply{Error: msg})
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	body, ok := s.cfg.Health(ctx)
	if !ok {
		WriteError(w, http.StatusForbidden, "forbidden")
		return
	}
	WriteJSON(w, http.StatusOK, body)
}
