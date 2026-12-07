package fake_test

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/coder/quartz"

	"github.com/majorcontext/dungeon/sandbox"
	"github.com/majorcontext/dungeon/sandbox/agentclient"
	"github.com/majorcontext/dungeon/sandbox/agentserver"
	"github.com/majorcontext/dungeon/sandbox/fake"
	"github.com/majorcontext/dungeon/sandbox/sandboxtest"
)

const (
	agentPort = 4097
	nobodyUID = 65534
)

var (
	reservedPorts = []int{4096, agentPort}
	naming        = sandbox.Naming{
		LabelDomain: "sandbox.example.test", KeyPrefix: "box", SandboxPrefix: "bx-", CompanionPrefix: "gk-",
		HostPrefix: "box-", WarmPoolPrefix: "warmpool-", ObjectPrefix: "obj-", KeyLabel: "box-id", DiskVolume: "disk",
		AgentBoxHeader: "Sandbox-Box", AgentEpochHeader: "Sandbox-Epoch",
	}
)

func TestDriverConformance(t *testing.T) {
	sandboxtest.Run(t, func(t *testing.T) sandboxtest.Subject { return subject(t, naming) })
}

func TestDriverConformanceOtherKeyPrefix(t *testing.T) {
	other := naming
	other.KeyPrefix = "thing"
	sandboxtest.Run(t, func(t *testing.T) sandboxtest.Subject { return subject(t, other) })
}

func subject(t *testing.T, naming sandbox.Naming) sandboxtest.Subject {
	return subjectAs(t, naming, os.Getuid(), t.TempDir())
}

func TestDriverConformanceSealedByOtherUser(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("the agent must run as root to serve a sealed file to an unprivileged box user; CI runs this test with sudo")
	}
	sandboxtest.RunSealed(t, func(t *testing.T) sandboxtest.Subject {
		parent := t.TempDir()
		for dir := parent; dir != filepath.Dir(dir) && dir != os.TempDir(); dir = filepath.Dir(dir) {
			if err := os.Chmod(dir, 0o755); err != nil {
				t.Fatal(err)
			}
		}
		s := subjectAs(t, naming, nobodyUID, parent)
		s.SealedByOtherUser = true
		return s
	})
}

func subjectAs(t *testing.T, naming sandbox.Naming, execUID int, sealedParent string) sandboxtest.Subject {
	clk := quartz.NewMock(t)
	d := fake.New(clk)
	d.AgentPort, d.AgentSealed, d.ReservedPorts, d.Naming = agentPort, true, reservedPorts, naming
	d.StartAgent = func(boot sandbox.Secret) fake.AgentHost {
		h := startAgent(boot, execUID, filepath.Join(sealedParent, "sealed"))
		if h != nil {
			t.Cleanup(h.Stop)
		}
		return h
	}
	return sandboxtest.Subject{
		KeyPrefix: naming.KeyPrefix,
		Driver:    d, Plant: d.Plant, Expire: d.Expire, FailTask: d.FailTask, Bind: d.Bind, Terminate: d.Terminate,
		Advance:          func(dur time.Duration) { clk.Advance(dur).MustWait(t.Context()) },
		ReservedPorts:    reservedPorts,
		BeforeFileCommit: agentserver.SetCommitHook,
		Agent:            agentCaller{agentclient.New(agentclient.Config{Dial: d.Dial, Port: agentPort, Naming: naming})},
	}
}

func TestDriverWorkspaceConformance(t *testing.T) {
	const repo, commit = "fake:acme/widgets", "0123456789abcdef0123456789abcdef01234567"
	files := map[string][]byte{"README.md": []byte("hello\n"), "src/main.go": []byte("package main\n")}
	for _, mode := range []sandbox.WorkspaceMode{sandbox.WorkspaceMount, sandbox.WorkspaceMaterialize} {
		t.Run(string(mode), func(t *testing.T) {
			sandboxtest.RunWorkspace(t, func(t *testing.T) sandboxtest.Subject {
				d := fake.New(quartz.NewMock(t))
				d.Mode, d.Naming = mode, naming
				d.SeedRepo(repo, commit, files)
				const other = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
				d.SeedRepo(repo, other, map[string][]byte{"README.md": []byte("the other tree\n")})
				return sandboxtest.Subject{KeyPrefix: naming.KeyPrefix, Driver: d, Workspace: &sandboxtest.WorkspaceHooks{
					Modes: []sandbox.WorkspaceMode{mode}, Repo: repo, Commit: commit, File: "README.md", Content: files["README.md"], OtherCommit: other, OtherContent: []byte("the other tree\n"),
					Read: d.WorkspaceRead, Write: d.WorkspaceWrite, Residue: d.WorkspaceResidue, TaskRead: d.TaskRead, TaskResidue: d.TaskResidue,
				}}
			})
		})
	}
}

type boot struct {
	Box   sandbox.Key `json:"box"`
	Epoch uint64      `json:"epoch"`
	Seed  byte        `json:"seed"`
}

type identity struct {
	cert  tls.Certificate
	pin   [32]byte
	token string
}

func newIdentity(seed byte) (identity, error) {
	key := sha256.Sum256([]byte{seed})
	priv := ed25519.NewKeyFromSeed(key[:])
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(nil, tmpl, tmpl, priv.Public(), priv)
	if err != nil {
		return identity{}, err
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		return identity{}, err
	}
	token := sha256.Sum256(append([]byte("token"), seed))
	return identity{
		cert:  tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv, Leaf: leaf},
		pin:   sha256.Sum256(leaf.RawSubjectPublicKeyInfo),
		token: hex.EncodeToString(token[:]),
	}, nil
}

type tokenVerifier string

func (v tokenVerifier) Authorize(bearer string) bool {
	return subtle.ConstantTimeCompare([]byte(bearer), []byte(v)) == 1
}

type boundSource struct{ acc agentserver.Access }

func (s boundSource) Access(agentserver.Route) (agentserver.Access, bool) { return s.acc, true }

const probeRoute agentserver.Route = "probe"

type agentHost struct {
	conns  chan net.Conn
	cancel context.CancelFunc
	done   chan struct{}
	once   sync.Once
}

func startAgent(raw sandbox.Secret, execUID int, sealedDir string) fake.AgentHost {
	var b boot
	if json.Unmarshal(raw.Reveal(), &b) != nil {
		return nil
	}
	id, err := newIdentity(b.Seed)
	if err != nil {
		return nil
	}
	srv := agentserver.New(agentserver.Config{
		Source:      boundSource{agentserver.Access{Token: tokenVerifier(id.token), Bound: true, BoxID: string(b.Box), Epoch: b.Epoch}},
		Health:      func(context.Context) (any, bool) { return health{}, true },
		Environ:     os.Environ,
		Dir:         os.TempDir,
		BoxHeader:   naming.AgentBoxHeader,
		EpochHeader: naming.AgentEpochHeader,
		ExecUID:     execUID,
		TempPrefix:  ".agent-",
		SealedDir:   sealedDir,
	})
	srv.Handle(probeRoute, "GET /probe", func(w http.ResponseWriter, _ *http.Request, _ agentserver.Caller) {
		w.WriteHeader(http.StatusNoContent)
	})
	ctx, cancel := context.WithCancel(context.Background())
	h := &agentHost{conns: make(chan net.Conn), cancel: cancel, done: make(chan struct{})}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{id.cert}, NextProtos: []string{"http/1.1"}}
	go func() {
		defer close(h.done)
		_ = srv.Serve(ctx, &pipeListener{conns: h.conns, closed: ctx.Done()}, tlsConfig)
	}()
	return h
}

func (h *agentHost) Dial(ctx context.Context) (net.Conn, error) {
	c, peer := net.Pipe()
	select {
	case h.conns <- peer:
		return c, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-h.done:
		return nil, net.ErrClosed
	}
}

func (h *agentHost) Stop() {
	h.once.Do(h.cancel)
	<-h.done
}

type pipeListener struct {
	conns  chan net.Conn
	closed <-chan struct{}
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Close() error   { return nil }
func (l *pipeListener) Addr() net.Addr { return pipeAddr{} }

type pipeAddr struct{}

func (pipeAddr) Network() string { return "pipe" }
func (pipeAddr) String() string  { return "fake-agent" }

type health struct {
	Harness bool `json:"harness"`
}

type agentCaller struct{ client *agentclient.Client }

func access(a sandboxtest.AgentAccess) sandbox.AgentAccess {
	return sandbox.AgentAccess{Epoch: a.Epoch, Pin: a.Pin, Token: a.Token}
}

func mapAgentError(err error) error {
	switch {
	case errors.Is(err, sandbox.ErrAgentRefused):
		return fmt.Errorf("%w: %w", sandboxtest.ErrAgentRefused, err)
	case errors.Is(err, sandbox.ErrAgentPinMismatch):
		return fmt.Errorf("%w: %w", sandboxtest.ErrAgentPinMismatch, err)
	}
	return err
}

func (c agentCaller) call(ctx context.Context, a sandboxtest.AgentAccess, path string, auth bool, out any) error {
	resp, err := c.client.Do(ctx, a.Box, access(a), http.MethodGet, path, nil, auth)
	if err != nil {
		return mapAgentError(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return mapAgentError(agentclient.ResponseError(resp))
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func (c agentCaller) Health(ctx context.Context, a sandboxtest.AgentAccess) (bool, error) {
	var h health
	err := c.call(ctx, a, "/health", false, &h)
	return h.Harness, err
}

func (c agentCaller) Authorized(ctx context.Context, a sandboxtest.AgentAccess) error {
	return c.call(ctx, a, "/probe", true, nil)
}

func (c agentCaller) Material(seed byte) (sandboxtest.AgentMaterial, error) {
	id, err := newIdentity(seed)
	if err != nil {
		return sandboxtest.AgentMaterial{}, err
	}
	return sandboxtest.AgentMaterial{Pin: id.pin, Token: sandbox.Secret(id.token), Boot: func(box sandbox.Key, epoch uint64) (sandbox.Secret, error) {
		b, err := json.Marshal(boot{Box: box, Epoch: epoch, Seed: seed})
		return sandbox.Secret(b), err
	}}, nil
}
