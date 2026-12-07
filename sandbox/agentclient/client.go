// Package agentclient calls the agent of a sandbox over a pinned TLS connection that Driver.Dial opens.
package agentclient

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/majorcontext/dungeon/sandbox"
	"github.com/majorcontext/dungeon/sandbox/agentwire"
)

type Config struct {
	Dial   func(ctx context.Context, box sandbox.Key, port int) (net.Conn, error)
	Port   int
	Naming sandbox.Naming
}

type Client struct {
	cfg Config
	mu  sync.Mutex
	tr  map[transportKey]*http.Transport
}

const maxTransports = 256

type transportKey struct {
	box sandbox.Key
	pin [32]byte
}

var (
	_ sandbox.Execer     = (*Client)(nil)
	_ sandbox.FileReader = (*Client)(nil)
	_ sandbox.Filer      = (*Client)(nil)
	_ sandbox.Sealer     = (*Client)(nil)
)

func New(cfg Config) *Client {
	return &Client{cfg: cfg, tr: map[transportKey]*http.Transport{}}
}

func (c *Client) tlsDial(box sandbox.Key, a sandbox.AgentAccess) func(context.Context, string, string) (net.Conn, error) {
	cfg := &tls.Config{
		MinVersion:         tls.VersionTLS13,
		InsecureSkipVerify: true,
		NextProtos:         []string{"http/1.1"},
		VerifyConnection: func(cs tls.ConnectionState) error {
			if len(cs.PeerCertificates) == 0 {
				return sandbox.ErrAgentPinMismatch
			}
			got := sha256.Sum256(cs.PeerCertificates[0].RawSubjectPublicKeyInfo)
			if subtle.ConstantTimeCompare(got[:], a.Pin[:]) != 1 {
				return sandbox.ErrAgentPinMismatch
			}
			return nil
		},
	}
	return func(ctx context.Context, _, _ string) (net.Conn, error) {
		raw, err := c.cfg.Dial(ctx, box, c.cfg.Port)
		if err != nil {
			return nil, err
		}
		conn := tls.Client(raw, cfg)
		if err := conn.HandshakeContext(ctx); err != nil {
			_ = raw.Close()
			return nil, err
		}
		return conn, nil
	}
}

func (c *Client) transport(box sandbox.Key, a sandbox.AgentAccess) *http.Transport {
	key := transportKey{box: box, pin: a.Pin}
	c.mu.Lock()
	defer c.mu.Unlock()
	if t, ok := c.tr[key]; ok {
		return t
	}
	if len(c.tr) >= maxTransports {
		for k, t := range c.tr {
			t.CloseIdleConnections()
			delete(c.tr, k)
		}
	}
	t := &http.Transport{DialTLSContext: c.tlsDial(box, a), IdleConnTimeout: 30 * time.Second, MaxIdleConnsPerHost: 2}
	c.tr[key] = t
	return t
}

func (c *Client) host(box sandbox.Key) string { return c.cfg.Naming.Host(box, c.cfg.Port) }

func (c *Client) headers(box sandbox.Key, a sandbox.AgentAccess) http.Header {
	h := http.Header{}
	h.Set("Authorization", "Bearer "+string(a.Token.Reveal()))
	h.Set(c.cfg.Naming.AgentBoxHeader, string(box))
	h.Set(c.cfg.Naming.AgentEpochHeader, strconv.FormatUint(a.Epoch, 10))
	return h
}

// With auth false Do sends no bearer token and no identity headers. The caller closes the body.
func (c *Client) Do(ctx context.Context, box sandbox.Key, a sandbox.AgentAccess, method, path string, body any, auth bool) (*http.Response, error) {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		rd = bytes.NewReader(b)
	}
	return c.send(ctx, box, a, method, path, rd, "application/json", auth)
}

func (c *Client) send(ctx context.Context, box sandbox.Key, a sandbox.AgentAccess, method, path string, body io.Reader, contentType string, auth bool) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, "https://"+c.host(box)+path, body)
	if err != nil {
		return nil, err
	}
	if auth {
		req.Header = c.headers(box, a)
	}
	if body != nil {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := (&http.Client{Transport: c.transport(box, a), CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}).Do(req)
	if err != nil {
		return nil, unwrapPin(err)
	}
	return resp, nil
}

func unwrapPin(err error) error {
	if errors.Is(err, sandbox.ErrAgentPinMismatch) {
		return sandbox.ErrAgentPinMismatch
	}
	return err
}

type StatusError struct {
	Status int
	Code   string
}

func (e *StatusError) Error() string { return fmt.Sprintf("agent: status %d %s", e.Status, e.Code) }

// A caller that knows more codes than ResponseError reads Status and Code from the *StatusError.
func ResponseError(resp *http.Response) error {
	var body agentwire.ErrorReply
	_ = json.NewDecoder(io.LimitReader(resp.Body, 4<<10)).Decode(&body)
	switch resp.StatusCode {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusConflict:
		return fmt.Errorf("%w: %d %s", sandbox.ErrAgentRefused, resp.StatusCode, body.Error)
	case http.StatusGatewayTimeout:
		return fmt.Errorf("agent: %w", context.DeadlineExceeded)
	}
	return &StatusError{Status: resp.StatusCode, Code: body.Error}
}

const (
	maxStdin     = 8 << 20
	maxFileBytes = 8 << 20
)

func (c *Client) Exec(ctx context.Context, box sandbox.Key, a sandbox.AgentAccess, cmd sandbox.ExecCommand) (sandbox.ExecResult, error) {
	req := agentwire.ExecCall{Cmd: cmd.Cmd, Env: cmd.Env, TimeoutMS: cmd.Timeout.Milliseconds(), TailBytes: cmd.TailBytes}
	if cmd.Stdin != nil {
		b, err := io.ReadAll(io.LimitReader(cmd.Stdin, maxStdin+1))
		if err != nil || len(b) > maxStdin {
			return sandbox.ExecResult{}, errors.New("agent: stdin unreadable or too large")
		}
		req.Stdin = b
	}
	if cmd.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cmd.Timeout+5*time.Second)
		defer cancel()
	}
	resp, err := c.Do(ctx, box, a, http.MethodPost, "/exec", req, true)
	if err != nil {
		return sandbox.ExecResult{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return sandbox.ExecResult{}, ResponseError(resp)
	}
	var out agentwire.ExecOutcome
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4*agentwire.MaxExecOutputBytes)).Decode(&out); err != nil {
		return sandbox.ExecResult{}, errors.New("agent: malformed exec response")
	}
	return sandbox.ExecResult{ExitCode: out.ExitCode, Stdout: string(out.Stdout), Stderr: string(out.Stderr)}, nil
}

func (c *Client) ReadFile(ctx context.Context, box sandbox.Key, a sandbox.AgentAccess, name string) ([]byte, error) {
	resp, err := c.Do(ctx, box, a, http.MethodGet, "/files/"+name, nil, true)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, ResponseError(resp)
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxFileBytes))
	if err != nil {
		return nil, errors.New("agent: file read failed")
	}
	return b, nil
}

func decodeJSON(r io.Reader, v any, limit int64) error {
	return json.NewDecoder(io.LimitReader(r, limit)).Decode(v)
}
