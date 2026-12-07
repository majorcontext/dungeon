package agentclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/majorcontext/dungeon/sandbox"
	"github.com/majorcontext/dungeon/sandbox/agentwire"
)

var fsCodes = map[string]error{
	agentwire.CodeNotFound:   fs.ErrNotExist,
	agentwire.CodePermission: fs.ErrPermission,
	agentwire.CodeExists:     fs.ErrExist,
	agentwire.CodeNotEmpty:   sandbox.ErrFileNotEmpty,
	agentwire.CodeSymlink:    sandbox.ErrFileSymlink,
	agentwire.CodeBadKind:    sandbox.ErrFileKind,
	agentwire.CodeTooLarge:   sandbox.ErrFileTooLarge,
	agentwire.CodeBadPath:    sandbox.ErrFilePath,
}

func fsError(resp *http.Response) error {
	err := ResponseError(resp)
	var se *StatusError
	if errors.As(err, &se) {
		if mapped, ok := fsCodes[se.Code]; ok {
			return fmt.Errorf("agent: %w", mapped)
		}
	}
	return err
}

func fsQuery(base, path string, extra url.Values) string {
	extra.Set("path", path)
	return base + "?" + extra.Encode()
}

func (c *Client) Read(ctx context.Context, box sandbox.Key, a sandbox.AgentAccess, path string) (io.ReadCloser, error) {
	resp, err := c.send(ctx, box, a, http.MethodGet, fsQuery(agentwire.FSPathFile, path, url.Values{}), nil, "", true)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		defer func() { _ = resp.Body.Close() }()
		return nil, fsError(resp)
	}
	return resp.Body, nil
}

func (c *Client) Write(ctx context.Context, box sandbox.Key, a sandbox.AgentAccess, path string, r io.Reader, mode fs.FileMode, parents bool) error {
	q := url.Values{"mode": {strconv.FormatUint(uint64(mode.Perm()), 8)}}
	if parents {
		q.Set("parents", "1")
	}
	if r == nil {
		r = http.NoBody
	}
	resp, err := c.send(ctx, box, a, http.MethodPut, fsQuery(agentwire.FSPathFile, path, q), r, "application/octet-stream", true)
	return noContent(resp, err)
}

func (c *Client) WriteSealed(ctx context.Context, box sandbox.Key, a sandbox.AgentAccess, name string, r io.Reader) (string, error) {
	if r == nil {
		r = http.NoBody
	}
	resp, err := c.send(ctx, box, a, http.MethodPut, agentwire.FSPathSealed+"?"+url.Values{"name": {name}}.Encode(), r, "application/octet-stream", true)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", fsError(resp)
	}
	var out agentwire.FSSealedReply
	if err := decodeJSON(resp.Body, &out, 1<<16); err != nil || out.Path == "" {
		return "", errors.New("agent: malformed sealed write response")
	}
	return out.Path, nil
}

func (c *Client) List(ctx context.Context, box sandbox.Key, a sandbox.AgentAccess, path string) ([]sandbox.FileInfo, error) {
	resp, err := c.send(ctx, box, a, http.MethodGet, fsQuery(agentwire.FSPathList, path, url.Values{}), nil, "", true)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fsError(resp)
	}
	var out agentwire.FSList
	if err := decodeJSON(resp.Body, &out, 8<<20); err != nil {
		return nil, errors.New("agent: malformed list response")
	}
	infos := make([]sandbox.FileInfo, len(out.Entries))
	for i, e := range out.Entries {
		infos[i] = sandbox.FileInfo{Name: e.Name, Kind: sandbox.FileKind(e.Kind), Size: e.Size, Mode: fs.FileMode(e.Mode), ModTime: time.Unix(0, e.ModTimeUnix)}
	}
	return infos, nil
}

func (c *Client) MakeDir(ctx context.Context, box sandbox.Key, a sandbox.AgentAccess, path string, mode fs.FileMode, parents bool) error {
	resp, err := c.Do(ctx, box, a, http.MethodPost, agentwire.FSPathMkdir, agentwire.FSMkdirCall{Path: path, Mode: uint32(mode.Perm()), Parents: parents}, true)
	return noContent(resp, err)
}

func (c *Client) Remove(ctx context.Context, box sandbox.Key, a sandbox.AgentAccess, path string) error {
	resp, err := c.Do(ctx, box, a, http.MethodPost, agentwire.FSPathRemove, agentwire.FSRemoveCall{Path: path}, true)
	return noContent(resp, err)
}

func noContent(resp *http.Response, err error) error {
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusNoContent {
		return fsError(resp)
	}
	return nil
}
