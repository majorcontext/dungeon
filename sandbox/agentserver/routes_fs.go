package agentserver

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/majorcontext/dungeon/sandbox/agentwire"
)

const (
	maxFSPath     = 4096
	defaultFSMode = 0o644
)

var (
	commitHook atomic.Pointer[func(context.Context)]
	commitWG   sync.WaitGroup
)

// SetCommitHook runs hook before each file write commits, with the request context. The restore func removes the
// hook and waits until every write that took it has finished its cleanup.
func SetCommitHook(hook func(context.Context)) (restore func()) {
	commitHook.Store(&hook)
	return func() {
		commitHook.Store(nil)
		commitWG.Wait()
	}
}

var (
	errBadPath   = errors.New("bad path")
	errSymlink   = errors.New("final component is a symlink")
	errWrongKind = errors.New("wrong file kind")
	errTooLarge  = errors.New("too large")
)

func fsPath(w http.ResponseWriter, p string) (string, bool) {
	if p == "" || len(p) > maxFSPath || !filepath.IsAbs(p) || filepath.Clean(p) != p || strings.IndexByte(p, 0) >= 0 {
		writeFSError(w, errBadPath)
		return "", false
	}
	return p, true
}

func writeFSError(w http.ResponseWriter, err error) {
	status, code := http.StatusInternalServerError, "fs_failed"
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		status, code = http.StatusRequestTimeout, "canceled"
	case errors.Is(err, errBadPath):
		status, code = http.StatusBadRequest, agentwire.CodeBadPath
	case errors.Is(err, errTooLarge):
		status, code = http.StatusRequestEntityTooLarge, agentwire.CodeTooLarge
	case errors.Is(err, fs.ErrNotExist):
		status, code = http.StatusNotFound, agentwire.CodeNotFound
	case errors.Is(err, fs.ErrPermission):
		status, code = http.StatusUnprocessableEntity, agentwire.CodePermission
	case errors.Is(err, syscall.ENOTEMPTY):
		status, code = http.StatusUnprocessableEntity, agentwire.CodeNotEmpty
	case errors.Is(err, fs.ErrExist):
		status, code = http.StatusUnprocessableEntity, agentwire.CodeExists
	case errors.Is(err, errSymlink):
		status, code = http.StatusUnprocessableEntity, agentwire.CodeSymlink
	case errors.Is(err, errWrongKind), errors.Is(err, syscall.ENOTDIR), errors.Is(err, syscall.EISDIR):
		status, code = http.StatusUnprocessableEntity, agentwire.CodeBadKind
	}
	WriteError(w, status, code)
}

func fsMode(q string) uint32 {
	if q == "" {
		return defaultFSMode
	}
	m, err := strconv.ParseUint(q, 8, 32)
	if err != nil {
		return defaultFSMode
	}
	return uint32(m) & 0o777
}

func (s *Server) fsRead(w http.ResponseWriter, r *http.Request, _ Caller) {
	path, ok := fsPath(w, r.URL.Query().Get("path"))
	if !ok {
		return
	}
	started := false
	err := runAsBoxUser(s.cfg.ExecUID, func() error {
		f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
		if err != nil {
			return err
		}
		defer func() { _ = f.Close() }()
		info, err := f.Stat()
		switch {
		case err != nil:
			return err
		case !info.Mode().IsRegular():
			return errWrongKind
		case info.Size() > agentwire.MaxFileTransferBytes:
			return errTooLarge
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.FormatInt(info.Size(), 10))
		started = true
		_, err = io.CopyN(w, f, info.Size())
		return err
	})
	if err != nil {
		if started {
			panic(http.ErrAbortHandler)
		}
		writeFSError(w, err)
	}
}

func (s *Server) fsWrite(w http.ResponseWriter, r *http.Request, _ Caller) {
	q := r.URL.Query()
	path, ok := fsPath(w, q.Get("path"))
	if !ok {
		return
	}
	body := http.MaxBytesReader(w, r.Body, agentwire.MaxFileTransferBytes)
	mode, parents := fs.FileMode(fsMode(q.Get("mode"))), q.Get("parents") == "1"
	hook := commitHook.Load()
	if hook != nil {
		commitWG.Add(1)
		defer commitWG.Done()
	}
	err := runAsBoxUser(s.cfg.ExecUID, func() error { return writeAtomic(r.Context(), hook, s.cfg.TempPrefix, path, body, mode, parents) })
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			err = errTooLarge
		}
		writeFSError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func writeAtomic(ctx context.Context, hook *func(context.Context), tempPrefix, path string, body io.Reader, mode fs.FileMode, parents bool) (err error) {
	dir := filepath.Dir(path)
	if parents {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	switch info, statErr := os.Lstat(path); {
	case statErr == nil && info.Mode()&fs.ModeSymlink != 0:
		return errSymlink
	case statErr == nil && info.IsDir():
		return errWrongKind
	case statErr != nil && !errors.Is(statErr, fs.ErrNotExist):
		return statErr
	}
	tmp, err := os.CreateTemp(dir, tempPrefix+"*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer func() {
		if err != nil {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err = io.Copy(tmp, body); err == nil {
		err = tmp.Sync()
	}
	if err == nil {
		err = tmp.Chmod(mode)
	}
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if hook != nil {
		(*hook)(ctx)
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	return os.Rename(tmpPath, path)
}

func (s *Server) fsList(w http.ResponseWriter, r *http.Request, _ Caller) {
	path, ok := fsPath(w, r.URL.Query().Get("path"))
	if !ok {
		return
	}
	var out agentwire.FSList
	err := runAsBoxUser(s.cfg.ExecUID, func() error {
		entries, err := os.ReadDir(path)
		if err != nil {
			return err
		}
		if len(entries) > agentwire.MaxListEntries {
			return errTooLarge
		}
		out.Entries = make([]agentwire.FSEntry, 0, len(entries))
		for _, e := range entries {
			info, err := e.Info()
			if err != nil {
				continue
			}
			out.Entries = append(out.Entries, agentwire.FSEntry{
				Name: e.Name(), Kind: fsKind(info.Mode()), Size: info.Size(),
				Mode: uint32(info.Mode().Perm()), ModTimeUnix: info.ModTime().UnixNano(),
			})
		}
		return nil
	})
	if err != nil {
		writeFSError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, out)
}

func fsKind(m fs.FileMode) string {
	switch {
	case m.IsRegular():
		return "file"
	case m.IsDir():
		return "dir"
	case m&fs.ModeSymlink != 0:
		return "symlink"
	}
	return "other"
}

func (s *Server) fsMkdir(w http.ResponseWriter, r *http.Request, _ Caller) {
	var req agentwire.FSMkdirCall
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&req); err != nil {
		WriteError(w, http.StatusBadRequest, "bad_request")
		return
	}
	path, ok := fsPath(w, req.Path)
	if !ok {
		return
	}
	mode := fs.FileMode(req.Mode & 0o777)
	err := runAsBoxUser(s.cfg.ExecUID, func() error {
		if req.Parents {
			return os.MkdirAll(path, mode)
		}
		return os.Mkdir(path, mode)
	})
	if err != nil {
		writeFSError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) fsRemove(w http.ResponseWriter, r *http.Request, _ Caller) {
	var req agentwire.FSRemoveCall
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&req); err != nil {
		WriteError(w, http.StatusBadRequest, "bad_request")
		return
	}
	path, ok := fsPath(w, req.Path)
	if !ok {
		return
	}
	err := runAsBoxUser(s.cfg.ExecUID, func() error {
		if path == string(filepath.Separator) {
			return errBadPath
		}
		return os.Remove(path)
	})
	if err != nil {
		writeFSError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
