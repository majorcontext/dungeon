package agentserver

import (
	"errors"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"syscall"

	"github.com/majorcontext/dungeon/sandbox/agentwire"
)

const sealedFileMode = 0o444

var sealedName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

func (s *Server) fsSealed(w http.ResponseWriter, r *http.Request, _ Caller) {
	name := r.URL.Query().Get("name")
	if !sealedName.MatchString(name) {
		writeFSError(w, errBadPath)
		return
	}
	hook := commitHook.Load()
	if hook != nil {
		commitWG.Add(1)
		defer commitWG.Done()
	}
	path := filepath.Join(s.cfg.SealedDir, name)
	body := http.MaxBytesReader(w, r.Body, agentwire.MaxFileTransferBytes)
	err := validSealedDir(s.cfg.SealedDir)
	if err == nil {
		err = sealedDir(s.cfg.SealedDir)
	}
	if err == nil {
		err = writeAtomic(r.Context(), hook, s.cfg.TempPrefix, path, body, sealedFileMode, false)
	}
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			err = errTooLarge
		}
		writeFSError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, agentwire.FSSealedReply{Path: path})
}

func validSealedDir(dir string) error {
	if dir != "" && (!filepath.IsAbs(dir) || filepath.Clean(dir) != dir) {
		return errors.New("agentserver: SealedDir must be an absolute, clean path")
	}
	return nil
}

func sealedDir(dir string) error {
	if err := os.Mkdir(dir, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !info.IsDir() || !ok || int(st.Uid) != os.Geteuid() || info.Mode().Perm()&0o022 != 0 {
		return errWrongKind
	}
	return nil
}
