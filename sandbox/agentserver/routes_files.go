package agentserver

import (
	"errors"
	"io"
	"net/http"
	"os"
	"syscall"
)

const maxFileBytes = 8 << 20

func (s *Server) file(w http.ResponseWriter, r *http.Request, _ Caller) {
	path, ok := s.cfg.Files[r.PathValue("name")]
	if !ok {
		WriteError(w, http.StatusNotFound, "not_found")
		return
	}
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err == nil {
		if info, statErr := f.Stat(); statErr != nil || !info.Mode().IsRegular() {
			f.Close()
			err = os.ErrNotExist
		}
	}
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			WriteError(w, http.StatusNotFound, "not_found")
			return
		}
		WriteError(w, http.StatusInternalServerError, "read_failed")
		return
	}
	defer f.Close()
	w.Header().Set("Content-Type", "application/octet-stream")
	_, _ = io.Copy(w, io.LimitReader(f, maxFileBytes))
}
