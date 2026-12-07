package sandbox

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"time"

	"github.com/majorcontext/dungeon/sandbox/agentwire"
)

const MaxFileTransferBytes = agentwire.MaxFileTransferBytes

var (
	ErrFileTooLarge = errors.New("file: over the transfer limit")
	ErrFileSymlink  = errors.New("file: final path component is a symlink")
	ErrFileKind     = errors.New("file: wrong kind of file for the operation")
	ErrFileNotEmpty = errors.New("file: directory is not empty")
	ErrFilePath     = errors.New("file: path is not absolute and clean")
)

// Sealer writes a file that the box user can read but cannot change. The agent writes it as its own user, which
// must differ from the box user (root with an unprivileged ExecUID), in a directory that only the agent user can
// change and whose parents only trusted users can change. A driver advertises it only when its agents serve it.
type Sealer interface {
	// WriteSealed writes r to the file name in the sealed directory, mode 0444, and returns its absolute path. The
	// name is one plain file name: a letter or digit, then up to 127 letters, digits, '.', '_' or '-'; any other
	// name fails with ErrFilePath. A body over MaxFileTransferBytes fails with ErrFileTooLarge. A second write of
	// the same name replaces the file atomically at the same path; a failed write leaves the old file.
	WriteSealed(ctx context.Context, box Key, a AgentAccess, name string, r io.Reader) (string, error)
}

type FileKind string

const (
	FileKindFile    FileKind = "file"
	FileKindDir     FileKind = "dir"
	FileKindSymlink FileKind = "symlink"
	FileKindOther   FileKind = "other"
)

type FileInfo struct {
	Name    string
	Kind    FileKind
	Size    int64
	Mode    fs.FileMode
	ModTime time.Time
}

// Filer works on the files of a sandbox by absolute, clean path, as the box user. The kernel enforces the
// permissions. Write refuses a final symlink present when the call starts and never follows one; Remove deletes a symlink itself, never its
// target; every call follows symlinks in the parent components. Errors match fs.ErrNotExist, fs.ErrPermission, fs.ErrExist and the ErrFile values.
type Filer interface {
	// Read fails with ErrFileTooLarge before the first byte when the file is over MaxFileTransferBytes. The
	// caller closes the reader and keeps ctx alive until then.
	Read(ctx context.Context, box Key, a AgentAccess, path string) (io.ReadCloser, error)
	// Write replaces the file atomically from r; a failed or cancelled write leaves the old file.
	Write(ctx context.Context, box Key, a AgentAccess, path string, r io.Reader, mode fs.FileMode, parents bool) error
	// List returns one directory, sorted by name.
	List(ctx context.Context, box Key, a AgentAccess, path string) ([]FileInfo, error)
	MakeDir(ctx context.Context, box Key, a AgentAccess, path string, mode fs.FileMode, parents bool) error
	// Remove deletes a file, a symlink or an empty directory; a tree needs Exec with rm -rf.
	Remove(ctx context.Context, box Key, a AgentAccess, path string) error
}
