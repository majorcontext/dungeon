package cluster

import (
	"errors"
	"strings"
	"testing"
)

func TestNameTakenError(t *testing.T) {
	err := nameTakenError("box1")
	if !errors.Is(err, ErrNameTaken) {
		t.Errorf("nameTakenError: errors.Is(err, ErrNameTaken) = false, want true")
	}
	if !strings.Contains(err.Error(), "box1") {
		t.Errorf("nameTakenError.Error() = %q, want it to mention %q", err.Error(), "box1")
	}
}

func TestNotFoundError(t *testing.T) {
	err := notFoundError("box1")
	if !errors.Is(err, ErrNotFound) {
		t.Errorf("notFoundError: errors.Is(err, ErrNotFound) = false, want true")
	}
	if !strings.Contains(err.Error(), "box1") {
		t.Errorf("notFoundError.Error() = %q, want it to mention %q", err.Error(), "box1")
	}
}

func TestNotDigestError(t *testing.T) {
	err := notDigestError("repo/image:latest")
	if !errors.Is(err, ErrNotDigest) {
		t.Errorf("notDigestError: errors.Is(err, ErrNotDigest) = false, want true")
	}
	if !strings.Contains(err.Error(), "repo/image:latest") {
		t.Errorf("notDigestError.Error() = %q, want it to mention the image", err.Error())
	}
}

func TestErrorsAreDistinguishable(t *testing.T) {
	nameTaken := nameTakenError("box1")
	notFound := notFoundError("box1")
	notDigest := notDigestError("repo/image:latest")

	if errors.Is(nameTaken, ErrNotFound) || errors.Is(nameTaken, ErrNotDigest) {
		t.Errorf("nameTakenError unexpectedly matches another sentinel")
	}
	if errors.Is(notFound, ErrNameTaken) || errors.Is(notFound, ErrNotDigest) {
		t.Errorf("notFoundError unexpectedly matches another sentinel")
	}
	if errors.Is(notDigest, ErrNameTaken) || errors.Is(notDigest, ErrNotFound) {
		t.Errorf("notDigestError unexpectedly matches another sentinel")
	}
}
