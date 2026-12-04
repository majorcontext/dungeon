package imageref

import (
	"fmt"
	"regexp"
)

// digestRefPattern matches "<repo>[:<tag>]@<algorithm>:<hex>"; it does not check the repo or tag syntax.
var digestRefPattern = regexp.MustCompile(`^([^@\s]+)@([a-z0-9]+(?:[._+-][a-z0-9]+)*):([0-9a-fA-F]+)$`)

const (
	sha256Algorithm = "sha256"
	sha256HexLen    = 64
	minHexLen       = 32
)

// ValidateDigest validates ref as a digest-pinned image reference. A sha256 digest has exactly 64 hex characters; another algorithm needs at least 32.
func ValidateDigest(ref string) error {
	m := digestRefPattern.FindStringSubmatch(ref)
	if m == nil {
		return fmt.Errorf("imageref: ValidateDigest: %q is not a digest-pinned reference (want repo@algo:hex or repo:tag@algo:hex)", ref)
	}
	algo, hex := m[2], m[3]

	if algo == sha256Algorithm {
		if len(hex) != sha256HexLen {
			return fmt.Errorf("imageref: ValidateDigest: %q has a sha256 digest of %d hex characters, want exactly %d", ref, len(hex), sha256HexLen)
		}
		return nil
	}

	if len(hex) < minHexLen {
		return fmt.Errorf("imageref: ValidateDigest: %q has a %s digest of %d hex characters, want at least %d", ref, algo, len(hex), minHexLen)
	}
	return nil
}
