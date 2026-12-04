package imageref_test

import (
	"strings"
	"testing"

	"github.com/majorcontext/dungeon/sandbox/imageref"
)

const hex64 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

func TestValidateDigest(t *testing.T) {
	tests := []struct {
		name    string
		ref     string
		wantErr bool
	}{
		// Ported from internal/adapt/kube/cluster/podspec_test.go's TestIsDigestPinned
		// hostile-input cases.
		{"digest only", "repo/image@sha256:" + hex64, false},
		{"tag plus digest", "repo/image:latest@sha256:" + hex64, false},
		{"bare tag, no digest", "repo/image:latest", true},
		{"bare reference, no tag or digest", "repo/image", true},
		{"digest too short (sandbox's old case)", "repo/image@sha256:abcd", true},
		{"no algorithm before colon", "repo/image@" + hex64, true},

		// Tightened here: sandbox's old rule accepted any hex string
		// of 32 or more characters for every algorithm, including sha256.
		// A sha256 digest is always exactly 64 hex characters.
		{"sha256, 63 hex chars", "repo/image@sha256:" + hex64[:63], true},
		{"sha256, 65 hex chars", "repo/image@sha256:" + hex64 + "a", true},
		{"sha256, exactly 64 hex chars", "repo/image@sha256:" + hex64, false},
		{"sha256, 32 hex chars (old laxness, now rejected)", "repo/image@sha256:" + hex64[:32], true},

		// Additional hostile input.
		{"empty string", "", true},
		{"empty repo", "@sha256:" + hex64, true},
		{"two at-signs", "repo@sha256:" + hex64 + "@sha256:" + hex64, true},
		{"uppercase algorithm", "repo/image@SHA256:" + hex64, true},
		{"non-hex characters in digest", "repo/image@sha256:" + hex64[:60] + "ghij", true},
		{"whitespace in repo", "repo image@sha256:" + hex64, true},
		{"trailing whitespace", "repo/image@sha256:" + hex64 + " ", true},
		{"leading whitespace", " repo/image@sha256:" + hex64, true},
		{"missing digest entirely", "repo/image@sha256:", true},
		{"colon but no algorithm", "repo/image@:" + hex64, true},

		// A non-sha256 algorithm keeps the pre-existing >=32 hex minimum;
		// this only tightened the sha256 case to an exact length.
		{"sha512, 128 hex chars", "repo/image@sha512:" + hex64 + hex64, false},
		{"sha512, 31 hex chars (too short for any algorithm)", "repo/image@sha512:" + hex64[:31], true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := imageref.ValidateDigest(tt.ref)
			if tt.wantErr && err == nil {
				t.Errorf("ValidateDigest(%q): want error, got nil", tt.ref)
			}
			if !tt.wantErr && err != nil {
				t.Errorf("ValidateDigest(%q): unexpected error: %v", tt.ref, err)
			}
		})
	}
}

func TestValidateDigest_MixedCaseHexIsLegal(t *testing.T) {
	// Hex digits are case-insensitive; only the algorithm name must be
	// lowercase. Build a 64-character mixed-case digest programmatically
	// so the fixture's length is provably correct rather than hand-counted.
	digest := strings.Repeat("Aa", 32)
	if len(digest) != 64 {
		t.Fatalf("test fixture bug: digest is %d characters, want 64", len(digest))
	}
	ref := "repo/image@sha256:" + digest
	if err := imageref.ValidateDigest(ref); err != nil {
		t.Errorf("ValidateDigest(%q): unexpected error for mixed-case hex: %v", ref, err)
	}
}
