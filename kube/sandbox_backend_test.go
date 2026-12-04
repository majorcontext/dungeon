package kube

import (
	"slices"
	"sort"
	"strings"
	"testing"
)

func TestMergeDurableStorageEnv_PlatformDefaultedEnv_ListsOnlyActuallyDefaultedKeys(t *testing.T) {
	callerEnv := map[string]string{
		// A real override to a different value.
		"BOX_WORKDIR": "/data/custom-work",
		// A real override whose value happens to equal the default's own
		// value -- DurableStorageEnv's own TMPDIR default is "/tmp".
		"TMPDIR": "/tmp",
	}
	out := mergeDurableStorageEnv("/cache", callerEnv, nil)

	defaulted := strings.Fields(out[platformDefaultedEnvKey])
	if slices.Contains(defaulted, "BOX_WORKDIR") {
		t.Errorf("defaulted list %v contains BOX_WORKDIR, a genuine caller override", defaulted)
	}
	if slices.Contains(defaulted, "TMPDIR") {
		t.Errorf("defaulted list %v contains TMPDIR, a genuine caller override -- even though its value (%q) equals the default's own value, it must still be excluded", defaulted, out["TMPDIR"])
	}
	if out["TMPDIR"] != "/tmp" {
		t.Errorf("TMPDIR = %q, want the caller's own value /tmp preserved", out["TMPDIR"])
	}

	// Every OTHER DurableStorageEnv key (everything but BOX_WORKDIR/TMPDIR,
	// which the caller set) must be present, since nothing else overrode
	// them.
	for k := range DurableStorageEnv("/cache") {
		if k == "BOX_WORKDIR" || k == "TMPDIR" {
			continue
		}
		if !slices.Contains(defaulted, k) {
			t.Errorf("defaulted list %v is missing %q, which mergeDurableStorageEnv actually defaulted", defaulted, k)
		}
	}

	if !sort.StringsAreSorted(defaulted) {
		t.Errorf("defaulted list %v is not sorted", defaulted)
	}
}

// TestMergeDurableStorageEnv_PlatformDefaultedEnv_AlwaysOverwritten proves
// platformDefaultedEnvKey is a COMPUTED fact, never a caller-settable knob:
// unlike every other DurableStorageEnv key (copy-on-write, caller wins),
// mergeDurableStorageEnv always overwrites this one with its own freshly
// computed list, even when the caller's own Env map already carries a value
// under this name (e.g. a repo_env row of this exact name, which
// reservedSpawnEnvKeys/box_reserved_spawn_env_names also block through the
// lower-trust repo_env surface -- see platformDefaultedEnvKey's own doc
// comment).
func TestMergeDurableStorageEnv_PlatformDefaultedEnv_AlwaysOverwritten(t *testing.T) {
	callerEnv := map[string]string{platformDefaultedEnvKey: "SPOOFED"}
	out := mergeDurableStorageEnv("/cache", callerEnv, nil)
	if out[platformDefaultedEnvKey] == "SPOOFED" {
		t.Fatalf("%s = %q, want the caller-supplied value overwritten with the real computed list", platformDefaultedEnvKey, out[platformDefaultedEnvKey])
	}
	if !slices.Contains(strings.Fields(out[platformDefaultedEnvKey]), "TMPDIR") {
		t.Errorf("%s = %q, want it to be the real computed list (containing TMPDIR, among others)", platformDefaultedEnvKey, out[platformDefaultedEnvKey])
	}
}

// --- HarnessRequest / HarnessStream: direct HTTP transport for the
// box-messaging + streaming proxy. ---

// --- spawn claim
// path CARRY-FORWARD fix -- CreateSandbox.DiskRef must be mapping-aware
// on the WAKE path, exactly like EnsureDisk already is. ---
