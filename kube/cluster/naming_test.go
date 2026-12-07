package cluster_test

import (
	"testing"

	"go.jetify.com/typeid"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/majorcontext/dungeon/sandbox"
)

func TestSandboxName_Example(t *testing.T) {
	boxID := "box_01h455vb4pex5vsknk084sn02q"
	want := "bx-01h455vb4pex5vsknk084sn02q"
	got, err := testSandboxName(boxID)
	if err != nil {
		t.Fatalf("testSandboxName(%q) error: %v", boxID, err)
	}
	if got != want {
		t.Fatalf("testSandboxName(%q) = %q, want %q", boxID, got, want)
	}
}

func TestSandboxName_RejectsNonBoxPrefix(t *testing.T) {
	spawnID := typeid.Must(typeid.WithPrefix("spawn")).String()
	if _, err := testSandboxName(spawnID); err == nil {
		t.Fatalf("testSandboxName(%q) with a spawn TypeID: want error, got nil", spawnID)
	}
}

func TestSandboxName_RejectsMalformedTypeID(t *testing.T) {
	tests := []string{
		"",
		"not-a-typeid",
		"box_",
		"box_UPPERCASE0000000000000000",
		"box",
	}
	for _, in := range tests {
		if _, err := testSandboxName(in); err == nil {
			t.Errorf("testSandboxName(%q): want error, got nil", in)
		}
	}
}

func TestBoxIDFromSandboxName_Example(t *testing.T) {
	name := "bx-01h455vb4pex5vsknk084sn02q"
	want := "box_01h455vb4pex5vsknk084sn02q"
	got, err := testBoxIDFromSandboxName(name)
	if err != nil {
		t.Fatalf("testBoxIDFromSandboxName(%q) error: %v", name, err)
	}
	if got != want {
		t.Fatalf("testBoxIDFromSandboxName(%q) = %q, want %q", name, got, want)
	}
}

func TestBoxIDFromSandboxName_RejectsMissingPrefix(t *testing.T) {
	tests := []string{"", "01h455vb4pex5vsknk084sn02q", "sb-01h455vb4pex5vsknk084sn02q"}
	for _, in := range tests {
		if _, err := testBoxIDFromSandboxName(in); err == nil {
			t.Errorf("testBoxIDFromSandboxName(%q): want error, got nil", in)
		}
	}
}

func TestBoxIDFromSandboxName_RejectsMalformedSuffix(t *testing.T) {
	tests := []string{"bx-", "bx-not-base32!!", "bx-UPPERCASE0000000000000000"}
	for _, in := range tests {
		if _, err := testBoxIDFromSandboxName(in); err == nil {
			t.Errorf("testBoxIDFromSandboxName(%q): want error, got nil", in)
		}
	}
}

func TestSandboxName_Property(t *testing.T) {
	const n = 10000
	seen := make(map[string]string, n)
	for i := 0; i < n; i++ {
		boxID := typeid.Must(typeid.WithPrefix("box")).String()

		name, err := testSandboxName(boxID)
		if err != nil {
			t.Fatalf("testSandboxName(%q): unexpected error: %v", boxID, err)
		}

		if !isValidRFC1123Label(name) {
			t.Fatalf("testSandboxName(%q) = %q: not a valid RFC 1123 label", boxID, name)
		}

		if prior, ok := seen[name]; ok && prior != boxID {
			t.Fatalf("SandboxName collision: %q and %q both map to %q", prior, boxID, name)
		}
		seen[name] = boxID

		roundTripped, err := testBoxIDFromSandboxName(name)
		if err != nil {
			t.Fatalf("testBoxIDFromSandboxName(%q): unexpected error: %v", name, err)
		}
		if roundTripped != boxID {
			t.Fatalf("round trip: testSandboxName(%q) = %q, testBoxIDFromSandboxName(%q) = %q, want %q",
				boxID, name, name, roundTripped, boxID)
		}
	}
	if len(seen) != n {
		t.Fatalf("got %d distinct sandbox names for %d distinct box IDs, want %d", len(seen), n, n)
	}
}

// isValidRFC1123Label is independent of the package validation, so the oracle
// does not call back into it.
func isValidRFC1123Label(s string) bool {
	if len(s) == 0 || len(s) > 63 {
		return false
	}
	if s[0] == '-' || s[len(s)-1] == '-' {
		return false
	}
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z':
		case r >= '0' && r <= '9':
		case r == '-':
		default:
			return false
		}
	}
	return true
}

func TestBoxIDFromColdName(t *testing.T) {
	const id = "box_01h455vb4pex5vsknk084sn02q"
	for name, want := range map[string]string{
		"cold-box-01h455vb4pex5vsknk084sn02q-7": id,
		"cold-box-01h455vb4pex5vsknk084sn02q":   "",
		"cold-box-01h455vb4pex5vsknk084sn02q-x": "",
		"cold-box--7":                           "",
		"bx-01h455vb4pex5vsknk084sn02q-7":       "",
	} {
		if got, err := testBoxIDFromColdName(name); got != want || (err != nil) != (want == "") {
			t.Errorf("testBoxIDFromColdName(%q) = %q, %v; want %q", name, got, err, want)
		}
	}
}

func TestGatekeeperCompanionName_ValidKubernetesObjectName(t *testing.T) {
	boxID := typeid.Must(typeid.WithPrefix("box")).String()

	name, err := testCompanionName(boxID)
	if err != nil {
		t.Fatalf("testCompanionName(%q): %v", boxID, err)
	}
	if errs := validation.IsDNS1035Label(name); len(errs) != 0 {
		t.Errorf("testCompanionName(%q) = %q, not a valid DNS-1035 label: %v", boxID, name, errs)
	}
	if errs := validation.IsDNS1123Subdomain(name); len(errs) != 0 {
		t.Errorf("testCompanionName(%q) = %q, not a valid DNS-1123 subdomain: %v", boxID, name, errs)
	}
}

func TestGatekeeperCompanionName_RejectsMalformedBoxID(t *testing.T) {
	if _, err := testCompanionName("not-a-typeid"); err == nil {
		t.Fatal("testCompanionName(\"not-a-typeid\") = nil error, want one")
	}
	if _, err := testCompanionName(typeid.Must(typeid.WithPrefix("spawn")).String()); err == nil {
		t.Fatal("testCompanionName(spawn ID) = nil error, want one (wrong prefix)")
	}
}

func testNaming() sandbox.Naming {
	return sandbox.Naming{LabelDomain: "sandbox.example.test", KeyPrefix: "box", SandboxPrefix: "bx-", CompanionPrefix: "gk-", HostPrefix: "box-", WarmPoolPrefix: "example-warmpool-", KeyLabel: "box-id", DiskVolume: "box-disk"}
}

func testSandboxName(boxID string) (string, error) {
	return testNaming().SandboxName(sandbox.Key(boxID))
}

func testCompanionName(boxID string) (string, error) {
	return testNaming().CompanionName(sandbox.Key(boxID))
}

func testBoxIDFromSandboxName(name string) (string, error) {
	k, err := testNaming().KeyFromSandboxName(name)
	return string(k), err
}

func testBoxIDFromColdName(name string) (string, error) {
	k, err := testNaming().KeyFromColdName(name)
	return string(k), err
}
