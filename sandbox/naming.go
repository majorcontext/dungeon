package sandbox

import (
	"fmt"
	"net"
	"strconv"
	"strings"

	"go.jetify.com/typeid"

	"github.com/majorcontext/dungeon/sandbox/vocab"
)

// Naming holds the strings that the caller chooses for every name, host and label key that the layer writes.
// A Key is a TypeID whose prefix is KeyPrefix.
type Naming struct {
	LabelDomain     string
	KeyPrefix       string
	SandboxPrefix   string
	CompanionPrefix string
	HostPrefix      string
	WarmPoolPrefix  string
	ObjectPrefix    string
	KeyLabel        string
	DiskVolume      string
	// AgentBoxHeader and AgentEpochHeader carry the box key and the claim epoch on every agent call.
	AgentBoxHeader   string
	AgentEpochHeader string
}

// ColdNamePrefix starts every cold snapshot and restore disk name.
const ColdNamePrefix = "cold-"

// Validate reports the first empty setting.
func (n Naming) Validate() error {
	for name, v := range map[string]string{"LabelDomain": n.LabelDomain, "KeyPrefix": n.KeyPrefix, "SandboxPrefix": n.SandboxPrefix, "CompanionPrefix": n.CompanionPrefix, "HostPrefix": n.HostPrefix, "WarmPoolPrefix": n.WarmPoolPrefix, "ObjectPrefix": n.ObjectPrefix, "KeyLabel": n.KeyLabel, "DiskVolume": n.DiskVolume, "AgentBoxHeader": n.AgentBoxHeader, "AgentEpochHeader": n.AgentEpochHeader} {
		if v == "" {
			return fmt.Errorf("sandbox: Naming.%s is empty", name)
		}
	}
	return nil
}

// Label is the label or annotation key of name in the domain of the caller.
func (n Naming) Label(name string) string { return n.LabelDomain + "/" + name }

// Object is the name of a cluster object or volume that the layer writes, in the object prefix of the caller.
func (n Naming) Object(name string) string { return n.ObjectPrefix + name }

// WarmPoolName is the node pool that keeps the placeholders of one size class.
func (n Naming) WarmPoolName(class vocab.SizeClass) string { return n.WarmPoolPrefix + string(class) }

// DerivedVolume is the create-time volume of key at site, the volume the row stores until the box adopts another.
func (n Naming) DerivedVolume(site string, key Key) Volume {
	return NewVolume(site, n.SandboxPrefix+strings.TrimPrefix(string(key), n.KeyPrefix+"_"))
}

// Host is the synthetic host an HTTP client uses for a port of key. A Transport whose DialContext calls
// ParseHost and then Driver.Dial pools its connections per key and port.
func (n Naming) Host(key Key, port int) string {
	return net.JoinHostPort(n.HostPrefix+string(key), strconv.Itoa(port))
}

// ParseHost returns the key and port that Host encoded in addr.
func (n Naming) ParseHost(addr string) (Key, int, bool) {
	host, p, err := net.SplitHostPort(addr)
	if err != nil || !strings.HasPrefix(host, n.HostPrefix) {
		return "", 0, false
	}
	port, err := strconv.Atoi(p)
	if err != nil {
		return "", 0, false
	}
	return Key(strings.TrimPrefix(host, n.HostPrefix)), port, true
}

func (n Naming) derive(fn, prefix string, key Key) (string, error) {
	tid, err := typeid.FromString(string(key))
	if err != nil {
		return "", fmt.Errorf("sandbox: %s: %q is not a well-formed TypeID: %w", fn, key, err)
	}
	if tid.Prefix() != n.KeyPrefix {
		return "", fmt.Errorf("sandbox: %s: %q has prefix %q, want %q", fn, key, tid.Prefix(), n.KeyPrefix)
	}
	name := prefix + tid.Suffix()
	if !isRFC1123Label(name) {
		return "", fmt.Errorf("sandbox: %s: derived name %q for box %q is not a valid RFC 1123 label", fn, name, key)
	}
	return name, nil
}

// SandboxName maps "box_01h455vb4pex5vsknk084sn02q" to "bx-01h455vb4pex5vsknk084sn02q", a valid RFC 1123
// label. It errors on a malformed TypeID or another prefix.
func (n Naming) SandboxName(key Key) (string, error) {
	return n.derive("SandboxName", n.SandboxPrefix, key)
}

// CompanionName names the Secret, Deployment and Service of the egress companion of key.
func (n Naming) CompanionName(key Key) (string, error) {
	return n.derive("GatekeeperCompanionName", n.CompanionPrefix, key)
}

// KeyFromSandboxName reverses SandboxName and errors on a missing prefix or an invalid TypeID suffix.
func (n Naming) KeyFromSandboxName(name string) (Key, error) {
	suffix, ok := strings.CutPrefix(name, n.SandboxPrefix)
	if !ok {
		return "", fmt.Errorf("sandbox: BoxIDFromSandboxName: %q does not carry the %q prefix", name, n.SandboxPrefix)
	}
	if suffix == "" {
		// typeid.From treats an empty suffix as "generate a random one"; reject it so a
		// malformed name never mints a fresh ID.
		return "", fmt.Errorf("sandbox: BoxIDFromSandboxName: %q has an empty suffix", name)
	}
	tid, err := typeid.From(n.KeyPrefix, suffix)
	if err != nil {
		return "", fmt.Errorf("sandbox: BoxIDFromSandboxName: %q does not decode to a box TypeID: %w", name, err)
	}
	return Key(tid.String()), nil
}

// KeyFromColdName reverses cold-<key with "-" for "_">-<numeric id>.
func (n Naming) KeyFromColdName(name string) (Key, error) {
	rest, ok := strings.CutPrefix(name, ColdNamePrefix+n.KeyPrefix+"-")
	i := strings.LastIndex(rest, "-")
	if _, err := strconv.ParseUint(rest[i+1:], 10, 64); !ok || i <= 0 || err != nil {
		return "", fmt.Errorf("sandbox: BoxIDFromColdName: %q is not a cold object name", name)
	}
	tid, err := typeid.From(n.KeyPrefix, rest[:i])
	if err != nil {
		return "", fmt.Errorf("sandbox: BoxIDFromColdName: %q does not decode to a box TypeID: %w", name, err)
	}
	return Key(tid.String()), nil
}

func isRFC1123Label(s string) bool {
	if len(s) == 0 || len(s) > 63 {
		return false
	}
	alnum := func(c byte) bool { return c >= 'a' && c <= 'z' || c >= '0' && c <= '9' }
	if !alnum(s[0]) || !alnum(s[len(s)-1]) {
		return false
	}
	for i := 0; i < len(s); i++ {
		if !alnum(s[i]) && s[i] != '-' {
			return false
		}
	}
	return true
}
