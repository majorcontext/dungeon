package sandbox

import (
	"fmt"
	"log/slog"
	"strings"
)

// text is the "<site>/<driver-ref>" envelope of an opaque stored value.
type text struct{ site, ref string }

func (t text) Site() string { return t.site }
func (t text) Ref() string  { return t.ref }
func (t text) IsZero() bool { return t == text{} }

func (t text) MarshalText() ([]byte, error) {
	if t.IsZero() {
		return nil, nil
	}
	return []byte(t.site + "/" + t.ref), nil
}

func (t *text) UnmarshalText(b []byte) error {
	if len(b) == 0 {
		*t = text{}
		return nil
	}
	site, ref, ok := strings.Cut(string(b), "/")
	if !ok || site == "" || ref == "" {
		return fmt.Errorf("sandbox: %q is not <site>/<ref>", b)
	}
	*t = text{site, ref}
	return nil
}

// Volume and Snapshot are opaque values. A driver refuses another site's value.
type (
	Volume   struct{ text }
	Snapshot struct{ text }
)

func NewVolume(site, ref string) Volume { return Volume{text{site, ref}} }

const GoldenSnapshotPrefix = "golden-"

// ParseVolume reads the stored text of a volume; empty text is the zero volume.
func ParseVolume(s string) (Volume, error) {
	var v Volume
	err := v.UnmarshalText([]byte(s))
	return v, err
}
func NewSnapshot(site, ref string) Snapshot { return Snapshot{text{site, ref}} }

// A Pin is a delete precondition for one workflow run; it is never stored. The
// driver encodes its condition as text (a resource version, an attach
// generation) and reads it back with Condition.
type Pin struct {
	Volume Volume
	cond   string
}

func NewPin(v Volume, cond string) Pin { return Pin{Volume: v, cond: cond} }
func (p Pin) Condition() string        { return p.cond }

// CreationPin is a Pin that also requires the volume was never attached or bound.
type CreationPin = Pin

// Secret redacts itself in String, Format, LogValue and MarshalText, so JSON and nested log fields stay clean.
type Secret []byte

const redacted = "[redacted]"

func (Secret) MarshalText() ([]byte, error) { return []byte(redacted), nil }
func (Secret) String() string               { return redacted }
func (Secret) Format(f fmt.State, _ rune)   { _, _ = f.Write([]byte(redacted)) }
func (Secret) LogValue() slog.Value         { return slog.StringValue(redacted) }

func (s Secret) Reveal() []byte { return s }

type Key string
