// Package keyid checks the TypeID form of a sandbox key.
package keyid

import "go.jetify.com/typeid"

// Valid reports whether id is a well-formed TypeID with the given prefix.
func Valid(prefix, id string) bool {
	tid, err := typeid.FromString(id)
	return err == nil && tid.Prefix() == prefix
}
