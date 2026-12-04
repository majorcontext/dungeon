package imageref

import "strings"

// RewriteImageRegistryHost replaces the registry host of ref with host. An
// empty ref or host returns ref unchanged.
func RewriteImageRegistryHost(ref, host string) string {
	if ref == "" || host == "" {
		return ref
	}
	idx := strings.IndexByte(ref, '/')
	if idx < 0 {
		return ref
	}
	return host + ref[idx:]
}
