package kube

import (
	"sort"
	"strings"
)

const diskMountPath = "/data"

const DisklessDataLimitMiB = 51200

const (
	durableSessionDir      = diskMountPath + "/harness/sessions"
	durablePluginCachePath = diskMountPath + "/harness/plugin_cache.json"
	durableWorkRoot        = diskMountPath + "/work"
	durableHome            = diskMountPath + "/home/dev"
	pnpmStoreRoot          = durableHome + "/.local/share/pnpm"
)

const ephemeralTmp = "/tmp"

// platformDefaultedEnvKey lists the keys that mergeDurableStorageEnv defaulted
// on this spawn. The in-sandbox init process redirects only those keys to the disk, so a caller
// value equal to a default is not mistaken for the default.
const platformDefaultedEnvKey = "BOX_PLATFORM_DEFAULTED_ENV"

// DurableStorageEnv returns the env that steers the writable surface of a box.
// HOME, the session log, config, state, data, CARGO_HOME and the pnpm store sit
// on the disk. Caches and TMPDIR start on the pod-local cache mount. A pnpm
// store on another filesystem than node_modules loses hardlinks. The caller
// bakes the same map into the golden pool template.
func DurableStorageEnv(cacheDir string) map[string]string {
	return map[string]string{
		"HARNESS_SESSION_DIR":  durableSessionDir,
		"HARNESS_PLUGIN_CACHE": durablePluginCachePath,
		"BOX_WORKDIR":          durableWorkRoot,
		"HOME":                 durableHome,
		"XDG_DATA_HOME":        durableHome + "/.local/share",
		"XDG_CONFIG_HOME":      durableHome + "/.config",
		"XDG_STATE_HOME":       durableHome + "/.local/state",
		"PNPM_HOME":            pnpmStoreRoot,
		"npm_config_store_dir": pnpmStoreRoot + "/store",
		"CARGO_HOME":           durableHome + "/.cargo",

		"TMPDIR":            ephemeralTmp,
		"XDG_CACHE_HOME":    cacheDir + "/.cache",
		"GOCACHE":           cacheDir + "/.cache/go-build",
		"GOMODCACHE":        cacheDir + "/go/pkg/mod",
		"npm_config_cache":  cacheDir + "/npm",
		"YARN_CACHE_FOLDER": cacheDir + "/.cache/yarn",
		"PIP_CACHE_DIR":     cacheDir + "/.cache/pip",
	}
}

func mergeDurableStorageEnv(cacheDir string, callerEnv map[string]string, carried []string) map[string]string {
	defaults := DurableStorageEnv(cacheDir)
	for _, name := range carried {
		delete(defaults, name)
	}
	out := make(map[string]string, len(callerEnv)+len(defaults)+1)
	for k, v := range callerEnv {
		out[k] = v
	}
	defaulted := make([]string, 0, len(defaults))
	for k, v := range defaults {
		if _, ok := out[k]; !ok {
			out[k] = v
			defaulted = append(defaulted, k)
		}
	}
	sort.Strings(defaulted)
	out[platformDefaultedEnvKey] = strings.Join(defaulted, " ")
	return out
}
