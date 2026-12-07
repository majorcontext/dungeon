package sandbox

import (
	"fmt"
	"regexp"
)

type PeerRef struct {
	Namespace string
	Labels    map[string]string
}

type EgressPeer struct {
	PeerRef
	Port      int
	Protocols []string
}

type Deployment struct {
	Gatekeeper                  PeerRef
	ControlPlane                PeerRef
	CompanionConfigMap          string
	CacheOnlyCompanionConfigMap string
	MLDSACompanionConfigMap     string
	// RestrictedCompanions maps each restricted companion mode to the ConfigMap of its template.
	RestrictedCompanions map[string]string
	ExtraEgress          []EgressPeer
}

var labelValue = regexp.MustCompile(`^[A-Za-z0-9]([-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?$`)

// Validate refuses a restricted companion mode that is not a label value or that names a built-in template.
func (d Deployment) Validate() error {
	for mode, configMap := range d.RestrictedCompanions {
		if !labelValue.MatchString(mode) || !CompanionTemplate(mode).Restricted() {
			return fmt.Errorf("sandbox: restricted companion mode %q must be a label value and not a built-in template", mode)
		}
		if configMap == "" {
			return fmt.Errorf("sandbox: restricted companion mode %q names no ConfigMap", mode)
		}
	}
	return nil
}
