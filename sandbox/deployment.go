package sandbox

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
	ModelOnlyCompanionConfigMap string
	ExtraEgress                 []EgressPeer
}
