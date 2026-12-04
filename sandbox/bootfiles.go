package sandbox

// The boot Secret mounts Spec.Boot at BootFileDir under BootFileKey. The pool
// access files of a parked replica sit under PoolAgentDir of the run directory.
const (
	BootFileDir = "/run/boot-secret"
	BootFileKey = "boot.json"

	PoolAgentDir   = "pool-agent"
	PoolAgentCert  = "cert"
	PoolAgentKey   = "key"
	PoolAgentToken = "token_sha256"
)

// PoolAgentMaterial is the pool access of one seed: the files that the replica mounts and the access that a caller uses to reach it.
type PoolAgentMaterial struct {
	Cert, Key, TokenSHA256 []byte
	Access                 AgentAccess
}

// PoolAgentProvisioner makes the seed of a pool access and derives its material. The caller supplies it at composition.
type PoolAgentProvisioner interface {
	NewSeed() (Secret, error)
	Derive(seed Secret) (PoolAgentMaterial, error)
}
