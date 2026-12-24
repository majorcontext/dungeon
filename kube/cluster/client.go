package cluster

import (
	"fmt"
	"time"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"go.majorcontext.com/dungeon/sandbox"
)

// Client operates box pods, disks and their companion objects through client-go.
type Client struct {
	dynamicClient dynamic.Interface
	kubeClient    kubernetes.Interface
	restConfig    *rest.Config
	namespace     string
	naming        sandbox.Naming
	runtime       sandbox.Runtime
	labels        LabelKeys
	readiness     sandbox.HTTPProbe

	// Compute is nil until wired; the cold-disk methods fail without it.
	Compute ComputeClient

	bootFiles BootFileReader

	// Region names this Client's region; each region's Client carries a different
	// value. Empty renders region="".
	Region string
	// ComputeRegion is the provider region of the Compute calls when it differs from Region.
	ComputeRegion string

	DiskZones []string

	// Placement is the node placement of every pod this Client creates, sandboxes and
	// warm-pool placeholders alike.
	Placement NodePlacement

	Now func() time.Time

	// Empty selects defaultDiskStorageClass. The class follows the fleet machine
	// family, so it is configuration.
	DiskStorageClass string

	// GatekeeperBoxTokenKey derives each box's gatekeeper token. Empty
	// disables companion creation.
	GatekeeperBoxTokenKey []byte

	// CompanionIngressRules writes the NetworkPolicies that admit a box to its own
	// companion. They limit nothing while another policy admits every Pod.
	CompanionIngressRules bool

	gatekeeperBoxToken func(key []byte, boxID string) string

	poolAgents sandbox.PoolAgentProvisioner

	Deployment Deployment

	Plain                 bool
	NetworkPolicyEnforced bool
	// NodeEgressPolicyEnforced declares that a live check on this site showed
	// a pod's egress NetworkPolicy blocking its own node and every
	// host-network destination. NetworkPolicy support alone does not prove it.
	// A companion-only box and a restricted companion need it.
	NodeEgressPolicyEnforced bool
	PlainEgressCIDRs         []string

	Runsc                bool
	RunscNodeLabels      map[string]string
	RunscSmallNodeLabels map[string]string

	RunscPrepullNodeLabels []map[string]string
}

func (c *Client) SetRuntime(r sandbox.Runtime) { c.runtime = r }

func (c *Client) podShape() podShape { return podShape{c.labels, c.runtime} }

// diskStorageClass prefers the per-box override over the fleet class. It is the
// only place that choice is made, so both Ensure paths agree.
func (c *Client) diskStorageClass(override string) string {
	if override != "" {
		return override
	}
	return c.DiskStorageClass
}

// sandboxClientQPS and sandboxClientBurst raise client-go's default 5 QPS / burst 10 for the
// shared client.
const (
	sandboxClientQPS   = 100
	sandboxClientBurst = 200
)

// New builds a Client from a rest.Config and the namespace it operates in.
func New(cfg *rest.Config, namespace string, naming sandbox.Naming) (*Client, error) {
	if err := naming.Validate(); err != nil {
		return nil, err
	}
	if namespace == "" {
		return nil, fmt.Errorf("sandbox: namespace is required")
	}
	// Raise only limits the caller left at zero.
	if cfg.QPS == 0 {
		cfg.QPS = sandboxClientQPS
	}
	if cfg.Burst == 0 {
		cfg.Burst = sandboxClientBurst
	}
	dyn, err := dynamic.NewForConfig(traced(cfg))
	if err != nil {
		return nil, fmt.Errorf("sandbox: build dynamic client: %w", err)
	}
	kube, err := kubernetes.NewForConfig(traced(cfg))
	if err != nil {
		return nil, fmt.Errorf("sandbox: build clientset: %w", err)
	}
	return &Client{
		dynamicClient: dyn,
		kubeClient:    kube,
		restConfig:    cfg,
		namespace:     namespace,
		naming:        naming,
		labels:        NewLabelKeys(naming),
	}, nil
}

// NewFromKubeconfig builds a Client from a kubeconfig file; empty arguments take
// the client-go defaults.
func NewFromKubeconfig(kubeconfigPath, kubeContext, namespace string, naming sandbox.Naming) (*Client, error) {
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	if kubeconfigPath != "" {
		loadingRules.ExplicitPath = kubeconfigPath
	}
	overrides := &clientcmd.ConfigOverrides{}
	if kubeContext != "" {
		overrides.CurrentContext = kubeContext
	}
	cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, overrides).ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("sandbox: load kubeconfig: %w", err)
	}
	return New(cfg, namespace, naming)
}

// NewInCluster builds a Client from the in-cluster service account.
func NewInCluster(namespace string, naming sandbox.Naming) (*Client, error) {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return nil, fmt.Errorf("sandbox: load in-cluster config: %w", err)
	}
	return New(cfg, namespace, naming)
}

// SetReadiness sets the readiness probe of every sandbox the Client creates; a zero probe leaves it out.
func (c *Client) SetReadiness(p sandbox.HTTPProbe) { c.readiness = p }
