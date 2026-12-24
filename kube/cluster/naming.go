package cluster

import (
	"go.majorcontext.com/dungeon/sandbox"
)

// Naming is the Naming that the constructor took.
func (c *Client) Naming() sandbox.Naming { return c.naming }

// Labels are the label keys of the Naming of the Client.
func (c *Client) Labels() LabelKeys { return c.labels }

func (c *Client) sandboxName(boxID string) (string, error) {
	return c.naming.SandboxName(sandbox.Key(boxID))
}

func (c *Client) companionName(boxID string) (string, error) {
	return c.naming.CompanionName(sandbox.Key(boxID))
}

func (c *Client) boxIDFromSandboxName(name string) (string, error) {
	k, err := c.naming.KeyFromSandboxName(name)
	return string(k), err
}

// LabelKeys are the label and annotation keys that the layer writes, all in the label domain of one Naming.
type LabelKeys struct {
	RunscReadyLabel                     string
	PoolAgentLabel                      string
	RunscVersionLabel                   string
	WarmPoolLabelKey                    string
	WarmPoolSizeClassLabelKey           string
	AttachLeaseAnnotation               string
	GoldenPoolLabelKey                  string
	AdoptedLabel                        string
	BoxDiskAnchorLabel                  string
	GoldenVolumeOutcomeAnnotationKey    string
	GoldenSnapshotOwnerLabelKey         string
	GoldenSnapshotRepoAnnotationKey     string
	GoldenSnapshotArchAnnotationKey     string
	GoldenSnapshotRegionAnnotationKey   string
	GoldenSnapshotBoxImageAnnotationKey string
	SpawnTokenLabel                     string
	BoxIDLabel                          string
	ClaimEpochLabel                     string
	FenceGenLabel                       string
	PrepullOwnerLabelKey                string
	PrepullDigestAnnotationKey          string
	PrepullRepoAnnotationKey            string
	GatekeeperDependentsOwnedAnnotation string
	GatekeeperTemplateHashAnnotation    string
	GatekeeperModeLabel                 string
	EgressClientLabel                   string
	PlainSandboxLabel                   string
	ClaimPoolBindNudgeAnnotation        string
	MountSeqAnnotation                  string
	BootSecretLabel                     string
	ReplaceMarkerLabel                  string
	ReplaceInflightAnnotation           string
	ReplaceSinceAnnotation              string
	TaskNameLabel                       string
	TaskBoxLabel                        string
	GatekeeperConfigAnnotation          string
	WarmDiskClaimedByLabel              string
	WarmDiskNodeAnnotation              string
	WarmDiskPlaceholderPodAnnotation    string
	WarmDiskPlaceholderPodUIDAnnotation string
	WarmDiskPlaceholderPVCAnnotation    string
	WarmDiskClaimedAtAnnotation         string
	WarmDiskAdoptedLabel                string
	WorkspaceModeLabel                  string
	RequestIDAnnotationKey              string
	RunscTaintKey                       string
	RuntimeVolumeName                   string
	RunDirVolumeName                    string
	CacheVolumeName                     string
	RuntimeInitContainerName            string
	SnapshotTokenLabel                  string
	SnapshotEpochLabel                  string
	SnapshotSiteLabel                   string
	PrepullNamePrefix                   string
	DiskVolumeName                      string
}

type podShape struct {
	LabelKeys
	Runtime sandbox.Runtime
}

// NewLabelKeys derives the keys of n.
func NewLabelKeys(n sandbox.Naming) LabelKeys {
	return LabelKeys{
		RunscReadyLabel:                     n.Label("runsc-ready"),
		PoolAgentLabel:                      n.Label("pool-agent"),
		RunscVersionLabel:                   n.Label("runsc-version"),
		WarmPoolLabelKey:                    n.Label("warmpool"),
		WarmPoolSizeClassLabelKey:           n.Label("size-class"),
		AttachLeaseAnnotation:               n.Label("attach-lease"),
		GoldenPoolLabelKey:                  n.Label("goldenpool"),
		AdoptedLabel:                        n.Label("adopted"),
		BoxDiskAnchorLabel:                  n.Label("disk-anchor"),
		GoldenVolumeOutcomeAnnotationKey:    n.Label("golden-volume"),
		GoldenSnapshotOwnerLabelKey:         n.Label("golden-seeder"),
		GoldenSnapshotRepoAnnotationKey:     n.Label("golden-seeder-repo"),
		GoldenSnapshotArchAnnotationKey:     n.Label("golden-seeder-arch"),
		GoldenSnapshotRegionAnnotationKey:   n.Label("golden-seeder-region"),
		GoldenSnapshotBoxImageAnnotationKey: n.Label("golden-seeder-box-image"),
		SpawnTokenLabel:                     n.Label("spawn-token"),
		BoxIDLabel:                          n.Label(n.KeyLabel),
		ClaimEpochLabel:                     n.Label("claim-epoch"),
		FenceGenLabel:                       n.Label("fence-gen"),
		PrepullOwnerLabelKey:                n.Label("prepull"),
		PrepullDigestAnnotationKey:          n.Label("prepull-digest"),
		PrepullRepoAnnotationKey:            n.Label("prepull-repo"),
		GatekeeperDependentsOwnedAnnotation: n.Label("dependents-owned"),
		GatekeeperTemplateHashAnnotation:    n.Label("gatekeeper-template-hash"),
		GatekeeperModeLabel:                 n.Label("gatekeeper-mode"),
		EgressClientLabel:                   n.Label("egress-client"),
		PlainSandboxLabel:                   n.Label("plain-sandbox"),
		ClaimPoolBindNudgeAnnotation:        n.Label("diskpool-bind-nudge"),
		MountSeqAnnotation:                  n.Label("mount-seq"),
		BootSecretLabel:                     n.Label("boot-secret"),
		ReplaceMarkerLabel:                  n.Label("replace-marker"),
		ReplaceInflightAnnotation:           n.Label("replace-inflight"),
		ReplaceSinceAnnotation:              n.Label("replace-since"),
		TaskNameLabel:                       n.Label("task"),
		TaskBoxLabel:                        n.Label("task-box"),
		GatekeeperConfigAnnotation:          n.Label("gatekeeper-config"),
		WarmDiskClaimedByLabel:              n.Label("warmdisk-claimed-by"),
		WarmDiskNodeAnnotation:              n.Label("warmdisk-node"),
		WarmDiskPlaceholderPodAnnotation:    n.Label("warmdisk-placeholder-pod"),
		WarmDiskPlaceholderPodUIDAnnotation: n.Label("warmdisk-placeholder-pod-uid"),
		WarmDiskPlaceholderPVCAnnotation:    n.Label("warmdisk-placeholder-pvc"),
		WarmDiskClaimedAtAnnotation:         n.Label("warmdisk-claimed-at"),
		WarmDiskAdoptedLabel:                n.Label("warmdisk-adopted"),
		WorkspaceModeLabel:                  n.Label("workspace-mode"),
		RequestIDAnnotationKey:              n.Label("request-id"),
		RunscTaintKey:                       n.Label("runsc"),
		RuntimeVolumeName:                   n.Object("runtime-inject"),
		RunDirVolumeName:                    n.Object("run-dir"),
		CacheVolumeName:                     n.Object("cache"),
		RuntimeInitContainerName:            "inject-" + n.Object("runtime"),
		SnapshotTokenLabel:                  n.Object("spawn-token"),
		SnapshotEpochLabel:                  n.Object("claim-epoch"),
		SnapshotSiteLabel:                   n.Object("site"),
		PrepullNamePrefix:                   n.Object("prepull-"),
		DiskVolumeName:                      n.DiskVolume,
	}
}
