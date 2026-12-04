package cluster

import (
	"context"
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// c.labels.TaskNameLabel and c.labels.TaskBoxLabel name the task a PVC Job runs and the box it runs for.
const ()

// PVCJobInfo is one PVC Job found by label.
type PVCJobInfo struct {
	Name string
	UID  types.UID
	// ResourceVersion is the version that the labels were read at.
	ResourceVersion string
	Labels          map[string]string
	Created         time.Time
}

// ListPVCJobs lists the Jobs that match labelSelector.
func (c *Client) ListPVCJobs(ctx context.Context, labelSelector string) ([]PVCJobInfo, error) {
	jobs, err := c.kubeClient.BatchV1().Jobs(c.namespace).List(ctx, metav1.ListOptions{LabelSelector: labelSelector})
	if err != nil {
		return nil, fmt.Errorf("sandbox: list pvc jobs: %w", err)
	}
	out := make([]PVCJobInfo, 0, len(jobs.Items))
	for i := range jobs.Items {
		j := &jobs.Items[i]
		out = append(out, PVCJobInfo{Name: j.Name, UID: j.UID, ResourceVersion: j.ResourceVersion, Labels: j.Labels, Created: j.CreationTimestamp.Time})
	}
	return out, nil
}

// JobNameLabel is the label that a Job controller puts on a Job's pods.
const JobNameLabel = jobNameLabel
