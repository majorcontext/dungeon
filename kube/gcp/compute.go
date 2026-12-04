// Package gcp implements the cloud operations of the kube driver on Compute
// Engine and GKE.
package gcp

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"time"

	"google.golang.org/api/compute/v1"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"

	"github.com/majorcontext/dungeon/kube/cluster"
)

type googleCompute struct {
	svc     *compute.Service
	project string
}

// NewCompute returns a cluster.ComputeClient on the Compute Engine API of project.
func NewCompute(ctx context.Context, project string, opts ...option.ClientOption) (cluster.ComputeClient, error) {
	svc, err := compute.NewService(ctx, opts...)
	if err != nil {
		return nil, err
	}
	return &googleCompute{svc: svc, project: project}, nil
}

func computeErr(err error) error {
	var apiErr *googleapi.Error
	if errors.As(err, &apiErr) && apiErr.Code == http.StatusNotFound {
		return cluster.ErrComputeNotFound
	}
	return err
}

func projectRelative(url string) string {
	if i := strings.Index(url, "projects/"); i >= 0 {
		return url[i:]
	}
	return url
}

func (g *googleCompute) CSIDriver() string { return "pd.csi.storage.gke.io" }

func (g *googleCompute) ZoneTopologyKey() string { return "topology.gke.io/zone" }

func (g *googleCompute) ZoneDiskHandle(zone, name string) string {
	return "zones/" + zone + "/disks/" + name
}

func (g *googleCompute) GetSnapshot(ctx context.Context, name string) (cluster.ComputeSnapshot, error) {
	s, err := g.svc.Snapshots.Get(g.project, name).Context(ctx).Do()
	if err != nil {
		return cluster.ComputeSnapshot{}, computeErr(err)
	}
	return toComputeSnapshot(s), nil
}

func toComputeSnapshot(s *compute.Snapshot) cluster.ComputeSnapshot {
	created, _ := time.Parse(time.RFC3339, s.CreationTimestamp)
	return cluster.ComputeSnapshot{ID: s.Id, Name: s.Name, Created: created, SourceDisk: projectRelative(s.SourceDisk), Status: s.Status, StorageBytes: s.StorageBytes, DiskSizeGiB: s.DiskSizeGb, Labels: s.Labels, StorageLocation: firstLocation(s.StorageLocations)}
}

func firstLocation(locations []string) string {
	if len(locations) == 0 {
		return ""
	}
	return locations[0]
}

func (g *googleCompute) ListSnapshots(ctx context.Context, prefix string) ([]cluster.ComputeSnapshot, error) {
	var out []cluster.ComputeSnapshot
	err := g.svc.Snapshots.List(g.project).Filter(`name eq "`+regexp.QuoteMeta(prefix)+`.*"`).Pages(ctx, func(p *compute.SnapshotList) error {
		for _, s := range p.Items {
			out = append(out, toComputeSnapshot(s))
		}
		return nil
	})
	return out, err
}

func (g *googleCompute) InsertSnapshot(ctx context.Context, name, sourceDisk, location string, labels map[string]string) (string, error) {
	snap := &compute.Snapshot{Name: name, SourceDisk: sourceDisk, Labels: labels}
	if location != "" {
		snap.StorageLocations = []string{location}
	}
	op, err := g.svc.Snapshots.Insert(g.project, snap).Context(ctx).Do()
	if err != nil {
		return "", err
	}
	return op.Name, nil
}

func (g *googleCompute) WaitOperation(ctx context.Context, op string) error {
	for {
		o, err := g.svc.GlobalOperations.Wait(g.project, op).Context(ctx).Do()
		if err != nil {
			return computeErr(err)
		}
		if o.Status != "DONE" {
			continue
		}
		if o.Error == nil || len(o.Error.Errors) == 0 {
			return nil
		}
		msgs := make([]string, len(o.Error.Errors))
		for i, e := range o.Error.Errors {
			msgs[i] = e.Code + ": " + e.Message
		}
		return fmt.Errorf("%w: %s: %s", cluster.ErrComputeOperationFailed, op, strings.Join(msgs, "; "))
	}
}

func (g *googleCompute) DeleteSnapshot(ctx context.Context, name string) error {
	_, err := g.svc.Snapshots.Delete(g.project, name).Context(ctx).Do()
	return computeErr(err)
}

func (g *googleCompute) GetDisk(ctx context.Context, handle string) (cluster.ComputeDisk, error) {
	p := strings.Split(handle, "/")
	n := len(p)
	if n < 4 || p[n-2] != "disks" {
		return cluster.ComputeDisk{}, fmt.Errorf("sandbox: unsupported disk handle %q", handle)
	}
	var d *compute.Disk
	var err error
	switch p[n-4] {
	case "zones":
		d, err = g.svc.Disks.Get(g.project, p[n-3], p[n-1]).Context(ctx).Do()
	case "regions":
		d, err = g.svc.RegionDisks.Get(g.project, p[n-3], p[n-1]).Context(ctx).Do()
	default:
		return cluster.ComputeDisk{}, fmt.Errorf("sandbox: unsupported disk handle %q", handle)
	}
	if err != nil {
		return cluster.ComputeDisk{}, computeErr(err)
	}
	return toComputeDisk(d), nil
}

func toComputeDisk(d *compute.Disk) cluster.ComputeDisk {
	created, _ := time.Parse(time.RFC3339, d.CreationTimestamp)
	attached, err := time.Parse(time.RFC3339, d.LastAttachTimestamp)
	if err != nil && d.LastAttachTimestamp != "" {
		attached = time.Unix(1, 0)
	}
	var replicas []string
	for _, z := range d.ReplicaZones {
		replicas = append(replicas, z[strings.LastIndex(z, "/")+1:])
	}
	return cluster.ComputeDisk{InUse: len(d.Users) > 0, LastAttach: attached, Zone: d.Zone[strings.LastIndex(d.Zone, "/")+1:], ReplicaZones: replicas, SizeGiB: d.SizeGb, ID: d.Id, Name: d.Name, Created: created, Status: d.Status, SourceSnapshot: d.SourceSnapshot[strings.LastIndex(d.SourceSnapshot, "/")+1:], Handle: projectRelative(d.SelfLink)}
}

func (g *googleCompute) InsertZoneDisk(ctx context.Context, name string, spec cluster.ColdRestoreSpec) error {
	base := "projects/" + g.project
	zone := spec.Zones[0]
	_, err := g.svc.Disks.Insert(g.project, zone, &compute.Disk{
		Name: name, SizeGb: int64(spec.SizeGiB), Type: base + "/zones/" + zone + "/diskTypes/" + spec.DiskType,
		SourceSnapshot: base + "/global/snapshots/" + spec.Snapshot,
	}).Context(ctx).Do()
	return err
}

func (g *googleCompute) ListZoneDisks(ctx context.Context, region, prefix string) ([]cluster.ComputeDisk, error) {
	var out []cluster.ComputeDisk
	err := g.svc.Disks.AggregatedList(g.project).Filter(`name eq "`+prefix+`.*"`).Pages(ctx, func(p *compute.DiskAggregatedList) error {
		for scope, list := range p.Items {
			if !strings.HasPrefix(strings.TrimPrefix(scope, "zones/"), region+"-") {
				continue
			}
			for _, d := range list.Disks {
				out = append(out, toComputeDisk(d))
			}
		}
		return nil
	})
	return out, err
}

func (g *googleCompute) DeleteZoneDisk(ctx context.Context, zone, name string) error {
	_, err := g.svc.Disks.Delete(g.project, zone, name).Context(ctx).Do()
	return computeErr(err)
}
