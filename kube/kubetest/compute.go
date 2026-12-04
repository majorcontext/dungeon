package kubetest

import (
	"context"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/majorcontext/dungeon/kube/cluster"
)

// fakeCompute is the Compute Engine of the fake cluster: global snapshots that
// and disks are ready at once.
type fakeCompute struct {
	mu    sync.Mutex
	snaps map[string]cluster.ComputeSnapshot
	disks map[string]cluster.ComputeDisk
	now   func() time.Time
}

func newFakeCompute(now func() time.Time) *fakeCompute {
	return &fakeCompute{snaps: map[string]cluster.ComputeSnapshot{}, disks: map[string]cluster.ComputeDisk{}, now: now}
}

const (
	csiDriver       = "pd.csi.storage.gke.io"
	zoneTopologyKey = "topology.gke.io/zone"
)

func (f *fakeCompute) CSIDriver() string { return csiDriver }

func (f *fakeCompute) ZoneTopologyKey() string { return zoneTopologyKey }

func (f *fakeCompute) ZoneDiskHandle(zone, name string) string {
	return "zones/" + zone + "/disks/" + name
}

func (f *fakeCompute) GetSnapshot(_ context.Context, name string) (cluster.ComputeSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.snaps[name]
	if !ok {
		return cluster.ComputeSnapshot{}, cluster.ErrComputeNotFound
	}
	return s, nil
}

func (f *fakeCompute) ListSnapshots(context.Context, string) ([]cluster.ComputeSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]cluster.ComputeSnapshot, 0, len(f.snaps))
	for _, s := range f.snaps {
		out = append(out, s)
	}
	return out, nil
}

func (f *fakeCompute) InsertSnapshot(_ context.Context, name, sourceDisk, location string, labels map[string]string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.snaps[name] = cluster.ComputeSnapshot{ID: uint64(len(f.snaps) + 1), Name: name, SourceDisk: sourceDisk, Status: "READY", StorageBytes: 1 << 30, Created: f.now(), Labels: labels, StorageLocation: location}
	return "op-" + name, nil
}

func (f *fakeCompute) WaitOperation(context.Context, string) error { return nil }

func (f *fakeCompute) DeleteSnapshot(_ context.Context, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.snaps[name]; !ok {
		return cluster.ErrComputeNotFound
	}
	delete(f.snaps, name)
	return nil
}

func (f *fakeCompute) GetDisk(_ context.Context, handle string) (cluster.ComputeDisk, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	d, ok := f.disks[handle]
	if !ok {
		return cluster.ComputeDisk{}, cluster.ErrComputeNotFound
	}
	return d, nil
}

func (f *fakeCompute) InsertZoneDisk(_ context.Context, name string, spec cluster.ColdRestoreSpec) error {
	return f.insertDisk(f.ZoneDiskHandle(spec.Zones[0], name), cluster.ComputeDisk{Zone: spec.Zones[0]}, name, spec)
}

func (f *fakeCompute) insertDisk(handle string, d cluster.ComputeDisk, name string, spec cluster.ColdRestoreSpec) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	d.ID, d.Name, d.Status, d.Handle, d.Created = uint64(len(f.disks)+1), name, "READY", handle, f.now()
	d.SourceSnapshot = spec.Snapshot
	f.disks[handle] = d
	return nil
}

// registerDisk records the regional disk that the provisioner made for pvc.
func (c *Cluster) registerDisk(pvc *corev1.PersistentVolumeClaim, pv *corev1.PersistentVolume) {
	if fc, ok := c.Client.Compute.(*fakeCompute); ok {
		fc.addRegionalDisk(pvc.Name, pv.Name, c.Client.DiskZones, pvc.Spec.Resources.Requests.Storage().Value()>>30)
	}
}

func (c *Cluster) release(pv *corev1.PersistentVolume) {
	pv = pv.DeepCopy()
	pv.Status.Phase = corev1.VolumeReleased
	_ = c.Kube.Tracker().Update(pvGVR, pv, "")
}

func (f *fakeCompute) addRegionalDisk(handle, name string, zones []string, sizeGiB int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.disks[handle]; !ok {
		f.disks[handle] = cluster.ComputeDisk{ID: uint64(len(f.disks) + 1), Name: name, Status: "READY", Handle: handle, ReplicaZones: zones, SizeGiB: max(sizeGiB, 1), Created: f.now()}
	}
}

func (f *fakeCompute) ListZoneDisks(_ context.Context, _, name string) ([]cluster.ComputeDisk, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []cluster.ComputeDisk
	for _, d := range f.disks {
		if strings.HasPrefix(d.Name, name) && d.Zone != "" {
			out = append(out, d)
		}
	}
	return out, nil
}

func (f *fakeCompute) DeleteZoneDisk(_ context.Context, zone, name string) error {
	return f.deleteDisk(f.ZoneDiskHandle(zone, name))
}

func (f *fakeCompute) deleteDisk(handle string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.disks[handle]; !ok {
		return cluster.ErrComputeNotFound
	}
	delete(f.disks, handle)
	return nil
}
