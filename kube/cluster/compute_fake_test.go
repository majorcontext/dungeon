package cluster

import (
	"context"
	"strings"
	"time"
)

type fakeCompute struct {
	snaps    map[string]ComputeSnapshot
	disks    map[string]ComputeDisk
	inserted []string
	status   string
	prefix   string
	bytes    int64
	diskGiB  int
	deleted  []string
	// deleteLag keeps a deleted disk visible to this many more GetDisk calls.
	deleteLag   int
	lagging     map[string]int
	deleteDelay time.Duration
	// replaceAfterGet swaps in another attempt's disk after the next GetDisk.
	replaceAfterGet *ComputeDisk
	// readyAt keeps a created disk CREATING until then; diskGets counts GetDisk calls.
	readyAt  time.Time
	diskGets int
	// snapStatusAt, when set, gives an inserted snapshot's status by time
	// since its insert; "" reads as absent. The insert operation completes
	// opAfter its insert with opErr.
	snapStatusAt func(time.Duration) string
	insertedAt   time.Time
	opAfter      time.Duration
	opErr        error
}

func newFakeCompute() *fakeCompute {
	return &fakeCompute{snaps: map[string]ComputeSnapshot{}, disks: map[string]ComputeDisk{}, status: "READY", bytes: 1 << 30}
}

func (f *fakeCompute) GetSnapshot(_ context.Context, name string) (ComputeSnapshot, error) {
	s, ok := f.snaps[name]
	if ok && f.snapStatusAt != nil {
		s.Status = f.snapStatusAt(time.Since(f.insertedAt))
		ok = s.Status != ""
	}
	if !ok {
		return ComputeSnapshot{}, ErrComputeNotFound
	}
	return s, nil
}

func (f *fakeCompute) InsertSnapshot(_ context.Context, name, sourceDisk, location string, labels map[string]string) (string, error) {
	f.inserted = append(f.inserted, name)
	f.insertedAt = time.Now()
	f.snaps[name] = ComputeSnapshot{ID: 7, Name: name, SourceDisk: sourceDisk, Status: f.status, StorageBytes: f.bytes, Labels: labels, StorageLocation: location}
	return "op-" + name, nil
}

func (f *fakeCompute) CSIDriver() string { return "pd.csi.storage.gke.io" }

func (f *fakeCompute) ZoneTopologyKey() string { return "topology.gke.io/zone" }

func (f *fakeCompute) ZoneDiskHandle(zone, name string) string {
	return "zones/" + zone + "/disks/" + name
}

func (f *fakeCompute) WaitOperation(ctx context.Context, op string) error {
	if op != "op-"+f.inserted[len(f.inserted)-1] {
		return ErrComputeNotFound
	}
	if err := coldPollSleep(ctx, time.Until(f.insertedAt.Add(f.opAfter))); err != nil {
		return err
	}
	return f.opErr
}

func (f *fakeCompute) ListSnapshots(_ context.Context, prefix string) ([]ComputeSnapshot, error) {
	f.prefix = prefix
	var out []ComputeSnapshot
	for _, s := range f.snaps {
		out = append(out, s)
	}
	return out, nil
}

func (f *fakeCompute) GetDisk(_ context.Context, handle string) (ComputeDisk, error) {
	if handle == coldSourceDisk {
		return ComputeDisk{ID: 42}, nil
	}
	name := handle[strings.LastIndex(handle, "/")+1:]
	d, ok := f.disks[name]
	f.diskGets++
	if ok && time.Now().Before(f.readyAt) {
		d.Status = "CREATING"
	}
	if n, lag := f.lagging[name]; lag {
		if n == 0 {
			delete(f.disks, name)
			ok = false
		}
		f.lagging[name] = max(n-1, 0)
	}
	if !ok {
		return ComputeDisk{}, ErrComputeNotFound
	}
	if r := f.replaceAfterGet; r != nil {
		f.disks[name], f.replaceAfterGet = *r, nil
	}
	return d, nil
}

func (f *fakeCompute) DeleteSnapshot(_ context.Context, name string) error {
	delete(f.snaps, name)
	return nil
}

func (f *fakeCompute) InsertZoneDisk(_ context.Context, name string, spec ColdRestoreSpec) error {
	f.inserted = append(f.inserted, name)
	delete(f.lagging, name)
	f.disks[name] = ComputeDisk{Status: f.status, SourceSnapshot: spec.Snapshot, Zone: spec.Zones[0], Handle: "projects/p/zones/" + spec.Zones[0] + "/disks/" + name}
	f.diskGiB = spec.SizeGiB
	return nil
}

func (f *fakeCompute) ListZoneDisks(_ context.Context, region, prefix string) ([]ComputeDisk, error) {
	var out []ComputeDisk
	for name, d := range f.disks {
		if strings.Contains(d.Handle, "/zones/"+region+"-") && strings.HasPrefix(name, prefix) {
			d.Name = name
			out = append(out, d)
		}
	}
	return out, nil
}

func (f *fakeCompute) DeleteZoneDisk(ctx context.Context, zone, name string) error {
	f.deleted = append(f.deleted, zone+"/"+name)
	if err := coldPollSleep(ctx, f.deleteDelay); err != nil {
		return err
	}
	if f.deleteLag > 0 {
		f.lagging = map[string]int{name: f.deleteLag}
		return nil
	}
	delete(f.disks, name)
	return nil
}
